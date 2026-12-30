#!/usr/bin/env bash
# Run one CI suite in the current checkout and write one failure id per line to $2.
# Exit status is always 0 once the list is written: ci/compare_failures.py judges
# head against base. A step that cannot run is itself recorded as a failure id.
set -euo pipefail
suite="$1"; out="$2"
tools="$(cd "$(dirname "$0")" && pwd)"
: > "$out"
fail() { echo "$1" >> "$out"; }
# One test file that never finishes (a stuck workerd, an open handle) must fail as its own id, not hold the
# job until the 60-minute job timeout cancels it with no report (11/29 616e0473). node:test applies this per
# file under process isolation; the whole worker suite takes 4-6 minutes in CI, so 10 minutes per file is a wide margin.
node_test_timeout=--test-timeout=600000
# tsc lines -> stable ids (drop line/col so unrelated edits do not churn ids)
tsc_ids() { grep -E 'error TS[0-9]+' | sed -E 's/\([0-9]+,[0-9]+\)//' | sed "s|^|$1: |" >> "$out" || true; }

case "$suite" in
  worker)
    cd worker
    npm ci --no-audit --no-fund || { fail "worker: npm ci"; exit 0; }
    # SPEC §4.1 #6: PG16 live transaction/adapter tests must run in CI (never skip when CI=true).
    if [ "${CI:-}" = "true" ] && [ -z "${PG16_TEST_URL:-}" ]; then
      fail "worker: PG16_TEST_URL missing in CI (SPEC §4.1 #6)"
    elif [ -n "${PG16_TEST_URL:-}" ]; then
      node -e "import('pg').then(async ({Client})=>{const c=new Client({connectionString:process.env.PG16_TEST_URL});await c.connect();await c.query('CREATE TABLE IF NOT EXISTS public._sv_parity_test_db_marker (created_at TIMESTAMPTZ DEFAULT now())');await c.end()})" \
        || fail "worker: PG16 test database unreachable"
    fi
    npx tsc --noEmit -p tsconfig.json > "$RUNNER_TEMP/tsc.txt" 2>&1 || tsc_ids "worker tsc" < "$RUNNER_TEMP/tsc.txt"
    npx tsc --noEmit -p tsconfig.tests.json > "$RUNNER_TEMP/tsc-tests.txt" 2>&1 || tsc_ids "worker tsc tests" < "$RUNNER_TEMP/tsc-tests.txt"
    # Repo tools tests (../tools/*.test.ts) run here too: they import Worker code and need its tsx.
    # The monitoring Worker (wrangler.monitoring.toml), route contract tests (src/routes/*.test.ts),
    # and node-runner tests (src/node-runner/*.test.ts) share this package and run here as well.
    mapfile -t files < <({ ls src/lib/*.test.ts; ls src/routes/*.test.ts 2>/dev/null || true; ls src/node-runner/*.test.ts 2>/dev/null || true; ls src/monitoring/*.test.ts src/monitoring/judgment/*.test.ts; ls ../tools/*.test.ts 2>/dev/null || true; } | sort)
    node --import tsx --test --test-concurrency=4 "$node_test_timeout" \
      --test-reporter=dot --test-reporter-destination=stdout \
      --test-reporter="$tools/node_failure_output_reporter.mjs" --test-reporter-destination=stdout \
      --test-reporter="$tools/node_failures_reporter.mjs" --test-reporter-destination="$RUNNER_TEMP/node-fail.txt" \
      "${files[@]}" || true
    [ -f "$RUNNER_TEMP/node-fail.txt" ] && sort -u "$RUNNER_TEMP/node-fail.txt" >> "$out" || fail "worker: test runner produced no report"
    ;;
  controller-*)
    # controller-<k>: shard k of $CONTROLLER_SHARDS. ci/shard_controller.py packs test files by
    # recorded seconds, so the suite's wall time divides across parallel jobs.
    shard="${suite#controller-}"; shards="${CONTROLLER_SHARDS:?CONTROLLER_SHARDS is required}"
    source "$tools/controller_deps.sh"
    # Infra ids carry the shard: merged with the other shards, one shard's crash must not
    # match the same id from a different base shard and pass as pre-existing.
    controller_deps || { fail "controller-$shard: dependency install"; exit 0; }
    # SPEC §4.1 #6: PG16 live transaction/adapter tests must run in CI (never skip when CI=true).
    if [ "${CI:-}" = "true" ] && { [ -z "${PG16_TEST_URL:-}" ] || [ -z "${PG988_TEST_DSN:-}" ]; }; then
      fail "controller-$shard: PG16_TEST_URL/PG988_TEST_DSN missing in CI (SPEC §4.1 #6)"
    elif [ -n "${PG16_TEST_URL:-}" ]; then
      python -c "import os, psycopg; conn=psycopg.connect(os.environ['PG16_TEST_URL'], autocommit=True); conn.execute('CREATE TABLE IF NOT EXISTS public._sv_parity_test_db_marker (created_at TIMESTAMPTZ DEFAULT now())'); conn.close()" \
        || fail "controller-$shard: PG16 test database unreachable"
    fi
    cd ml-controller
    python "$tools/shard_controller.py" "$shard" "$shards" > "$RUNNER_TEMP/shard.txt"       || { fail "controller-$shard: shard assignment"; exit 0; }
    mapfile -t files < "$RUNNER_TEMP/shard.txt"
    echo "== controller shard $shard/$shards: ${#files[@]} files"
    # Tests import repo-root `tools`; a broken module must not hide the rest.
    # ml-service is on the path explicitly: a shard no longer collects every file, so a test
    # cannot rely on another file's sys.path insert during collection. Its `tests` package is a
    # regular package and shadows ml-controller's namespace `tests`, as it already did unsharded.
    # One worker per logical CPU: `auto` counts physical cores, which left half of the
    # 4-vCPU public runner idle. Tests spread individually (several 4-5 minute tests share
    # files) and idle workers steal queued ones. --durations shows the slowest tests.
    PYTHONPATH="$(cd .. && pwd):$PWD:$(cd ../ml-service && pwd)" python -m pytest "${files[@]}" \
      -m "not live_pg" -q -p no:cacheprovider \
      --timeout=300 -n logical --dist worksteal --durations=20 \
      --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit.xml" || true
    python "$tools/junit_failures.py" "$RUNNER_TEMP/junit.xml" >> "$out" || fail "controller-$shard: pytest produced no report"
    # Worker tests that drive controller Python skip in the worker suite (no pip deps there).
    # Shard 1 runs the ones pytest does not already spawn with its own fixture, plus Cloud SQL
    # offline tests (scripts/r33_colab/verify_publish/tests runs exclusively in the r33_colab suite).
    [ "$shard" = 1 ] || { echo "== $suite failures: $(wc -l < "$out")"; exit 0; }
    # Node -> loopback proxy -> PG16 (SPEC §2.5 / §4.1 #6): marked live_pg, so the shard run above deselects them.
    if [ -n "${PG16_TEST_URL:-}" ] && grep -q 'live_pg' tests/test_node_pg_proxy.py 2>/dev/null; then
      PYTHONPATH="$(cd .. && pwd):$PWD:$(cd ../ml-service && pwd)" python -m pytest tests/test_node_pg_proxy.py \
        -m live_pg -q -p no:cacheprovider --timeout=300 --junitxml="$RUNNER_TEMP/junit-node-pg.xml" || true
      python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-node-pg.xml" >> "$out" || fail "controller-1: node pg proxy live tests produced no report"
    fi
    # Cloud SQL Stage 0 + Stage 1 (S1-0 / S1-1) offline unit & ratchet tests (non-live, non-local-wrangler).
    if [ -d ../scripts/cloudsql/tests ]; then
      mapfile -t cs_files < <(find ../scripts/cloudsql/tests -maxdepth 1 -name 'test_*.py' ! -name '*_live.py' | sort)
      if [ "${#cs_files[@]}" -gt 0 ]; then
        echo "== controller shard 1 cloudsql offline tests (S0/S1-0/S1-1): ${#cs_files[@]} files"
        cs_rc=0
        PYTHONPATH="$(cd .. && pwd):$PWD" python -m pytest "${cs_files[@]}" \
          -m "not live_pg and not local_wrangler" -q -p no:cacheprovider \
          --timeout=120 --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit-cloudsql.xml" || cs_rc=$?
        cs_ids="$RUNNER_TEMP/cloudsql-failures.txt"
        if ! python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-cloudsql.xml" cloudsql > "$cs_ids"; then
          fail "controller-1: cloudsql pytest produced no report"
        else
          cat "$cs_ids" >> "$out"
          python - "$RUNNER_TEMP/junit-cloudsql.xml" <<'PY' || true
import sys, xml.etree.ElementTree as ET
root = ET.parse(sys.argv[1]).getroot()
cases = root.findall('.//testcase')
s1_0 = [c for c in cases if 's1_0' in (c.get('classname') or '').lower() or 's1_0' in (c.get('name') or '').lower()]
print(f"== cloudsql offline summary: total={len(cases)} s1_0={len(s1_0)}")
PY
          if [ "$cs_rc" -eq 5 ]; then
            fail "controller-1: cloudsql pytest collected no tests"
          elif [ "$cs_rc" -ne 0 ] && ! grep -q '[^[:space:]]' "$cs_ids"; then
            fail "controller-1: cloudsql pytest exited $cs_rc without failure ids"
          fi
        fi
      fi
    fi
    cd ../worker
    mapfile -t pyfiles < <(for f in $(grep -l 'NAV_TEST_PYTHON' src/lib/*.test.ts | sort); do
      grep -rqF "$(basename "$f")" ../ml-controller/tests || echo "$f"; done)
    if [ "${#pyfiles[@]}" -gt 0 ]; then
      NAV_TEST_PYTHON="$(command -v python)" PYTHONPATH="$(cd .. && pwd):$(cd ../ml-controller && pwd)" \
        node --import tsx --test --test-concurrency=4 "$node_test_timeout" \
        --test-reporter=dot --test-reporter-destination=stdout \
        --test-reporter="$tools/node_failure_output_reporter.mjs" --test-reporter-destination=stdout \
        --test-reporter="$tools/node_failures_reporter.mjs" --test-reporter-destination="$RUNNER_TEMP/node-py-fail.txt" \
        "${pyfiles[@]}" || true
      [ -f "$RUNNER_TEMP/node-py-fail.txt" ] && sed 's/^worker: /controller worker-python: /' "$RUNNER_TEMP/node-py-fail.txt" | sort -u >> "$out" \
        || fail "controller: worker python tests produced no report"
    fi
    ;;
  frontend)
    cd frontend
    npm ci --no-audit --no-fund || { fail "frontend: npm ci"; exit 0; }
    npx tsc --noEmit > "$RUNNER_TEMP/tsc.txt" 2>&1 || tsc_ids "frontend tsc" < "$RUNNER_TEMP/tsc.txt"
    npx vite build > "$RUNNER_TEMP/vite.txt" 2>&1 || { tail -40 "$RUNNER_TEMP/vite.txt"; fail "frontend: vite build"; }
    # Contract/unit and component tests under src (node:test via the frontend's own pinned tsx).
    # Component tests (*.test.tsx) import stylesheets that only Vite can load; ci/css_stub_loader.mjs stubs them.
    mapfile -t files < <(find src -type f \( -name '*.test.ts' -o -name '*.test.tsx' \) | sort)
    NODE_FAILURE_SUITE=frontend node --import tsx --import "$tools/css_stub_loader.mjs" --test --test-concurrency=4 "$node_test_timeout" \
      --test-reporter=dot --test-reporter-destination=stdout \
      --test-reporter="$tools/node_failure_output_reporter.mjs" --test-reporter-destination=stdout \
      --test-reporter="$tools/node_failures_reporter.mjs" --test-reporter-destination="$RUNNER_TEMP/node-fail-frontend.txt" \
      "${files[@]}" || true
    [ -f "$RUNNER_TEMP/node-fail-frontend.txt" ] && sort -u "$RUNNER_TEMP/node-fail-frontend.txt" >> "$out" || fail "frontend: test runner produced no report"
    ;;
  service)
    # ml-service (the Modal app). Same order as ml-service/Dockerfile: scikit-learn-extra builds
    # from source against NumPy 1.26 (scipy 1.18 would pull NumPy 2 under it). CPU torch: no test
    # needs CUDA, whose wheels add ~3 GB; torchvision (timm) from the same index, since PyPI's is a
    # CUDA build that cannot load next to CPU torch and breaks neuralforecast imports.
    # modal is the controller's pin, the client that deploys the app (1.6 dropped get_raw_f).
    # pyarrow==25.0.1 aligns CI with frozen prod Modal image im-TzzLE4tqxokGP5VGtiiDC8
    # (scripts/r33_colab/env/lock/modal_lock.txt:130; Arrow >=26 requires NumPy 2, which breaks
    # ray.air / neuralforecast imports under numpy==1.26.4; kept CI-only pending board#774).
    { python -m pip install -q numpy==1.26.4 Cython==0.29.37 setuptools wheel &&
      python -m pip install -q --no-build-isolation scikit-learn-extra==0.3.0 numpy==1.26.4 'scipy<1.18' &&
      python -m pip install -q torch==2.14.0 torchvision==0.29.1 --index-url https://download.pytorch.org/whl/cpu &&
      python -m pip install -q --prefer-binary -r ml-service/requirements.txt pyarrow==25.0.1 modal==1.4.0 \
        pytest==9.0.3 pytest-timeout==2.4.0; } || { fail "service: dependency install"; exit 0; }
    cd ml-service
    # test_l4_tabpack_official imports upstream TabPack, which only tabpack_image's own uv venv has.
    mapfile -t files < <(ls tests/test_*.py | grep -v 'test_l4_tabpack_official\.py$' | sort)
    # ml-controller last: some tests import `services` (mounted at /root/services in the Modal image).
    PYTHONPATH="$PWD:$(cd .. && pwd):$(cd ../ml-controller && pwd)" python -m pytest "${files[@]}" -q -p no:cacheprovider \
      --timeout=300 --durations=20 --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit.xml" || true
    python "$tools/junit_failures.py" "$RUNNER_TEMP/junit.xml" service >> "$out" || fail "service: pytest produced no report"
    if [ -f "../scripts/r33_colab/verify_publish/tests/test_artifact_gate.py" ]; then
      echo "== service: r33_colab torch weights_only contract test"
      rm -f "$RUNNER_TEMP/junit-r33-torch.xml"
      (
        cd ..
        REQUIRE_TORCH_CONTRACT_TEST=1 PYTHONPATH="$PWD:$PWD/ml-controller:$PWD/ml-service" python -m pytest \
          scripts/r33_colab/verify_publish/tests/test_artifact_gate.py \
          -k test_m7_torch_whitelist_subset_of_pytorch_weights_only_allowed_globals \
          -v -p no:cacheprovider --timeout=120 --continue-on-collection-errors \
          --junitxml="$RUNNER_TEMP/junit-r33-torch.xml"
      ) || true
      if [ -f "$RUNNER_TEMP/junit-r33-torch.xml" ]; then
        r33_torch_ids="$(python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-r33-torch.xml" service)" \
          || { fail "service: r33_colab torch contract pytest produced no report"; r33_torch_ids=""; }
        [ -n "$r33_torch_ids" ] && printf '%s\n' "$r33_torch_ids" >> "$out" || true
      else
        fail "service: r33_colab torch contract pytest produced no report"
      fi
    fi
    if [ -f "../scripts/r33_colab/rehearsal/tests/test_modal_loader_serving_parity.py" ]; then
      echo "== service: r33_colab rehearsal modal loader serving parity tests"
      rm -f "$RUNNER_TEMP/junit-r33-rehearsal-parity.xml"
      (
        cd ..
        REQUIRE_REHEARSAL_SERVICE_TESTS=1 PYTHONPATH="$PWD:$PWD/ml-controller:$PWD/ml-service" python -m pytest \
          scripts/r33_colab/rehearsal/tests/test_modal_loader_serving_parity.py \
          -v -rs -p no:cacheprovider --timeout=240 --continue-on-collection-errors \
          --junitxml="$RUNNER_TEMP/junit-r33-rehearsal-parity.xml"
      ) || true
      if [ -f "$RUNNER_TEMP/junit-r33-rehearsal-parity.xml" ]; then
        r33_parity_ids="$(python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-r33-rehearsal-parity.xml" service)" \
          || { fail "service: r33_colab rehearsal parity pytest produced no report"; r33_parity_ids=""; }
        [ -n "$r33_parity_ids" ] && printf '%s\n' "$r33_parity_ids" >> "$out" || true
      else
        fail "service: r33_colab rehearsal parity pytest produced no report"
      fi
    fi
    ;;
  shioaji)
    # shioaji-proxy (shioaji==1.7.7) and shioaji-research (shioaji==1.8.0) pin different SDK versions;
    # run each service in its own isolated venv so neither shadows the other.
    for svc in shioaji-proxy shioaji-research; do
      venv="$RUNNER_TEMP/venv-$svc"
      junit="$RUNNER_TEMP/junit-$svc.xml"
      rm -rf "$venv" "$junit"
      python -m venv "$venv" || { fail "shioaji: dependency install"; continue; }
      "$venv/bin/python" -m pip install -q -r "$svc/requirements.txt" pytest==9.0.3 pytest-timeout==2.4.0 \
        || { fail "shioaji: dependency install"; continue; }
      (cd "$svc" && PYTHONPATH="$PWD" "$venv/bin/python" -m pytest tests -q -p no:cacheprovider \
        --timeout=120 --continue-on-collection-errors --junitxml="$junit") || true
      if [ -f "$junit" ]; then
        ids="$(python "$tools/junit_failures.py" "$junit" shioaji)" || { fail "shioaji: $svc pytest produced no report"; continue; }
        [ -n "$ids" ] && printf '%s\n' "$ids" | sed "s|^shioaji: |shioaji: $svc/|" >> "$out" || true
      else
        fail "shioaji: $svc pytest produced no report"
      fi
    done
    ;;
  r33_colab)
    # R33 Colab runner/shim/env offline unit & fixture tests (board#777).
    # Shares ml-controller's pip cache without worker/frontend npm builds; skips (with explicit reasons)
    # are surfaced via `-rs` so missing runner-only binaries like `colab` CLI are never silently ignored.
    if [ ! -d scripts/r33_colab ]; then
      echo "== r33_colab: scripts/r33_colab absent on this commit; 0 files"
      exit 0
    fi
    mapfile -t r33_files < <(find scripts/r33_colab -type f -name 'test_*.py' | sort)
    if [ "${#r33_files[@]}" -eq 0 ]; then
      echo "== r33_colab: 0 test files found"
      exit 0
    fi
    pins=()
    [ -f ml-controller/constraints.txt ] && pins=(-c ml-controller/constraints.txt)
    python -m pip install -q -r ml-controller/requirements.txt "${pins[@]}" \
      pytest==9.0.3 pytest-timeout==2.4.0 pytest-xdist==3.8.0 \
      || { fail "r33_colab: dependency install"; exit 0; }
    echo "== r33_colab tests: ${#r33_files[@]} files"
    r33_rc=0
    PYTHONPATH="$PWD:$PWD/ml-controller:$PWD/ml-service" python -m pytest "${r33_files[@]}" \
      -q -rs -p no:cacheprovider --timeout=120 -n logical --dist worksteal --durations=20 \
      --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit-r33-colab.xml" || r33_rc=$?
    r33_ids="$RUNNER_TEMP/r33-colab-failures.txt"
    if ! python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-r33-colab.xml" r33_colab > "$r33_ids"; then
      fail "r33_colab: pytest produced no report"
    else
      cat "$r33_ids" >> "$out"
      if [ "$r33_rc" -eq 5 ]; then
        fail "r33_colab: pytest collected no tests"
      elif [ "$r33_rc" -ne 0 ] && ! grep -q '[^[:space:]]' "$r33_ids"; then
        fail "r33_colab: pytest exited $r33_rc without failure ids"
      fi
    fi
    ;;
  hygiene)
    pwsh -NoProfile -File scripts/p12_secret_scan.ps1 -Root "$PWD" || fail "hygiene: P12 secret scan"
    hygiene_py="$(command -v python || command -v python3)" || { fail "hygiene: python not found"; exit 0; }
    "$hygiene_py" "$tools/test_check_repo_hygiene.py" || fail "hygiene: repo hygiene unit tests"
    # PG rules lint unit & mutation tests (Card #984); guarded so base checkouts predating Card #984 stay green.
    if [ -f tools/cloudsql/tests/test_pg_rules_lint.py ]; then
      "$hygiene_py" tools/cloudsql/tests/test_pg_rules_lint.py || fail "hygiene: pg rules lint unit tests"
    fi
    # Fail-closed guard: no Python test file may be collected by two CI suites unless explicitly allowlisted.
    "$hygiene_py" "$tools/check_suite_overlap.py" --repo-root "$PWD" --run-suite "$tools/run_suite.sh" --shards "${CONTROLLER_SHARDS:-6}" > "$RUNNER_TEMP/suite-overlap.txt" || {
      cat "$RUNNER_TEMP/suite-overlap.txt"
      if [ -s "$RUNNER_TEMP/suite-overlap.txt" ]; then
        sed 's/^/hygiene: /' "$RUNNER_TEMP/suite-overlap.txt" >> "$out"
      else
        fail "hygiene: suite test overlap"
      fi
    }
    # Diff-only hygiene check relative to merge-base(HYGIENE_BASE_SHA, HEAD) so existing open PRs
    # never fail on untouched historical files; stdout emits only stable IDs (summary goes to stderr).
    if [ "${HYGIENE_REQUIRE_DIFF:-}" = "1" ] && [ -z "${HYGIENE_BASE_SHA:-}" ]; then
      fail "hygiene: missing base sha"
      exit 0
    fi
    if [ -n "${HYGIENE_BASE_SHA:-}" ] && [ "$HYGIENE_BASE_SHA" != "$(git rev-parse HEAD)" ]; then
      git rev-parse --verify --quiet "${HYGIENE_BASE_SHA}^{commit}" >/dev/null \
        || git fetch --no-tags --filter=blob:none origin "$HYGIENE_BASE_SHA" \
        || { fail "hygiene: fetch base commit for diff check"; exit 0; }
      merge_base="$(git merge-base "$HYGIENE_BASE_SHA" HEAD)" \
        || { fail "hygiene: merge-base for diff check"; exit 0; }
      echo "hygiene diff: base=$HYGIENE_BASE_SHA merge_base=$merge_base --base-ref" >&2
      "$hygiene_py" "$tools/check_repo_hygiene.py" "$PWD" --base-ref "$merge_base" > "$RUNNER_TEMP/repo-hygiene.txt" || {
        cat "$RUNNER_TEMP/repo-hygiene.txt"
        sed 's/^/hygiene: /' "$RUNNER_TEMP/repo-hygiene.txt" >> "$out"
      }
      # Card #984: PG rules lint two-tree multiset diff gate (only runs full two-tree scan when SQL-relevant files change;
      # always validates exemption registry fail-closed; installs worker/node_modules for tsx-backed catalogs fail-closed).
      if [ -f tools/cloudsql/pg_rules_lint.py ]; then
        lint_rc=0
        "$hygiene_py" tools/cloudsql/pg_rules_lint.py --repo-root "$PWD" --ci-base-ref "$merge_base" --has-sql-changes || lint_rc=$?
        if [ "$lint_rc" -eq 0 ]; then
          if [ -f worker/package-lock.json ] && [ ! -x worker/node_modules/.bin/tsx ]; then
            (cd worker && npm ci --no-audit --no-fund) || { fail "hygiene: worker npm ci for pg rules lint"; exit 0; }
          fi
          if [ -f worker/package-lock.json ] && [ ! -x worker/node_modules/.bin/tsx ]; then
            fail "hygiene: worker tsx missing for pg rules lint"
            exit 0
          fi
          git rev-parse --verify --quiet origin/main >/dev/null \
            || git fetch --no-tags --filter=blob:none origin main:refs/remotes/origin/main \
            || true
          "$hygiene_py" tools/cloudsql/pg_rules_lint.py \
            --repo-root "$PWD" \
            --ci-base-ref "$merge_base" \
            --check-main-drift --main-ref origin/main \
            > "$RUNNER_TEMP/pg-rules-lint.txt" || {
            cat "$RUNNER_TEMP/pg-rules-lint.txt"
            if [ -s "$RUNNER_TEMP/pg-rules-lint.txt" ]; then
              sed 's/^/hygiene: /' "$RUNNER_TEMP/pg-rules-lint.txt" >> "$out"
            else
              fail "hygiene: pg rules lint failed"
            fi
          }
        elif [ "$lint_rc" -eq 3 ]; then
          "$hygiene_py" tools/cloudsql/pg_rules_lint.py --repo-root "$PWD" --validate-exemptions-only \
            || fail "hygiene: pg rules lint invalid exemption registry"
        else
          fail "hygiene: pg rules lint could not list changed files"
        fi
      fi
    elif [ -f tools/cloudsql/pg_rules_lint.py ]; then
      # Non-PR / base side: validate exemption registry fail-closed (no npm ci needed).
      "$hygiene_py" tools/cloudsql/pg_rules_lint.py --repo-root "$PWD" --validate-exemptions-only \
        || fail "hygiene: pg rules lint invalid exemption registry"
    fi
    # Grafana dashboard generator tests + JSON drift check (board#834).
    if ! command -v node >/dev/null 2>&1; then
      fail "hygiene: grafana node not found"
    else
      grafana_tests=()
      while IFS= read -r gf; do
        [ -n "$gf" ] && grafana_tests+=("$gf")
      done < <(find infra/grafana/build -maxdepth 1 -type f -name '*.test.mjs' 2>/dev/null | sort)
      if [ "${#grafana_tests[@]}" -eq 0 ]; then
        fail "hygiene: grafana no test files found"
      else
        echo "== hygiene grafana tests: ${#grafana_tests[@]} files"
        rm -f "$RUNNER_TEMP/node-fail-grafana.txt"
        grafana_test_rc=0
        NODE_FAILURE_SUITE=hygiene node --test "$node_test_timeout" \
          --test-reporter=spec --test-reporter-destination=stdout \
          --test-reporter="$tools/node_failure_output_reporter.mjs" --test-reporter-destination=stdout \
          --test-reporter="$tools/node_failures_reporter.mjs" --test-reporter-destination="$RUNNER_TEMP/node-fail-grafana.txt" \
          "${grafana_tests[@]}" || grafana_test_rc=$?
        if [ ! -f "$RUNNER_TEMP/node-fail-grafana.txt" ]; then
          fail "hygiene: grafana test runner produced no report"
        else
          sort -u "$RUNNER_TEMP/node-fail-grafana.txt" >> "$out"
          if [ "$grafana_test_rc" -ne 0 ] && ! grep -q '[^[:space:]]' "$RUNNER_TEMP/node-fail-grafana.txt"; then
            fail "hygiene: grafana tests exited $grafana_test_rc without failure ids"
          fi
        fi
      fi
      node "$tools/check_grafana_dashboards.mjs" "$PWD" > "$RUNNER_TEMP/grafana-drift.txt" || {
        cat "$RUNNER_TEMP/grafana-drift.txt"
        if [ -s "$RUNNER_TEMP/grafana-drift.txt" ]; then
          sed 's/^/hygiene: /' "$RUNNER_TEMP/grafana-drift.txt" >> "$out"
        else
          fail "hygiene: grafana json drift check failed"
        fi
      }
    fi
    ;;
  *) echo "unknown suite $suite" >&2; exit 2 ;;
esac
echo "== $suite failures: $(wc -l < "$out")"
