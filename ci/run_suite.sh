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
    PYTHONPATH="$(cd .. && pwd):$PWD:$(cd ../ml-service && pwd)" python -m pytest "${files[@]}" -q -p no:cacheprovider \
      --timeout=300 -n logical --dist worksteal --durations=20 \
      --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit.xml" || true
    python "$tools/junit_failures.py" "$RUNNER_TEMP/junit.xml" >> "$out" || fail "controller-$shard: pytest produced no report"
    # Worker tests that drive controller Python skip in the worker suite (no pip deps there).
    # Shard 1 runs the ones pytest does not already spawn with its own fixture.
    [ "$shard" = 1 ] || { echo "== $suite failures: $(wc -l < "$out")"; exit 0; }
    # Cloud SQL Stage 0 offline unit tests (non-live, non-local-wrangler; S0-1 F4).
    if [ -d ../scripts/cloudsql/tests ]; then
      mapfile -t cs_files < <(find ../scripts/cloudsql/tests -maxdepth 1 -name 'test_*.py' ! -name '*_live.py' | sort)
      if [ "${#cs_files[@]}" -gt 0 ]; then
        echo "== controller shard 1 cloudsql offline tests: ${#cs_files[@]} files"
        PYTHONPATH="$(cd .. && pwd):$PWD" python -m pytest "${cs_files[@]}" \
          -m "not live_pg and not local_wrangler" -q -p no:cacheprovider \
          --timeout=120 --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit-cloudsql.xml" || true
        python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-cloudsql.xml" cloudsql >> "$out" \
          || fail "controller-1: cloudsql pytest produced no report"
      fi
    fi
    # R33 Colab migration tests (C1 env, C2 shim, C3 runner, C5 verify_publish, C7 poller, etc.).
    # Discovered dynamically so new subpackages under scripts/r33_colab/**/tests/ enter CI automatically.
    # Runs in controller shard 1 (zero extra runner jobs; off the critical path) with r33_colab: failure IDs
    # so ci/compare_failures.py compares base vs head and blocks on any new or pre-existing failure.
    if [ -d ../scripts/r33_colab ]; then
      mapfile -t r33_files < <(cd .. && find scripts/r33_colab -path '*/tests/test_*.py' -type f | sort)
      if [ "${#r33_files[@]}" -gt 0 ]; then
        echo "== controller shard 1 r33_colab tests: ${#r33_files[@]} files"
        printf '  %s\n' "${r33_files[@]}"
        rm -f "$RUNNER_TEMP/junit-r33-colab-all.xml"
        r33_rc=0
        (
          cd ..
          PYTHONPATH="$PWD:$PWD/ml-controller:$PWD/ml-service" python -m pytest "${r33_files[@]}" \
            -q -rs -p no:cacheprovider --timeout=120 -n logical --dist worksteal --durations=10 \
            --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit-r33-colab-all.xml"
        ) || r33_rc=$?
        if [ "$r33_rc" -eq 5 ]; then
          fail "controller-1: r33_colab pytest collected no tests"
        elif [ -f "$RUNNER_TEMP/junit-r33-colab-all.xml" ]; then
          r33_ids="$(python "$tools/junit_failures.py" "$RUNNER_TEMP/junit-r33-colab-all.xml" r33_colab)" \
            || { fail "controller-1: r33_colab pytest produced no report"; r33_ids=""; }
          if [ -n "$r33_ids" ]; then
            printf '%s\n' "$r33_ids" >> "$out"
          elif [ "$r33_rc" -ne 0 ]; then
            fail "controller-1: r33_colab pytest exited $r33_rc without failure ids"
          fi
        else
          fail "controller-1: r33_colab pytest produced no report"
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
    { python -m pip install -q numpy==1.26.4 Cython==0.29.37 setuptools wheel &&
      python -m pip install -q --no-build-isolation scikit-learn-extra==0.3.0 numpy==1.26.4 'scipy<1.18' &&
      python -m pip install -q torch==2.14.0 torchvision==0.29.1 --index-url https://download.pytorch.org/whl/cpu &&
      python -m pip install -q --prefer-binary -r ml-service/requirements.txt modal==1.4.0 \
        pytest==9.0.3 pytest-timeout==2.4.0; } || { fail "service: dependency install"; exit 0; }
    cd ml-service
    # test_l4_tabpack_official imports upstream TabPack, which only tabpack_image's own uv venv has.
    mapfile -t files < <(ls tests/test_*.py | grep -v 'test_l4_tabpack_official\.py$' | sort)
    # ml-controller last: some tests import `services` (mounted at /root/services in the Modal image).
    PYTHONPATH="$PWD:$(cd .. && pwd):$(cd ../ml-controller && pwd)" python -m pytest "${files[@]}" -q -p no:cacheprovider \
      --timeout=300 --durations=20 --continue-on-collection-errors --junitxml="$RUNNER_TEMP/junit.xml" || true
    python "$tools/junit_failures.py" "$RUNNER_TEMP/junit.xml" service >> "$out" || fail "service: pytest produced no report"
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
  hygiene)
    pwsh -NoProfile -File scripts/p12_secret_scan.ps1 -Root "$PWD" || fail "hygiene: P12 secret scan"
    ;;
  *) echo "unknown suite $suite" >&2; exit 2 ;;
esac
echo "== $suite failures: $(wc -l < "$out")"
