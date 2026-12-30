"""Offline unit, secret-hygiene, EXPLAIN, static-scan, and CD-isolation tests for scripts/verify_stockvision (#630)."""
from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from scripts.verify_stockvision import checks, hygiene, readback

REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_DIR = REPO_ROOT / "scripts" / "verify_stockvision"
SHA_A = "a" * 40
SHA_B = "b" * 40
# F2: include a >=32-char token-like string so redacting stdout would corrupt the SHA-256.
MANIFEST_JSON = '{"jobs": [{"name": "StockVisionEveningChainTriggerProdJob001"}]}\n'
MANIFEST_SHA = hashlib.sha256(MANIFEST_JSON.encode("utf-8")).hexdigest()
IMAGE_DIGEST = "asia-east1-docker.pkg.dev/proj/repo/img@sha256:" + "c" * 64


def _cp(argv, rc=0, stdout="", stderr=""):
    return subprocess.CompletedProcess(list(argv), rc, stdout, stderr)


# ── 3.1 redact() ──────────────────────────────────────────────────────────────
def test_3_1_redact_masks_bearer_40char_token_query_and_headers():
    token40 = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789abcd"
    assert len(token40) == 40
    raw = (
        f"Authorization: Bearer secret_bearer_val\n"
        f"X-Service-Token: svc-secret-value\n"
        f"Set-Cookie: sid=cookie_val_123; HttpOnly\n"
        f"bare={token40}\n"
        f"url=https://example.invalid/x?token=qry_secret_99&ok=1&api_key=k_secret_88\n"
        f"host=https://stockvision-worker.angus-solo-dev.workers.dev/api/health\n"
        f"bucket=gs://stockvision-models/path\n"
        f"billing=01A2B3-C4D5E6-F70819\n"
        f"sha={SHA_A}\n"
    )
    out = hygiene.redact(raw)
    for leaked in (
        "secret_bearer_val",
        "svc-secret-value",
        "cookie_val_123",
        token40,
        "qry_secret_99",
        "k_secret_88",
        "angus-solo-dev.workers.dev",
        "stockvision-models",
        "01A2B3-C4D5E6-F70819",
    ):
        assert leaked not in out, f"leaked {leaked!r} in {out!r}"
    assert f"<redacted:len={len('secret_bearer_val')}>" in out
    assert "<redacted:len=40>" in out
    assert f"<redacted:len={len('qry_secret_99')}>" in out
    assert "<worker-host>" in out
    assert "gs://<bucket>/path" in out
    assert "<billing-account>" in out
    # 40-char lowercase hex git SHA is preserved
    assert SHA_A in out


# ── 3.2 secret never leaks from stdout / stderr / exceptions ──────────────────
def test_3_2_fake_token_in_stdout_stderr_and_exception_never_leaks(tmp_path, capsys):
    fake_tok = "FAKE-TOKEN-xyz987654"
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": str(tmp_path),
        "MONITORING_READ_TOKEN": fake_tok,
    }

    def leaky_runner(argv, **kwargs):
        return _cp(argv, rc=1, stdout=f"out Bearer {fake_tok}", stderr=f"err {fake_tok}")

    def leaky_http(url, **kwargs):
        raise RuntimeError(f"http failed for {url}?token={fake_tok} Authorization: Bearer {fake_tok}")

    rc = readback.main(
        ["--expect-sha", SHA_A, "--checks", "controller,cd"],
        repo_root=REPO_ROOT,
        runner=leaky_runner,
        http_get=leaky_http,
        env=env,
        now_tw=datetime(2026, 12, 11, 16, 20, tzinfo=checks.TW_TZ),
    )
    captured = capsys.readouterr()
    # Read failures map to unavailable/PARTIAL (S3), and zero secrets may leak anywhere.
    assert rc in (0, 1)
    assert "FAKE-TOKEN" not in captured.out
    assert "FAKE-TOKEN" not in captured.err
    assert "<redacted:len=" in captured.out
    assert "unavailable" in captured.out


# ── 3.3 argv never contains any env secret value ──────────────────────────────
def test_3_3_subprocess_argv_never_contains_env_secrets():
    env = {
        "PATH": "/usr/bin:/bin",
        "HOME": "/tmp",
        "ANTHROPIC_API_KEY": "ant-secret-value-111111",
        "GEMINI_API_KEY": "gem-secret-value-222222",
        "GITHUB_TOKEN": "gh-secret-value-333333",
        "STOCKVISION_AUTH_TOKEN": "sv-secret-value-444444",
        "MONITORING_READ_TOKEN": "mon-secret-value-555555",
    }
    secrets = hygiene.collect_env_secrets(env)
    seen_argvs: list[list[str]] = []

    def spy_runner(argv, **kwargs):
        seen_argvs.append(list(argv))
        cmd = " ".join(argv)
        if "ls-remote" in cmd:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "gh" in argv[0] and "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 99, "status": "completed", "conclusion": "success", "headSha": SHA_A}]))
        if "gh" in argv[0] and "view" in argv:
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/99",
                "jobs": [{"name": "cloudflare", "steps": [{"name": "Deploy Worker", "conclusion": "success"}]}],
            }))
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=json.dumps({"runtime_admission": f"{checks.RUNTIME_GRANT_PREFIX}repin-test-33"}))
        if "kv" in argv:
            if f"{checks.RUNTIME_GRANT_PREFIX}repin-test-33" in argv:
                return _cp(argv, stdout='{"schema_version":"active8-paper-runtime-approval-v1"}')
            return _cp(argv, rc=1, stderr="404: key not found")
        return _cp(argv, stdout="[]")

    def fake_http(url, headers=None, **kwargs):
        if "/v1/kv-drift" in url:
            assert headers and "Authorization" in headers
            return 200, {"latest": {"drift": False, "status": "success"}}
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A}}
        return 200, {}

    checks.check_kv(check_date=date(2026, 12, 11), repo_root=REPO_ROOT, runner=spy_runner, http_get=fake_http, env=env)
    checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=spy_runner, env=env)
    assert seen_argvs
    for argv in seen_argvs:
        joined = " ".join(argv)
        for sec in secrets:
            assert sec not in joined

    # Also verify direct argv guard fails closed if a caller ever attempts to pass a secret in argv
    with pytest.raises(RuntimeError, match="secret_in_argv_blocked"):
        hygiene.run_readonly(["echo", env["STOCKVISION_AUTH_TOKEN"]], tool_kind="git", env=env, runner=spy_runner)


# ── 3.4 env cleanup when calling wrangler ─────────────────────────────────────
def test_3_4_wrangler_subprocess_strips_non_whitelisted_secrets():
    dirty_env = {
        "PATH": "/usr/bin:/bin",
        "HOME": "/Users/test",
        "CLOUDFLARE_ACCOUNT_ID": "acct-123",
        "ANTHROPIC_API_KEY": "secret-anth",
        "GEMINI_API_KEY": "secret-gem",
        "GITHUB_TOKEN": "secret-gh",
        "STOCKVISION_AUTH_TOKEN": "secret-sv",
        "MONITORING_READ_TOKEN": "secret-mon",
        "MODAL_TOKEN_SECRET": "secret-modal",
    }
    captured_envs: list[dict[str, str]] = []

    def spy_runner(argv, **kwargs):
        captured_envs.append(dict(kwargs["env"]))
        return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SEARCH t USING INDEX idx"}]}]))

    checks._run_d1_wrangler_json(REPO_ROOT, "stockvision-ops-db", "SELECT 1", runner=spy_runner, env=dirty_env)
    assert len(captured_envs) == 1
    child_env = captured_envs[0]
    for forbidden in (
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GITHUB_TOKEN",
        "STOCKVISION_AUTH_TOKEN",
        "MONITORING_READ_TOKEN",
        "MODAL_TOKEN_SECRET",
    ):
        assert forbidden not in child_env
    assert child_env["CLOUDFLARE_ACCOUNT_ID"] == "acct-123"


# ── 3.5 static scan on all skill python files ─────────────────────────────────
def test_3_5_static_scan_forbids_dangerous_commands_in_skill_code():
    forbidden = (
        "secrets " + "versions access",
        "kv-config:" + "digest-key",
        "2>" + "&1",
        "print" + "env",
    )
    py_files = sorted(PKG_DIR.rglob("*.py"))
    assert len(py_files) >= 3
    for py_file in py_files:
        text = py_file.read_text(encoding="utf-8")
        for needle in forbidden:
            assert needle not in text, f"forbidden pattern {needle!r} found in {py_file}"


# ── 3.6 verdict rules: FAIL / PARTIAL / PASS ──────────────────────────────────
def test_3_6_verdict_rules_fail_partial_pass():
    r_pass = checks.CheckResult(1, "source_sha", "source SHA", "PASS", "ok", "ok", "已證實")
    r_unavail = checks.CheckResult(7, "scheduler", "scheduler", "unavailable", "讀回工具未上線", "—", "—")
    r_skip = checks.CheckResult(5, "d1", "D1 readback", "skipped", "skipped(window)", "SEARCH", "已證實")
    r_fail = checks.CheckResult(2, "controller", "controller", "FAIL", "bad", "ok", "已證實")
    r_scan = checks.CheckResult(5, "d1", "D1 readback", "FAIL(scan)", "SCAN", "SEARCH", "已證實")
    r_wait = checks.CheckResult(9, "ensemble_coverage", "ensemble coverage", "等待中", "date=2026-12-24 pipeline=waiting（預計完成：2026-12-28 08:45 TW）", "ok", "已證實")

    assert checks.compute_verdict([r_pass]) == "PASS"
    assert checks.compute_verdict([r_pass, r_unavail]) == "PARTIAL"
    assert checks.compute_verdict([r_pass, r_skip]) == "PARTIAL"
    assert checks.compute_verdict([r_pass, r_wait]) == "PARTIAL"
    assert checks.compute_verdict([r_wait]) == "PARTIAL"
    assert checks.compute_verdict([r_pass, r_unavail, r_fail]) == "FAIL"
    assert checks.compute_verdict([r_pass, r_wait, r_fail]) == "FAIL"
    assert checks.compute_verdict([r_pass, r_scan]) == "FAIL"

    md = checks.format_markdown_report(
        [r_pass, r_unavail],
        expected_sha=SHA_A,
        at_tw=datetime(2026, 12, 11, 16, 20, tzinfo=checks.TW_TZ),
    )
    assert "| # | 檢查 | 結果 | 觀察值 | 預期 | 證據 |" in md
    assert "結論：PARTIAL（7 unavailable）" in md

    md_wait = checks.format_markdown_report(
        [r_pass, r_wait],
        expected_sha=SHA_A,
        at_tw=datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ),
    )
    assert "| 9 | ensemble coverage | 等待中 |" in md_wait
    assert "結論：PARTIAL（9 等待中）" in md_wait


# ── 3.7 D1 EXPLAIN SCAN guard + evening window + real schema EXPLAIN ──────────
def test_3_7_d1_explain_scan_blocks_execution_and_reports_fail_scan():
    executed_sqls: list[str] = []

    def scan_runner(argv, **kwargs):
        sql = argv[argv.index("--command") + 1]
        executed_sqls.append(sql)
        if sql.startswith("EXPLAIN QUERY PLAN"):
            return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SCAN strategy_route_calibration_runs_v1"}]}]))
        raise AssertionError(f"query must NOT execute after SCAN: {sql}")

    res = checks.check_d1(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 11, 15, 0, tzinfo=checks.TW_TZ),
        is_trading_day=True,
        runner=scan_runner,
    )
    assert res.status == "FAIL(scan)"
    assert all(sql.startswith("EXPLAIN QUERY PLAN") for sql in executed_sqls)
    assert len(executed_sqls) == 3

    # Trading day >= 21:45 TW skips without running any wrangler command
    res_window = checks.check_d1(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 11, 21, 50, tzinfo=checks.TW_TZ),
        is_trading_day=True,
        runner=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not spawn in evening chain window")),
    )
    assert res_window.status == "skipped"


def test_preapproved_d1_queries_explain_as_search_only_against_real_schemas():
    schema_map = {
        "stockvision-learning-db": REPO_ROOT / "worker" / "domain-schemas" / "learning.sql",
        "stockvision-paper-db": REPO_ROOT / "worker" / "domain-schemas" / "paper.sql",
        "stockvision-ops-db": REPO_ROOT / "worker" / "domain-schemas" / "ops.sql",
    }
    queries = checks.load_d1_queries()
    assert len(queries) == 5
    assert len([q for q in queries if q.check == "d1"]) == 3
    assert len([q for q in queries if q.check == "ensemble_coverage"]) == 2
    for q in queries:
        sql = checks._render_d1_query_sql(q.sql, date(2026, 12, 23), q.name) if "{{target_date}}" in q.sql else q.sql
        conn = sqlite3.connect(":memory:")
        conn.executescript(schema_map[q.db].read_text(encoding="utf-8"))
        plan = conn.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        details = [str(row[3]) for row in plan]
        assert details and all("SCAN" not in d.upper() for d in details), (q.name, details)
        assert any("SEARCH" in d.upper() for d in details), (q.name, details)
        if q.name == checks.ENSEMBLE_PREDICTIONS_QUERY_NAME:
            assert any("idx_pred_date_model_stock" in d for d in details), details


# ── FireCuda --out guard & end-to-end offline happy path ──────────────────────
def test_firecuda_out_guard_rejects_system_disk_paths():
    with pytest.raises(ValueError, match="/Volumes/FireCuda/"):
        hygiene.assert_firecuda_out(Path("/tmp/not-firecuda.json"))
    ok = hygiene.assert_firecuda_out(Path("/Volumes/FireCuda/CloudCode/tmp/ok.json"))
    assert str(ok).startswith("/Volumes/FireCuda/")


def test_source_sha_mismatch_returns_fail_with_component_shas():
    service_doc = {
        "spec": {"template": {"spec": {"containers": [{"image": IMAGE_DIGEST}]}}},
        "status": {
            "latestReadyRevisionName": "ml-controller-0001",
            "traffic": [{"revisionName": "ml-controller-0001", "percent": 100}],
        },
    }

    def fake_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=MANIFEST_JSON)
        if "git" in argv[0] and "merge-base" in argv:
            return _cp(argv, rc=0)
        if "git" in argv[0] and "diff" in argv:
            return _cp(argv, stdout="worker/src/index.ts\n")
        if "services" in argv and "describe" in argv:
            return _cp(argv, stdout=json.dumps(service_doc))
        return _cp(argv, stdout="[]")

    def fake_http(url, **kwargs):
        if "/api/health" in url:
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_B, "versionId": "ver-1"}}
        if "production-provenance.json" in url:
            return 200, {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}}
        return 200, {}

    res = checks.check_source_sha(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=fake_runner,
        http_get=fake_http,
        modal_fn=lambda: {"source_sha": SHA_A},
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res.status == "FAIL"
    assert f"worker={SHA_B[:8]}" in res.observed
    assert "input_changed" in res.observed
    assert f"cloud_run={SHA_A[:8]}" in res.observed


def test_f2_and_f9_source_sha_passes_on_exact_and_ancestor_with_zero_unit_input_changes():
    service_doc = {
        "spec": {"template": {"spec": {"containers": [{"image": IMAGE_DIGEST}]}}},
        "status": {
            "latestReadyRevisionName": "ml-controller-0001",
            "traffic": [{"revisionName": "ml-controller-0001", "percent": 100}],
        },
    }
    seen_cd_commits: list[tuple[str, str]] = []

    def fake_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=MANIFEST_JSON)
        if "git" in argv[0] and "merge-base" in argv:
            return _cp(argv, rc=0)
        if "git" in argv[0] and "diff" in argv:
            # Only ml-controller changed between SHA_B..SHA_A -> worker & pages have 0 input changes!
            return _cp(argv, stdout="ml-controller/main.py\n")
        if "git" in argv[0] and "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "services" in argv and "describe" in argv:
            return _cp(argv, stdout=json.dumps(service_doc))
        if "gh" in argv[0] and "list" in argv:
            wf = argv[argv.index("--workflow") + 1]
            sha = argv[argv.index("--commit") + 1]
            seen_cd_commits.append((wf, sha))
            run_id = 101 if wf == "deploy-cloudflare.yml" else 202
            return _cp(argv, stdout=json.dumps([{"databaseId": run_id, "status": "completed", "conclusion": "success", "headSha": sha}]))
        if "gh" in argv[0] and "view" in argv:
            run_id = argv[argv.index("view") + 1]
            if run_id == "101":
                return _cp(argv, stdout=json.dumps({
                    "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/101",
                    "jobs": [{"name": "cloudflare", "status": "completed", "steps": [
                        {"name": "Deploy Worker", "conclusion": "success"},
                        {"name": "Verify Pages", "conclusion": "success"},
                    ]}],
                }))
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/202",
                "jobs": [{"name": "controller", "status": "completed", "steps": [
                    {"name": "Rollout (controller no-traffic -> paper admission -> Modal -> jobs -> traffic)", "conclusion": "success"},
                    {"name": "Verify", "conclusion": "success"},
                ]}],
            }))
        return _cp(argv, stdout="[]")

    def fake_http(url, **kwargs):
        if "/api/health" in url:
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_B, "versionId": "ver-1"}}
        if "production-provenance.json" in url:
            return 200, {"sourceSha": SHA_B, "schedulerManifestSha256": MANIFEST_SHA}
        if "/v1/cicd/status" in url:
            return 200, {"units": [{"unit": "monitoring", "live_sha": SHA_B}]}
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}}
        return 200, {}

    cached: dict = {}
    res_sha = checks.check_source_sha(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=fake_runner,
        http_get=fake_http,
        modal_fn=lambda: {"source_sha": SHA_A},
        env={"PATH": "/usr/bin:/bin", "MONITORING_READ_TOKEN": "mon-tok-test-123456"},
        cached=cached,
    )
    assert res_sha.status == "PASS", res_sha.observed
    assert "no_input_change" in res_sha.observed
    assert "exact" in res_sha.observed

    # F9: check_cd looks up the CD run that deployed each unit's live SHA!
    res_cd = checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=fake_runner, cached=cached)
    assert res_cd.status == "PASS", res_cd.observed
    assert ("deploy-cloudflare.yml", SHA_B) in seen_cd_commits
    assert ("deploy-controller.yml", SHA_A) in seen_cd_commits


def test_n1_default_http_get_sets_non_default_user_agent(monkeypatch):
    seen_reqs: list = []

    class _FakeResp:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return b'{"status":"ok"}'

    def fake_urlopen(req, timeout=20):
        seen_reqs.append(req)
        return _FakeResp()

    monkeypatch.setattr(checks, "urlopen", fake_urlopen)
    status, body = checks.default_http_get("https://example.invalid/api/health")
    assert status == 200 and body == {"status": "ok"}
    assert len(seen_reqs) == 1
    ua = seen_reqs[0].get_header("User-agent") or ""
    assert ua == checks.VERIFY_USER_AGENT
    assert "Python-urllib" not in ua


def test_n2_missing_wrangler_marks_kv_and_d1_unavailable_without_crashing(tmp_path, monkeypatch, capsys):
    def missing_wrangler(argv, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", "wrangler")

    offline_http = lambda *a, **kw: (_ for _ in ()).throw(OSError("offline"))

    res_kv = checks.check_kv(
        check_date=date(2026, 12, 11),
        repo_root=REPO_ROOT,
        runner=missing_wrangler,
        http_get=offline_http,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res_kv.status == "unavailable"
    assert res_kv.evidence == "—"
    # S-5: holiday unavailable note must NOT appear duplicated
    assert res_kv.observed.count("holiday:2026-12-11=unavailable") == 1

    res_d1 = checks.check_d1(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 11, 15, 0, tzinfo=checks.TW_TZ),
        runner=missing_wrangler,
    )
    assert res_d1.status == "unavailable"
    assert res_d1.evidence == "—"

    # End-to-end --checks d1,kv still prints full table (exit 0 PARTIAL), never crashes!
    rc = readback.main(
        ["--expect-sha", SHA_A, "--checks", "d1,kv"],
        repo_root=REPO_ROOT,
        runner=missing_wrangler,
        http_get=offline_http,
        env={"PATH": "/usr/bin:/bin"},
        now_tw=datetime(2026, 12, 11, 15, 0, tzinfo=checks.TW_TZ),
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert "| # | 檢查 | 結果 | 觀察值 | 預期 | 證據 |" in out
    assert "結論：PARTIAL" in out

    # S-1: lock resolve_wrangler_cmd fallback to ROOT_CHECKOUT_FALLBACK when detached worktree lacks node_modules
    empty_wt = tmp_path / "empty_wt"
    empty_wt.mkdir()
    fake_root = tmp_path / "fake_root"
    wrangler_js = fake_root / "worker" / "node_modules" / "wrangler" / "bin" / "wrangler.js"
    wrangler_js.parent.mkdir(parents=True)
    wrangler_js.write_text("// stub\n", encoding="utf-8")
    monkeypatch.setattr(checks, "ROOT_CHECKOUT_FALLBACK", fake_root)
    cmd = checks.resolve_wrangler_cmd(empty_wt)
    assert cmd[-1] == str(wrangler_js)
    monkeypatch.setattr(checks, "ROOT_CHECKOUT_FALLBACK", tmp_path / "nonexistent")
    assert checks.resolve_wrangler_cmd(empty_wt) == ["wrangler"]

    # N2 parity path: git TimeoutExpired / FileNotFoundError during _evaluate_unit_sha_parity
    # in check_controller / check_modal must return unavailable / — (never FAIL | 已證實).
    def git_timeout_runner(argv, **kwargs):
        if "git" in argv[0]:
            raise subprocess.TimeoutExpired(argv, timeout=30)
        return _cp(argv, stdout="[]")

    service_doc = {
        "spec": {"template": {"spec": {"containers": [{"image": IMAGE_DIGEST}]}}},
        "status": {"latestReadyRevisionName": "ml-controller-0001", "traffic": [{"revisionName": "ml-controller-0001", "percent": 100}]},
    }
    res_ctrl_to = checks.check_controller(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=git_timeout_runner,
        http_get=lambda url, **kw: (200, {"status": "ok", "provenance": {"sourceSha": SHA_B}}),
        cached={"controller_service": service_doc},
    )
    assert res_ctrl_to.status == "unavailable"
    assert res_ctrl_to.evidence == "—"

    res_modal_to = checks.check_modal(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=git_timeout_runner,
        modal_fn=lambda: {"source_sha": SHA_B},
    )
    assert res_modal_to.status == "unavailable"
    assert res_modal_to.evidence == "—"


def test_n4_standalone_cd_reads_live_shas_and_non_ancestor_fails_source_sha():
    seen_cd: list[tuple[str, str]] = []

    def cd_runner(argv, **kwargs):
        if "git" in argv[0] and "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "gh" in argv[0] and "list" in argv:
            wf = argv[argv.index("--workflow") + 1]
            sha = argv[argv.index("--commit") + 1]
            seen_cd.append((wf, sha))
            run_id = 301 if wf == "deploy-cloudflare.yml" else 302
            return _cp(argv, stdout=json.dumps([{"databaseId": run_id, "status": "completed", "conclusion": "success", "headSha": sha}]))
        if "gh" in argv[0] and "view" in argv:
            run_id = argv[argv.index("view") + 1]
            if run_id == "301":
                return _cp(argv, stdout=json.dumps({
                    "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/301",
                    "jobs": [{"name": "cloudflare", "status": "completed", "steps": [{"name": "Deploy Worker", "conclusion": "success"}]}],
                }))
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/302",
                "jobs": [{"name": "controller", "status": "completed", "steps": [{"name": "Verify", "conclusion": "success"}]}],
            }))
        return _cp(argv, stdout="[]")

    def live_http(url, **kwargs):
        if "/api/health" in url:
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_B, "versionId": "v1"}}
        if "production-provenance.json" in url:
            return 200, {"sourceSha": SHA_B, "schedulerManifestSha256": MANIFEST_SHA}
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}}
        return 200, {}

    # (a) Standalone --checks cd reads live SHAs without needing source_sha first!
    res_cd = readback.run_readback(
        expected_sha=SHA_A,
        expected_label="explicit",
        selected_checks=["cd"],
        repo_root=REPO_ROOT,
        runner=cd_runner,
        http_get=live_http,
        modal_fn=lambda: {"source_sha": SHA_A},
        env={"PATH": "/usr/bin:/bin"},
    )[0]
    assert res_cd.status == "PASS", res_cd.observed
    assert ("deploy-cloudflare.yml", SHA_B) in seen_cd
    assert ("deploy-controller.yml", SHA_A) in seen_cd

    # (b) merge-base --is-ancestor returning rc=1 MUST fail with not_ancestor (kills R8 mutation!)
    service_doc = {
        "spec": {"template": {"spec": {"containers": [{"image": IMAGE_DIGEST}]}}},
        "status": {"latestReadyRevisionName": "ml-controller-0001", "traffic": [{"revisionName": "ml-controller-0001", "percent": 100}]},
    }

    def not_ancestor_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=MANIFEST_JSON)
        if "git" in argv[0] and "merge-base" in argv:
            return _cp(argv, rc=1)
        if "git" in argv[0] and "diff" in argv:
            # Even if diff were empty, non-ancestor MUST FAIL!
            return _cp(argv, stdout="")
        if "services" in argv and "describe" in argv:
            return _cp(argv, stdout=json.dumps(service_doc))
        return _cp(argv, stdout="[]")

    res_non_anc = checks.check_source_sha(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=not_ancestor_runner,
        http_get=live_http,
        modal_fn=lambda: {"source_sha": SHA_A},
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res_non_anc.status == "FAIL"
    assert "not_ancestor" in res_non_anc.observed

    # S-2: standalone --checks cd when live SHAs cannot be read -> unavailable (never fall back to expected_sha)
    res_cd_unavail = readback.run_readback(
        expected_sha=SHA_A,
        expected_label="explicit",
        selected_checks=["cd"],
        repo_root=REPO_ROOT,
        runner=lambda argv, **kw: _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n") if "ls-remote" in argv else (_ for _ in ()).throw(AssertionError("must not query gh for expected_sha when live reads failed")),
        http_get=lambda *a, **kw: (_ for _ in ()).throw(OSError("offline")),
        modal_fn=lambda: (_ for _ in ()).throw(checks.ModalUnavailableError("no modal")),
        env={"PATH": "/usr/bin:/bin"},
    )[0]
    assert res_cd_unavail.status == "unavailable"
    assert res_cd_unavail.evidence == "—"


def test_n6_source_sha_without_monitoring_token_marks_monitoring_unavailable():
    service_doc = {
        "spec": {"template": {"spec": {"containers": [{"image": IMAGE_DIGEST}]}}},
        "status": {"latestReadyRevisionName": "ml-controller-0001", "traffic": [{"revisionName": "ml-controller-0001", "percent": 100}]},
    }

    def ok_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=MANIFEST_JSON)
        if "services" in argv and "describe" in argv:
            return _cp(argv, stdout=json.dumps(service_doc))
        return _cp(argv, stdout="[]")

    def ok_http(url, **kwargs):
        if "/api/health" in url:
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A, "versionId": "v1"}}
        if "production-provenance.json" in url:
            return 200, {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A, "schedulerManifestSha256": MANIFEST_SHA}}
        return 200, {}

    res = checks.check_source_sha(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=ok_runner,
        http_get=ok_http,
        modal_fn=lambda: {"source_sha": SHA_A},
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res.status == "unavailable"
    assert "monitoring=<unavailable:no token>" in res.observed


def test_f3_n8_and_s4_s5_kv_reads_live_runtime_admission_key_fails_when_absent_and_skips_holidays():
    live_release_id = "repin-20261212"
    live_grant_key = f"{checks.RUNTIME_GRANT_PREFIX}{live_release_id}"
    behavior_doc = json.dumps({"runtime_admission": live_grant_key})
    seen_kv_keys: list[str] = []

    def ctrl_http(url, **kwargs):
        if url.endswith("/health"):
            return 200, {"status": "ok", "provenance": {"sourceSha": SHA_A}}
        return 200, {}

    def kv_absent_base_present_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            assert f"{SHA_A}:{checks.NATIVE_BEHAVIOR_RELEASE_PATH}" in argv
            return _cp(argv, stdout=behavior_doc)
        key = argv[-1]
        seen_kv_keys.append(key)
        if key == "holiday:2026-12-14":
            return _cp(argv, stdout="national-holiday")
        if key.startswith("holiday:"):
            return _cp(argv, rc=1, stderr="404: key not found")
        # N8 critical case: legacy base key IS present, but live suffixed key is 404 absent -> MUST STILL FAIL!
        if key == checks.RUNTIME_GRANT_KEY:
            return _cp(argv, stdout='{"schema_version":"active8-paper-runtime-approval-v1"}')
        if key == live_grant_key:
            return _cp(argv, rc=1, stderr="404: key not found")
        return _cp(argv, stdout="")

    # F3 + N8 + S4 + S5: Friday 2026-12-11 -> Mon 12-14 is holiday -> next trading day is Tue 12-15;
    # queries live suffixed key from runtime_admission; absent -> FAIL even though base key exists!
    res_absent = checks.check_kv(
        check_date=date(2026, 12, 11),
        repo_root=REPO_ROOT,
        runner=kv_absent_base_present_runner,
        http_get=ctrl_http,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert live_grant_key in seen_kv_keys
    assert checks.RUNTIME_GRANT_KEY not in seen_kv_keys
    assert "paper:runtime_grant" not in seen_kv_keys
    assert "holiday:2026-12-15=none" in res_absent.observed
    assert res_absent.status == "FAIL"
    assert f"grant=absent({live_release_id})" in res_absent.observed

    # Present live grant + missing monitoring token -> unavailable (never leaks full grant value!)
    def present_grant_runner(argv, **kwargs):
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=behavior_doc)
        key = argv[-1]
        if key == live_grant_key:
            return _cp(argv, stdout='{"schema_version":"active8-paper-runtime-approval-v1","internal_secret_field":"DO_NOT_ECHO"}')
        return _cp(argv, rc=1, stderr="404: key not found")

    res_present_no_mon = checks.check_kv(
        check_date=date(2026, 12, 11),
        repo_root=REPO_ROOT,
        runner=present_grant_runner,
        http_get=ctrl_http,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res_present_no_mon.status == "unavailable"
    assert f"grant=present(active8-paper-runtime-approval-v1,release={live_release_id})" in res_present_no_mon.observed
    assert "DO_NOT_ECHO" not in res_present_no_mon.observed

    # N8: live controller SHA unavailable -> grant marked unavailable (does NOT fall back to base key)
    res_no_sha = checks.check_kv(
        check_date=date(2026, 12, 11),
        repo_root=REPO_ROOT,
        runner=present_grant_runner,
        http_get=lambda *a, **kw: (_ for _ in ()).throw(OSError("offline")),
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res_no_sha.status == "unavailable"
    assert "live_controller_sha_unavailable" in res_no_sha.observed

    # S-b: grant 5xx/network error must be unavailable, NOT grant=absent FAIL
    res_5xx = checks.check_kv(
        check_date=date(2026, 12, 11),
        repo_root=REPO_ROOT,
        runner=lambda argv, **kw: (
            _cp(argv, stdout=behavior_doc)
            if ("git" in argv[0] and "show" in argv)
            else _cp(argv, rc=1, stderr="503 Service Unavailable")
            if argv[-1] == live_grant_key
            else _cp(argv, rc=1, stderr="404: key not found")
        ),
        http_get=ctrl_http,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert res_5xx.status == "unavailable"
    assert "grant=absent" not in res_5xx.observed
    assert "grant=unavailable" in res_5xx.observed


def test_f4_and_n3_scheduler_fails_closed_and_supports_pr575_dict_format(tmp_path):
    tool = tmp_path / "scripts" / "scheduler_iac_drift_readback.py"
    tool.parent.mkdir(parents=True)
    tool.write_text("# stub\n", encoding="utf-8")

    # S-4: exit 2 / missing gcloud credentials -> unavailable | —
    res_auth = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda argv, **kw: _cp(argv, rc=2, stderr="ERROR: gcloud auth credentials missing"),
    )
    assert res_auth.status == "unavailable"
    assert res_auth.evidence == "—"

    res_text = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda argv, **kw: _cp(argv, stdout="orphans: 3 (text report)\n"),
    )
    assert res_text.status == "FAIL"
    assert "invalid_json_output" in res_text.observed

    res_missing = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda argv, **kw: _cp(argv, stdout='{"orphans": []}'),
    )
    assert res_missing.status == "FAIL"
    assert "missing_fields=" in res_missing.observed

    # N3: #575 real format uses dict for parity_drift ({} -> PASS, non-empty -> FAIL)
    res_pr575_ok = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda argv, **kw: _cp(argv, stdout='{"orphans":[],"missing":[],"retired_still_live":[],"parity_drift":{}}'),
    )
    assert res_pr575_ok.status == "PASS"

    res_pr575_drift = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda argv, **kw: _cp(argv, stdout='{"orphans":[],"missing":[],"retired_still_live":[],"parity_drift":{"job-1":["schedule"]}}'),
    )
    assert res_pr575_drift.status == "FAIL"
    assert "parity_drift" in res_pr575_drift.observed


def test_f5_d1_executes_on_weekend_2200_and_conservatively_skips_when_holiday_read_fails():
    spawned_weekend: list[list[str]] = []

    def weekend_runner(argv, **kwargs):
        spawned_weekend.append(list(argv))
        sql = argv[argv.index("--command") + 1]
        if sql.startswith("EXPLAIN QUERY PLAN"):
            return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SEARCH t USING INDEX idx"}]}]))
        return _cp(argv, stdout=json.dumps([{"results": [{"ok": 1}]}]))

    # 2026-12-12 is Saturday 22:00 TW -> MUST execute D1 (not skipped!)
    res_sat = readback.run_readback(
        expected_sha=SHA_A,
        expected_label="explicit",
        selected_checks=["d1"],
        now_tw=datetime(2026, 12, 12, 22, 0, tzinfo=checks.TW_TZ),
        repo_root=REPO_ROOT,
        runner=weekend_runner,
    )[0]
    assert res_sat.status == "PASS"
    assert len(spawned_weekend) == 6  # 3 EXPLAIN + 3 SELECT

    # Weekday 22:00 with holiday KV read failure -> conservatively skip & note in observed
    res_hol_err = readback.run_readback(
        expected_sha=SHA_A,
        expected_label="explicit",
        selected_checks=["d1"],
        now_tw=datetime(2026, 12, 11, 22, 0, tzinfo=checks.TW_TZ),
        repo_root=REPO_ROOT,
        runner=lambda argv, **kw: _cp(argv, rc=1, stderr="network error"),
    )[0]
    assert res_hol_err.status == "skipped"
    assert "holiday_read_failed_assumed_trading_day" in res_hol_err.observed


def test_f6_n5_s6_s7_redact_gcloud_stderr_brackets_env_project_path_and_json_bearer():
    # S-c: use fake project ID only (never a real GCP project ID)
    gcloud_err = (
        "ERROR: (gcloud.run.services.describe) User [alice.dev@example.com] or SA "
        "[stockvision-cd-deployer@fake-gcp-proj-0630.iam.gserviceaccount.com] "
        "does not have permission on projects/fake-gcp-proj-0630/locations/asia-east1 "
        "and namespaces/prod-ns-001/services/ml-controller; "
        "API [run.googleapis.com] not enabled on project [123456789012]; "
        "Project [fake-proj-abc] not found; access projects instance [fake-proj-xyz]; "
        "raw env ref env-proj-9999"
    )
    masked = hygiene.redact(gcloud_err, env={"GOOGLE_CLOUD_PROJECT": "env-proj-9999"})
    for leaked in (
        "alice.dev@example.com",
        "stockvision-cd-deployer",
        "fake-gcp-proj-0630",
        "prod-ns-001",
        "123456789012",
        "fake-proj-abc",
        "fake-proj-xyz",
        "env-proj-9999",
    ):
        assert leaked not in masked, f"leaked {leaked!r} in {masked!r}"
    assert "<email>" in masked
    assert "projects/<project>/locations/asia-east1" in masked
    assert "namespaces/<namespace>/services/ml-controller" in masked
    assert "on project [<project>]" in masked
    assert "Project [<project>]" in masked
    assert "projects instance [<project>]" in masked
    assert "raw env ref <project>" in masked

    # S6: PATH must NOT be collected as a secret even though it starts with PAT
    assert hygiene.collect_env_secrets({"PATH": "/usr/local/bin:/usr/bin:/bin", "PYTHONPATH": "/app"}) == []
    assert hygiene.collect_env_secrets({"BOARD_PAT": "board-pat-secret-value"}) == ["board-pat-secret-value"]

    # S7: Bearer redaction inside JSON string must not consume closing double quote
    json_line = '{"header": "Bearer mySuperSecretToken99", "ok": true}'
    parsed = json.loads(hygiene.redact(json_line))
    assert parsed["ok"] is True
    assert "mySuperSecretToken99" not in parsed["header"]
    assert "<redacted:len=" in parsed["header"]


def test_f7_modal_import_error_returns_unavailable(monkeypatch):
    monkeypatch.setitem(sys.modules, "modal", None)
    res = checks.check_modal(expected_sha=SHA_A, repo_root=REPO_ROOT)
    assert res.status == "unavailable"
    assert res.evidence == "—"


def test_s1_load_d1_queries_rejects_write_and_multistatement_sql(tmp_path):
    for bad_sql in (
        "DELETE FROM stocks WHERE id = 1;",
        "INSERT INTO stocks (symbol) VALUES ('2330');",
        "SELECT 1; DROP TABLE stocks;",
    ):
        sql_file = tmp_path / "bad.sql"
        sql_file.write_text(f"-- name: bad\n-- db: stockvision-ops-db\n{bad_sql}\n", encoding="utf-8")
        with pytest.raises(ValueError, match="non-readonly"):
            checks.load_d1_queries(sql_file)


def test_s2_sa_and_check8a_cd_handles_in_progress_step_failures_and_new_grant_manual_rollout():
    def in_progress_runner(argv, **kwargs):
        if "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 77, "status": "in_progress", "conclusion": "", "headSha": SHA_A}]))
        return _cp(argv, stdout="")

    res_prog = checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=in_progress_runner)
    assert res_prog.status == "unavailable"
    assert res_prog.evidence == "—"

    # S-a: D1 migration failure must report the failed step name, NOT mislabel Verify Pages skipped as main_moved!
    def d1_fail_runner(argv, **kwargs):
        if "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 78, "status": "completed", "conclusion": "failure", "headSha": SHA_A}]))
        if "view" in argv:
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/78",
                "jobs": [{
                    "name": "cloudflare",
                    "status": "completed",
                    "steps": [
                        {"name": "Require applied D1 migrations", "conclusion": "failure"},
                        {"name": "Deploy Pages", "conclusion": "skipped"},
                        {"name": "Verify Pages", "conclusion": "skipped"},
                    ],
                }],
            }))
        return _cp(argv, stdout="")

    res_d1_fail = checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=d1_fail_runner)
    assert res_d1_fail.status == "FAIL"
    assert "Require applied D1 migrations" in res_d1_fail.observed
    assert "main_moved" not in res_d1_fail.observed

    # Verify Pages skipped with Deploy Pages success (no failed steps) -> FAIL no-op/main_moved (no fake outputs field!)
    def pages_skipped_runner(argv, **kwargs):
        if "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_B}\trefs/heads/main\n")
        if "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 79, "status": "completed", "conclusion": "success", "headSha": SHA_A}]))
        if "view" in argv:
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/79",
                "jobs": [{
                    "name": "cloudflare",
                    "status": "completed",
                    "steps": [
                        {"name": "Deploy Pages", "conclusion": "success"},
                        {"name": "Verify Pages", "conclusion": "skipped"},
                    ],
                }],
            }))
        return _cp(argv, stdout="")

    res_moved = checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=pages_skipped_runner)
    assert res_moved.status == "FAIL"
    assert "main_moved" in res_moved.observed

    # Check 8 SA Decision (a) + N7: release_id comes from git show native_execution_behavior_release.json
    # runtime_admission (NOT receipt attempt), and current.json uses real tools/release/release.py:476-480 fields!
    def new_grant_runner(argv, **kwargs):
        if "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "git" in argv[0] and "show" in argv:
            assert f"{SHA_A}:{checks.NATIVE_BEHAVIOR_RELEASE_PATH}" in argv
            return _cp(argv, stdout=json.dumps({
                "schema_version": "native-paper-behavior-release-v1",
                "runtime_admission": f"{checks.RUNTIME_GRANT_PREFIX}repin-20261212",
            }))
        if "gh" in argv[0] and "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 88, "status": "completed", "conclusion": "failure", "headSha": SHA_A}]))
        if "gh" in argv[0] and "view" in argv:
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/88",
                "jobs": [
                    {"name": "plan", "status": "completed", "steps": [{"name": "Refuse identity-changing releases", "conclusion": "failure"}]},
                    {"name": "controller", "status": "completed", "conclusion": "skipped", "steps": []},
                ],
            }))
        if "storage" in argv and "cat" in argv:
            return _cp(argv, stdout=json.dumps({
                "sha": SHA_A,
                "attempt": "local-20261212T085941Z",
                "status": "verified",
                "verified_at": "2026-12-12T09:10:00Z",
                "admission_mode": "new-grant",
                "files": {},
                "previous": {"sha": SHA_B, "current_sha256": "0" * 64},
                "native_receipt_sha": SHA_A,
            }))
        return _cp(argv, stdout="")

    res_ng = checks.check_cd(
        expected_sha=SHA_A,
        repo_root=REPO_ROOT,
        runner=new_grant_runner,
        cached={"unit_live_shas": {"cloud_run": SHA_A}},
    )
    assert res_ng.status == "FAIL"
    assert "沒有 CD 部署紀錄" in res_ng.observed
    assert "new-grant" in res_ng.observed
    assert "no-op" not in res_ng.observed
    assert f"live={SHA_A[:8]}" in res_ng.observed
    assert "release_id=repin-20261212" in res_ng.observed
    assert "attempt=local-20261212T085941Z" in res_ng.observed
    assert "release_id=local-" not in res_ng.observed


def test_scheduler_marks_unavailable_when_readback_tool_absent(tmp_path):
    # N3: use isolated tmp_path so test never depends on whether #575 exists in REPO_ROOT
    res = checks.check_scheduler(
        repo_root=tmp_path,
        runner=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("must not spawn when tool absent")),
    )
    assert res.status == "unavailable"
    assert res.observed == "讀回工具未上線"


def test_cd_check_detects_noop_and_extracts_gh_run_url():
    def noop_runner(argv, **kwargs):
        if "ls-remote" in argv:
            return _cp(argv, stdout=f"{SHA_A}\trefs/heads/main\n")
        if "list" in argv:
            return _cp(argv, stdout=json.dumps([{"databaseId": 42, "status": "completed", "conclusion": "success", "headSha": SHA_A}]))
        if "view" in argv:
            assert "--repo" in argv and argv[argv.index("--repo") + 1] == "AngusRepo/stock-analyzer"
            return _cp(argv, stdout=json.dumps({
                "url": "https://github.com/AngusRepo/stock-analyzer/actions/runs/42",
                "jobs": [{"name": "cloudflare", "steps": [{"name": "Deploy Worker", "conclusion": "skipped"}]}],
            }))
        return _cp(argv, stdout="")

    res = checks.check_cd(expected_sha=SHA_A, repo_root=REPO_ROOT, runner=noop_runner)
    assert res.status == "FAIL"
    assert "no-op" in res.observed
    assert res.meta and res.meta["cd_run_url"] == "https://github.com/AngusRepo/stock-analyzer/actions/runs/42"


def test_modal_and_end_to_end_json_out_under_firecuda(tmp_path, monkeypatch, capsys):
    # F1 + N3: patch FIRECUDA_PREFIX to tmp_path and pass isolated tmp_path repo_root + guarded runner (never touches prod or #575)
    monkeypatch.setattr(hygiene, "FIRECUDA_PREFIX", str(tmp_path.resolve()) + "/")
    out_file = tmp_path / "out.json"
    rc = readback.main(
        ["--expect-sha", SHA_A, "--checks", "modal,scheduler", "--out", str(out_file)],
        repo_root=tmp_path,
        runner=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("unexpected subprocess")),
        modal_fn=lambda: {
            "schema_version": "stockvision-modal-deployment-provenance-v1",
            "source_sha": SHA_A,
            "tree_sha": SHA_A,
            "source_branch": "main",
            "scheduler_manifest_sha256": MANIFEST_SHA,
        },
        now_tw=datetime(2026, 12, 11, 16, 20, tzinfo=checks.TW_TZ),
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "結論：PARTIAL（7 unavailable）" in captured.out
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["verdict"] == "PARTIAL"
    assert [r["status"] for r in data["rows"]] == ["PASS", "unavailable"]


def test_skill_files_do_not_trigger_controller_or_cloudflare_cd():
    import tools.deploy_units as du
    from tools.release import release

    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    modal = release.modal_inputs(REPO_ROOT)
    isolated = release.monitoring_isolated(REPO_ROOT)
    skill_paths = [
        "scripts/verify_stockvision/__init__.py",
        "scripts/verify_stockvision/hygiene.py",
        "scripts/verify_stockvision/checks.py",
        "scripts/verify_stockvision/readback.py",
        "scripts/verify_stockvision/SKILL.md",
        "scripts/verify_stockvision/references/checks.md",
        "scripts/verify_stockvision/references/d1-queries.sql",
        "ml-controller/tests/test_verify_stockvision.py",
    ]
    for path in skill_paths:
        assert release.controller_inputs_changed([path], dockerfile, modal, isolated) is False, path
        assert du.touched_units([path], REPO_ROOT) == {"worker": False, "pages": False, "monitoring": False}, path


def test_card_659_kebab_scheduler_and_revision_names_preserved_while_secrets_redacted():
    # Positive exemptions: legitimate public >=32-char lowercase kebab-case GCP scheduler job names
    # (including every >=32-char name declared in repo manifests) and Cloud Run revision names.
    sched = json.loads((REPO_ROOT / "infra" / "gcp-scheduler-jobs.json").read_text(encoding="utf-8"))
    scale = json.loads((REPO_ROOT / "infra" / "gcp-runtime-scaling.json").read_text(encoding="utf-8"))
    manifest_long_names = sorted({
        name
        for name in (
            [j["id"] for j in sched["jobs"]]
            + list(sched.get("deleteJobIds", []))
            + [s["name"] for s in scale["schedules"]]
            + list(scale.get("delete_schedule_ids", []))
        )
        if len(name) >= 32
    })
    assert len(manifest_long_names) >= 20

    public_names = [
        *manifest_long_names,
        "realtime-runtime-min-1-trading-open",
        "retention-hot-window-drain-decision-log-backlog",
        "daily-postclose-pipeline-trigger-main",
        "stockvision-ml-controller-00123-abc",
        "stockvision-ml-controller-00123-7q2",
        "stockvision-ml-controller-20261213-094412",
        "shioaji-research-20261213-094412",
    ]
    for name in public_names:
        assert len(name) >= 32, name
        out = hygiene.redact(f"job={name} ok")
        assert name in out, f"public name falsely redacted: {name!r} -> {out!r}"
        assert "<redacted:" not in out, f"unexpected redaction for {name!r}: {out!r}"

    # Negative security cases: real secrets, 32-hex, base64, mixed-case, UUIDs, JWTs,
    # API keys, secret-word kebab strings, project IDs/numbers, emails, and buckets MUST stay redacted.
    secret_tokens = [
        "a1b2c3d4e5f60718293a4b5c6d7e8f90",  # 32-char lowercase hex
        "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789abcd",  # 40-char mixed-case opaque token
        "dGhpcy1pcy1hLXJlYWwtYmFzZTY0LXNlY3JldC10b2tlbg",  # base64url token
        "550e8400-e29b-41d4-a716-446655440000",  # UUID
        "a1b2c3d4-e5f6-4789-abcd-ef0123456789",  # letter-leading UUID
        "sk-ant-" + "api03-abcdefghijklmnopqrstuvwx",  # Anthropic-style API key fixture
        "sk-proj-" + "abcdefghijklmnopqrstuvwxyz123456",  # OpenAI-style API key fixture
        "as-" + "0123456789abcdefghijklmno-pqrstuv",  # Modal-style secret fixture
        "ghp_" + "abcdefghijklmnopqrstuvwxyz0123456789",  # GitHub token fixture
        "my-custom-secret-value-for-testing-prod",  # secret-word kebab
        "prod-auth-token-for-internal-service-call",  # auth/token-word kebab
        "aa-bb-12345678-12345678-12345678",  # low-alpha numeric spoof
    ]
    for tok in secret_tokens:
        out = hygiene.redact(f"val={tok}")
        assert tok not in out, f"secret leaked: {tok!r} -> {out!r}"
        assert "<redacted:len=" in out, f"missing redaction tag for {tok!r}: {out!r}"

    jwt = (
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9."
        "eyJzdWIiOiIxMjM0NTY3ODkwMTIzNDU2Nzg5MCJ9."
        "dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"
    )
    jwt_out = hygiene.redact(f"jwt={jwt}")
    for part in jwt.split("."):
        assert part not in jwt_out
    assert "<redacted:len=" in jwt_out

    infra_raw = (
        "projects/fake-proj-659/locations/asia-east1 "
        "project [123456789012] "
        "ops.bot@example.com "
        "gs://private-test-bucket/model.bin "
        "env-proj-659"
    )
    infra_out = hygiene.redact(infra_raw, env={"GOOGLE_CLOUD_PROJECT": "env-proj-659"})
    for leaked in ("fake-proj-659", "123456789012", "ops.bot@example.com", "private-test-bucket", "env-proj-659"):
        assert leaked not in infra_out, f"leaked {leaked!r} in {infra_out!r}"
    assert "projects/<project>/locations/asia-east1" in infra_out
    assert "project [<project>]" in infra_out
    assert "<email>" in infra_out
    assert "gs://<bucket>/model.bin" in infra_out


# ── Card #206: Check #9 ensemble_coverage ────────────────────────────────────
def _twse_schedule_json(year: int, extra_dates: set[str] | list[str] = ()) -> str:
    dates = sorted({f"{year}-01-01", *(d for d in extra_dates if d.startswith(f"{year}-"))})
    return json.dumps({
        "schemaVersion": "twse-holiday-schedule-v2",
        "dates": dates,
        "loadedAt": f"{year}-12-24T03:00:00Z",
        "source": "twse.rwd.holidaySchedule",
    })


def _make_ensemble_runner(
    *,
    ops_rows: list[dict] | None = None,
    pred_rows: list[dict] | None = None,
    holidays: set[str] | None = None,
    schedule_dates: set[str] | None = None,
    schedule_raw_by_year: dict[int, str | Exception | tuple[int, str]] | None = None,
    holiday_error: Exception | tuple[int, str] | None = None,
    holiday_error_keys: set[str] | None = None,
    ops_explain: str = "SEARCH pipeline_stage_runs USING INDEX sqlite_autoindex_pipeline_stage_runs_1 (business_date=? AND stage=?)",
    pred_explain: str = "SEARCH predictions USING COVERING INDEX idx_pred_date_model_stock (prediction_date=?)",
    ops_error: Exception | tuple[int, str] | None = None,
    pred_error: Exception | tuple[int, str] | None = None,
    executed_sqls: list[tuple[str, str]] | None = None,
):
    hol_set = set(holidays or ())
    sched_set = set(schedule_dates if schedule_dates is not None else hol_set)
    raw_by_year = dict(schedule_raw_by_year or {})
    err_keys = set(holiday_error_keys or ())

    def _runner(argv, **kwargs):
        if "kv" in argv and "get" in argv:
            key = argv[-1]
            if key.startswith("market:twse_holiday_schedule:v2:"):
                year = int(key.rsplit(":", 1)[1])
                if year in raw_by_year:
                    val = raw_by_year[year]
                    if isinstance(val, Exception):
                        raise val
                    if isinstance(val, tuple):
                        return _cp(argv, rc=val[0], stderr=val[1])
                    return _cp(argv, stdout=val)
                return _cp(argv, stdout=_twse_schedule_json(year, sched_set))
            if key.startswith("holiday:"):
                if holiday_error is not None and (not err_keys or key in err_keys):
                    if isinstance(holiday_error, Exception):
                        raise holiday_error
                    return _cp(argv, rc=holiday_error[0], stderr=holiday_error[1])
                if key.split(":", 1)[1] in hol_set:
                    return _cp(argv, stdout="national-holiday")
            return _cp(argv, rc=1, stderr="404: key not found")
        if "d1" in argv and "--command" in argv:
            db = argv[argv.index("execute") + 1]
            sql = argv[argv.index("--command") + 1]
            if executed_sqls is not None:
                executed_sqls.append((db, sql))
            is_ops = db == "stockvision-ops-db"
            err = ops_error if is_ops else pred_error
            if isinstance(err, Exception):
                raise err
            if isinstance(err, tuple):
                return _cp(argv, rc=err[0], stderr=err[1])
            if sql.startswith("EXPLAIN QUERY PLAN"):
                detail = ops_explain if is_ops else pred_explain
                results = [{"detail": detail}] if detail else []
                return _cp(argv, stdout=json.dumps([{"results": results}]))
            rows = ops_rows if is_ops else pred_rows
            return _cp(argv, stdout=json.dumps([{"results": list(rows or [])}]))
        return _cp(argv, stdout="[]")

    return _runner


def test_card_206_ensemble_coverage_pass_and_dynamic_models_and_target_date(capsys):
    assert "ensemble_coverage" in checks.ALL_CHECKS
    assert len(checks.ALL_CHECKS) == 9

    # 9 base models + ensemble @ 391 rows on Thu 12/24 12:00 -> target date Wed 12/23
    seen: list[tuple[str, str]] = []
    pred_9 = [{"model_name": f"m{i}", "row_count": 391} for i in range(9)] + [
        {"model_name": "ensemble", "row_count": 391}
    ]
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "success", "last_error": None}],
        pred_rows=pred_9,
        executed_sqls=seen,
    )
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=runner,
    )
    assert res.index == 9
    assert res.key == "ensemble_coverage"
    assert res.status == "PASS"
    assert res.evidence == "已證實"
    assert "date=2026-12-23" in res.observed
    assert "ensemble=391" in res.observed
    assert "base_models=9(391)" in res.observed
    # Must run EXPLAIN before SELECT for both ops & learning
    assert len(seen) == 4
    assert seen[0][1].startswith("EXPLAIN QUERY PLAN") and "2026-12-23" in seen[0][1]
    assert not seen[1][1].startswith("EXPLAIN") and "2026-12-23" in seen[1][1]
    assert seen[2][1].startswith("EXPLAIN QUERY PLAN") and "2026-12-23" in seen[2][1]
    assert not seen[3][1].startswith("EXPLAIN") and "2026-12-23" in seen[3][1]

    # Dynamic model roster (6 differently named models @ 215 rows) + skips holiday 12/23 -> target 12/22
    pred_6 = [{"model_name": name, "row_count": 215} for name in ("lgbm_v2", "xgb_v2", "cat_v2", "mlp", "ridge", "gru", "ensemble")]
    res_hol = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 7, 35, tzinfo=checks.TW_TZ),  # exact 07:35 boundary runs!
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": ""}],
            pred_rows=pred_6,
            holidays={"2026-12-23"},
        ),
    )
    assert res_hol.status == "PASS"
    assert "date=2026-12-22" in res_hol.observed
    assert "ensemble=215" in res_hol.observed
    assert "base_models=6(215)" in res_hol.observed

    # Monday 10:00 TW and Saturday 22:00 TW both resolve to Friday 2026-12-25
    for dt in (
        datetime(2026, 12, 26, 22, 0, tzinfo=checks.TW_TZ),
        datetime(2026, 12, 28, 10, 0, tzinfo=checks.TW_TZ),
    ):
        res_fri = checks.check_ensemble_coverage(
            repo_root=REPO_ROOT,
            now_tw=dt,
            runner=_make_ensemble_runner(
                ops_rows=[{"status": "success", "last_error": None}],
                pred_rows=pred_9,
            ),
        )
        assert res_fri.status == "PASS"
        assert "date=2026-12-25" in res_fri.observed

    # End-to-end CLI --checks ensemble_coverage returns 0 and renders row #9
    rc = readback.main(
        ["--expect-sha", SHA_A, "--checks", "ensemble_coverage"],
        repo_root=REPO_ROOT,
        runner=runner,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert "| 9 | ensemble coverage | PASS |" in out
    assert "結論：PASS" in out


def test_card_206_ensemble_coverage_short_one_stock_and_missing_ensemble():
    # (a) Short 1 stock: ensemble=390 vs 9 base models=391
    pred_short = [{"model_name": f"m{i}", "row_count": 391} for i in range(9)] + [
        {"model_name": "ensemble", "row_count": 390}
    ]
    res_short = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_short,
        ),
    )
    assert res_short.status == "FAIL"
    assert res_short.evidence == "已證實"
    assert "ensemble=390" in res_short.observed
    assert "base_models=9(391)" in res_short.observed
    assert "ensemble_count_mismatch" in res_short.observed

    # (b) One base model differs (390 vs 391) while ensemble=391 -> FAIL
    pred_base_diff = [{"model_name": f"m{i}", "row_count": 391} for i in range(8)] + [
        {"model_name": "m8", "row_count": 390},
        {"model_name": "ensemble", "row_count": 391},
    ]
    res_base_diff = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_base_diff,
        ),
    )
    assert res_base_diff.status == "FAIL"
    assert "base_models=9(390..391)" in res_base_diff.observed

    # (c) No ensemble row at all -> FAIL
    pred_no_ens = [{"model_name": f"m{i}", "row_count": 391} for i in range(9)]
    res_missing = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_no_ens,
        ),
    )
    assert res_missing.status == "FAIL"
    assert res_missing.evidence == "已證實"
    assert "ensemble=0" in res_missing.observed
    assert "base_models=9(391)" in res_missing.observed
    assert "ensemble_missing" in res_missing.observed


@pytest.mark.parametrize(
    ("raw_error", "expected_code"),
    [
        ("formal_layer3_active8_ensemble_unavailable", "formal_layer3_active8_ensemble_unavailable"),
        ("RuntimeError: formal_layer3_active8_ensemble_failed:2330:KeyError('rank')", "formal_layer3_active8_ensemble_failed"),
        ("formal_layer3_active8_ensemble_incomplete:390/391", "formal_layer3_active8_ensemble_incomplete"),
    ],
)
def test_card_206_ensemble_coverage_three_error_strings_fail_without_stock_symbol(raw_error, expected_code):
    pred_partial = [{"model_name": f"m{i}", "row_count": 391} for i in range(9)]
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "error", "last_error": raw_error}],
            pred_rows=pred_partial,
        ),
    )
    assert res.status == "FAIL"
    assert res.evidence == "已證實"
    assert expected_code in res.observed
    assert "2330" not in res.observed
    assert "KeyError" not in res.observed
    assert "其他原因" not in res.observed
    # Also verify full markdown report + redact() preserves the snake_case error code unredacted
    md = checks.format_markdown_report(
        [res],
        expected_sha=SHA_A,
        at_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
    )
    assert expected_code in md
    assert "2330" not in md


def test_card_206_ensemble_coverage_other_pipeline_error_reports_other_reason():
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "error", "last_error": "premarket_resume_window_expired:2330"}],
            pred_rows=[],
        ),
    )
    assert res.status == "FAIL"
    assert res.evidence == "已證實"
    assert "其他原因" in res.observed
    assert "ensemble_missing" not in res.observed
    assert "ensemble_count_mismatch" not in res.observed
    assert "2330" not in res.observed

    # Even when learning D1 is unavailable, confirmed ops other-reason error stays FAIL (其他原因)
    res_lrn_down = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "error", "last_error": "model_pool_load_failed"}],
            pred_error=(1, "503 Service Unavailable"),
        ),
    )
    assert res_lrn_down.status == "FAIL"
    assert "其他原因" in res_lrn_down.observed
    assert "predictions=unavailable" in res_lrn_down.observed


def test_card_206_ensemble_coverage_d1_unavailable_never_passes():
    # (a) wrangler missing -> unavailable
    res_missing_bin = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_error=FileNotFoundError(2, "No such file", "wrangler"),
            pred_error=FileNotFoundError(2, "No such file", "wrangler"),
        ),
    )
    assert res_missing_bin.status == "unavailable"
    assert res_missing_bin.evidence == "—"

    # (b) ops ok (success), learning D1 503 -> unavailable (never PASS)
    res_lrn_err = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_error=(1, "503 Service Unavailable"),
        ),
    )
    assert res_lrn_err.status == "unavailable"
    assert res_lrn_err.evidence == "—"

    # (c) ops D1 503, learning D1 has matching rows -> unavailable (never PASS)
    pred_ok = [{"model_name": "m0", "row_count": 391}, {"model_name": "ensemble", "row_count": 391}]
    res_ops_err = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_error=(1, "503 Service Unavailable"),
            pred_rows=pred_ok,
        ),
    )
    assert res_ops_err.status == "unavailable"
    assert res_ops_err.evidence == "—"


@pytest.mark.parametrize(
    "dt",
    [
        datetime(2026, 12, 23, 21, 45, tzinfo=checks.TW_TZ),  # trading day evening start
        datetime(2026, 12, 24, 0, 30, tzinfo=checks.TW_TZ),   # overnight after Wed trading day
        datetime(2026, 12, 24, 7, 34, tzinfo=checks.TW_TZ),   # premarket before 07:35 after Wed trading day
        datetime(2026, 12, 26, 7, 20, tzinfo=checks.TW_TZ),   # Sat premarket after Fri trading day
        datetime(2026, 12, 27, 3, 0, tzinfo=checks.TW_TZ),    # Sun 03:00 learning D1 quiet window (01:00-07:00)
        datetime(2026, 12, 28, 6, 59, tzinfo=checks.TW_TZ),   # Mon 06:59 learning D1 quiet window (01:00-07:00)
    ],
)
def test_card_206_ensemble_coverage_skips_quiet_and_evening_windows_without_d1_queries(dt):
    def no_d1_runner(argv, **kwargs):
        if "d1" in argv:
            raise AssertionError(f"must NOT query D1 in quiet/evening window: {argv}")
        if "kv" in argv and "get" in argv:
            return _cp(argv, rc=1, stderr="404: key not found")
        return _cp(argv, stdout="[]")

    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=dt,
        runner=no_d1_runner,
    )
    assert res.status == "skipped"
    assert "skipped(window)" in res.observed


def test_card_206_ensemble_coverage_scan_blocks_execution_and_reports_fail_scan():
    # (a) learning predictions SCAN -> FAIL(scan) and SELECT is never executed
    seen_lrn: list[tuple[str, str]] = []

    def lrn_scan_runner(argv, **kwargs):
        if "kv" in argv:
            if argv[-1].startswith("market:twse_holiday_schedule:v2:"):
                return _cp(argv, stdout=_twse_schedule_json(int(argv[-1].rsplit(":", 1)[1])))
            return _cp(argv, rc=1, stderr="404: key not found")
        db = argv[argv.index("execute") + 1]
        sql = argv[argv.index("--command") + 1]
        seen_lrn.append((db, sql))
        if db == "stockvision-learning-db":
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SCAN predictions"}]}]))
            raise AssertionError(f"learning SELECT must NOT execute after SCAN: {sql}")
        if sql.startswith("EXPLAIN QUERY PLAN"):
            return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SEARCH pipeline_stage_runs USING INDEX pk"}]}]))
        return _cp(argv, stdout=json.dumps([{"results": [{"status": "success", "last_error": None}]}]))

    res_lrn_scan = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=lrn_scan_runner,
    )
    assert res_lrn_scan.status == "FAIL(scan)"
    assert checks.ENSEMBLE_PREDICTIONS_QUERY_NAME in res_lrn_scan.observed
    assert any(db == "stockvision-learning-db" and sql.startswith("EXPLAIN QUERY PLAN") for db, sql in seen_lrn)
    assert not any(db == "stockvision-learning-db" and not sql.startswith("EXPLAIN") for db, sql in seen_lrn)

    # (b) ops pipeline_stage_runs SCAN -> FAIL(scan) and ops SELECT is never executed
    seen_ops: list[tuple[str, str]] = []

    def ops_scan_runner(argv, **kwargs):
        if "kv" in argv:
            if argv[-1].startswith("market:twse_holiday_schedule:v2:"):
                return _cp(argv, stdout=_twse_schedule_json(int(argv[-1].rsplit(":", 1)[1])))
            return _cp(argv, rc=1, stderr="404: key not found")
        db = argv[argv.index("execute") + 1]
        sql = argv[argv.index("--command") + 1]
        seen_ops.append((db, sql))
        if db == "stockvision-ops-db":
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SCAN pipeline_stage_runs"}]}]))
            raise AssertionError(f"ops SELECT must NOT execute after SCAN: {sql}")
        if sql.startswith("EXPLAIN QUERY PLAN"):
            return _cp(argv, stdout=json.dumps([{"results": [{"detail": "SEARCH predictions USING COVERING INDEX idx_pred_date_model_stock"}]}]))
        return _cp(argv, stdout=json.dumps([{"results": []}]))

    res_ops_scan = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=ops_scan_runner,
    )
    assert res_ops_scan.status == "FAIL(scan)"
    assert checks.ENSEMBLE_PIPELINE_QUERY_NAME in res_ops_scan.observed
    assert not any(db == "stockvision-ops-db" and not sql.startswith("EXPLAIN") for db, sql in seen_ops)


# ── Card #206 (12/28 AQ): waiting status, official calendar & fail-closed ────
@pytest.mark.parametrize(
    ("now_tw", "explicit_target"),
    [
        (datetime(2026, 12, 24, 14, 0, tzinfo=checks.TW_TZ), date(2026, 12, 24)),   # 12/24 post-close
        (datetime(2026, 12, 24, 21, 44, tzinfo=checks.TW_TZ), date(2026, 12, 24)),  # 12/24 evening pre-chain
        (datetime(2026, 12, 25, 11, 27, tzinfo=checks.TW_TZ), None),                # 12/25 Constitution Day holiday
        (datetime(2026, 12, 25, 22, 0, tzinfo=checks.TW_TZ), None),                 # 12/25 holiday evening (does not skip)
        (datetime(2026, 12, 26, 14, 0, tzinfo=checks.TW_TZ), None),                 # 12/26 Saturday
        (datetime(2026, 12, 27, 14, 17, tzinfo=checks.TW_TZ), None),                # 12/27 Sunday
        (datetime(2026, 12, 28, 7, 0, tzinfo=checks.TW_TZ), None),                  # 12/28 Mon premarket start
        (datetime(2026, 12, 28, 7, 35, tzinfo=checks.TW_TZ), None),                 # 12/28 Mon premarket
        (datetime(2026, 12, 28, 8, 44, tzinfo=checks.TW_TZ), None),                 # 12/28 Mon 1 min before 08:45 cutoff
    ],
)
def test_card_206_waiting_1224_postclose_through_1228_premarket(now_tw, explicit_target, capsys):
    # Scenario (a): 2026-12-25 is holiday (Constitution Day), 12/26-12/27 weekend -> next trading day is 2026-12-28 08:45 TW.
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        holidays={"2026-12-25"},
    )
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=now_tw,
        target_date=explicit_target,
        runner=runner,
    )
    assert res.status == "等待中", (now_tw, res.status, res.observed)
    assert res.status not in ("PASS", "FAIL")
    assert res.evidence == "已證實"
    assert "date=2026-12-24" in res.observed
    assert "pipeline=waiting" in res.observed
    assert "2026-12-28 08:45 TW" in res.observed
    assert res.meta and res.meta["expected_completion_tw"] == "2026-12-28 08:45 TW"

    # Verdict for 等待中 is PARTIAL (neither FAIL nor PASS) and CLI exits 0.
    if explicit_target is None and now_tw == datetime(2026, 12, 25, 11, 27, tzinfo=checks.TW_TZ):
        rc = readback.main(
            ["--expect-sha", SHA_A, "--checks", "ensemble_coverage"],
            repo_root=REPO_ROOT,
            runner=runner,
            now_tw=now_tw,
        )
        out = capsys.readouterr().out
        assert rc == 0
        assert "| 9 | ensemble coverage | 等待中 |" in out
        assert "2026-12-28 08:45 TW" in out
        assert "結論：PARTIAL（9 等待中）" in out


@pytest.mark.parametrize(
    "now_tw",
    [
        datetime(2026, 12, 28, 8, 45, tzinfo=checks.TW_TZ),  # exact 08:45 cutoff -> overdue FAIL
        datetime(2026, 12, 28, 8, 46, tzinfo=checks.TW_TZ),  # 1 min past cutoff -> FAIL
        datetime(2026, 12, 28, 12, 0, tzinfo=checks.TW_TZ),  # midday still waiting -> FAIL
    ],
)
def test_card_206_waiting_past_1228_expected_completion_fails(now_tw, capsys):
    # Scenario (b): After 2026-12-28 08:45 TW, still pipeline=waiting -> FAIL (exit code 1).
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        holidays={"2026-12-25"},
    )
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=now_tw,
        runner=runner,
    )
    assert res.status == "FAIL"
    assert res.evidence == "已證實"
    assert "date=2026-12-24" in res.observed
    assert "已逾時" in res.observed
    assert "2026-12-28 08:45 TW" in res.observed
    assert res.meta and res.meta["reason"] == "overdue"

    if now_tw == datetime(2026, 12, 28, 8, 45, tzinfo=checks.TW_TZ):
        rc = readback.main(
            ["--expect-sha", SHA_A, "--checks", "ensemble_coverage"],
            repo_root=REPO_ROOT,
            runner=runner,
            now_tw=now_tw,
        )
        out = capsys.readouterr().out
        assert rc == 1
        assert "| 9 | ensemble coverage | FAIL |" in out
        assert "結論：FAIL（9 FAIL）" in out


def test_card_206_waiting_normal_trading_day_evening_and_next_morning():
    # Scenario (c): Normal trading day Wed 2026-12-23 evening (Thu 2026-12-24 is a normal trading day).
    pred_ok = [{"model_name": f"m{i}", "row_count": 391} for i in range(9)] + [
        {"model_name": "ensemble", "row_count": 391}
    ]

    # (c1) Wed 12/23 20:00 checking 12/23 explicitly while waiting -> 等待中 (expected 2026-12-24 08:45 TW)
    res_eve_same = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 23, 20, 0, tzinfo=checks.TW_TZ),
        target_date=date(2026, 12, 23),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
        ),
    )
    assert res_eve_same.status == "等待中"
    assert "date=2026-12-23" in res_eve_same.observed
    assert "2026-12-24 08:45 TW" in res_eve_same.observed

    # (c2) Wed 12/23 20:00 default target resolves to Tue 12/22 (expected 12/23 08:45 already past):
    #      if 12/22 is still waiting -> FAIL; if 12/22 succeeded -> PASS.
    res_eve_prev_wait = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 23, 20, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
        ),
    )
    assert res_eve_prev_wait.status == "FAIL"
    assert "date=2026-12-22" in res_eve_prev_wait.observed
    assert "2026-12-23 08:45 TW" in res_eve_prev_wait.observed

    res_eve_prev_ok = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 23, 20, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_ok,
        ),
    )
    assert res_eve_prev_ok.status == "PASS"
    assert "date=2026-12-22" in res_eve_prev_ok.observed

    # (c3) Wed 12/23 22:00 (>= 21:45 evening chain window) -> skipped(window), 0 D1 queries
    seen_sql: list[tuple[str, str]] = []
    res_eve_window = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 23, 22, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
            executed_sqls=seen_sql,
        ),
    )
    assert res_eve_window.status == "skipped"
    assert not seen_sql

    # (c4) Next morning Thu 12/24 08:00 (before 08:45) -> waiting is 等待中; Thu 12/24 08:45 -> FAIL;
    #      early completion (success + matching counts at 08:00) -> PASS immediately.
    res_next_am_wait = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 8, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
        ),
    )
    assert res_next_am_wait.status == "等待中"
    assert "date=2026-12-23" in res_next_am_wait.observed
    assert "2026-12-24 08:45 TW" in res_next_am_wait.observed

    res_next_am_pass = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 8, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_ok,
        ),
    )
    assert res_next_am_pass.status == "PASS"

    res_next_am_late = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 8, 45, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
        ),
    )
    assert res_next_am_late.status == "FAIL"
    assert "已逾時" in res_next_am_late.observed


@pytest.mark.parametrize(
    ("label", "runner_kwargs", "explicit_target"),
    [
        ("schedule_404_missing", {"schedule_raw_by_year": {2026: (1, "404: key not found")}}, date(2026, 12, 24)),
        ("schedule_503_unavailable", {"schedule_raw_by_year": {2026: (1, "503 Service Unavailable")}}, date(2026, 12, 24)),
        ("schedule_wrangler_timeout", {"schedule_raw_by_year": {2026: subprocess.TimeoutExpired(["wrangler"], 30)}}, date(2026, 12, 24)),
        ("schedule_invalid_json", {"schedule_raw_by_year": {2026: "{not-json"}}, date(2026, 12, 24)),
        ("schedule_empty_dates", {"schedule_raw_by_year": {2026: json.dumps({"schemaVersion": "twse-holiday-schedule-v2", "source": "twse.rwd.holidaySchedule", "dates": []})}}, date(2026, 12, 24)),
        ("schedule_wrong_source", {"schedule_raw_by_year": {2026: json.dumps({"schemaVersion": "twse-holiday-schedule-v2", "source": "untrusted", "dates": ["2026-01-01"]})}}, date(2026, 12, 24)),
        ("holiday_kv_503_on_next_trading_day", {"holidays": {"2026-12-25"}, "holiday_error": (1, "503 Service Unavailable"), "holiday_error_keys": {"holiday:2026-12-28"}}, date(2026, 12, 24)),
        ("holiday_kv_timeout_on_next_trading_day", {"holidays": {"2026-12-25"}, "holiday_error": subprocess.TimeoutExpired(["wrangler"], 30), "holiday_error_keys": {"holiday:2026-12-28"}}, date(2026, 12, 24)),
        ("schedule_404_during_prev_day_resolution", {"schedule_raw_by_year": {2026: (1, "404: key not found")}}, None),
        ("schedule_invalid_json_during_prev_day_resolution", {"schedule_raw_by_year": {2026: "{bad-json"}}, None),
        ("schedule_unreadable_during_prev_day_resolution", {"schedule_raw_by_year": {2026: (1, "503 Service Unavailable")}}, None),
        ("holiday_kv_503_during_prev_day_resolution", {"holiday_error": (1, "503 Service Unavailable")}, None),
    ],
)
def test_card_206_calendar_unreadable_fails_closed(label, runner_kwargs, explicit_target):
    # Scenario (d): Any unreadable/missing/invalid official trading calendar -> FAIL (fail-closed, never 等待中 or PASS).
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        **runner_kwargs,
    )
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ),
        target_date=explicit_target,
        runner=runner,
    )
    assert res.status == "FAIL", (label, res.status, res.observed)
    assert res.evidence == "已證實"
    assert "calendar_unreadable" in res.observed, (label, res.observed)


def test_card_206_waiting_only_applies_to_waiting_status_data_defects_always_fail():
    # Requirement 3: Even BEFORE expected completion time (2026-12-28 08:45 TW), missing data /
    # count mismatch / non-waiting pipeline errors MUST ALWAYS be FAIL.
    before_deadline = datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ)
    hol = {"2026-12-25"}

    # (1) pipeline row missing before deadline -> FAIL
    res_missing = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=before_deadline,
        runner=_make_ensemble_runner(ops_rows=[], pred_rows=[], holidays=hol),
    )
    assert res_missing.status == "FAIL"
    assert "pipeline=missing" in res_missing.observed

    # (2) pipeline error before deadline -> FAIL
    res_err = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=before_deadline,
        runner=_make_ensemble_runner(ops_rows=[{"status": "error", "last_error": "oom"}], pred_rows=[], holidays=hol),
    )
    assert res_err.status == "FAIL"

    # (3) pipeline running (not waiting) before deadline -> FAIL
    res_running = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=before_deadline,
        runner=_make_ensemble_runner(ops_rows=[{"status": "running", "last_error": None}], pred_rows=[], holidays=hol),
    )
    assert res_running.status == "FAIL"

    # (4) pipeline success with missing ensemble or count mismatch BEFORE deadline (e.g. 12/28 08:18) -> FAIL
    pred_mismatch = [{"model_name": f"m{i}", "row_count": 596} for i in range(9)] + [
        {"model_name": "ensemble", "row_count": 595}
    ]
    res_mismatch = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 28, 8, 18, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "success", "last_error": None}],
            pred_rows=pred_mismatch,
            holidays=hol,
        ),
    )
    assert res_mismatch.status == "FAIL"
    assert "ensemble_count_mismatch" in res_mismatch.observed

    # (5) pipeline waiting BUT partial predictions exist (base models present, ensemble=0) -> FAIL
    pred_no_ens = [{"model_name": f"m{i}", "row_count": 596} for i in range(9)]
    res_wait_partial = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=before_deadline,
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=pred_no_ens,
            holidays=hol,
        ),
    )
    assert res_wait_partial.status == "FAIL"
    assert "ensemble_missing" in res_wait_partial.observed

    # (6) pipeline waiting BUT last_error has ensemble error code -> FAIL
    res_wait_code = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=before_deadline,
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "formal_layer3_active8_ensemble_incomplete:595/596"}],
            pred_rows=[],
            holidays=hol,
        ),
    )
    assert res_wait_code.status == "FAIL"
    assert "formal_layer3_active8_ensemble_incomplete" in res_wait_code.observed


def test_card_206_official_calendar_makeup_workday_bridge_holiday_and_year_boundary():
    # (1) Bridge holiday Fri 2026-02-20 + Saturday government makeup workday 2026-02-21 (TWSE does NOT trade on Saturdays!)
    #     + Sun 2026-02-22 -> session 2026-02-19 expected completion is Mon 2026-02-23 08:45 TW.
    runner_makeup = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        holidays={"2026-02-20"},
    )
    res_sat_makeup = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 2, 21, 10, 0, tzinfo=checks.TW_TZ),  # Saturday makeup workday 10:00 TW
        runner=runner_makeup,
    )
    assert res_sat_makeup.status == "等待中"
    assert "date=2026-02-19" in res_sat_makeup.observed
    assert "2026-02-23 08:45 TW" in res_sat_makeup.observed

    # (2) Year boundary: Thu 2026-12-31 -> Fri 2027-01-01 holiday -> Sat/Sun -> Mon 2027-01-04 08:45 TW.
    runner_year = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        holidays={"2027-01-01"},
    )
    res_ny = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2027, 1, 2, 12, 0, tzinfo=checks.TW_TZ),
        runner=runner_year,
    )
    assert res_ny.status == "等待中"
    assert "date=2026-12-31" in res_ny.observed
    assert "2027-01-04 08:45 TW" in res_ny.observed

    # (3) Year boundary fail-closed: 2026 schedule OK, 2027 schedule missing -> FAIL!
    runner_year_missing = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        schedule_raw_by_year={2027: (1, "404: key not found")},
    )
    res_ny_fail = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 31, 18, 0, tzinfo=checks.TW_TZ),
        target_date=date(2026, 12, 31),
        runner=runner_year_missing,
    )
    assert res_ny_fail.status == "FAIL"
    assert "calendar_unreadable" in res_ny_fail.observed
    assert "2027" in res_ny_fail.observed


@pytest.mark.parametrize("last_error", [None, "", "pipeline_modal_recovery_source_changed"])
def test_card_206_waiting_without_l3_seal_is_a_failure_not_waiting(last_error):
    # commitPipelineExecutionDispatch also writes status=waiting (last_error NULL) while the evening job runs.
    # If that job dies without a callback the row stays there: it must not read as "waiting for premarket".
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": last_error}],
            pred_rows=[],
            holidays={"2026-12-25"},
        ),
    )
    assert res.status == "FAIL", res.observed
    assert res.meta and res.meta["reason"] == "evening_run_not_sealed"


@pytest.mark.parametrize(
    ("pred_rows", "error"),
    [
        ([{"model_name": "m0", "row_count": 596}, {"model_name": "ensemble", "row_count": 595}], "ensemble_count_mismatch"),
        ([{"model_name": "ensemble", "row_count": 596}], "base_models_missing"),
    ],
)
def test_card_206_waiting_with_bad_counts_fails_before_deadline(pred_rows, error):
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=pred_rows,
            holidays={"2026-12-25"},
        ),
    )
    assert res.status == "FAIL"
    assert error in res.observed


@pytest.mark.parametrize(
    ("holidays", "schedule_dates"),
    [
        ({"2026-12-25", "2026-12-28"}, {"2026-12-25"}),  # ad-hoc closure: only holiday:<date> knows
        ({"2026-12-25"}, {"2026-12-25", "2026-12-28"}),  # annual schedule only: holiday:<date> not filled
    ],
)
def test_card_206_either_calendar_source_alone_moves_the_deadline(holidays, schedule_dates):
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 28, 9, 0, tzinfo=checks.TW_TZ),
        runner=_make_ensemble_runner(
            ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
            pred_rows=[],
            holidays=holidays,
            schedule_dates=schedule_dates,
        ),
    )
    assert res.status == "等待中", res.observed
    assert "2026-12-29 08:45 TW" in res.observed


# ── Card #206 SA ruling (12/29): missing Cloudflare credentials -> unavailable ──
_REAL_WRANGLER_NO_AUTH_STDERR = (
    "\x1b[31m✘ \x1b[41;31m[\x1b[41;97mERROR\x1b[41;31m]\x1b[0m "
    "\x1b[1mIn a non-interactive environment, it's necessary to set a "
    "CLOUDFLARE_API_TOKEN environment variable for wrangler to work.\x1b[0m\n"
)


@pytest.mark.parametrize(
    ("label", "runner_kwargs", "explicit_target"),
    [
        (
            "non_interactive_no_api_token_prev_day",
            {"schedule_raw_by_year": {2026: (1, _REAL_WRANGLER_NO_AUTH_STDERR)}},
            None,
        ),
        (
            "wrangler_not_logged_in_prev_day",
            {"schedule_raw_by_year": {2026: (1, "You are not logged in. Please run `wrangler login`.")}},
            None,
        ),
        (
            "wrangler_expired_oauth_prev_day",
            {"schedule_raw_by_year": {2026: (1, "Your auth token has expired and we cannot interactively log you in.")}},
            None,
        ),
        (
            "cloudflare_api_10000_auth_error_prev_day",
            {"schedule_raw_by_year": {2026: (1, "Authentication error [code: 10000]")}},
            None,
        ),
        (
            "http_401_unauthorized_prev_day",
            {"schedule_raw_by_year": {2026: (1, "401 Unauthorized")}},
            None,
        ),
        (
            "wrangler_binary_missing_prev_day",
            {"schedule_raw_by_year": {2026: FileNotFoundError(2, "No such file", "wrangler")}},
            None,
        ),
        (
            "holiday_kv_no_credentials_prev_day",
            {"holiday_error": (1, _REAL_WRANGLER_NO_AUTH_STDERR)},
            None,
        ),
        (
            "non_interactive_no_api_token_next_day",
            {"schedule_raw_by_year": {2026: (1, _REAL_WRANGLER_NO_AUTH_STDERR)}},
            date(2026, 12, 24),
        ),
        (
            "holiday_kv_no_credentials_next_day",
            {
                "holidays": {"2026-12-25"},
                "holiday_error": (1, "You are not logged in. Please run `wrangler login`."),
                "holiday_error_keys": {"holiday:2026-12-28"},
            },
            date(2026, 12, 24),
        ),
        (
            "wrangler_binary_missing_next_day",
            {"schedule_raw_by_year": {2026: FileNotFoundError(2, "No such file", "wrangler")}},
            date(2026, 12, 24),
        ),
    ],
)
def test_card_206_missing_cloudflare_credentials_returns_unavailable_not_fail(
    label, runner_kwargs, explicit_target, capsys
):
    # SA ruling (12/29): without Cloudflare credentials we cannot query KV/D1 -> unavailable (evidence '—'), never FAIL.
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "waiting", "last_error": "awaiting_premarket"}],
        pred_rows=[],
        **runner_kwargs,
    )
    now_tw = datetime(2026, 12, 26, 12, 0, tzinfo=checks.TW_TZ)
    res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=now_tw,
        target_date=explicit_target,
        runner=runner,
    )
    assert res.status == "unavailable", (label, res.status, res.observed)
    assert res.evidence == "—"
    assert res.meta and res.meta["reason"] == "cloudflare_auth_unavailable"

    if label == "non_interactive_no_api_token_prev_day":
        rc = readback.main(
            ["--expect-sha", SHA_A, "--checks", "ensemble_coverage"],
            repo_root=REPO_ROOT,
            runner=runner,
            now_tw=now_tw,
        )
        out = capsys.readouterr().out
        assert rc == 0
        assert "| 9 | ensemble coverage | unavailable |" in out
        assert "結論：PARTIAL（9 unavailable）" in out


def test_card_206_authenticated_calendar_error_still_fails_even_when_pipeline_succeeded():
    # SA ruling (12/29): with Cloudflare credentials, bad/missing/unreadable calendar is FAIL even if D1 would say success.
    pred_ok = [{"model_name": "m0", "row_count": 391}, {"model_name": "ensemble", "row_count": 391}]
    for bad_sched in (
        (1, "404: key not found"),
        (1, "503 Service Unavailable"),
        "{corrupt-json",
    ):
        res = checks.check_ensemble_coverage(
            repo_root=REPO_ROOT,
            now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
            runner=_make_ensemble_runner(
                ops_rows=[{"status": "success", "last_error": None}],
                pred_rows=pred_ok,
                schedule_raw_by_year={2026: bad_sched},
            ),
        )
        assert res.status == "FAIL", (bad_sched, res.status, res.observed)
        assert res.evidence == "已證實"
        assert "calendar_unreadable" in res.observed


def test_card_206_shared_cache_from_check_kv_preserves_auth_unavailable_for_ensemble_coverage():
    # When check_kv (#6) runs before check_ensemble_coverage (#9) on a shared cache without CF credentials,
    # both checks must report unavailable (check_kv must not break, and #9 must not turn into FAIL).
    shared_cache: dict = {}
    runner = _make_ensemble_runner(
        ops_rows=[{"status": "success", "last_error": None}],
        pred_rows=[],
        holiday_error=(1, _REAL_WRANGLER_NO_AUTH_STDERR),
    )
    kv_res = checks.check_kv(
        check_date=date(2026, 12, 23),
        repo_root=REPO_ROOT,
        runner=runner,
        http_get=None,
        env={},
        cached=shared_cache,
    )
    assert kv_res.status == "unavailable"
    assert "holiday:2026-12-23=unavailable" in kv_res.observed

    ens_res = checks.check_ensemble_coverage(
        repo_root=REPO_ROOT,
        now_tw=datetime(2026, 12, 24, 12, 0, tzinfo=checks.TW_TZ),
        runner=runner,
        cached=shared_cache,
    )
    assert ens_res.status == "unavailable", (ens_res.status, ens_res.observed)
    assert ens_res.evidence == "—"
    assert ens_res.meta and ens_res.meta["reason"] == "cloudflare_auth_unavailable"
