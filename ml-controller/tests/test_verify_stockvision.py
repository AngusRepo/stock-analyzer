"""Offline unit, secret-hygiene, EXPLAIN, static-scan, and CD-isolation tests for scripts/verify_stockvision (#630)."""
from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess

import pytest

from scripts.verify_stockvision import checks, hygiene, readback

REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_DIR = REPO_ROOT / "scripts" / "verify_stockvision"
SHA_A = "a" * 40
SHA_B = "b" * 40
MANIFEST_JSON = '{"jobs": []}\n'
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
    assert rc == 1
    assert "FAKE-TOKEN" not in captured.out
    assert "FAKE-TOKEN" not in captured.err
    assert "<redacted:len=" in captured.out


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
        if "kv" in argv:
            return _cp(argv, stdout='{"schema_version":"v1"}')
        return _cp(argv, stdout="[]")

    def fake_http(url, headers=None, **kwargs):
        if "/v1/kv-drift" in url:
            assert headers and "Authorization" in headers
            return 200, {"latest": {"drift": False, "status": "success"}}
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

    assert checks.compute_verdict([r_pass]) == "PASS"
    assert checks.compute_verdict([r_pass, r_unavail]) == "PARTIAL"
    assert checks.compute_verdict([r_pass, r_skip]) == "PARTIAL"
    assert checks.compute_verdict([r_pass, r_unavail, r_fail]) == "FAIL"
    assert checks.compute_verdict([r_pass, r_scan]) == "FAIL"

    md = checks.format_markdown_report(
        [r_pass, r_unavail],
        expected_sha=SHA_A,
        at_tw=datetime(2026, 12, 11, 16, 20, tzinfo=checks.TW_TZ),
    )
    assert "| # | 檢查 | 結果 | 觀察值 | 預期 | 證據 |" in md
    assert "結論：PARTIAL（7 unavailable）" in md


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
    assert len(queries) == 3
    for q in queries:
        conn = sqlite3.connect(":memory:")
        conn.executescript(schema_map[q.db].read_text(encoding="utf-8"))
        plan = conn.execute("EXPLAIN QUERY PLAN " + q.sql).fetchall()
        details = [str(row[3]) for row in plan]
        assert details and all("SCAN" not in d.upper() for d in details), (q.name, details)
        assert any("SEARCH" in d.upper() for d in details), (q.name, details)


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
        cmd = " ".join(argv)
        if "git" in argv[0] and "show" in argv:
            return _cp(argv, stdout=MANIFEST_JSON)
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
    assert f"cloud_run={SHA_A[:8]}" in res.observed


def test_scheduler_marks_unavailable_when_readback_tool_absent():
    res = checks.check_scheduler(repo_root=REPO_ROOT)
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


def test_modal_and_end_to_end_json_out_under_firecuda(capsys):
    out_file = Path("/Volumes/FireCuda/CloudCode/.gemini-notes/card630/test_readback_out.json")
    try:
        rc = readback.main(
            ["--expect-sha", SHA_A, "--checks", "modal,scheduler", "--out", str(out_file)],
            repo_root=REPO_ROOT,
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
    finally:
        out_file.unlink(missing_ok=True)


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
