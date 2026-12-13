"""Offline unit, isolation, argv, state-dir, port, D1, suite, capture, and static-scan tests for scripts/verify_ui (#642)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import tomllib

import pytest

from scripts.verify_ui import verify_ui as harness

REPO_ROOT = Path(__file__).resolve().parents[2]
M1_PATH = REPO_ROOT / "scripts" / "verify_ui" / "verify_ui.py"
M2_PATH = REPO_ROOT / "scripts" / "verify_ui" / "capture.mjs"
M4_PATH = REPO_ROOT / "frontend" / "tests" / "verify" / "vite.verify.config.mts"
FAKE_STATE = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/verify-ui-unit-test")


# ── 3.1 whitelist key set ─────────────────────────────────────────────────────
def test_3_1_child_env_contains_only_whitelisted_and_harness_keys():
    dirty_parent = {
        "PATH": "/usr/bin:/bin",
        "LANG": "en_US.UTF-8",
        "USER": "angus",
        "ANTHROPIC_API_KEY": "FAKEVAL0642ANTHROPIC",
        "CLOUDFLARE_API_TOKEN": "FAKEVAL0642CF",
        "VITE_API_URL": "http://fake-prod.invalid/api",
        "ZZ_RANDOM_SECRET": "FAKEVAL0642ZZ",
    }
    env = harness.child_env("start", state_dir=FAKE_STATE, repo=REPO_ROOT, parent_env=dirty_parent)
    expected_keys = {
        "PATH", "LANG", "USER",
        "HOME", "XDG_CONFIG_HOME", "TMPDIR",
        "WRANGLER_LOG_PATH", "WRANGLER_SEND_METRICS",
        "CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV", "CLOUDFLARE_INCLUDE_PROCESS_ENV",
        "BROWSER", "NO_UPDATE_NOTIFIER",
        "VERIFY_WORKER_PORT", "VERIFY_VITE_PORT", "VERIFY_STATE_DIR",
    }
    assert set(env.keys()) == expected_keys

    suite_env = harness.child_env("suite", state_dir=FAKE_STATE, repo=REPO_ROOT, parent_env=dirty_parent)
    assert set(suite_env.keys()) == expected_keys | {"NAV_TEST_PYTHON", "PYTHONPATH"}


# ── 3.2 & 3.3 real child process receives zero secrets (both auth modes) ──────
@pytest.mark.parametrize("auth_bypass", [False, True])
def test_3_2_and_3_3_real_child_process_cannot_see_parent_secrets(tmp_path, auth_bypass):
    dirty_parent = {
        **os.environ,
        "ANTHROPIC_API_KEY": "FAKEVAL0642ANTHROPIC",
        "GEMINI_API_KEY": "FAKEVAL0642GEMINI",
        "CLOUDFLARE_API_TOKEN": "FAKEVAL0642CF",
        "CLOUDFLARE_ACCOUNT_ID": "FAKEVAL0642ACCT",
        "GITHUB_TOKEN": "FAKEVAL0642GH",
        "GH_TOKEN": "FAKEVAL0642GH2",
        "STOCKVISION_AUTH_TOKEN": "FAKEVAL0642SV",
        "MODAL_TOKEN_SECRET": "FAKEVAL0642MODAL",
        "GOOGLE_APPLICATION_CREDENTIALS": "/tmp/fake-creds.json",
        "JWT_SECRET": "FAKEVAL0642JWT",
        "ML_CONTROLLER_SECRET": "FAKEVAL0642MLC",
        "PROXY_SERVICE_TOKEN": "FAKEVAL0642PROXY",
        "FINMIND_TOKEN": "FAKEVAL0642FM",
        "RESEND_API_KEY": "FAKEVAL0642RESEND",
        "VITE_API_URL": "http://fake-prod.invalid/api",
        "VITE_PWA_DEV": "1",
        "ZZ_RANDOM_SECRET": "FAKEVAL0642ZZ",
    }
    env = harness.child_env("start", state_dir=FAKE_STATE, repo=REPO_ROOT, parent_env=dirty_parent)
    # Bypass flag only changes derived wrangler [vars], never child_env
    toml_path = harness.write_derived_wrangler_config(REPO_ROOT, tmp_path, auth_bypass=auth_bypass)
    parsed = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    assert parsed["vars"]["LOCAL_AUTH_BYPASS"] == ("1" if auth_bypass else "0")

    proc = harness.spawn_run(
        [sys.executable, "-c", "import os,json;print(json.dumps(dict(os.environ)))"],
        env=env,
        cwd=tmp_path,
    )
    assert proc.returncode == 0
    assert "FAKEVAL0642" not in proc.stdout
    assert "fake-prod.invalid" not in proc.stdout
    dumped = json.loads(proc.stdout)
    for forbidden_key in (
        "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ACCOUNT_ID",
        "GITHUB_TOKEN", "GH_TOKEN", "STOCKVISION_AUTH_TOKEN", "MODAL_TOKEN_SECRET",
        "GOOGLE_APPLICATION_CREDENTIALS", "JWT_SECRET", "ML_CONTROLLER_SECRET",
        "PROXY_SERVICE_TOKEN", "FINMIND_TOKEN", "RESEND_API_KEY",
        "VITE_API_URL", "VITE_PWA_DEV", "ZZ_RANDOM_SECRET",
    ):
        assert forbidden_key not in dumped


# ── 3.4 VITE_* stripped & M4 defines VITE_API_URL as "" ───────────────────────
def test_3_4_vite_env_isolated_and_verify_config_forces_empty_api_url():
    env = harness.child_env("start", state_dir=FAKE_STATE, repo=REPO_ROOT, parent_env={"PATH": "/usr/bin", "VITE_API_URL": "https://prod.invalid", "VITE_OTHER": "x"})
    assert not any(k.startswith("VITE_") for k in env)
    cfg_text = M4_PATH.read_text(encoding="utf-8")
    assert "'import.meta.env.VITE_API_URL': '\"\"'" in cfg_text
    assert "envDir:" in cfg_text
    assert "host: '127.0.0.1'" in cfg_text
    assert "strictPort: true" in cfg_text


# ── 3.5 derived wrangler.verify.toml ──────────────────────────────────────────
def test_3_5_derived_wrangler_config_strips_ai_and_pins_local_vars(tmp_path):
    toml_path = harness.write_derived_wrangler_config(REPO_ROOT, tmp_path, auth_bypass=False)
    cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    assert "ai" not in cfg
    assert cfg["vars"]["ENVIRONMENT"] == "development"
    assert cfg["vars"]["LOCAL_AUTH_BYPASS"] == "0"
    assert cfg["vars"]["S12_RESEARCH_KBARS_URL"].startswith("http://127.0.0.1:")
    assert Path(cfg["main"]).is_absolute() and Path(cfg["main"]).is_file()
    for db in cfg["d1_databases"]:
        mdir = Path(db["migrations_dir"])
        assert mdir.is_absolute() and mdir.is_dir(), db


# ── 3.6 argv forbidden list & mandatory --local + --persist-to ────────────────
def test_3_6_argv_guard_blocks_remote_and_verifies_local_persist_to(tmp_path):
    for bad in (
        ["wrangler", "dev", "--remote"],
        ["wrangler", "dev", "--remote=true"],
        ["wrangler", "d1", "execute", "stockvision-core-db", "--local", "--persist-to", "/x", "--remote", "--command", "SELECT 1"],
        ["wrangler", "d1", "execute", "stockvision-core-db", "--remote", "--command", "SELECT 1"],
        ["wrangler", "secret", "list"],
        ["wrangler", "kv", "key", "put", "k", "v"],
        ["wrangler", "kv:key", "put", "k", "v"],
        ["wrangler", "deploy"],
        ["wrangler", "dev", "--test-scheduled"],
        ["wrangler", "d1", "execute", "stockvision-core-db", "--local", "--command", "SELECT 1"],
        ["wrangler", "d1", "migrations", "apply", "stockvision-core-db", "--local"],
    ):
        with pytest.raises(ValueError):
            harness.assert_safe_argv(bad)

    seen_argvs: list[list[str]] = []

    def spy_runner(argv, **kwargs):
        seen_argvs.append(list(argv))
        if "SELECT COUNT(*)" in " ".join(argv):
            return subprocess.CompletedProcess(argv, 0, json.dumps([{"results": [{"n": 0}]}]), "")
        return subprocess.CompletedProcess(argv, 0, "ok", "")

    toml_path = harness.write_derived_wrangler_config(REPO_ROOT, tmp_path, auth_bypass=False)
    env = harness.child_env("start", state_dir=FAKE_STATE, repo=REPO_ROOT, parent_env={"PATH": "/usr/bin"})
    summary = harness.apply_local_schemas_and_seed(REPO_ROOT, tmp_path, toml_path, seed_stocks=True, env=env, runner=spy_runner)
    assert summary["seeded_files"] == 18
    d1_calls = [a for a in seen_argvs if "d1" in a]
    assert len(d1_calls) >= 26
    for argv in d1_calls:
        assert "--local" in argv and "--persist-to" in argv
        assert "--remote" not in argv


# ── 3.7 state-dir FireCuda guard ──────────────────────────────────────────────
def test_3_7_state_dir_rejects_system_disk_and_symlinks(tmp_path):
    for bad in (Path("/private/tmp/x"), Path("~/x")):
        with pytest.raises(SystemExit) as exc:
            harness.resolve_state_dir(bad, REPO_ROOT)
        assert exc.value.code == 2

    sym = tmp_path / "to_tmp"
    sym.symlink_to("/private/tmp")
    with pytest.raises(SystemExit) as exc_sym:
        harness.resolve_state_dir(sym / "sub", REPO_ROOT)
    assert exc_sym.value.code == 2

    ok = harness.resolve_state_dir(Path("/Volumes/FireCuda/CloudCode/.claude-scratch/test-ok"), REPO_ROOT)
    assert str(ok).startswith("/Volumes/FireCuda/")


# ── 3.8 port conflict handling ────────────────────────────────────────────────
def test_3_8_port_conflict_exits_2_without_argv_and_auto_port_advances(capsys):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    busy_port = sock.getsockname()[1]
    try:
        fake_lsof = lambda argv, **kw: subprocess.CompletedProcess(argv, 0, "p12345\ncnode\n", "")
        with pytest.raises(SystemExit) as exc:
            harness.allocate_port(busy_port, auto_port=False, lsof_runner=fake_lsof)
        assert exc.value.code == 2
        err = capsys.readouterr().err
        assert "pid=12345" in err and "comm=node" in err

        next_port = harness.allocate_port(busy_port, auto_port=True)
        assert busy_port < next_port <= busy_port + 20
    finally:
        sock.close()


# ── 3.9 stop refuses disallowed comm ──────────────────────────────────────────
def test_3_9_stop_refuses_to_signal_non_allowed_process_comm(tmp_path):
    (tmp_path / "pids.json").write_text(json.dumps({
        "processes": {
            "worker": {"pid": 999991, "pgid": 999991},
            "vite": {"pid": 999992, "pgid": 999992},
        }
    }), encoding="utf-8")
    signaled: list[tuple[int, int]] = []

    def fake_ps(argv, **kwargs):
        pid = argv[-1]
        if pid == "999991":
            return subprocess.CompletedProcess(argv, 0, "S /Applications/Safari.app/Contents/MacOS/Safari\n", "")
        return subprocess.CompletedProcess(argv, 0, "" if signaled else "S /opt/homebrew/bin/node\n", "")

    def fake_killpg(pgid, sig):
        if sig == 0:
            raise ProcessLookupError
        signaled.append((pgid, int(sig)))

    res = harness.stop_recorded_processes(
        tmp_path,
        runner=fake_ps,
        killpg_fn=fake_killpg,
    )
    assert signaled == [(999992, int(signal.SIGTERM))]
    assert any(s["pid"] == 999991 and s["reason"] == "comm_not_allowed" for s in res["skipped"])


# ── 3.10 d1 read-only SQL guard ───────────────────────────────────────────────
@pytest.mark.parametrize("bad_sql", [
    "DELETE FROM stocks",
    "INSERT INTO stocks (symbol) VALUES ('2330')",
    "SELECT 1; DROP TABLE stocks",
    "UPDATE stocks SET name='x'",
    "",
])
def test_3_10_d1_rejects_writes_and_multistatement(bad_sql):
    with pytest.raises(ValueError):
        harness.validate_d1_readonly_sql(bad_sql)


@pytest.mark.parametrize("good_sql", [
    "SELECT COUNT(*) FROM stocks",
    "SELECT COUNT(*) FROM stocks;",
    "EXPLAIN QUERY PLAN SELECT * FROM stocks WHERE symbol='2330'",
    "PRAGMA table_info(stocks)",
])
def test_3_10_d1_accepts_readonly_single_statement(good_sql):
    assert harness.validate_d1_readonly_sql(good_sql)


# ── 3.11 suite evaluation ─────────────────────────────────────────────────────
def test_3_11_suite_evaluator_fails_on_skipped_fail_zero_or_missing_python(tmp_path):
    fake_py = tmp_path / "py"
    fake_py.write_text("", encoding="utf-8")
    ok_spec = "ℹ tests 100\nℹ pass 100\nℹ fail 0\nℹ skipped 0\n"
    assert harness.evaluate_suite_result(spec_text=ok_spec, tsc_ok=True, runner_rc=0, nav_python=fake_py)[0] is True

    for bad_spec in (
        "ℹ tests 100\nℹ pass 99\nℹ fail 0\nℹ skipped 1\n",
        "ℹ tests 100\nℹ pass 99\nℹ fail 1\nℹ skipped 0\n",
        "ℹ tests 0\nℹ pass 0\nℹ fail 0\nℹ skipped 0\n",
    ):
        assert harness.evaluate_suite_result(spec_text=bad_spec, tsc_ok=True, runner_rc=0, nav_python=fake_py)[0] is False

    assert harness.evaluate_suite_result(spec_text=ok_spec, tsc_ok=True, runner_rc=0, nav_python=tmp_path / "missing")[0] is False


# ── 3.12 frontend touched suite gate ──────────────────────────────────────────
def test_3_12_frontend_touched_requires_matching_passed_receipt():
    ok, note = harness.evaluate_suite_gate(frontend_files=["frontend/x.tsx"], receipt=None, head="a" * 40, diff_sha256="b" * 64)
    assert ok is False and note == "PARTIAL(suite-missing)"

    stale = {"head": "a" * 40, "diff_sha256": "c" * 64, "passed": True}
    ok2, note2 = harness.evaluate_suite_gate(frontend_files=["frontend/x.tsx"], receipt=stale, head="a" * 40, diff_sha256="b" * 64)
    assert ok2 is False and note2 == "PARTIAL(suite-stale)"

    fresh = {"head": "a" * 40, "diff_sha256": "b" * 64, "passed": True}
    ok3, note3 = harness.evaluate_suite_gate(frontend_files=["frontend/x.tsx"], receipt=fresh, head="a" * 40, diff_sha256="b" * 64)
    assert ok3 is True and note3 == "suite_ok"


# ── 3.13 capture rules ────────────────────────────────────────────────────────
def test_3_13_capture_rules_fail_on_external_non_get_5xx_exception_and_wrong_auth():
    base_home = {
        "page": "/", "viewport": "1440x900", "screenshot": "/Volumes/FireCuda/s.png",
        "requests": [{"method": "GET", "host": "127.0.0.1", "path": "/api/health"}],
        "apiResponses": [{"path": "/api/health", "status": 200}],
        "exceptions": [], "hasAppShell": True, "isUnauthorized": False,
    }
    assert harness.evaluate_capture_page(base_home, auth_mode="no-auth-bypass")["status"] == "PASS"

    # External host
    ext = {**base_home, "requests": [{"method": "GET", "host": "evil.example.com", "path": "/x"}]}
    assert harness.evaluate_capture_page(ext, auth_mode="no-auth-bypass")["status"] == "FAIL"

    # Non-GET /api
    post = {**base_home, "requests": [{"method": "POST", "host": "127.0.0.1", "path": "/api/paper/run"}]}
    assert harness.evaluate_capture_page(post, auth_mode="no-auth-bypass")["status"] == "FAIL"

    # 5xx
    err500 = {**base_home, "apiResponses": [{"path": "/api/market", "status": 500}]}
    assert harness.evaluate_capture_page(err500, auth_mode="no-auth-bypass")["status"] == "FAIL"

    # Exception
    exc = {**base_home, "exceptions": ["TypeError: boom"]}
    assert harness.evaluate_capture_page(exc, auth_mode="no-auth-bypass")["status"] == "FAIL"

    # Default mode: /bot MUST be Unauthorized
    bot_open = {**base_home, "page": "/bot", "hasAppShell": True, "isUnauthorized": False}
    assert harness.evaluate_capture_page(bot_open, auth_mode="no-auth-bypass")["status"] == "FAIL"
    assert harness.evaluate_capture_page(bot_open, auth_mode="auth-bypass")["status"] == "PASS"

    bot_unauth = {**base_home, "page": "/bot", "hasAppShell": False, "isUnauthorized": True}
    assert harness.evaluate_capture_page(bot_unauth, auth_mode="no-auth-bypass")["status"] == "PASS"


def test_3_13_known_local_limits_move_listed_5xx_and_fail_unlisted_5xx():
    base_home = {
        "page": "/", "viewport": "1440x900", "screenshot": "/Volumes/FireCuda/s.png",
        "requests": [{"method": "GET", "host": "127.0.0.1", "path": "/api/recommendations/daily"}],
        "apiResponses": [
            {"path": "/api/recommendations/daily", "status": 500},
            {"path": "/api/recommendations/daily?date=2026-12-12", "status": 500},
        ],
        "exceptions": [], "hasAppShell": True, "isUnauthorized": False,
    }
    # Listed ('/', '/api/recommendations/daily', 500) moves to known_limits and allows PASS; report.md lists it verbatim.
    res = harness.evaluate_capture_page(base_home, auth_mode="auth-bypass")
    assert res["status"] == "PASS"
    assert res["api_5xx"] == 0
    assert len(res["known_limits"]) == 2
    assert res["known_limits"][0]["path_line"] == "worker/src/lib/tradingConfig.ts:1336"
    md = harness.render_capture_markdown([res], "PASS")
    assert "/api/recommendations/daily" in md
    assert "HTTP 500 (2x)" in md
    assert "worker/src/lib/tradingConfig.ts:1336" in md

    # Unlisted 5xx on same page MUST still FAIL.
    unlisted_path = {
        **base_home,
        "apiResponses": [
            {"path": "/api/recommendations/daily", "status": 500},
            {"path": "/api/market/risk", "status": 500},
        ],
    }
    res_unlisted = harness.evaluate_capture_page(unlisted_path, auth_mode="auth-bypass")
    assert res_unlisted["status"] == "FAIL"
    assert res_unlisted["api_5xx"] == 1
    assert len(res_unlisted["known_limits"]) == 1

    # Wrong page or wrong status code MUST NOT match KNOWN_LOCAL_LIMITS and MUST FAIL.
    wrong_page = {**base_home, "page": "/obs"}
    assert harness.evaluate_capture_page(wrong_page, auth_mode="auth-bypass")["status"] == "FAIL"
    wrong_status = {**base_home, "apiResponses": [{"path": "/api/recommendations/daily", "status": 503}]}
    assert harness.evaluate_capture_page(wrong_status, auth_mode="auth-bypass")["status"] == "FAIL"

    # Known limit MUST NOT mask external host, non-GET /api, or uncaught exception.
    with_ext = {**base_home, "requests": [{"method": "GET", "host": "evil.example.com", "path": "/x"}]}
    assert harness.evaluate_capture_page(with_ext, auth_mode="auth-bypass")["status"] == "FAIL"
    with_post = {**base_home, "requests": [{"method": "POST", "host": "127.0.0.1", "path": "/api/recommendations/daily"}]}
    assert harness.evaluate_capture_page(with_post, auth_mode="auth-bypass")["status"] == "FAIL"
    with_exc = {**base_home, "exceptions": ["ReferenceError: x"]}
    assert harness.evaluate_capture_page(with_exc, auth_mode="auth-bypass")["status"] == "FAIL"


# ── 3.15 static scan & P12 pattern safety ─────────────────────────────────────
def test_3_15_static_scan_on_harness_files_and_p12_patterns():
    forbidden = ("print" + "env", "shell=" + "True", "2>" + "&1", "os." + "system")
    for path in (M1_PATH, M2_PATH):
        text = path.read_text(encoding="utf-8")
        for needle in forbidden:
            assert needle not in text, (path, needle)
        assert not re.search(r"""\[\s*['"]env['"]\s*\]""", text), path

    p12_patterns = (
        r"sk-ant-api[0-9A-Za-z_\-]+",
        r"github_pat_[0-9A-Za-z_]+",
        r"cfut_[0-9A-Za-z]+",
        r"AIza[0-9A-Za-z_\-]{20,}",
        r"as-[0-9A-Za-z]{20,}",
    )
    for path in (M1_PATH, M2_PATH, Path(__file__)):
        text = path.read_text(encoding="utf-8")
        for pat in p12_patterns:
            assert not re.search(pat, text), (path, pat)


# ── D10 CD isolation lock ─────────────────────────────────────────────────────
def test_d10_harness_files_do_not_trigger_any_deploy_unit_or_controller_cd():
    import tools.deploy_units as du
    from tools.release import release

    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    modal = release.modal_inputs(REPO_ROOT)
    isolated = release.monitoring_isolated(REPO_ROOT)
    for rel in (
        "scripts/verify_ui/verify_ui.py",
        "scripts/verify_ui/capture.mjs",
        "scripts/verify_ui/README.md",
        "frontend/tests/verify/vite.verify.config.mts",
        "ml-controller/tests/test_verify_ui_harness.py",
        ".claude/launch.json",
    ):
        assert release.controller_inputs_changed([rel], dockerfile, modal, isolated) is False, rel
        assert du.touched_units([rel], REPO_ROOT) == {"worker": False, "pages": False, "monitoring": False}, rel
