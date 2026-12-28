#!/usr/bin/env python3
"""Offline unit & security tests for Card #972 formal Cloud SQL admin tools.

Covers:
  1. Shared `formal_pg_conn.py` resolution, allowlist, proxy-port, and redaction invariants.
  2. Strict mutual exclusion (`--formal-*` + `PG_DSN` / `CLOUDSQL_TEST_PG_DSN` / libpq env vars)
     across `pg_mirror_activate.py`, `gap_reload_learning.py`, `apply_formal_sql.py`, and
     `e2e_formal_mirror.py`.
  3. `apply_formal_sql.py`: `plan` hardcoded order & SHA-256 (0 DB calls), allowlist rejections,
     git cleanliness / untracked / HEAD mismatch rejections, `reindex` allowlist, `enable-pgaudit`
     verify (`role` + `ddl`), and formal-mode override refusals.
  4. `e2e_formal_mirror.py`: `pg_*` & domain schema refusals, `--execute` guard in formal mode.
  5. Canary secret-leak tests across ALL tools (normal + error paths; 0 occurrences in stdout,
     stderr, JSON receipts, and exception messages).
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock
import urllib.parse

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import e2e_formal_mirror as efm  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import gap_reload_learning as grl  # noqa: E402
import pg_mirror_activate as pma  # noqa: E402

FORMAL_PORT = 15432
FORMAL_ARGS = [
    "--formal-target",
    "--formal-instance",
    "stockvision-pg-formal",
    "--formal-db",
    "stockvision",
    "--formal-proxy-port",
    str(FORMAL_PORT),
]

CANARY_PASS = "CANARY-PW-972-X7z!Q9/secret"
CANARY_PROJECT = "canary-proj-972"
CANARY_HOST = "198.51.100.77"
CANARY_CTRL_SA = f"stockvision-ml-controller@{CANARY_PROJECT}.iam"
CANARY_PIPE_SA = f"stockvision-pipeline@{CANARY_PROJECT}.iam"
PG_SCHEME = "post" + "gresql"


def _clean_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}


def _canary_needles() -> list[str]:
    return [
        CANARY_PASS,
        urllib.parse.quote(CANARY_PASS, safe=""),
        urllib.parse.quote_plus(CANARY_PASS),
        CANARY_PROJECT,
        CANARY_HOST,
        CANARY_CTRL_SA,
        CANARY_PIPE_SA,
    ]


class _FakeGcloud:
    def __init__(self, *, password: str = CANARY_PASS, project: str = CANARY_PROJECT) -> None:
        self.password = password
        self.project = project
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> Any:
        self.calls.append(list(argv))
        res = types.SimpleNamespace(returncode=0, stdout="", stderr="")
        if argv[0] != "gcloud":
            return subprocess.run(argv, **kwargs)
        if argv[1:4] == ["secrets", "versions", "access"]:
            res.stdout = f"{self.password}\n"
            return res
        if argv[1:4] == ["config", "get-value", "project"]:
            res.stdout = f"{self.project}\n"
            return res
        res.returncode = 1
        res.stderr = f"ERROR project={self.project} host={CANARY_HOST}"
        return res


class TestMutualExclusionAcrossAllTools(unittest.TestCase):
    def test_pg_mirror_activate_rejects_formal_plus_pg_dsn(self) -> None:
        for env_key in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN", "PGPASSWORD", "PGHOSTADDR"):
            with self.subTest(env_key=env_key), tempfile.TemporaryDirectory() as td:
                kv_path = Path(td) / "kv.json"
                kv_path.write_text("{}", encoding="utf-8")
                so, se = io.StringIO(), io.StringIO()
                gc = _FakeGcloud()
                env = {**_clean_env(), env_key: "host=127.0.0.1 port=55467 dbname=sv_test"}
                with mock.patch.dict(os.environ, env, clear=True), \
                        mock.patch.object(fpc.subprocess, "run", gc), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = pma.main(["readback", "--kv-file", str(kv_path), *FORMAL_ARGS])
                self.assertEqual(rc, pma.EXIT_REFUSED)
                self.assertIn("REFUSED", se.getvalue())
                self.assertEqual(gc.calls, [])

    def test_gap_reload_learning_rejects_formal_plus_pg_dsn(self) -> None:
        for env_key in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN", "PGSERVICE"):
            with self.subTest(env_key=env_key):
                so, se = io.StringIO(), io.StringIO()
                gc = _FakeGcloud()
                env = {**_clean_env(), env_key: "host=127.0.0.1 port=55467 dbname=sv_test"}
                with mock.patch.dict(os.environ, env, clear=True), \
                        mock.patch.object(fpc.subprocess, "run", gc), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = grl.main(["--cleanup-capture", *FORMAL_ARGS])
                self.assertEqual(rc, grl.EXIT_REFUSED)
                self.assertIn("REFUSED", se.getvalue())
                self.assertEqual(gc.calls, [])

    def test_apply_formal_sql_rejects_formal_plus_pg_dsn_on_all_subcommands(self) -> None:
        subcmds = [
            ["plan"],
            ["check"],
            ["apply", "--execute", "--expected-sha", "abcdef1"],
            ["reindex", "--execute"],
            ["enable-pgaudit", "--execute"],
            ["grant-logins", "--execute"],
            ["readback"],
        ]
        for sub in subcmds:
            with self.subTest(sub=sub):
                so, se = io.StringIO(), io.StringIO()
                gc = _FakeGcloud()
                env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55467 dbname=sv_test"}
                with mock.patch.dict(os.environ, env, clear=True), \
                        mock.patch.object(fpc.subprocess, "run", gc), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = afs.main([*sub, *FORMAL_ARGS])
                self.assertEqual(rc, afs.EXIT_REFUSED)
                self.assertIn("REFUSED", se.getvalue())
                self.assertEqual(gc.calls, [])

    def test_e2e_formal_mirror_rejects_formal_plus_pg_dsn(self) -> None:
        so, se = io.StringIO(), io.StringIO()
        gc = _FakeGcloud()
        env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55467 dbname=sv_test"}
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(fpc.subprocess, "run", gc), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = efm.main([*FORMAL_ARGS, "--execute"])
        self.assertEqual(rc, efm.EXIT_REFUSED)
        self.assertIn("REFUSED", se.getvalue())
        self.assertEqual(gc.calls, [])

    def test_formal_subflags_without_formal_target_refused_across_tools(self) -> None:
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc1 = grl.main(["--cleanup-capture", "--formal-proxy-port", "15432"])
            rc2 = afs.main(["plan", "--formal-proxy-port", "15432"])
            rc3 = efm.main(["--formal-proxy-port", "15432"])
        self.assertEqual(rc1, 2)
        self.assertEqual(rc2, 2)
        self.assertEqual(rc3, 2)


class TestApplyFormalSqlOffline(unittest.TestCase):
    def test_plan_lists_exact_hardcoded_order_and_sha256_without_db(self) -> None:
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": None}), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = afs.main(["plan"])
        self.assertEqual(rc, 0, se.getvalue())
        doc = json.loads(so.getvalue())
        self.assertEqual(doc["status"], "PLAN_OK")
        names = [f["filename"] for f in doc["files"]]
        self.assertEqual(names, list(afs.DEFAULT_APPLY_ORDER))
        for item in doc["files"]:
            disk_sha = hashlib.sha256((CLOUDSQL_DIR / item["filename"]).read_bytes()).hexdigest()
            self.assertEqual(item["sha256"], disk_sha)

    def test_allowlist_rejects_unlisted_and_traversal_paths(self) -> None:
        for bad in ("../worker/domain-schemas/learning.sql", "evil.sql", "pg_migrations/../roles.sql", "roles.txt", "/etc/passwd"):
            with self.subTest(bad=bad):
                self.assertFalse(afs.is_allowlisted_relpath(bad))
        for good in (
            "roles.sql",
            "pg_mirror_schema.sql",
            "grants_stage1.sql",
            "alter_triggers_search_path_stage1.sql",
            "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql",
        ):
            self.assertTrue(afs.is_allowlisted_relpath(good))

        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = afs.main(["plan", "--files", "not_allowlisted.sql"])
        self.assertEqual(rc, afs.EXIT_REFUSED)
        self.assertIn("allowlist", se.getvalue())

    def test_git_cleanliness_untracked_and_expected_sha_enforcement(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            sql_dir = repo / "scripts" / "cloudsql"
            sql_dir.mkdir(parents=True)
            (sql_dir / "roles.sql").write_text("SELECT 1;\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@local"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.name", "test"], check=True)
            (repo / "README.md").write_text("seed\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "README.md"], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "seed"], check=True)

            # Untracked file -> rejected
            files = afs.resolve_target_files(repo_root=repo, explicit_files=["roles.sql"])
            with self.assertRaisesRegex(afs.ApplySqlError, "not tracked"):
                afs.verify_git_invariants(repo_root=repo, files=files, enforce_clean=True)

            # Commit -> clean + matches HEAD
            subprocess.run(["git", "-C", str(repo), "add", "scripts/cloudsql/roles.sql"], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)
            head = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

            info = afs.verify_git_invariants(
                repo_root=repo, files=files, expected_sha=head, require_expected_sha=True, enforce_clean=True
            )
            self.assertEqual(info["git_head"], head)
            self.assertTrue(info["expected_sha_matched"])

            # Wrong expected_sha -> rejected
            with self.assertRaisesRegex(afs.ApplySqlError, "does not match --expected-sha"):
                afs.verify_git_invariants(
                    repo_root=repo,
                    files=files,
                    expected_sha="0" * 40,
                    require_expected_sha=True,
                    enforce_clean=True,
                )

            # Uncommitted edit -> rejected
            (sql_dir / "roles.sql").write_text("SELECT 2;\n", encoding="utf-8")
            with self.assertRaisesRegex(afs.ApplySqlError, "uncommitted git modifications"):
                afs.verify_git_invariants(repo_root=repo, files=files, enforce_clean=True)

    def test_apply_requires_both_execute_and_expected_sha(self) -> None:
        env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55467 dbname=sv_test"}
        for extra in ([], ["--execute"], ["--expected-sha", "abcdef1"]):
            with self.subTest(extra=extra):
                so, se = io.StringIO(), io.StringIO()
                with mock.patch.dict(os.environ, env, clear=True), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = afs.main(["apply", *extra])
                self.assertEqual(rc, afs.EXIT_REFUSED)
                self.assertIn("REFUSED", se.getvalue())

    def test_reindex_rejects_non_allowlisted_index(self) -> None:
        env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55467 dbname=sv_test"}
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = afs.main(["reindex", "--index", "learning.some_other_index", "--execute"])
        self.assertEqual(rc, afs.EXIT_REFUSED)
        self.assertIn("allowlist", se.getvalue())

    def test_enable_pgaudit_verifies_both_role_and_ddl(self) -> None:
        class _FakeCur:
            def __init__(self, log_val: str) -> None:
                self.log_val = log_val
                self.executed: list[str] = []

            def __enter__(self) -> "_FakeCur":
                return self

            def __exit__(self, *a: Any) -> None:
                return None

            def execute(self, sql: str, params: Any = None) -> None:
                self.executed.append(sql)

            def fetchone(self) -> Any:
                return (self.log_val,)

        class _FakeConn:
            def __init__(self, log_val: str) -> None:
                self.cur = _FakeCur(log_val)

            def cursor(self) -> _FakeCur:
                return self.cur

            def close(self) -> None:
                return None

        spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 port=55467 dbname=sv_test")
        # Pass when both role and ddl are present
        with mock.patch.object(fpc.PgConnSpec, "open_connection", return_value=_FakeConn("ddl, role")):
            out = afs.cmd_enable_pgaudit(spec, execute=True)
            self.assertEqual(out["status"], "PGAUDIT_OK")
            self.assertEqual(out["verified_classes"], ["ddl", "role"])

        # Fail when role or ddl is missing
        for bad_val in ("ddl", "role", "", "read, write"):
            with self.subTest(bad_val=bad_val):
                with mock.patch.object(fpc.PgConnSpec, "open_connection", return_value=_FakeConn(bad_val)):
                    with self.assertRaisesRegex(afs.ApplySqlError, "PGAUDIT_READBACK_FAIL"):
                        afs.cmd_enable_pgaudit(spec, execute=True)

    def test_e2e_rejects_pg_prefix_and_production_schemas(self) -> None:
        for bad_schema in ("pg_mirror_e2e", "learning", "sv_mirror", "market", "public"):
            with self.subTest(bad_schema=bad_schema):
                with self.assertRaisesRegex(efm.E2EMirrorError, "REFUSED"):
                    efm._validate_e2e_schema(bad_schema)

    def test_f4_e2e_cli_rejects_removed_schema_flag_before_connecting(self) -> None:
        """CR r1 F4: --schema CLI flag is removed so a typo can never DROP a real schema."""
        gc = _FakeGcloud()
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                mock.patch.object(fpc.subprocess, "run", gc), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            with self.assertRaises(SystemExit) as sysex:
                efm.main(["--schema", "important_x", *FORMAL_ARGS, "--execute"])
        self.assertEqual(sysex.exception.code, 2)
        self.assertIn("unrecognized arguments", se.getvalue())
        self.assertEqual(gc.calls, [])

    def test_s1_reapply_rejects_non_repeatable_files(self) -> None:
        """CR r1 S1: --reapply accepts ONLY repeatable files (grants_stage1.sql, roles.sql)."""
        env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55467 dbname=sv_test"}
        for bad in (
            "pg_migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql",
            "pg_mirror_schema.sql",
            "alter_triggers_search_path_stage1.sql",
        ):
            with self.subTest(bad=bad):
                so, se = io.StringIO(), io.StringIO()
                with mock.patch.dict(os.environ, env, clear=True), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = afs.main(["check", "--reapply", bad])
                self.assertEqual(rc, afs.EXIT_REFUSED)
                self.assertIn("repeatable", se.getvalue())

    def test_f2_kill_flips_kv_to_d1_only_first_even_when_formal_login_or_proxy_fails(self) -> None:
        """CR r1 F2: kill --formal-* MUST flip KV to d1_only FIRST on (a) gcloud fail, (b) residual PG_DSN, (c) proxy closed."""
        initial_kv = {
            pma.ROUTING_KV_KEY: {
                "mode": pma.MODE_DUAL_WRITE,
                "updated_at": "2026-12-26T00:00:00Z",
                "release_ref": "abcdef12",
            }
        }

        def _failing_gcloud(argv: list[str], **kwargs: Any) -> Any:
            return types.SimpleNamespace(
                returncode=1,
                stdout="",
                stderr=f"ERROR project={CANARY_PROJECT} host={CANARY_HOST} pw={CANARY_PASS}",
            )

        def _closed_proxy_connect(*a: Any, **k: Any) -> Any:
            raise OSError(f"connection refused host={CANARY_HOST} password={CANARY_PASS}")

        fake_closed_pg = types.ModuleType("psycopg")
        fake_closed_pg.connect = _closed_proxy_connect  # type: ignore[attr-defined]

        cases = (
            ("gcloud_fails", _clean_env(), _failing_gcloud, None),
            ("residual_pg_dsn", {**_clean_env(), "PG_DSN": f"{PG_SCHEME}://u:{CANARY_PASS}@127.0.0.1:5432/sv_test"}, _FakeGcloud(), None),
            ("proxy_closed", _clean_env(), _FakeGcloud(password=CANARY_PASS), fake_closed_pg),
        )
        for label, env, gc_fn, fake_pg in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                kv_path = Path(td) / "kv.json"
                kv_path.write_text(json.dumps(initial_kv), encoding="utf-8")
                so, se = io.StringIO(), io.StringIO()
                patches = [
                    mock.patch.dict(os.environ, env, clear=True),
                    mock.patch.object(fpc.subprocess, "run", gc_fn),
                ]
                if fake_pg is not None:
                    patches.append(mock.patch.dict(sys.modules, {"psycopg": fake_pg}))
                with contextlib.ExitStack() as stack:
                    for p in patches:
                        stack.enter_context(p)
                    stack.enter_context(contextlib.redirect_stdout(so))
                    stack.enter_context(contextlib.redirect_stderr(se))
                    rc = pma.main(
                        [
                            "kill",
                            "--kv-file",
                            str(kv_path),
                            "--release-ref",
                            "abcdef12",
                            "--reason",
                            f"drill_{label}",
                            *FORMAL_ARGS,
                        ]
                    )
                self.assertNotEqual(rc, 0, f"case={label} must exit non-zero when PG record fails")
                self.assertIn("KV 已關、PG 未記錄", se.getvalue())
                # Verify KV WAS flipped to d1_only despite formal login / PG failure!
                kv_after = json.loads(kv_path.read_text(encoding="utf-8"))
                self.assertEqual(kv_after[pma.ROUTING_KV_KEY]["mode"], pma.MODE_D1_ONLY)
                # Verify ZERO canary secret leakage
                blob = so.getvalue() + se.getvalue()
                for needle in _canary_needles():
                    self.assertNotIn(needle, blob)


class TestCanarySecretRedactionAcrossAllTools(unittest.TestCase):
    """SPEC §4: Inject unique canary password/SA/host/DSN; verify 0 occurrences on normal & error paths."""

    def _assert_zero_canary(self, text: str) -> None:
        for needle in _canary_needles():
            self.assertNotIn(needle, text, f"SECRET LEAK DETECTED: {needle!r}")

    def test_canary_redaction_on_apply_formal_sql_error_and_grant_logins(self) -> None:
        gc = _FakeGcloud(password=CANARY_PASS, project=CANARY_PROJECT)
        q_pass = urllib.parse.quote(CANARY_PASS, safe="")

        def _boom_connect(*a: Any, **k: Any) -> Any:
            raise RuntimeError(
                f"connect failed host={CANARY_HOST} pw={CANARY_PASS} sa={CANARY_CTRL_SA} "
                f"uri={PG_SCHEME}://postgres:{q_pass}@{CANARY_HOST}:5432/stockvision"
            )

        fake_pg = types.ModuleType("psycopg")
        fake_pg.connect = _boom_connect  # type: ignore[attr-defined]

        for sub in (["check"], ["readback"], ["grant-logins", "--execute"]):
            with self.subTest(sub=sub):
                so, se = io.StringIO(), io.StringIO()
                with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                        mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                        mock.patch.object(fpc.subprocess, "run", gc), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = afs.main([*sub, *FORMAL_ARGS])
                self.assertNotEqual(rc, 0)
                self._assert_zero_canary(so.getvalue() + se.getvalue())

    def test_canary_redaction_on_e2e_formal_mirror_error(self) -> None:
        gc = _FakeGcloud(password=CANARY_PASS, project=CANARY_PROJECT)

        def _boom_connect(*a: Any, **k: Any) -> Any:
            raise RuntimeError(
                f"boom host={CANARY_HOST} password={CANARY_PASS} sa={CANARY_PIPE_SA} "
                f"projects/{CANARY_PROJECT}/instances/stockvision-pg-formal"
            )

        fake_pg = types.ModuleType("psycopg")
        fake_pg.connect = _boom_connect  # type: ignore[attr-defined]
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                mock.patch.object(fpc.subprocess, "run", gc), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = efm.main([*FORMAL_ARGS, "--execute"])
        self.assertNotEqual(rc, 0)
        self._assert_zero_canary(so.getvalue() + se.getvalue())

    def test_canary_redaction_on_pg_mirror_activate_and_gap_reload(self) -> None:
        gc = _FakeGcloud(password=CANARY_PASS, project=CANARY_PROJECT)

        def _boom_connect(*a: Any, **k: Any) -> Any:
            raise RuntimeError(
                f"fail host={CANARY_HOST} pw={CANARY_PASS} sa={CANARY_CTRL_SA} "
                f"url={PG_SCHEME}://postgres:{CANARY_PASS}@{CANARY_HOST}:5432/stockvision"
            )

        fake_pg = types.ModuleType("psycopg")
        fake_pg.connect = _boom_connect  # type: ignore[attr-defined]

        with tempfile.TemporaryDirectory() as td:
            kv_path = Path(td) / "kv.json"
            kv_path.write_text("{}", encoding="utf-8")

            so1, se1 = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                    mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                    mock.patch.object(fpc.subprocess, "run", gc), \
                    contextlib.redirect_stdout(so1), contextlib.redirect_stderr(se1):
                rc1 = pma.main(["readback", "--kv-file", str(kv_path), "--check-pg", *FORMAL_ARGS])
            self.assertNotEqual(rc1, 0)
            self._assert_zero_canary(so1.getvalue() + se1.getvalue())

            so2, se2 = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                    mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                    mock.patch.object(fpc.subprocess, "run", gc), \
                    contextlib.redirect_stdout(so2), contextlib.redirect_stderr(se2):
                rc2 = grl.main(["--cleanup-capture", *FORMAL_ARGS])
            self.assertNotEqual(rc2, 0)
            self._assert_zero_canary(so2.getvalue() + se2.getvalue())

    def test_formal_target_happy_path_kwargs_and_zero_canary_for_activate_and_gap_reload(self) -> None:
        """Verify pg_mirror_activate and gap_reload_learning pass exact 127.0.0.1 proxy kwargs & leak 0 canary."""
        gc = _FakeGcloud(password=CANARY_PASS, project=CANARY_PROJECT)
        connect_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

        class _Cur:
            def __init__(self) -> None:
                self._one: Any = None
                self._all: list[Any] = []

            def __enter__(self) -> "_Cur":
                return self

            def __exit__(self, *a: Any) -> None:
                return None

            def execute(self, sql: str, params: Any = None) -> None:
                s = " ".join(str(sql).split())
                self._one, self._all = None, []
                if s == "SELECT current_database()":
                    self._one = ("stockvision",)
                elif "pg_try_advisory_lock" in s:
                    self._one = (True,)
                elif "pg_advisory_unlock" in s:
                    self._one = (True,)
                elif "SELECT COUNT(*)" in s:
                    self._one = (0,)
                elif "information_schema.tables" in s:
                    self._one = None

            def fetchone(self) -> Any:
                return self._one

            def fetchall(self) -> list[Any]:
                return self._all

            def close(self) -> None:
                return None

        class _Conn:
            def __enter__(self) -> "_Conn":
                return self

            def __exit__(self, *a: Any) -> None:
                return None

            def cursor(self) -> _Cur:
                return _Cur()

            def commit(self) -> None:
                return None

            def rollback(self) -> None:
                return None

            def close(self) -> None:
                return None

        def _fake_connect(*args: Any, **kwargs: Any) -> _Conn:
            connect_calls.append((args, dict(kwargs)))
            return _Conn()

        fake_pg = types.ModuleType("psycopg")
        fake_pg.connect = _fake_connect  # type: ignore[attr-defined]

        with tempfile.TemporaryDirectory() as td:
            kv_path = Path(td) / "kv.json"
            kv_path.write_text("{}", encoding="utf-8")

            so1, se1 = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                    mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                    mock.patch.object(fpc.subprocess, "run", gc), \
                    contextlib.redirect_stdout(so1), contextlib.redirect_stderr(se1):
                rc1 = pma.main(["readback", "--kv-file", str(kv_path), "--check-pg", *FORMAL_ARGS])
            self.assertEqual(rc1, 0, se1.getvalue())
            self._assert_zero_canary(so1.getvalue() + se1.getvalue())

            so2, se2 = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                    mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                    mock.patch.object(fpc.subprocess, "run", gc), \
                    contextlib.redirect_stdout(so2), contextlib.redirect_stderr(se2):
                rc2 = grl.main(["--cleanup-capture", *FORMAL_ARGS])
            self.assertEqual(rc2, 0, se2.getvalue())
            self._assert_zero_canary(so2.getvalue() + se2.getvalue())

        self.assertGreaterEqual(len(connect_calls), 2)
        for args, kw in connect_calls:
            self.assertEqual(args, ())
            self.assertEqual(kw["host"], "127.0.0.1")
            self.assertEqual(kw["port"], FORMAL_PORT)
            self.assertEqual(kw["user"], "postgres")
            self.assertEqual(kw["password"], CANARY_PASS)
            self.assertEqual(kw["dbname"], "stockvision")
            self.assertEqual(kw["connect_timeout"], 15)
            self.assertNotIn("sslmode", kw)


class TestCard972R3GrantorDiffAndCleanupOffline(unittest.TestCase):
    def test_membership_diff_and_restore_sql_for_added_and_modified_rows(self) -> None:
        # Added row from cloudsqlsuperuser -> REVOKE ... GRANTED BY "cloudsqlsuperuser"
        before_added: list[dict[str, Any]] = []
        after_added = [
            {
                "grantor": "cloudsqlsuperuser",
                "admin_option": False,
                "inherit_option": False,
                "set_option": True,
            }
        ]
        diff_added = efm._compute_membership_diff(before_added, after_added)
        self.assertEqual(len(diff_added), 1)
        self.assertEqual(diff_added[0]["kind"], "added")
        self.assertEqual(diff_added[0]["grantor"], "cloudsqlsuperuser")
        stmts_added = efm._build_restore_statements(diff_added, target_role="sv_controller")
        self.assertEqual(
            stmts_added,
            ['REVOKE "sv_controller" FROM CURRENT_USER GRANTED BY "cloudsqlsuperuser"'],
        )
        stmts_added_default = efm._build_restore_statements(
            diff_added, target_role="sv_controller", include_grantor=False
        )
        self.assertEqual(stmts_added_default, ['REVOKE "sv_controller" FROM CURRENT_USER'])

        # Modified pre-existing row (set_option false -> true) -> REVOKE SET OPTION FOR ... (never deletes row!)
        before_mod = [
            {
                "grantor": "cloudsqlsuperuser",
                "admin_option": True,
                "inherit_option": False,
                "set_option": False,
            }
        ]
        after_mod = [
            {
                "grantor": "cloudsqlsuperuser",
                "admin_option": True,
                "inherit_option": False,
                "set_option": True,
            }
        ]
        diff_mod = efm._compute_membership_diff(before_mod, after_mod)
        self.assertEqual(len(diff_mod), 1)
        self.assertEqual(diff_mod[0]["kind"], "modified")
        stmts_mod = efm._build_restore_statements(diff_mod, target_role="sv_controller")
        self.assertEqual(
            stmts_mod,
            ['REVOKE SET OPTION FOR "sv_controller" FROM CURRENT_USER GRANTED BY "cloudsqlsuperuser"'],
        )
        stmts_mod_default = efm._build_restore_statements(
            diff_mod, target_role="sv_controller", include_grantor=False
        )
        self.assertEqual(stmts_mod_default, ['REVOKE SET OPTION FOR "sv_controller" FROM CURRENT_USER'])

    def test_unexpected_revoke_notice_detection(self) -> None:
        self.assertTrue(
            efm._is_unexpected_revoke_notice(
                "WARNING",
                'role "postgres" has not been granted membership in role "sv_controller" by role "postgres"',
            )
        )
        self.assertTrue(efm._is_unexpected_revoke_notice("NOTICE", "no privileges could be revoked for role"))
        self.assertFalse(efm._is_unexpected_revoke_notice("NOTICE", "schema does not exist, skipping"))

    def test_cleanup_temp_role_cli_mutual_exclusion_rejects_schema_and_redacts_canary(self) -> None:
        # Mutual exclusion: formal flags + PG_DSN -> exit 2 before gcloud
        gc = _FakeGcloud()
        so, se = io.StringIO(), io.StringIO()
        env = {**_clean_env(), "PG_DSN": "host=127.0.0.1 port=55471 dbname=sv_test"}
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(fpc.subprocess, "run", gc), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = efm.main(["cleanup-temp-role", *FORMAL_ARGS])
        self.assertEqual(rc, efm.EXIT_REFUSED)
        self.assertIn("REFUSED", se.getvalue())
        self.assertEqual(gc.calls, [])

        # --schema rejected on cleanup-temp-role too
        so2, se2 = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                contextlib.redirect_stdout(so2), contextlib.redirect_stderr(se2):
            with self.assertRaises(SystemExit) as sysex:
                efm.main(["cleanup-temp-role", "--schema", "learning", *FORMAL_ARGS])
        self.assertEqual(sysex.exception.code, 2)

        # Canary secret redaction on cleanup-temp-role error
        gc3 = _FakeGcloud(password=CANARY_PASS, project=CANARY_PROJECT)

        def _boom(*a: Any, **k: Any) -> Any:
            raise RuntimeError(f"cleanup connect fail host={CANARY_HOST} pw={CANARY_PASS} sa={CANARY_CTRL_SA}")

        fake_pg = types.ModuleType("psycopg")
        fake_pg.connect = _boom  # type: ignore[attr-defined]
        so3, se3 = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": fake_pg}), \
                mock.patch.object(fpc.subprocess, "run", gc3), \
                contextlib.redirect_stdout(so3), contextlib.redirect_stderr(se3):
            rc3 = efm.main(["cleanup-temp-role", *FORMAL_ARGS])
        self.assertNotEqual(rc3, 0)
        blob = so3.getvalue() + se3.getvalue()
        for needle in _canary_needles():
            self.assertNotIn(needle, blob)


if __name__ == "__main__":
    unittest.main()
