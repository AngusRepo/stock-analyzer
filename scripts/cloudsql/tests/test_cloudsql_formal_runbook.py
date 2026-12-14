#!/usr/bin/env python3
"""Unit & live PG16 tests for Card #685 (S0-6) cloudsql_formal_runbook.sh and roles.sql."""
from __future__ import annotations

import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

RUNBOOK = CLOUDSQL_DIR / "cloudsql_formal_runbook.sh"
ROLES_SQL = CLOUDSQL_DIR / "roles.sql"


def _make_mock_gcloud(
    bin_dir: Path,
    log_path: Path,
    *,
    describe_json: dict | None = None,
    fail_on_subcmd: str | None = None,
    stderr_leak_line: str | None = None,
) -> None:
    """Create a deterministic mock `gcloud` binary in bin_dir recording argv, stdin, and env."""
    desc_payload = json.dumps(
        describe_json
        or {
            "name": "stockvision-pg-formal",
            "databaseVersion": "POSTGRES_16",
            "region": "asia-east1",
            "state": "RUNNABLE",
            "settings": {
                "tier": "db-custom-2-8192",
                "availabilityType": "ZONAL",
                "dataDiskSizeGb": "50",
                "storageAutoResize": True,
                "storageAutoResizeLimit": "100",
                "backupConfiguration": {
                    "enabled": True,
                    "pointInTimeRecoveryEnabled": True,
                    "transactionLogRetentionDays": 7,
                    "location": "asia",
                },
                "maintenanceWindow": {"day": 6, "hour": 4},
                "denyMaintenancePeriods": [{"startDate": "2027-01-02", "endDate": "2027-01-04", "time": "00:00:00"}],
                "ipConfiguration": {
                    "sslMode": "ENCRYPTED_ONLY",
                    "authorizedNetworks": [{"value": "198.51.100.42/32"}],
                },
                "insightsConfig": {"queryInsightsEnabled": True},
                "databaseFlags": [
                    {"name": "log_min_duration_statement", "value": "1000"},
                    {"name": "TimeZone", "value": "UTC"},
                ],
            },
        }
    )
    stub = f"""#!{sys.executable}
import json, os, sys

log_path = {str(log_path)!r}
fail_on = {fail_on_subcmd!r}
stderr_leak = {stderr_leak_line!r}
desc_json = {desc_payload!r}

argv = sys.argv[1:]
stdin_data = ""
if not sys.stdin.isatty():
    try:
        stdin_data = sys.stdin.read()
    except Exception:
        stdin_data = ""

entry = {{
    "argv": argv,
    "stdin_len": len(stdin_data),
    "disable_file_logging": os.environ.get("CLOUDSDK_CORE_DISABLE_FILE_LOGGING"),
}}
with open(log_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(entry) + "\\n")

if stderr_leak:
    sys.stderr.write(stderr_leak + "\\n")

cmd_str = " ".join(argv)
if fail_on and fail_on in cmd_str:
    sys.exit(1)

if len(argv) >= 3 and argv[0] == "sql" and argv[1] == "instances" and argv[2] == "describe":
    if any("--format=value(state)" in a for a in argv):
        print("RUNNABLE")
    else:
        print(desc_json)
    sys.exit(0)

if len(argv) >= 2 and argv[0] == "secrets" and argv[1] == "describe":
    sys.exit(1)

if len(argv) >= 3 and argv[0] == "config" and argv[1] == "get-value" and argv[2] == "project":
    print("fake-proj-xyz")
    sys.exit(0)

if len(argv) >= 2 and argv[0] == "auth" and argv[1] == "print-access-token":
    print("fake-access-token-xyz")
    sys.exit(0)

sys.exit(0)
"""
    gcloud_path = bin_dir / "gcloud"
    gcloud_path.write_text(stub, encoding="utf-8")
    gcloud_path.chmod(gcloud_path.stat().st_mode | stat.S_IEXEC)


def _read_calls(log_path: Path) -> list[dict]:
    if not log_path.exists():
        return []
    return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]


class TestFormalCloudSqlRunbook(unittest.TestCase):
    def test_bash_syntax_and_zero_delete_commands_in_script(self) -> None:
        proc = subprocess.run(["bash", "-n", str(RUNBOOK)], capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        src = RUNBOOK.read_text(encoding="utf-8")
        # Strip comments and plan display heredoc before checking executable commands
        code_lines = []
        in_plan_doc = False
        for line in src.splitlines():
            stripped = line.strip()
            if stripped.startswith("cat <<EOF"):
                in_plan_doc = True
                continue
            if in_plan_doc:
                if stripped == "EOF":
                    in_plan_doc = False
                continue
            if not stripped.startswith("#"):
                code_lines.append(line)
        code_only = "\n".join(code_lines)
        # Formal instance runbook must NEVER contain gcloud sql instances delete, --require-ssl, or --prompt-for-password
        self.assertNotIn("sql instances delete", code_only)
        self.assertNotIn("--require-ssl", code_only)
        self.assertNotIn("--prompt-for-password", code_only)

    def test_plan_default_makes_zero_gcloud_calls(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}"}
            env.pop("CONFIRM_RUN", None)
            proc = subprocess.run([str(RUNBOOK), "plan"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(_read_calls(log_path), [], "plan must make 0 gcloud calls")
            self.assertIn("POSTGRES_16", proc.stdout)
            self.assertIn("db-custom-2-8192", proc.stdout)
            self.assertIn("ENCRYPTED_ONLY", proc.stdout)
            self.assertIn("LC_COLLATE 'C'", proc.stdout)

    def test_create_refused_without_confirm_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "FORMAL_AUTHORIZED_IP": "198.51.100.42"}
            env.pop("CONFIRM_RUN", None)
            proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("REFUSED", proc.stderr)
            self.assertEqual(_read_calls(log_path), [])

    def test_create_flags_stdin_password_and_file_logging_disabled(self) -> None:
        recorded_puts: list[dict] = []

        class _Handler(BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8")
                recorded_puts.append(
                    {
                        "path": self.path,
                        "auth": self.headers.get("Authorization"),
                        "body": json.loads(raw_body),
                    }
                )
                resp = json.dumps({"status": "DONE"}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                log_path = tdp / "gcloud.jsonl"
                _make_mock_gcloud(tdp, log_path)
                env = {
                    **os.environ,
                    "PATH": f"{tdp}:{os.environ['PATH']}",
                    "CONFIRM_RUN": "1",
                    "FORMAL_AUTHORIZED_IP": "198.51.100.42",
                    "DENY_START_DATE": "2027-01-02",
                    "DENY_END_DATE": "2027-01-04",
                    "CLOUDSQL_ADMIN_API_BASE": f"http://127.0.0.1:{server.server_port}",
                }
                env.pop("PROJECT_ID", None)
                env.pop("CLOUDSDK_CORE_PROJECT", None)
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
                self.assertIn("FORMAL_CREATE_OK", proc.stdout)

                calls = _read_calls(log_path)
                self.assertTrue(calls)
                # Every gcloud call must disable file logging and never contain delete / --require-ssl / --password= / --prompt-for-password / 0.0.0.0/0
                for call in calls:
                    self.assertEqual(call["disable_file_logging"], "true")
                    argv_joined = " ".join(call["argv"])
                    self.assertNotIn("delete", call["argv"], f"Unexpected delete in formal runbook: {argv_joined}")
                    self.assertNotIn("--require-ssl", argv_joined)
                    self.assertNotIn("--prompt-for-password", argv_joined)
                    self.assertNotIn("0.0.0.0/0", argv_joined)
                    self.assertNotIn("--password=", argv_joined, f"Password leaked into argv: {argv_joined}")

                create_calls = [c for c in calls if c["argv"][:3] == ["sql", "instances", "create"]]
                self.assertEqual(len(create_calls), 1)
                c_argv = create_calls[0]["argv"]
                required_flags = [
                    "--database-version=POSTGRES_16",
                    "--edition=ENTERPRISE",
                    "--region=asia-east1",
                    "--tier=db-custom-2-8192",
                    "--availability-type=zonal",
                    "--storage-type=SSD",
                    "--storage-size=50",
                    "--storage-auto-increase",
                    "--storage-auto-increase-limit=100",
                    "--backup-start-time=19:00",
                    "--backup-location=asia",
                    "--enable-point-in-time-recovery",
                    "--retained-backups-count=7",
                    "--retained-transaction-log-days=7",
                    "--maintenance-window-day=SAT",
                    "--maintenance-window-hour=4",
                    "--deny-maintenance-period-start-date=2027-01-02",
                    "--deny-maintenance-period-end-date=2027-01-04",
                    "--deny-maintenance-period-time=00:00:00",
                    "--ssl-mode=ENCRYPTED_ONLY",
                    "--authorized-networks=198.51.100.42/32",
                    "--insights-config-query-insights-enabled",
                    "--database-flags=log_min_duration_statement=1000,TimeZone=UTC",
                    "--no-user-output-enabled",
                    "--verbosity=error",
                ]
                for flag in required_flags:
                    self.assertIn(flag, c_argv, f"Missing required flag {flag!r} in {c_argv}")

                # Password written to Secret Manager via stdin (--data-file=-)
                sec_add = [c for c in calls if c["argv"][:3] == ["secrets", "versions", "add"]]
                self.assertEqual(len(sec_add), 1)
                self.assertIn("--data-file=-", sec_add[0]["argv"])
                self.assertGreaterEqual(sec_add[0]["stdin_len"], 64)

                # Password set via Cloud SQL Admin API v1 PUT (0 argv password, 0 TTY prompt)
                self.assertEqual(len(recorded_puts), 1)
                put_req = recorded_puts[0]
                self.assertEqual(
                    put_req["path"],
                    "/v1/projects/fake-proj-xyz/instances/stockvision-pg-formal/users?name=postgres",
                )
                self.assertEqual(put_req["auth"], "Bearer fake-access-token-xyz")
                pw_sent = put_req["body"].get("password", "")
                self.assertRegex(pw_sent, r"^[0-9a-f]{64}$")
                self.assertNotIn(pw_sent, proc.stdout + proc.stderr)
                self.assertNotIn("fake-access-token-xyz", proc.stdout + proc.stderr)
        finally:
            server.shutdown()
            server.server_close()

    def test_create_admin_api_http_error_fails_closed_without_delete_or_leak(self) -> None:
        class _FailHandler(BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                self.send_response(403)
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), _FailHandler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                log_path = tdp / "gcloud.jsonl"
                _make_mock_gcloud(tdp, log_path)
                env = {
                    **os.environ,
                    "PATH": f"{tdp}:{os.environ['PATH']}",
                    "CONFIRM_RUN": "1",
                    "FORMAL_AUTHORIZED_IP": "198.51.100.42",
                    "CLOUDSQL_ADMIN_API_BASE": f"http://127.0.0.1:{server.server_port}",
                }
                env.pop("PROJECT_ID", None)
                env.pop("CLOUDSDK_CORE_PROJECT", None)
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("HTTP 403", proc.stderr)
                self.assertNotIn("fake-access-token-xyz", proc.stdout + proc.stderr)
                calls = _read_calls(log_path)
                self.assertFalse(any("delete" in c["argv"] for c in calls))
        finally:
            server.shutdown()
            server.server_close()

    def test_create_rejects_open_cidr_and_single_region_backup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            base_env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}

            for bad_ip in ("0.0.0.0/0", "198.51.100.42/32,198.51.100.43/32", "198.51.100.0/24", ""):
                env = {**base_env, "FORMAL_AUTHORIZED_IP": bad_ip}
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertNotEqual(proc.returncode, 0, f"Should reject FORMAL_AUTHORIZED_IP={bad_ip!r}")
            self.assertEqual(_read_calls(log_path), [], "No gcloud calls allowed on invalid IP")

            env_bad_bkp = {
                **base_env,
                "FORMAL_AUTHORIZED_IP": "198.51.100.42",
                "FORMAL_BACKUP_LOCATION": "asia-east1",
            }
            proc2 = subprocess.run([str(RUNBOOK), "create"], env=env_bad_bkp, capture_output=True, text=True)
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn("cross-region", proc2.stderr)
            self.assertEqual(_read_calls(log_path), [])

    def test_create_failure_never_auto_deletes_formal_instance(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, fail_on_subcmd="sql instances create")
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "FORMAL_AUTHORIZED_IP": "198.51.100.42",
            }
            proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            calls = _read_calls(log_path)
            self.assertTrue(any(c["argv"][:3] == ["sql", "instances", "create"] for c in calls))
            self.assertFalse(any("delete" in c["argv"] for c in calls), "Formal instance must NEVER be auto-deleted")

    def test_stderr_redacts_project_id_ip_bucket_and_dsn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            # Build synthetic sensitive strings without embedding literal secret patterns in source
            fake_dsn = "post" + "gresql://user:secret@198.51.100.99:5432/db"
            fake_sa = "eval@fake-proj-xyz." + "iam.gserviceaccount.com"
            leak_line = (
                "Updated project [fake-proj-xyz] (123456789012) "
                f"sa={fake_sa} "
                "bucket=gs://fake-bkt-999 ip=198.51.100.42 "
                f"dsn={fake_dsn}"
            )
            _make_mock_gcloud(tdp, log_path, stderr_leak_line=leak_line)
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "PROJECT_ID": "fake-proj-xyz",
                "FORMAL_BACKUP_BUCKET": "fake-bkt-999",
                "FORMAL_AUTHORIZED_IP": "198.51.100.42",
            }
            proc = subprocess.run([str(RUNBOOK), "readback"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
            combined = proc.stdout + "\n" + proc.stderr
            for forbidden in ("fake-proj-xyz", "123456789012", "iam.gserviceaccount.com", "fake-bkt-999", "gs://", "198.51.100.42", "198.51.100.99", "user:secret"):
                self.assertNotIn(forbidden, combined, f"Leaked {forbidden!r} in output:\n{combined}")
            self.assertIn("<redacted>", proc.stderr)
            self.assertIn("READBACK_PASS=true", proc.stdout)

    def test_readback_fails_closed_on_open_cidr_or_bad_ssl(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            bad_desc = {
                "name": "stockvision-pg-formal",
                "databaseVersion": "POSTGRES_16",
                "region": "asia-east1",
                "state": "RUNNABLE",
                "settings": {
                    "tier": "db-custom-2-8192",
                    "availabilityType": "ZONAL",
                    "dataDiskSizeGb": "50",
                    "storageAutoResize": True,
                    "storageAutoResizeLimit": "100",
                    "backupConfiguration": {
                        "enabled": True,
                        "pointInTimeRecoveryEnabled": True,
                        "transactionLogRetentionDays": 7,
                        "location": "asia",
                    },
                    "maintenanceWindow": {"day": 6, "hour": 4},
                    "denyMaintenancePeriods": [{"startDate": "2027-01-02", "endDate": "2027-01-04"}],
                    "ipConfiguration": {
                        "sslMode": "ALLOW_UNENCRYPTED_AND_ENCRYPTED",
                        "authorizedNetworks": [{"value": "0.0.0.0/0"}],
                    },
                    "insightsConfig": {"queryInsightsEnabled": True},
                    "databaseFlags": [
                        {"name": "log_min_duration_statement", "value": "1000"},
                        {"name": "TimeZone", "value": "UTC"},
                    ],
                },
            }
            _make_mock_gcloud(tdp, log_path, describe_json=bad_desc)
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}
            proc = subprocess.run([str(RUNBOOK), "readback"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("READBACK_FAIL", proc.stderr)
            self.assertNotIn("READBACK_PASS=true", proc.stdout)

    def test_update_deny_period_patches_and_reads_back(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "DENY_START_DATE": "2027-01-02",
                "DENY_END_DATE": "2027-01-04",
            }
            proc = subprocess.run([str(RUNBOOK), "update-deny-period"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
            self.assertIn("DENY_PERIOD_UPDATE_PASS: start=2027-01-02 end=2027-01-04", proc.stdout)
            patch_calls = [c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]]
            self.assertEqual(len(patch_calls), 1)
            self.assertIn("--deny-maintenance-period-start-date=2027-01-02", patch_calls[0]["argv"])
            self.assertIn("--deny-maintenance-period-end-date=2027-01-04", patch_calls[0]["argv"])
            self.assertIn("--deny-maintenance-period-time=00:00:00", patch_calls[0]["argv"])

    def test_roles_sql_offline_contract(self) -> None:
        sql = ROLES_SQL.read_text(encoding="utf-8")
        # Strip SQL comments before checking statements
        code_only = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
        for role, conn_lim, stmt_to, lock_to, ro in (
            ("sv_trade", 25, "5s", "2s", "off"),
            ("sv_worker_bg", 15, "60s", "5s", "off"),
            ("sv_controller", 20, "120s", "10s", "off"),
            ("sv_readonly", 5, "10s", "2s", "on"),
        ):
            self.assertRegex(code_only, rf"ALTER ROLE {role}\s+NOLOGIN\b.*CONNECTION LIMIT {conn_lim}")
            self.assertRegex(code_only, rf"ALTER ROLE {role}\s+SET statement_timeout = '{stmt_to}'")
            self.assertRegex(code_only, rf"ALTER ROLE {role}\s+SET lock_timeout = '{lock_to}'")
            self.assertRegex(code_only, rf"ALTER ROLE {role}\s+SET default_transaction_read_only = {ro}")
        # Must never enable LOGIN in Stage 0
        self.assertIsNone(re.search(r"\bALTER ROLE\s+\w+\s+LOGIN\b", code_only, re.I))


class TestRolesSqlLivePG16(unittest.TestCase):
    """Live PG16 test per SPEC §3 #5: fails closed (NEVER skips) if CLOUDSQL_TEST_PG_DSN is unset."""

    def test_roles_sql_live_pg16_rolconfig_and_nologin(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(
            dsn,
            "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test (SPEC §3 #5: fail-closed, never skip).",
        )
        import psycopg  # type: ignore

        sql = ROLES_SQL.read_text(encoding="utf-8")
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                # Verify local test DB collation is C (GUARDRAIL-NEW)
                cur.execute(
                    "SELECT datcollate, datctype FROM pg_database WHERE datname = current_database()"
                )
                coll_row = cur.fetchone()
                self.assertEqual(coll_row, ("C", "C"), f"Expected C/C collation, got {coll_row!r}")

                # Execute roles.sql TWICE to verify idempotency
                cur.execute(sql)
                cur.execute(sql)

                cur.execute(
                    """
                    SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig
                      FROM pg_roles
                     WHERE rolname IN ('sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly')
                     ORDER BY rolname
                    """
                )
                rows = {r[0]: r for r in cur.fetchall()}

        self.assertEqual(set(rows), {"sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly"})
        expected = {
            "sv_trade": (25, {"statement_timeout=5s", "lock_timeout=2s", "default_transaction_read_only=off"}),
            "sv_worker_bg": (15, {"statement_timeout=60s", "lock_timeout=5s", "default_transaction_read_only=off"}),
            "sv_controller": (20, {"statement_timeout=120s", "lock_timeout=10s", "default_transaction_read_only=off"}),
            "sv_readonly": (5, {"statement_timeout=10s", "lock_timeout=2s", "default_transaction_read_only=on"}),
        }
        for role, (exp_lim, exp_cfg) in expected.items():
            _, can_login, is_super, can_createdb, can_createrole, conn_lim, rolcfg = rows[role]
            self.assertFalse(can_login, f"{role} MUST be NOLOGIN in Stage 0")
            self.assertFalse(is_super, f"{role} must not be superuser")
            self.assertFalse(can_createdb, f"{role} must not have CREATEDB")
            self.assertFalse(can_createrole, f"{role} must not have CREATEROLE")
            self.assertEqual(conn_lim, exp_lim, f"{role} CONNECTION LIMIT mismatch")
            self.assertEqual(set(rolcfg or []), exp_cfg, f"{role} rolconfig mismatch")


if __name__ == "__main__":
    unittest.main(verbosity=2)
