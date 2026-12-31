#!/usr/bin/env python3
"""Unit & live PG16 tests for Card #685 (S0-6 r2) cloudsql_formal_runbook.sh, roles.sql, and p12_secret_scan.ps1."""
from __future__ import annotations

import copy
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

RUNBOOK = CLOUDSQL_DIR / "cloudsql_formal_runbook.sh"
ROLES_SQL = CLOUDSQL_DIR / "roles.sql"
P12_SCAN = REPO_ROOT / "scripts" / "p12_secret_scan.ps1"


def _valid_describe_json() -> dict:
    return {
        "name": "stockvision-pg-formal",
        "databaseVersion": "POSTGRES_16",
        "region": "asia-east1",
        "state": "RUNNABLE",
        "ipAddresses": [{"type": "PRIMARY", "ipAddress": "198.51.100.77"}],
        "settings": {
            "edition": "ENTERPRISE",
            "tier": "db-custom-2-8192",
            "availabilityType": "ZONAL",
            "dataDiskSizeGb": "50",
            "storageAutoResize": True,
            "storageAutoResizeLimit": "100",
            "backupConfiguration": {
                "enabled": True,
                "pointInTimeRecoveryEnabled": True,
                "transactionLogRetentionDays": 7,
                "backupRetentionSettings": {"retainedBackups": 7, "retentionUnit": "COUNT"},
                "location": "asia",
            },
            "maintenanceWindow": {"day": 6, "hour": 4},
            "denyMaintenancePeriods": [{"startDate": "2027-01-02", "endDate": "2027-01-04", "time": "00:00:00"}],
            "connectorEnforcement": "REQUIRED",
            "ipConfiguration": {
                "sslMode": "ENCRYPTED_ONLY",
                "authorizedNetworks": [],
            },
            "insightsConfig": {"queryInsightsEnabled": True},
            "databaseFlags": [
                {"name": "log_min_duration_statement", "value": "1000"},
                {"name": "timezone", "value": "UTC"},
                {"name": "log_error_verbosity", "value": "terse"},
            ],
        },
    }


def _make_mock_gcloud(
    bin_dir: Path,
    log_path: Path,
    *,
    describe_json: dict | None = None,
    fail_on_subcmd: str | None = None,
    stderr_leak_line: str | None = None,
    instance_exists: bool = True,
    has_vault_item: bool = False,
    has_active_ver: bool = False,
    initial_stub_hex: str = "a" * 64,
    describe_error_msg: str | None = None,
    project_value: str = "fake-proj-xyz",
) -> None:
    """Create a deterministic mock `gcloud` binary in bin_dir recording argv, stdin, and env."""
    desc_payload = json.dumps(describe_json or _valid_describe_json())
    state_file = bin_dir / ".mock_state.json"
    state_file.write_text(
        json.dumps(
            {
                "instance_exists": instance_exists,
                "has_vault_item": has_vault_item,
                "has_active_ver": has_active_ver,
                "stub_hex": initial_stub_hex,
            }
        ),
        encoding="utf-8",
    )
    stub = f"""#!{sys.executable}
import json, os, sys
from pathlib import Path

log_path = {str(log_path)!r}
state_path = Path({str(state_file)!r})
fail_on = {fail_on_subcmd!r}
stderr_leak = {stderr_leak_line!r}
desc_json = {desc_payload!r}
describe_err = {describe_error_msg!r}
proj_val = {project_value!r}

state = json.loads(state_path.read_text(encoding="utf-8"))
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

cmd_str = " ".join(argv)
if stderr_leak and not (len(argv) >= 3 and argv[:3] == ["config", "get-value", "project"]):
    sys.stderr.write(stderr_leak + "\\n")

if fail_on and fail_on in cmd_str:
    sys.exit(1)

if len(argv) >= 3 and argv[:3] == ["config", "get-value", "project"]:
    print(proj_val)
    sys.exit(0)

if len(argv) >= 2 and argv[:2] == ["auth", "print-access-token"]:
    print("fake-access-token-xyz")
    sys.exit(0)

if len(argv) >= 2 and argv[0] == "secrets":
    if argv[1] == "describe":
        if state["has_vault_item"]:
            sys.exit(0)
        sys.stderr.write("ERROR: NOT_FOUND: Secret was not found\\n")
        sys.exit(1)
    if argv[1] == "create":
        state["has_vault_item"] = True
        state_path.write_text(json.dumps(state), encoding="utf-8")
        sys.exit(0)
    if len(argv) >= 3 and argv[1] == "versions" and argv[2] == "list":
        if state["has_active_ver"]:
            print("projects/123/secrets/s/versions/1")
        sys.exit(0)
    if len(argv) >= 3 and argv[1] == "versions" and argv[2] == "add":
        state["has_active_ver"] = True
        state["stub_hex"] = stdin_data
        state_path.write_text(json.dumps(state), encoding="utf-8")
        sys.exit(0)
    if len(argv) >= 3 and argv[1] == "versions" and argv[2] == "access":
        sys.stdout.write(state["stub_hex"])
        sys.exit(0)

if len(argv) >= 3 and argv[:3] == ["sql", "instances", "create"]:
    state["instance_exists"] = True
    state_path.write_text(json.dumps(state), encoding="utf-8")
    sys.exit(0)

if len(argv) >= 3 and argv[:3] == ["sql", "instances", "describe"]:
    if describe_err:
        sys.stderr.write(describe_err + "\\n")
        sys.exit(1)
    if not state["instance_exists"]:
        sys.stderr.write("ERROR: HTTPError 404: The Cloud SQL instance does not exist (NOT_FOUND)\\n")
        sys.exit(1)
    if any("--format=value(state)" in a for a in argv):
        print("RUNNABLE")
    elif any("ipAddresses" in a for a in argv):
        print("198.51.100.77")
    else:
        fmt_arg = next((a for a in argv if a.startswith("--format=json(") and a.endswith(")")), None)
        if fmt_arg is not None:
            fields = [f.strip() for f in fmt_arg[len("--format=json("):-1].split(",") if f.strip()]
            full_doc = json.loads(desc_json)
            projected = {{}}
            for path in fields:
                parts = path.split(".")
                cur_src = full_doc
                ok = True
                for part in parts:
                    if isinstance(cur_src, dict) and part in cur_src:
                        cur_src = cur_src[part]
                    else:
                        ok = False
                        break
                if ok:
                    cur_dst = projected
                    for part in parts[:-1]:
                        cur_dst = cur_dst.setdefault(part, {{}})
                    cur_dst[parts[-1]] = cur_src
            print(json.dumps(projected))
        else:
            print(desc_json)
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
        zsh_bin = shutil.which("zsh")
        if zsh_bin:
            zproc = subprocess.run([zsh_bin, "-n", str(RUNBOOK)], capture_output=True, text=True)
            self.assertEqual(zproc.returncode, 0, zproc.stderr)
        src = RUNBOOK.read_text(encoding="utf-8")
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
        self.assertNotIn("sql instances delete", code_only)
        self.assertNotIn("--require-ssl", code_only)
        self.assertNotIn("--prompt-for-password", code_only)
        self.assertNotIn("2>/dev/null", code_only)
        self.assertNotIn("|| true", code_only)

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
            self.assertIn("--deletion-protection", proc.stdout)

    def test_create_refused_without_confirm_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}"}
            env.pop("CONFIRM_RUN", None)
            env.pop("FORMAL_AUTHORIZED_IP", None)
            proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("REFUSED", proc.stderr)
            self.assertEqual(_read_calls(log_path), [])

    def test_create_fresh_flags_async_stdin_password_and_operation_poll(self) -> None:
        recorded_puts: list[dict] = []
        poll_count = {"n": 0}

        class _Handler(BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8")
                recorded_puts.append(
                    {"path": self.path, "auth": self.headers.get("Authorization"), "body": json.loads(raw_body)}
                )
                resp = json.dumps({"name": "op-pwd-1", "status": "PENDING"}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def do_GET(self) -> None:  # noqa: N802
                poll_count["n"] += 1
                status = "DONE" if poll_count["n"] >= 2 else "RUNNING"
                resp = json.dumps({"name": "op-pwd-1", "status": status}).encode("utf-8")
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
                _make_mock_gcloud(tdp, log_path, instance_exists=False, has_vault_item=False, has_active_ver=False)
                env = {
                    **os.environ,
                    "PATH": f"{tdp}:{os.environ['PATH']}",
                    "CONFIRM_RUN": "1",
                    "DENY_START_DATE": "2027-01-02",
                    "DENY_END_DATE": "2027-01-04",
                    "WAIT_POLL_SEC": "0.05",
                    "CLOUDSQL_ADMIN_API_BASE": f"http://127.0.0.1:{server.server_port}",
                }
                env.pop("FORMAL_AUTHORIZED_IP", None)
                env.pop("PROJECT_ID", None)
                env.pop("CLOUDSDK_CORE_PROJECT", None)
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
                self.assertIn("FORMAL_CREATE_OK", proc.stdout)
                self.assertEqual(poll_count["n"], 2, "Must poll Admin API operation until DONE")

                calls = _read_calls(log_path)
                for call in calls:
                    self.assertEqual(call["disable_file_logging"], "true")
                    argv_joined = " ".join(call["argv"])
                    self.assertNotIn("delete", call["argv"])
                    self.assertNotIn("--require-ssl", argv_joined)
                    self.assertNotIn("--prompt-for-password", argv_joined)
                    self.assertNotIn("0.0.0.0/0", argv_joined)
                    self.assertNotIn("--password=", argv_joined)

                create_calls = [c for c in calls if c["argv"][:3] == ["sql", "instances", "create"]]
                self.assertEqual(len(create_calls), 1)
                c_argv = create_calls[0]["argv"]
                for flag in (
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
                    "--connector-enforcement=REQUIRED",
                    "--insights-config-query-insights-enabled",
                    "--database-flags=log_min_duration_statement=1000,timezone=UTC,log_error_verbosity=terse",
                    "--deletion-protection",
                    "--async",
                    "--no-user-output-enabled",
                    "--verbosity=error",
                ):
                    self.assertIn(flag, c_argv, f"Missing flag {flag!r} in {c_argv}")
                # F7 / W-2: create MUST NEVER pass --authorized-networks (no /32!)
                self.assertFalse(
                    any(a.startswith("--authorized-networks") for a in c_argv),
                    f"F7 violation: create MUST NOT pass --authorized-networks: {c_argv}",
                )

                self.assertEqual(len(recorded_puts), 1)
                pw_sent = recorded_puts[0]["body"].get("password", "")
                self.assertRegex(pw_sent, r"^[0-9a-f]{64}$")
                self.assertNotIn(pw_sent, proc.stdout + proc.stderr)
                self.assertNotIn("fake-access-token-xyz", proc.stdout + proc.stderr)
        finally:
            server.shutdown()
            server.server_close()

    def test_f2_create_resume_when_instance_and_secret_already_exist(self) -> None:
        """F2: Re-running `create` after interruption must NOT add secret version or re-create instance, and MUST PUT existing secret."""
        recorded_puts: list[dict] = []
        existing_stub_hex = "deadbeef" * 8

        class _Handler(BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                recorded_puts.append(json.loads(self.rfile.read(length).decode("utf-8")))
                resp = json.dumps({"name": "op-resume", "status": "DONE"}).encode("utf-8")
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
                _make_mock_gcloud(
                    tdp,
                    log_path,
                    instance_exists=True,
                    has_vault_item=True,
                    has_active_ver=True,
                    initial_stub_hex=existing_stub_hex,
                )
                env = {
                    **os.environ,
                    "PATH": f"{tdp}:{os.environ['PATH']}",
                    "CONFIRM_RUN": "1",
                    "CLOUDSQL_ADMIN_API_BASE": f"http://127.0.0.1:{server.server_port}",
                }
                env.pop("FORMAL_AUTHORIZED_IP", None)
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
                calls = _read_calls(log_path)
                self.assertEqual([c for c in calls if c["argv"][:3] == ["secrets", "versions", "add"]], [])
                self.assertEqual([c for c in calls if c["argv"][:3] == ["sql", "instances", "create"]], [])
                self.assertEqual(len(recorded_puts), 1)
                self.assertEqual(recorded_puts[0]["password"], existing_stub_hex)
                self.assertNotIn(existing_stub_hex, proc.stdout + proc.stderr)
        finally:
            server.shutdown()
            server.server_close()

    def test_f2_set_admin_password_standalone_and_operation_error_fails_closed(self) -> None:
        class _ErrOpHandler(BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                _ = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                resp = json.dumps({"name": "op-fail", "status": "PENDING"}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def do_GET(self) -> None:  # noqa: N802
                resp = json.dumps({"name": "op-fail", "status": "DONE", "error": {"errors": [{"code": "ERR"}]}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), _ErrOpHandler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                log_path = tdp / "gcloud.jsonl"
                _make_mock_gcloud(tdp, log_path, has_vault_item=True, has_active_ver=True)
                env = {
                    **os.environ,
                    "PATH": f"{tdp}:{os.environ['PATH']}",
                    "CONFIRM_RUN": "1",
                    "WAIT_POLL_SEC": "0.05",
                    "CLOUDSQL_ADMIN_API_BASE": f"http://127.0.0.1:{server.server_port}",
                }
                proc = subprocess.run([str(RUNBOOK), "set-admin-password"], env=env, capture_output=True, text=True)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("operation failed", proc.stderr)
        finally:
            server.shutdown()
            server.server_close()

    def test_f2_create_fails_closed_on_non_not_found_describe_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(
                tdp,
                log_path,
                instance_exists=False,
                has_vault_item=True,
                has_active_ver=True,
                describe_error_msg="ERROR: PERMISSION_DENIED: forbidden on project [secret-proj-777]",
            )
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
            }
            env.pop("FORMAL_AUTHORIZED_IP", None)
            proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertNotIn("secret-proj-777", proc.stderr)
            self.assertEqual([c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "create"]], [])

    def test_create_rejects_any_authorized_ip_and_single_region_backup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)
            base_env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}

            # F7 / W-2: ANY FORMAL_AUTHORIZED_IP (including /32) MUST be refused in create!
            for bad_ip in ("198.51.100.42", "198.51.100.42/32", "0.0.0.0/0", "198.51.100.42/32,198.51.100.43/32", "198.51.100.0/24"):
                env = {**base_env, "FORMAL_AUTHORIZED_IP": bad_ip}
                proc = subprocess.run([str(RUNBOOK), "create"], env=env, capture_output=True, text=True)
                self.assertNotEqual(proc.returncode, 0, f"Should reject FORMAL_AUTHORIZED_IP={bad_ip!r}")
                self.assertIn("REFUSED", proc.stderr)
            self.assertEqual(_read_calls(log_path), [])

            env_bad_bkp = {**base_env, "FORMAL_BACKUP_LOCATION": "asia-east1"}
            env_bad_bkp.pop("FORMAL_AUTHORIZED_IP", None)
            proc2 = subprocess.run([str(RUNBOOK), "create"], env=env_bad_bkp, capture_output=True, text=True)
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn("cross-region", proc2.stderr)
            self.assertEqual(_read_calls(log_path), [])

    def test_f4_stderr_redacts_project_without_env_and_connection_name_and_projects_path(self) -> None:
        """F4(a): Even with PROJECT_ID and CLOUDSDK_CORE_PROJECT unset, redact project ID, wait cmd, conn name, and projects/ path."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            fake_dsn = "post" + "gresql://user:secret@198.51.100.99:5432/db"
            fake_sa = "eval@unenv-proj-777." + "iam.gserviceaccount.com"
            leak_line = (
                "gcloud beta sql operations wait --project unenv-proj-777 op-999 "
                "conn=unenv-proj-777:asia-east1:stockvision-pg-formal "
                "consumer 'project:unenv-proj-777' "
                "quota failed on project unenv-proj-777 bare literal "
                "resource=projects/other-foreign-proj/instances/x "
                f"(123456789012) sa={fake_sa} bucket=gs://fake-bkt-999 ip=198.51.100.42 dsn={fake_dsn}"
            )
            _make_mock_gcloud(tdp, log_path, stderr_leak_line=leak_line, project_value="unenv-proj-777")
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "DENY_REF_DATE": "2026-12-28",
                "FORMAL_BACKUP_BUCKET": "fake-bkt-999",
                "FORMAL_AUTHORIZED_IP": "198.51.100.42",
            }
            env.pop("PROJECT_ID", None)
            env.pop("CLOUDSDK_CORE_PROJECT", None)
            proc = subprocess.run([str(RUNBOOK), "readback"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
            combined = proc.stdout + "\n" + proc.stderr
            for forbidden in (
                "unenv-proj-777",
                "other-foreign-proj",
                "123456789012",
                "iam.gserviceaccount.com",
                "fake-bkt-999",
                "gs://",
                "198.51.100.42",
                "198.51.100.99",
                "user:secret",
            ):
                self.assertNotIn(forbidden, combined, f"Leaked {forbidden!r} in output:\n{combined}")
            self.assertIn("<redacted>", proc.stderr)
            self.assertIn("READBACK_PASS=true", proc.stdout)

    def _run_readback_with_mutation(self, mutate_fn, extra_env: dict | None = None) -> subprocess.CompletedProcess:
        desc = _valid_describe_json()
        mutate_fn(desc)
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, describe_json=desc)
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "DENY_REF_DATE": "2026-12-28",
                **(extra_env or {}),
            }
            return subprocess.run([str(RUNBOOK), "readback"], env=env, capture_output=True, text=True)

    def test_f3_readback_fails_closed_individually_on_every_bad_field(self) -> None:
        """F3: Each G9 invariant tested in isolation so no single check can be dropped silently."""
        cases = [
            ("expired_deny_2026_11", lambda d: d["settings"].update(denyMaintenancePeriods=[{"startDate": "2026-11-07", "endDate": "2026-11-09", "time": "00:00:00"}])),
            ("empty_deny", lambda d: d["settings"].update(denyMaintenancePeriods=[])),
            ("single_32_authorized_network", lambda d: d["settings"]["ipConfiguration"].update(authorizedNetworks=[{"value": "198.51.100.42/32"}])),
            ("open_cidr_0000_alone", lambda d: d["settings"]["ipConfiguration"].update(authorizedNetworks=[{"value": "0.0.0.0/0"}])),
            ("split_ipv4_0000_1_and_128_1", lambda d: d["settings"]["ipConfiguration"].update(authorizedNetworks=[{"value": "0.0.0.0/1"}, {"value": "128.0.0.0/1"}])),
            ("extra_cf_cidr", lambda d: d["settings"]["ipConfiguration"].update(authorizedNetworks=[{"value": "198.51.100.42/32"}, {"value": "203.0.113.0/24"}])),
            ("non_32_cidr", lambda d: d["settings"]["ipConfiguration"].update(authorizedNetworks=[{"value": "198.51.100.0/24"}])),
            ("connector_enforcement_missing", lambda d: d["settings"].pop("connectorEnforcement", None)),
            ("connector_enforcement_not_required", lambda d: d["settings"].update(connectorEnforcement="NOT_REQUIRED")),
            (
                "connector_enforcement_wrongly_nested_under_ipConfiguration",
                lambda d: (
                    d["settings"].pop("connectorEnforcement", None),
                    d["settings"]["ipConfiguration"].update(connectorEnforcement="REQUIRED"),
                ),
            ),
            ("enterprise_plus_edition", lambda d: d["settings"].update(edition="ENTERPRISE_PLUS")),
            ("retained_backups_365", lambda d: d["settings"]["backupConfiguration"]["backupRetentionSettings"].update(retainedBackups=365)),
            ("bad_ssl_alone", lambda d: d["settings"]["ipConfiguration"].update(sslMode="ALLOW_UNENCRYPTED_AND_ENCRYPTED")),
            ("log_error_verbosity_default", lambda d: d["settings"].update(databaseFlags=[
                {"name": "log_min_duration_statement", "value": "1000"},
                {"name": "timezone", "value": "UTC"},
                {"name": "log_error_verbosity", "value": "default"},
            ])),
            ("log_error_verbosity_missing", lambda d: d["settings"].update(databaseFlags=[
                {"name": "log_min_duration_statement", "value": "1000"},
                {"name": "timezone", "value": "UTC"},
            ])),
        ]
        for label, mut in cases:
            with self.subTest(case=label):
                proc = self._run_readback_with_mutation(mut)
                self.assertNotEqual(proc.returncode, 0, f"Readback MUST fail on {label}")
                self.assertIn("READBACK_FAIL", proc.stderr, f"Missing READBACK_FAIL for {label}")
                self.assertNotIn("READBACK_PASS=true", proc.stdout)

        # Positive W-2/S-C readback prints authorizedNetworks=[] and connectorEnforcement=REQUIRED
        proc_ok = self._run_readback_with_mutation(lambda d: None)
        self.assertEqual(proc_ok.returncode, 0, f"stdout={proc_ok.stdout}\nstderr={proc_ok.stderr}")
        self.assertIn("authorizedNetworks=[]", proc_ok.stdout)
        self.assertIn("connectorEnforcement=REQUIRED", proc_ok.stdout)
        self.assertIn("READBACK_PASS=true", proc_ok.stdout)

    def test_s1_6_update_authorized_ip_clear_mode_and_forbid_readding_32(self) -> None:
        """S1-6 (W-2 / SECURITY_REVIEW S-C): clear mode reads back authorizedNetworks=[] + connectorEnforcement; re-adding /32 is refused."""
        # 1. --clear succeeds when describe returns authorizedNetworks=[] and connectorEnforcement=REQUIRED
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, describe_json=_valid_describe_json())
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}
            env.pop("FORMAL_AUTHORIZED_IP", None)
            env.pop("CLEAR_AUTHORIZED_NETWORKS", None)
            proc = subprocess.run([str(RUNBOOK), "update-authorized-ip", "--clear"], env=env, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
            self.assertIn("AUTHORIZED_IP_CLEAR_PASS: authorizedNetworks=[] connectorEnforcement=REQUIRED", proc.stdout)
            calls = _read_calls(log_path)
            patch_calls = [c for c in calls if c["argv"][:3] == ["sql", "instances", "patch"]]
            self.assertEqual(len(patch_calls), 1)
            self.assertIn("--clear-authorized-networks", patch_calls[0]["argv"])
            self.assertFalse(any(a.startswith("--authorized-networks=") for a in patch_calls[0]["argv"]))

        # 2. CLEAR_AUTHORIZED_NETWORKS=1 + --enforce-connector patches both and verifies connectorEnforcement=REQUIRED
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, describe_json=_valid_describe_json())
            env = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "CLEAR_AUTHORIZED_NETWORKS": "1",
            }
            env.pop("FORMAL_AUTHORIZED_IP", None)
            proc = subprocess.run(
                [str(RUNBOOK), "update-authorized-ip", "--enforce-connector"], env=env, capture_output=True, text=True
            )
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
            calls = _read_calls(log_path)
            patch_calls = [c for c in calls if c["argv"][:3] == ["sql", "instances", "patch"]]
            self.assertEqual(len(patch_calls), 1)
            self.assertIn("--clear-authorized-networks", patch_calls[0]["argv"])
            self.assertIn("--connector-enforcement=REQUIRED", patch_calls[0]["argv"])

        # 3. Fail-closed if readback still shows a lingering /32 after --clear
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            stale = _valid_describe_json()
            stale["settings"]["ipConfiguration"]["authorizedNetworks"] = [{"value": "198.51.100.42/32"}]
            _make_mock_gcloud(tdp, log_path, describe_json=stale)
            env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}
            env.pop("FORMAL_AUTHORIZED_IP", None)
            proc = subprocess.run([str(RUNBOOK), "update-authorized-ip", "--clear"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("AUTH_IP_READBACK_FAIL", proc.stderr)
            self.assertNotIn("AUTHORIZED_IP_CLEAR_PASS", proc.stdout)

        # 4. Fail-closed if --enforce-connector readback shows NOT_REQUIRED or connectorEnforcement wrongly nested under ipConfiguration
        for case_label, mutator in (
            ("not_required", lambda doc: doc["settings"].update(connectorEnforcement="NOT_REQUIRED")),
            (
                "wrongly_nested_under_ipConfiguration",
                lambda doc: (
                    doc["settings"].pop("connectorEnforcement", None),
                    doc["settings"]["ipConfiguration"].update(connectorEnforcement="REQUIRED"),
                ),
            ),
        ):
            with self.subTest(case=case_label), tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                log_path = tdp / "gcloud.jsonl"
                bad_enf = _valid_describe_json()
                mutator(bad_enf)
                _make_mock_gcloud(tdp, log_path, describe_json=bad_enf)
                env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}
                env.pop("FORMAL_AUTHORIZED_IP", None)
                proc = subprocess.run(
                    [str(RUNBOOK), "update-authorized-ip", "--clear", "--enforce-connector"],
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(proc.returncode, 0, f"expected fail for {case_label}")
                self.assertIn("AUTH_IP_READBACK_FAIL", proc.stderr)
                self.assertIn("connectorEnforcement=REQUIRED", proc.stderr)

        # 5. Strictly refuse re-adding /32 (with or without --clear) or omitting --clear -> 0 patch calls
        refusal_cases = [
            ("readd_32_bare", ["update-authorized-ip"], {"FORMAL_AUTHORIZED_IP": "198.51.100.42/32"}),
            ("readd_32_with_clear", ["update-authorized-ip", "--clear"], {"FORMAL_AUTHORIZED_IP": "198.51.100.42/32"}),
            ("missing_clear_flag", ["update-authorized-ip"], {}),
            ("unknown_ip_arg", ["update-authorized-ip", "198.51.100.42/32"], {}),
        ]
        for label, cmd_args, extra_env in refusal_cases:
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as td:
                    tdp = Path(td)
                    log_path = tdp / "gcloud.jsonl"
                    _make_mock_gcloud(tdp, log_path, describe_json=_valid_describe_json())
                    env = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1", **extra_env}
                    if "FORMAL_AUTHORIZED_IP" not in extra_env:
                        env.pop("FORMAL_AUTHORIZED_IP", None)
                    env.pop("CLEAR_AUTHORIZED_NETWORKS", None)
                    proc = subprocess.run([str(RUNBOOK), *cmd_args], env=env, capture_output=True, text=True)
                    self.assertNotEqual(proc.returncode, 0, f"Must refuse {label}")
                    self.assertIn("REFUSED", proc.stderr)
                    self.assertEqual(
                        [c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]],
                        [],
                        f"Must make 0 patch calls on refused {label}",
                    )

    def test_f3_update_deny_period_protects_active_first_weekend(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path)

            # 1. On Sat 2027-01-02 with active deny 2027-01-02..2027-01-04, trying to move to Feb MUST be REFUSED!
            env_strip = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "DENY_REF_DATE": "2027-01-02",
                "DENY_START_DATE": "2027-02-06",
                "DENY_END_DATE": "2027-02-08",
            }
            p_strip = subprocess.run([str(RUNBOOK), "update-deny-period"], env=env_strip, capture_output=True, text=True)
            self.assertNotEqual(p_strip.returncode, 0)
            self.assertIn("REFUSED", p_strip.stderr)
            self.assertEqual([c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]], [])

            # 2. Default computed deny on Sat 2027-01-02 or Sun 2027-01-03 stays 2027-01-02..2027-01-04 (never jumps to Feb mid-weekend!)
            for ref_d in ("2027-01-02", "2027-01-03"):
                env_plan = {**os.environ, "DENY_REF_DATE": ref_d}
                env_plan.pop("DENY_START_DATE", None)
                env_plan.pop("DENY_END_DATE", None)
                p_plan = subprocess.run([str(RUNBOOK), "plan"], env=env_plan, capture_output=True, text=True)
                self.assertEqual(p_plan.returncode, 0)
                self.assertIn("2027-01-02..2027-01-04", p_plan.stdout)

            # 3. Normal non-active update succeeds and reads back
            env_ok = {
                **os.environ,
                "PATH": f"{tdp}:{os.environ['PATH']}",
                "CONFIRM_RUN": "1",
                "DENY_REF_DATE": "2026-12-28",
                "DENY_START_DATE": "2027-01-02",
                "DENY_END_DATE": "2027-01-04",
            }
            p_ok = subprocess.run([str(RUNBOOK), "update-deny-period"], env=env_ok, capture_output=True, text=True)
            self.assertEqual(p_ok.returncode, 0, f"stdout={p_ok.stdout}\nstderr={p_ok.stderr}")
            self.assertIn("DENY_PERIOD_UPDATE_PASS: start=2027-01-02 end=2027-01-04", p_ok.stdout)

    def test_780_unpadded_api_deny_dates_readback_pass_and_expired_still_fails(self) -> None:
        """#780: live Cloud SQL API returns startDate '2027-1-2' (no zero padding); must parse, not silently skip."""
        unpadded = [{"startDate": "2027-1-2", "endDate": "2027-1-4", "time": "00:00:00"}]
        proc = self._run_readback_with_mutation(lambda d: d["settings"].update(denyMaintenancePeriods=unpadded))
        self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")
        self.assertIn("READBACK_PASS=true", proc.stdout)
        self.assertIn("deny_covered=True", proc.stdout)
        expired = [{"startDate": "2026-11-7", "endDate": "2026-11-9", "time": "00:00:00"}]
        proc_exp = self._run_readback_with_mutation(lambda d: d["settings"].update(denyMaintenancePeriods=expired))
        self.assertNotEqual(proc_exp.returncode, 0)
        self.assertIn("does not cover", proc_exp.stderr)

    def test_780_update_deny_period_unpadded_active_period_is_protected_and_readback_matches(self) -> None:
        unpadded = _valid_describe_json()
        unpadded["settings"]["denyMaintenancePeriods"] = [{"startDate": "2027-1-2", "endDate": "2027-1-4", "time": "00:00:00"}]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, describe_json=unpadded)
            base = {**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1"}
            # Active unpadded period on Sat 2027-01-02: moving it to Feb must be REFUSED (was silently skipped).
            p_strip = subprocess.run(
                [str(RUNBOOK), "update-deny-period"],
                env={**base, "DENY_REF_DATE": "2027-01-02", "DENY_START_DATE": "2027-02-06", "DENY_END_DATE": "2027-02-08"},
                capture_output=True, text=True,
            )
            self.assertNotEqual(p_strip.returncode, 0)
            self.assertIn("REFUSED", p_strip.stderr)
            self.assertEqual([c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]], [])
            # Non-active update: padded request vs unpadded API readback must match.
            p_ok = subprocess.run(
                [str(RUNBOOK), "update-deny-period"],
                env={**base, "DENY_REF_DATE": "2026-12-28", "DENY_START_DATE": "2027-01-02", "DENY_END_DATE": "2027-01-04"},
                capture_output=True, text=True,
            )
            self.assertEqual(p_ok.returncode, 0, f"stdout={p_ok.stdout}\nstderr={p_ok.stderr}")
            self.assertIn("DENY_PERIOD_UPDATE_PASS", p_ok.stdout)

    def test_780_update_deny_period_refuses_unparseable_existing_period(self) -> None:
        bad = _valid_describe_json()
        bad["settings"]["denyMaintenancePeriods"] = [{"startDate": "2027/01/02", "endDate": "2027-1-4", "time": "00:00:00"}]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            log_path = tdp / "gcloud.jsonl"
            _make_mock_gcloud(tdp, log_path, describe_json=bad)
            p = subprocess.run(
                [str(RUNBOOK), "update-deny-period"],
                env={**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1",
                     "DENY_REF_DATE": "2026-12-28", "DENY_START_DATE": "2027-01-02", "DENY_END_DATE": "2027-01-04"},
                capture_output=True, text=True,
            )
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("REFUSED", p.stderr)
            self.assertEqual([c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]], [])

    def test_780_cr_nits_strict_dates_and_unparseable_diagnostic(self) -> None:
        # Nit-1: compact / week / unpadded request dates are rejected before any gcloud call
        for bad in ("20270102", "2027-W01-6", "2027-1-2"):
            with self.subTest(bad=bad):
                with tempfile.TemporaryDirectory() as td:
                    tdp = Path(td)
                    log_path = tdp / "gcloud.jsonl"
                    _make_mock_gcloud(tdp, log_path)
                    p = subprocess.run(
                        [str(RUNBOOK), "update-deny-period"],
                        env={**os.environ, "PATH": f"{tdp}:{os.environ['PATH']}", "CONFIRM_RUN": "1",
                             "DENY_REF_DATE": "2026-12-28", "DENY_START_DATE": bad, "DENY_END_DATE": "2027-01-04"},
                        capture_output=True, text=True,
                    )
                    self.assertNotEqual(p.returncode, 0)
                    self.assertIn("Invalid deny maintenance dates", p.stderr)
                    self.assertEqual([c for c in _read_calls(log_path) if c["argv"][:3] == ["sql", "instances", "patch"]], [])
        # CR r2: verdict must not depend on period order
        good = {"startDate": "2027-1-2", "endDate": "2027-1-4", "time": "00:00:00"}
        badp = {"startDate": "11-01", "endDate": "11-03", "time": "00:00:00"}
        for label, periods in (("bad_first", [badp, good]), ("good_first", [good, badp])):
            with self.subTest(order=label):
                proc = self._run_readback_with_mutation(lambda d, periods=periods: d["settings"].update(denyMaintenancePeriods=periods))
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("unparseable", proc.stderr)
        # Nit-2/3: non-ASCII digits and huge years are unparseable -> explicit diagnostic, FAIL (no traceback)
        for bad in ("\uff12\uff10\uff12\uff17-1-2", "99999999999-1-2"):
            with self.subTest(bad=bad):
                proc = self._run_readback_with_mutation(
                    lambda d, bad=bad: d["settings"].update(denyMaintenancePeriods=[{"startDate": bad, "endDate": "2027-1-4", "time": "00:00:00"}])
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("unparseable", proc.stderr)
                self.assertNotIn("Traceback", proc.stderr)

    def test_f4_create_db_psycopg_error_redacts_ip_and_omits_traceback(self) -> None:
        # Inject deterministic psycopg stub so this test runs cleanly in CI even without psycopg installed
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            (tdp / "psycopg.py").write_text(
                "def connect(*args, **kwargs):\n"
                "    raise RuntimeError('connection to server at \"198.51.100.77\", port 5432 failed: FATAL: supersecretpass')\n",
                encoding="utf-8",
            )
            fake_bad_dsn = "post" + "gresql://nouser:supersecretpass@198.51.100.77:5432/postgres"
            prev_pp = os.environ.get("PYTHONPATH", "")
            env = {
                **os.environ,
                "PYTHONPATH": f"{tdp}:{prev_pp}" if prev_pp else str(tdp),
                "PG_VENV_PY": sys.executable,
                "CONFIRM_RUN": "1",
                "CLOUDSQL_FORMAL_DB": "s06_fail_test",
                "PG_ADMIN_DSN": fake_bad_dsn,
            }
            proc = subprocess.run([str(RUNBOOK), "readback-db"], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            combined = proc.stdout + "\n" + proc.stderr
            self.assertNotIn("supersecretpass", combined)
            self.assertNotIn("198.51.100.77", combined)
            self.assertNotIn("Traceback", combined)
            self.assertIn("<redacted>", proc.stderr)

    def test_f1_roles_sql_offline_contract_has_no_alter_nosuperuser(self) -> None:
        sql = ROLES_SQL.read_text(encoding="utf-8")
        code_only = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
        # F1: ALTER ROLE MUST NOT contain NOSUPERUSER (Cloud SQL cloudsqlsuperuser compatibility)
        self.assertIsNone(re.search(r"\bALTER ROLE\b[^\n;]*\bNOSUPERUSER\b", code_only, re.I))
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
        self.assertIsNone(re.search(r"\bALTER ROLE\s+\w+\s+LOGIN\b", code_only, re.I))

    def test_sa_p12_secret_scan_postgres_dsn_positive_and_negative(self) -> None:
        """SA Supplement #1: p12_secret_scan.ps1 MUST reject postgres:// with password and allow passwordless/placeholder."""
        pwsh = shutil.which("pwsh")
        self.assertIsNotNone(pwsh, "pwsh is required to verify scripts/p12_secret_scan.ps1")

        # Negative case (passwordless DSN + placeholder) -> PASS
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "clean_repo"
            repo.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            (repo / "safe.txt").write_text(
                "local_only=" + "post" + "gresql://localuser@127.0.0.1:5432/db\n"
                "doc=" + "post" + "gres://user:placeholder@host:5432/db\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "add", "safe.txt"], cwd=repo, check=True)
            p_ok = subprocess.run([pwsh, "-NoProfile", "-File", str(P12_SCAN), "-Root", str(repo)], capture_output=True, text=True)
            self.assertEqual(p_ok.returncode, 0, f"Expected PASS on safe DSNs:\n{p_ok.stdout}\n{p_ok.stderr}")

        # Positive case (DSN with real-looking password) -> FAIL with postgres_dsn_with_password
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "dirty_repo"
            repo.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            (repo / "leak.txt").write_text(
                "db=" + "post" + "gresql://admin:s3cr3tP4ss99@10.20.30.40:5432/prod\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "add", "leak.txt"], cwd=repo, check=True)
            p_bad = subprocess.run([pwsh, "-NoProfile", "-File", str(P12_SCAN), "-Root", str(repo)], capture_output=True, text=True)
            self.assertNotEqual(p_bad.returncode, 0, "Expected p12_secret_scan.ps1 to FAIL on password-bearing PG DSN")
            self.assertIn("postgres_dsn_with_password", p_bad.stdout + p_bad.stderr)


@_live_pg
class TestRolesSqlLivePG16(unittest.TestCase):
    """Live PG16 test per SPEC §3 #5: fails closed (NEVER skips) if CLOUDSQL_TEST_PG_DSN is unset."""

    def test_f1_f3_roles_sql_and_create_db_as_non_superuser_cloudsql_admin(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(
            dsn,
            "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test (SPEC §3 #5: fail-closed, never skip).",
        )
        import psycopg  # type: ignore

        admin_role = "s06_cloudsql_nonsuper_admin"
        admin_pw = "s06_local_test_pw_99"
        test_db = "s06_r2_nonsuper_db"
        sql = ROLES_SQL.read_text(encoding="utf-8")

        with psycopg.connect(dsn, autocommit=True) as super_conn:
            info = super_conn.info
            host = info.host or "127.0.0.1"
            port = info.port or 5432
            with super_conn.cursor() as cur:
                cur.execute(f'DROP DATABASE IF EXISTS "{test_db}"')
                for r in ("sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly", admin_role):
                    cur.execute(f'DROP ROLE IF EXISTS "{r}"')
                # Simulate Cloud SQL's `postgres` (cloudsqlsuperuser): CREATEROLE CREATEDB NOSUPERUSER!
                cur.execute(
                    psycopg.sql.SQL("CREATE ROLE {} LOGIN CREATEROLE CREATEDB NOSUPERUSER PASSWORD {}").format(
                        psycopg.sql.Identifier(admin_role),
                        psycopg.sql.Literal(admin_pw),
                    )
                )

        nonsuper_dsn = f"host={host} port={port} user={admin_role} password={admin_pw} dbname=postgres"
        try:
            # 1. Verify non-superuser actually has rolsuper=False and runs roles.sql TWICE with rc=0
            with psycopg.connect(nonsuper_dsn, autocommit=True) as ns_conn:
                with ns_conn.cursor() as cur:
                    cur.execute("SELECT rolsuper, rolcreaterole, rolcreatedb FROM pg_roles WHERE rolname = current_user")
                    self.assertEqual(cur.fetchone(), (False, True, True))
                    cur.execute(sql)
                    cur.execute(sql)

            # 2. Run `cloudsql_formal_runbook.sh create-db` (APPLY_ROLES=1) + `readback-db` AS non-superuser!
            env = {
                **os.environ,
                "CONFIRM_RUN": "1",
                "APPLY_ROLES": "1",
                "CLOUDSQL_FORMAL_DB": test_db,
                "PG_ADMIN_DSN": nonsuper_dsn,
            }
            p_create = subprocess.run([str(RUNBOOK), "create-db"], env=env, capture_output=True, text=True)
            self.assertEqual(p_create.returncode, 0, f"stdout={p_create.stdout}\nstderr={p_create.stderr}")
            self.assertIn("CREATE_DB_READBACK_PASS=true", p_create.stdout)
            self.assertIn("roles_readback=PASS", p_create.stdout)
            self.assertIn("timezone=UTC", p_create.stdout)

            p_rb = subprocess.run([str(RUNBOOK), "readback-db"], env=env, capture_output=True, text=True)
            self.assertEqual(p_rb.returncode, 0, f"stdout={p_rb.stdout}\nstderr={p_rb.stderr}")
            self.assertIn("DB_READBACK_PASS=true", p_rb.stdout)
            self.assertIn("roles_readback=PASS", p_rb.stdout)
        finally:
            with psycopg.connect(dsn, autocommit=True) as super_conn:
                with super_conn.cursor() as cur:
                    cur.execute(f'DROP DATABASE IF EXISTS "{test_db}"')
                    for r in ("sv_trade", "sv_worker_bg", "sv_controller", "sv_readonly", admin_role):
                        cur.execute(f'DROP ROLE IF EXISTS "{r}"')


if __name__ == "__main__":
    unittest.main(verbosity=2)
