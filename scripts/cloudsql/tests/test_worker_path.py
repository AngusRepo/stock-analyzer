#!/usr/bin/env python3
"""100% offline unit, failure-mode, secret-leak, and reverse mutation tests for Card #978.

Source SPEC: `output/cloudsql-worker-path-20261226/SPEC.md`
Target CLI : `scripts/cloudsql/worker_path.py`

Invariants:
  - ZERO real cloud calls, ZERO real network calls, ZERO real login tools
    (real `subprocess.run` and `urllib.request.urlopen` are blocked globally in tests).
  - Covers ALL 6 subcommands (`plan`, `prepare`, `open`, `connect`, `close`, `rotate`),
    ALL 8 SPEC rules, every failure/timeout/interrupt mode, canary zero-leak scanning,
    and 9 explicit reverse/mutation tests proving each guard turns RED when weakened.
"""
from __future__ import annotations

import contextlib
import copy
import datetime as dt
import io
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import urllib.parse
import urllib.request

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import formal_pg_conn as fpc  # noqa: E402
import worker_path as wp  # noqa: E402

# ---------------------------------------------------------------------------
# Synthetic Test Fixtures & Canary Secrets (ZERO real secrets/IPs/project IDs)
# ---------------------------------------------------------------------------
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

CANARY_ADMIN_PASS = "CANARY-ADMIN-PW-978-kL9!mQ2"
CANARY_WORKER_PASS = "CANARY-WORKER-PW-978-zR4@pV8"
CANARY_PROJECT = "canary-gcp-proj-978"
CANARY_PUBLIC_IP = "198.51.100.88"
CANARY_CONN_NAME = f"{CANARY_PROJECT}:asia-east1:stockvision-pg-formal"
CANARY_CF_ACCOUNT = "a1b2c3d4e5f60718293a4b5c6d7e8f90"
CANARY_CF_TOKEN = "canary_cf_api_tok_978_XYZ987654321"
CANARY_PRIV_KEY_LINE = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwCANARYKEY978"
CANARY_PRIV_KEY_PEM = (
    "-----BEGIN RSA PRIVATE KEY-----\n"
    f"{CANARY_PRIV_KEY_LINE}\n"
    "-----END RSA PRIVATE KEY-----\n"
)
CANARY_CLIENT_CERT_PEM = (
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8ACANARYCERT978\n"
    "-----END CERTIFICATE-----\n"
)
CANARY_SERVER_CA_PEM = (
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8ACANARYCA978\n"
    "-----END CERTIFICATE-----\n"
)
CANARY_DISCORD_WEBHOOK = (
    "https://discord.com/api/" + "webhooks/9789789789/" + "canaryWebhookToken978XYZ"
)

SAMPLE_CF_IPV4_CIDRS = (
    "173.245.48.0/20",
    "103.21.244.0/22",
    "103.22.200.0/22",
    "104.16.0.0/13",
)
FIXED_NOW = dt.datetime(2026, 12, 26, 12, 0, 0, tzinfo=dt.timezone.utc)


def _clean_env(**extra: str) -> dict[str, str]:
    base = {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}
    base.update(extra)
    return base


def _canary_needles() -> list[str]:
    return [
        CANARY_ADMIN_PASS,
        urllib.parse.quote(CANARY_ADMIN_PASS, safe=""),
        CANARY_WORKER_PASS,
        urllib.parse.quote(CANARY_WORKER_PASS, safe=""),
        CANARY_PROJECT,
        CANARY_PUBLIC_IP,
        CANARY_CONN_NAME,
        CANARY_CF_ACCOUNT,
        CANARY_CF_TOKEN,
        CANARY_PRIV_KEY_LINE,
        "BEGIN RSA PRIVATE KEY",
        CANARY_DISCORD_WEBHOOK,
        "canaryWebhookToken978XYZ",
    ]


def _base_instance_doc(
    *,
    ssl_mode: str = "ENCRYPTED_ONLY",
    connector_enforcement: str = "REQUIRED",
    authorized_networks: list[dict[str, str]] | None = None,
    settings_version: str = "12",
) -> dict[str, Any]:
    return {
        "name": "stockvision-pg-formal",
        "project": CANARY_PROJECT,
        "connectionName": CANARY_CONN_NAME,
        "state": "RUNNABLE",
        "databaseVersion": "POSTGRES_16",
        "region": "asia-east1",
        "ipAddresses": [{"type": "PRIMARY", "ipAddress": CANARY_PUBLIC_IP}],
        "serverCaCert": {
            "cert": CANARY_SERVER_CA_PEM,
            "expirationTime": "2036-12-26T00:00:00Z",
        },
        "settings": {
            "settingsVersion": settings_version,
            "tier": "db-custom-2-8192",
            "edition": "ENTERPRISE",
            "availabilityType": "ZONAL",
            "dataDiskSizeGb": "50",
            "dataDiskType": "PD_SSD",
            "storageAutoResize": True,
            "storageAutoResizeLimit": "100",
            "deletionProtectionEnabled": True,
            "backupConfiguration": {
                "enabled": True,
                "startTime": "19:00",
                "location": "asia",
                "pointInTimeRecoveryEnabled": True,
                "transactionLogRetentionDays": 7,
                "backupRetentionSettings": {"retainedBackups": 7, "retentionUnit": "COUNT"},
            },
            "maintenanceWindow": {"day": 6, "hour": 4},
            "denyMaintenancePeriods": [
                {"startDate": "2027-01-02", "endDate": "2027-01-04", "time": "00:00:00"}
            ],
            "databaseFlags": [
                {"name": "log_min_duration_statement", "value": "1000"},
                {"name": "timezone", "value": "UTC"},
            ],
            "insightsConfig": {"queryInsightsEnabled": True},
            "ipConfiguration": {
                "ipv4Enabled": True,
                "sslMode": ssl_mode,
                "connectorEnforcement": connector_enforcement,
                "authorizedNetworks": list(authorized_networks or []),
            },
        },
    }


# ---------------------------------------------------------------------------
# Stateful Offline Test Doubles (Fake Gcloud, Fake Cloudflare API, Fake PG)
# ---------------------------------------------------------------------------
class _FakeCloudSqlEnv:
    """In-memory fake Cloud SQL + Secret Manager backing `gcloud` calls."""

    def __init__(self, instance_doc: dict[str, Any] | None = None) -> None:
        self.instance = copy.deepcopy(instance_doc or _base_instance_doc())
        self.certs: dict[str, dict[str, Any]] = {}
        self.revoked_certs: list[str] = []
        self.calls: list[list[str]] = []
        self.patch_calls: list[list[str]] = []
        self.secrets: dict[str, str] = {
            fpc.FORMAL_ADMIN_PASS_SECRET: CANARY_ADMIN_PASS,
            "stockvision-pg-formal-sv-trade-pass": CANARY_WORKER_PASS,
            "stockvision-pg-formal-sv-worker-bg-pass": CANARY_WORKER_PASS,
        }
        self.next_cert_expiry = "2027-06-26T00:00:00Z"
        self.on_patch_hook: Any = None
        self.on_describe_hook: Any = None
        self.fail_close_patch = False
        self.fail_open_patch_with: Exception | None = None
        self.close_patch_attempts = 0
        self.timeline: list[str] = []

    def gcloud_runner(self, args: list[str], label: str, timeout: float) -> str:
        self.calls.append(list(args))

        if args[:3] == ["secrets", "versions", "access"]:
            sec_arg = [a for a in args if a.startswith("--secret=")][0]
            sec_name = sec_arg.split("=", 1)[1]
            if sec_name not in self.secrets:
                raise wp.WorkerPathError(f"gcloud {label} failed rc=1", exit_code=wp.EXIT_ERROR)
            return self.secrets[sec_name] + "\n"

        if args[:3] == ["sql", "instances", "describe"]:
            if self.on_describe_hook is not None:
                self.on_describe_hook(self)
            return json.dumps(self.instance)

        if args[:3] == ["sql", "instances", "patch"]:
            self.patch_calls.append(list(args))
            is_close = "--clear-authorized-networks" in args
            if is_close:
                self.close_patch_attempts += 1
                self.timeline.append("gcloud:close_patch")
                if self.fail_close_patch:
                    raise wp.WorkerPathError(
                        f"gcloud close failed project={CANARY_PROJECT} ip={CANARY_PUBLIC_IP}",
                        exit_code=wp.EXIT_ERROR,
                    )
            else:
                self.timeline.append("gcloud:open_patch")
                if self.fail_open_patch_with is not None:
                    exc = self.fail_open_patch_with
                    self.fail_open_patch_with = None
                    raise exc

            ip_cfg = self.instance["settings"]["ipConfiguration"]
            for tok in args:
                if tok.startswith("--ssl-mode="):
                    ip_cfg["sslMode"] = tok.split("=", 1)[1]
                elif tok.startswith("--connector-enforcement="):
                    ip_cfg["connectorEnforcement"] = tok.split("=", 1)[1]
                elif tok == "--clear-authorized-networks":
                    ip_cfg["authorizedNetworks"] = []
                elif tok.startswith("--authorized-networks="):
                    raw_nets = tok.split("=", 1)[1]
                    ip_cfg["authorizedNetworks"] = [
                        {"value": c.strip(), "kind": "sql#aclEntry"}
                        for c in raw_nets.split(",")
                        if c.strip()
                    ]
            # Bump settingsVersion monotonically just like real Cloud SQL API.
            cur_v = int(str(self.instance["settings"].get("settingsVersion", "1")))
            self.instance["settings"]["settingsVersion"] = str(cur_v + 1)

            if self.on_patch_hook is not None:
                self.on_patch_hook(self, args, is_close)
            return ""

        if args[:4] == ["sql", "ssl", "client-certs", "create"]:
            cn = args[4]
            key_file = Path(args[5])
            key_file.write_text(CANARY_PRIV_KEY_PEM, encoding="utf-8")
            os.chmod(key_file, 0o600)
            self.certs[cn] = {
                "commonName": cn,
                "cert": CANARY_CLIENT_CERT_PEM,
                "expirationTime": self.next_cert_expiry,
                "sha1Fingerprint": f"fp-{cn}",
            }
            self.timeline.append(f"gcloud:cert_create:{cn}")
            return ""

        if args[:4] == ["sql", "ssl", "client-certs", "describe"]:
            cn = args[4]
            if cn not in self.certs:
                raise wp.WorkerPathError("cert not found", exit_code=wp.EXIT_ERROR)
            return json.dumps(self.certs[cn])

        if args[:4] == ["sql", "ssl", "client-certs", "delete"]:
            cn = args[4]
            self.certs.pop(cn, None)
            self.revoked_certs.append(cn)
            self.timeline.append(f"gcloud:cert_delete:{cn}")
            return ""

        raise wp.WorkerPathError(f"unexpected fake gcloud args: {args}", exit_code=wp.EXIT_ERROR)


class _FakeCloudflareApi:
    """In-memory fake Cloudflare v4 REST API + Wrangler double."""

    def __init__(self) -> None:
        self.mtls_certs: dict[str, dict[str, Any]] = {}
        self.hyperdrives: dict[str, dict[str, Any]] = {}
        self.workers: set[str] = set()
        self.kv_store: dict[tuple[str, str], str] = {}
        self.requests: list[dict[str, Any]] = []
        self.wrangler_calls: list[dict[str, Any]] = []
        self.delete_1476_countdown: dict[str, int] = {}
        self.force_hd_caching_enabled = False
        self.force_hd_bad_sslmode: str | None = None
        self.force_worker_residue = False
        self.fail_probe_worker_query = False
        self.timeline: list[str] = []
        self._seq = 0

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}-{self._seq:04d}"

    def http_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float
    ) -> tuple[int, str]:
        body_str = body.decode("utf-8", errors="replace") if body is not None else ""
        self.requests.append(
            {"method": method, "url": url, "headers": dict(headers), "body": body_str}
        )
        parsed = urllib.parse.urlparse(url)
        path = parsed.path

        # mTLS certificates
        if method == "POST" and path.endswith("/mtls_certificates"):
            data = json.loads(body_str)
            cid = self._next_id("cf-ca" if data.get("ca") else "cf-client")
            self.mtls_certs[cid] = {"id": cid, "name": data["name"], "ca": bool(data.get("ca"))}
            self.timeline.append(f"cf:upload_cert:{cid}")
            return 200, json.dumps({"success": True, "result": self.mtls_certs[cid], "errors": []})

        if method == "DELETE" and "/mtls_certificates/" in path:
            cid = path.rsplit("/", 1)[-1]
            rem = self.delete_1476_countdown.get(cid, 0)
            if rem != 0:
                if rem > 0:
                    self.delete_1476_countdown[cid] = rem - 1
                self.timeline.append(f"cf:delete_cert_1476:{cid}")
                return 400, json.dumps(
                    {
                        "success": False,
                        "result": None,
                        "errors": [{"code": 1476, "message": "Certificate is still in use"}],
                    }
                )
            if cid not in self.mtls_certs:
                return 404, json.dumps({"success": False, "errors": [{"code": 1000, "message": "not found"}]})
            del self.mtls_certs[cid]
            self.timeline.append(f"cf:delete_cert_ok:{cid}")
            return 200, json.dumps({"success": True, "result": {"id": cid}, "errors": []})

        # Hyperdrive configs
        if method == "POST" and path.endswith("/hyperdrive/configs"):
            data = json.loads(body_str)
            hid = self._next_id("hd")
            rec = {
                "id": hid,
                "name": data["name"],
                "origin": {k: v for k, v in data["origin"].items() if k != "password"},
                "caching": copy.deepcopy(data["caching"]),
                "mtls": copy.deepcopy(data["mtls"]),
            }
            if self.force_hd_caching_enabled:
                rec["caching"]["disabled"] = False
            if self.force_hd_bad_sslmode is not None:
                rec["mtls"]["sslmode"] = self.force_hd_bad_sslmode
            self.hyperdrives[hid] = rec
            self.timeline.append(f"cf:create_hd:{hid}")
            return 200, json.dumps({"success": True, "result": rec, "errors": []})

        if method == "GET" and "/hyperdrive/configs/" in path:
            hid = path.rsplit("/", 1)[-1]
            if hid not in self.hyperdrives:
                return 404, json.dumps({"success": False, "errors": [{"code": 404, "message": "not found"}]})
            return 200, json.dumps({"success": True, "result": self.hyperdrives[hid], "errors": []})

        if method == "PATCH" and "/hyperdrive/configs/" in path:
            hid = path.rsplit("/", 1)[-1]
            if hid not in self.hyperdrives:
                return 404, json.dumps({"success": False, "errors": [{"code": 404, "message": "not found"}]})
            data = json.loads(body_str)
            self.hyperdrives[hid]["caching"] = copy.deepcopy(data["caching"])
            self.hyperdrives[hid]["mtls"] = copy.deepcopy(data["mtls"])
            self.timeline.append(f"cf:patch_hd:{hid}:{data['mtls']['mtls_certificate_id']}")
            return 200, json.dumps({"success": True, "result": self.hyperdrives[hid], "errors": []})

        if method == "DELETE" and "/hyperdrive/configs/" in path:
            hid = path.rsplit("/", 1)[-1]
            self.hyperdrives.pop(hid, None)
            self.timeline.append(f"cf:delete_hd:{hid}")
            return 200, json.dumps({"success": True, "result": {"id": hid}, "errors": []})

        # Workers scripts
        if method == "GET" and path.endswith("/workers/scripts"):
            return 200, json.dumps(
                {"success": True, "result": [{"id": w} for w in sorted(self.workers)], "errors": []}
            )

        if method == "DELETE" and "/workers/scripts/" in path:
            wname = path.rsplit("/", 1)[-1]
            if not self.force_worker_residue:
                self.workers.discard(wname)
            self.timeline.append(f"cf:delete_worker:{wname}")
            return 200, json.dumps({"success": True, "result": {}, "errors": []})

        # KV namespace put
        if method == "PUT" and "/storage/kv/namespaces/" in path:
            parts = path.split("/")
            ns_idx = parts.index("namespaces") + 1
            ns_id = parts[ns_idx]
            key = urllib.parse.unquote(parts[-1])
            self.kv_store[(ns_id, key)] = body_str
            return 200, json.dumps({"success": True, "result": {}, "errors": []})

        return 404, json.dumps({"success": False, "errors": [{"code": 404, "message": f"unhandled {method} {path}"}]})

    def wrangler_runner(
        self, args: list[str], stdin_text: str | None, cwd: Path | None, timeout: float
    ) -> tuple[int, str, str]:
        self.wrangler_calls.append({"args": list(args), "has_stdin": stdin_text is not None})
        if args and args[0] == "deploy":
            cfg = Path(args[2])
            txt = cfg.read_text(encoding="utf-8")
            name = [ln.split("=", 1)[1].strip().strip('"') for ln in txt.splitlines() if ln.startswith("name =")][0]
            self.workers.add(name)
            self.timeline.append(f"wrangler:deploy:{name}")
            return 0, f"Published https://{name}.example-test.workers.dev\n", ""
        if args[:2] == ["secret", "put"]:
            self.timeline.append("wrangler:secret_put")
            return 0, "Success\n", ""
        return 1, "", "unsupported wrangler command"

    def probe_worker_http_check(self, url: str, token: str, timeout: float) -> tuple[int, str]:
        self.timeline.append("probe_worker:query")
        if self.fail_probe_worker_query:
            return 500, json.dumps({"ok": False, "error": "query_failed"})
        return 200, json.dumps({"ok": True, "result": 1})


class _FakePgCursor:
    def __init__(self, conn: _FakePgConnection) -> None:
        self._conn = conn
        self._next_row: Any = None
        self._next_rows: list[Any] = []

    def __enter__(self) -> _FakePgCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed_sql.append((sql, params))
        s = sql.strip()
        if "SHOW max_connections" in s or "current_setting('max_connections')" in s:
            self._next_row = (wp.FORMAL_DB, "postgres", self._conn.max_connections)
        elif "FROM pg_roles WHERE rolname" in s and "rolcanlogin" not in s:
            role = str(params[0])
            self._next_row = self._conn.roles.get(role)
        elif "FROM pg_auth_members" in s:
            role = str(params[0])
            self._next_rows = [(m,) for m in self._conn.memberships.get(role, ())]
        elif "FROM pg_namespace n JOIN pg_roles" in s:
            role = str(params[0])
            self._next_row = (self._conn.owned_schemas.get(role, 0),)
        elif "FROM pg_class c JOIN pg_roles" in s:
            role = str(params[0])
            self._next_row = (self._conn.owned_tables.get(role, 0),)
        elif "FROM pg_roles WHERE rolname" in s and "rolcanlogin" in s:
            role = str(params[0])
            limit = self._conn.role_limits.get(role, 25)
            self._next_row = (True, False, False, False, limit)
        elif "FROM pg_namespace WHERE nspname" in s:
            self._next_row = (1,)
        elif s == "SELECT 1":
            self._next_row = (1,)
        elif "ALTER ROLE" in s and params and len(params) == 3:
            role, limit, _pw = params
            self._conn.role_limits[str(role)] = int(limit)

    def fetchone(self) -> Any:
        return self._next_row

    def fetchall(self) -> list[Any]:
        return list(self._next_rows)


class _FakePgConnection:
    def __init__(self, *, max_connections: int = 200) -> None:
        self.max_connections = max_connections
        self.roles: dict[str, tuple[Any, ...]] = {
            "sv_trade": ("sv_trade", False, False, False, False),
            "sv_worker_bg": ("sv_worker_bg", False, False, False, False),
        }
        self.role_limits: dict[str, int] = {"sv_trade": 25, "sv_worker_bg": 15}
        self.memberships: dict[str, tuple[str, ...]] = {}
        self.owned_schemas: dict[str, int] = {}
        self.owned_tables: dict[str, int] = {}
        self.executed_sql: list[tuple[str, Any]] = []
        self.committed = False

    def __enter__(self) -> _FakePgConnection:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.committed = True


def _make_direct_pg_probe(cloudsql: _FakeCloudSqlEnv, *, valid_password: str = CANARY_WORKER_PASS):
    """Simulates Cloud SQL SSL + authorizedNetworks + password enforcement strictly offline."""

    def _probe(
        *,
        host: str,
        port: int,
        dbname: str,
        user: str,
        password: str,
        server_ca_pem: str,
        client_cert_pem: str | None = None,
        client_key_pem: str | None = None,
        timeout_sec: int = 10,
    ) -> int:
        ip_cfg = cloudsql.instance["settings"]["ipConfiguration"]
        nets = ip_cfg.get("authorizedNetworks") or []
        conn_enf = ip_cfg.get("connectorEnforcement")
        ssl_mode = ip_cfg.get("sslMode")
        if conn_enf == "REQUIRED" or not nets:
            raise ConnectionRefusedError("connection refused: connector enforcement REQUIRED and authorizedNetworks empty")
        if ssl_mode == wp.TARGET_SSL_MODE and (not client_cert_pem or not client_key_pem):
            raise RuntimeError("FATAL: connection requires a valid client certificate")
        if password != valid_password:
            raise RuntimeError("FATAL: password authentication failed for user (28P01)")
        return 1

    return _probe


def _make_cf_ips_http_get(cidrs: tuple[str, ...] = SAMPLE_CF_IPV4_CIDRS):
    def _get(url: str, timeout: float) -> tuple[int, str]:
        if url == wp.CF_IPS_API_URL:
            return 200, json.dumps({"success": True, "result": {"ipv4_cidrs": list(cidrs)}})
        return 200, "\n".join(cidrs) + "\n"

    return _get


def _make_runtime(
    cloudsql: _FakeCloudSqlEnv,
    cf_api: _FakeCloudflareApi,
    pg_conn: _FakePgConnection | None = None,
    *,
    cf_cidrs: tuple[str, ...] = SAMPLE_CF_IPV4_CIDRS,
    now: dt.datetime = FIXED_NOW,
) -> wp.WorkerPathRuntime:
    conn_obj = pg_conn or _FakePgConnection()
    return wp.WorkerPathRuntime(
        gcloud_runner=cloudsql.gcloud_runner,
        wrangler_runner=cf_api.wrangler_runner,
        http_get=_make_cf_ips_http_get(cf_cidrs),
        cf_http_request=cf_api.http_request,
        direct_pg_probe=_make_direct_pg_probe(cloudsql),
        controller_connector_probe=lambda: 1,
        m1c_connector_probe=lambda: 1,
        probe_worker_http_check=cf_api.probe_worker_http_check,
        formal_resolver=lambda inst, db, port: {
            "host": fpc.FORMAL_PROXY_HOST,
            "port": port,
            "user": fpc.FORMAL_ADMIN_USER,
            "password": CANARY_ADMIN_PASS,
            "dbname": db,
            "connect_timeout": 15,
        },
        pg_connect_fn=lambda _spec: conn_obj,
        sleep_fn=lambda _sec: None,
        now_fn=lambda: now,
        install_signal_handlers=True,
    )


def _assert_no_canary_leaks(tc: unittest.TestCase, surfaces: list[str]) -> None:
    joined = "\n".join(surfaces)
    for needle in _canary_needles():
        tc.assertNotIn(needle, joined, f"SECRET LEAK DETECTED: {needle[:12]}... leaked in output")


# ---------------------------------------------------------------------------
# Base TestCase: Globally Blocks Real Subprocess & Network Calls
# ---------------------------------------------------------------------------
class _OfflineTestCase(unittest.TestCase):
    def setUp(self) -> None:
        super().setUp()

        def _forbid_real_subprocess(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError(f"REAL SUBPROCESS FORBIDDEN IN OFFLINE TESTS: {args[:1]}")

        def _forbid_real_urlopen(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("REAL NETWORK CALL (urlopen) FORBIDDEN IN OFFLINE TESTS")

        p1 = mock.patch.object(subprocess, "run", side_effect=_forbid_real_subprocess)
        p2 = mock.patch.object(fpc.subprocess, "run", side_effect=_forbid_real_subprocess)
        p3 = mock.patch.object(urllib.request, "urlopen", side_effect=_forbid_real_urlopen)
        self.addCleanup(p1.stop)
        self.addCleanup(p2.stop)
        self.addCleanup(p3.stop)
        p1.start()
        p2.start()
        p3.start()


# ---------------------------------------------------------------------------
# 1. Hygiene, Formal Login & Mutual Exclusion Tests
# ---------------------------------------------------------------------------
class TestHygieneAndFormalLogin(_OfflineTestCase):
    def test_zero_hardcoded_local_mac_paths_in_tool_and_tests(self) -> None:
        forbidden = "/Volumes/" + "FireCuda"
        for p in (CLOUDSQL_DIR / "worker_path.py", Path(__file__)):
            text = p.read_text(encoding="utf-8")
            self.assertNotIn(forbidden, text, f"Hardcoded local path found in {p.name}")

    def test_mutual_exclusion_formal_flags_and_pg_dsn_on_all_6_subcommands(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        subcmds = [
            ["plan"],
            ["prepare"],
            ["open"],
            ["connect"],
            ["close"],
            ["rotate", "--receipt", "dummy.json"],
        ]
        for sub in subcmds:
            for env_key in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN", "PGPASSWORD"):
                with self.subTest(sub=sub[0], env_key=env_key):
                    so, se = io.StringIO(), io.StringIO()
                    env = _clean_env(**{env_key: "host=127.0.0.1 port=55432 dbname=sv_test"})
                    with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                        rc = wp.main([*sub, *FORMAL_ARGS], runtime=rt, env=env)
                    self.assertEqual(rc, wp.EXIT_REFUSED)
                    self.assertIn("REFUSED", se.getvalue())
                    self.assertEqual(cloudsql.calls, [])

    def test_non_allowlisted_instance_or_db_refused(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        so, se = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = wp.main(
                [
                    "plan",
                    "--formal-target",
                    "--formal-instance",
                    "wrong-instance",
                    "--formal-db",
                    "stockvision",
                    "--formal-proxy-port",
                    str(FORMAL_PORT),
                ],
                runtime=rt,
                env=_clean_env(),
            )
        self.assertEqual(rc, wp.EXIT_REFUSED)
        self.assertEqual(cloudsql.calls, [])


# ---------------------------------------------------------------------------
# 2. Subcommand 1: `plan` (Read-Only)
# ---------------------------------------------------------------------------
class TestPlanSubcommand(_OfflineTestCase):
    def test_plan_read_only_prints_current_target_and_budget_zero_writes(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        so, se = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = wp.main(["plan", "--worker-role", "sv_trade"], runtime=rt, env=_clean_env())
        self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
        doc = json.loads(so.getvalue())
        self.assertEqual(doc["status"], "PLAN_OK")
        self.assertTrue(doc["read_only"])
        self.assertEqual(doc["writes_performed"], 0)
        self.assertEqual(cloudsql.patch_calls, [])
        self.assertEqual(cf_api.requests, [])
        fields = doc["planned_changes"]["fields"]
        self.assertEqual(fields["settings.ipConfiguration.sslMode"]["to"], wp.TARGET_SSL_MODE)
        self.assertEqual(fields["settings.ipConfiguration.connectorEnforcement"]["to"], wp.OPEN_CONNECTOR_ENFORCEMENT)
        self.assertEqual(fields["settings.ipConfiguration.authorizedNetworks"]["to_count"], len(SAMPLE_CF_IPV4_CIDRS))
        self.assertIn("max_connections(200)", doc["worker_role_plan"]["connection_budget"]["formula"])
        _assert_no_canary_leaks(self, [so.getvalue(), se.getvalue()])


# ---------------------------------------------------------------------------
# 3. Subcommand 2: `prepare` (Rule 4, Rule 5, Zero Network Changes)
# ---------------------------------------------------------------------------
class TestPrepareSubcommand(_OfflineTestCase):
    def test_prepare_issues_cert_uploads_via_json_enables_role_without_network_patch(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        pg_conn = _FakePgConnection(max_connections=200)
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)

        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "receipt.json"
            so, se = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(
                    ["prepare", *FORMAL_ARGS, "--worker-role", "sv_trade", "--receipt", str(rcpt)],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
            self.assertEqual(cloudsql.patch_calls, [], "prepare MUST NOT modify Cloud SQL network settings!")
            self.assertTrue(pg_conn.committed)
            doc = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "PREPARE_OK")
            self.assertFalse(doc["network_settings_modified"])
            self.assertEqual(doc["cert_expires_at"], "2027-06-26T00:00:00Z")
            self.assertTrue(doc["cf_ca_cert_id"].startswith("cf-ca-"))
            self.assertTrue(doc["cf_client_cert_id"].startswith("cf-client-"))
            # Verify receipt file itself is 0600 and zero canary leaks across all surfaces.
            self.assertEqual(stat.S_IMODE(rcpt.stat().st_mode), 0o600)
            all_argvs = [" ".join(c) for c in cloudsql.calls]
            _assert_no_canary_leaks(self, [so.getvalue(), se.getvalue(), rcpt.read_text(encoding="utf-8"), *all_argvs])

    def test_prepare_forbids_admin_roles_and_sv_controller(self) -> None:
        for bad_role in ("postgres", "cloudsqlsuperuser", "sv_controller", "sv_readonly", "sv_admin", "pg_read_all_data", "sa@proj.iam"):
            with self.subTest(bad_role=bad_role):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.validate_worker_role(bad_role)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)

    def test_prepare_rejects_over_budget_max_connections(self) -> None:
        # Exact boundary total == max_connections MUST be rejected (strict <).
        with self.assertRaises(wp.WorkerPathError) as ctx_eq:
            wp.validate_connection_budget(
                worker_role="sv_trade",
                hyperdrive_pool=40,
                controller_conns=20,
                m1c_reserve=20,
                max_connections=80,
            )
        self.assertEqual(ctx_eq.exception.exit_code, wp.EXIT_REFUSED)

        # Exceeding max_connections rejected on live PG check during prepare.
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        pg_conn = _FakePgConnection(max_connections=75)
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        with self.assertRaises(wp.WorkerPathError) as ctx_pg:
            wp.cmd_prepare(
                rt,
                cf_client=cf_client,
                pg_spec=pg_spec,
                worker_role="sv_trade",
                worker_password=CANARY_WORKER_PASS,
            )
        self.assertEqual(ctx_pg.exception.exit_code, wp.EXIT_REFUSED)
        self.assertFalse(pg_conn.committed)

    def test_prepare_rejects_worker_role_owning_tables_or_admin_membership(self) -> None:
        pg_conn = _FakePgConnection(max_connections=200)
        pg_conn.owned_tables["sv_trade"] = 1
        with self.assertRaises(wp.WorkerPathError):
            wp.apply_worker_role_login_and_grants(
                pg_conn, worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, vault=wp.SecretVault()
            )

        pg_conn2 = _FakePgConnection(max_connections=200)
        pg_conn2.memberships["sv_trade"] = ("sv_controller",)
        with self.assertRaises(wp.WorkerPathError):
            wp.apply_worker_role_login_and_grants(
                pg_conn2, worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, vault=wp.SecretVault()
            )


# ---------------------------------------------------------------------------
# 4. Subcommand 3: `open` (Rules 1, 2, 3, 5, 6)
# ---------------------------------------------------------------------------
class TestOpenSubcommand(_OfflineTestCase):
    def _run_open(self, cloudsql: _FakeCloudSqlEnv, cf_api: _FakeCloudflareApi, rt: wp.WorkerPathRuntime, **kw: Any) -> dict[str, Any]:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        return wp.cmd_open(
            rt,
            pg_spec=pg_spec,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            client_cert_pem=CANARY_CLIENT_CERT_PEM,
            client_key_pem=CANARY_PRIV_KEY_PEM,
            **kw,
        )

    def test_open_happy_path_single_atomic_patch_and_5_verifications(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        rcpt = self._run_open(cloudsql, cf_api, rt)
        self.assertEqual(rcpt["status"], "OPEN_OK")
        self.assertTrue(rcpt["atomic_single_patch"])
        self.assertEqual(rcpt["patch_calls"], 1)
        self.assertEqual(len(cloudsql.patch_calls), 1)
        patch_argv = cloudsql.patch_calls[0]
        self.assertIn(f"--ssl-mode={wp.TARGET_SSL_MODE}", patch_argv)
        self.assertIn(f"--connector-enforcement={wp.OPEN_CONNECTOR_ENFORCEMENT}", patch_argv)
        self.assertTrue(any(a.startswith("--authorized-networks=") for a in patch_argv))
        self.assertEqual(rcpt["readback"]["settings_drift_count"], 0)
        self.assertEqual(rcpt["readback"]["authorizedNetworks_count"], len(SAMPLE_CF_IPV4_CIDRS))
        for k in (
            "direct_with_cert_ok",
            "direct_no_cert_rejected_due_to_cert",
            "direct_wrong_password_rejected",
            "controller_connector_ok",
            "m1c_connector_ok",
        ):
            self.assertTrue(rcpt["verification"][k], f"missing verification {k}")
        _assert_no_canary_leaks(self, [json.dumps(rcpt)])

    def test_rule1_split_patch_ordering_guard_accepts_ssl_first_rejects_wrong_order(self) -> None:
        # Valid 2-step split: sslMode FIRST -> intermediate readback -> authorizedNetworks LAST.
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        valid_split = wp.build_split_open_patch_plan(SAMPLE_CF_IPV4_CIDRS)
        rcpt = self._run_open(cloudsql, cf_api, rt, patch_steps_override=valid_split)
        self.assertEqual(rcpt["status"], "OPEN_OK")
        self.assertEqual(rcpt["patch_calls"], 2)
        self.assertIn(f"--ssl-mode={wp.TARGET_SSL_MODE}", cloudsql.patch_calls[0])
        self.assertFalse(any(a.startswith("--authorized-networks=") for a in cloudsql.patch_calls[0]))
        self.assertTrue(any(a.startswith("--authorized-networks=") for a in cloudsql.patch_calls[1]))

        # WRONG order: authorizedNetworks FIRST, sslMode SECOND -> REFUSED with 0 gcloud patch calls!
        cloudsql_bad = _FakeCloudSqlEnv()
        rt_bad = _make_runtime(cloudsql_bad, cf_api)
        wrong_order = (
            wp.PatchStep(ssl_mode=None, authorized_networks=SAMPLE_CF_IPV4_CIDRS, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=None),
        )
        with self.assertRaises(wp.WorkerPathError) as ctx:
            self._run_open(cloudsql_bad, cf_api, rt_bad, patch_steps_override=wrong_order)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertEqual(cloudsql_bad.patch_calls, [], "Wrong split order MUST fail closed before ANY patch!")

        # Step 1 succeeds, but intermediate readback shows sslMode NOT locked -> MUST abort before step 2 & auto-close!
        cloudsql_mid = _FakeCloudSqlEnv()

        def _break_ssl_on_step1(env: _FakeCloudSqlEnv, args: list[str], is_close: bool) -> None:
            if not is_close and not any(a.startswith("--authorized-networks=") for a in args):
                env.instance["settings"]["ipConfiguration"]["sslMode"] = "ENCRYPTED_ONLY"

        cloudsql_mid.on_patch_hook = _break_ssl_on_step1
        rt_mid = _make_runtime(cloudsql_mid, cf_api)
        with self.assertRaises(wp.WorkerPathError) as ctx_mid:
            self._run_open(cloudsql_mid, cf_api, rt_mid, patch_steps_override=valid_split)
        self.assertEqual(ctx_mid.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
        # Step 2 (authorized-networks) MUST NEVER have executed!
        self.assertFalse(
            any(any(a.startswith("--authorized-networks=") for a in call) for call in cloudsql_mid.patch_calls),
            "Step 2 MUST NOT run when intermediate readback fails sslMode check!",
        )
        self.assertEqual(cloudsql_mid.close_patch_attempts, 1)

        # WRONG order: relaxing connectorEnforcement in step 1 -> REFUSED!
        wrong_enf = (
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=SAMPLE_CF_IPV4_CIDRS, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
        )
        with self.assertRaises(wp.WorkerPathError) as ctx2:
            wp.validate_patch_sequence(wrong_enf)
        self.assertEqual(ctx2.exception.exit_code, wp.EXIT_REFUSED)

    def test_rule2_cf_ipv4_list_rejects_all_malformed_and_unsafe_inputs(self) -> None:
        bad_cases = [
            ("empty_list", []),
            ("open_world_0_0_0_0_0", ["0.0.0.0/0"]),
            ("overly_broad_slash_4", ["104.0.0.0/4"]),
            ("mac_single_host_32", ["198.51.100.42/32"]),
            ("private_rfc1918_10", ["10.0.0.0/16"]),
            ("private_rfc1918_192", ["192.168.0.0/16"]),
            ("loopback", ["127.0.0.0/8"]),
            ("cgnat", ["100.64.0.0/16"]),
            ("bare_ip_no_prefix", ["104.16.0.1"]),
            ("ipv6_in_ipv4", ["2606:4700::/32"]),
            ("malformed_string", ["not-a-cidr/20"]),
            ("host_bits_set", ["104.16.0.1/13"]),
            ("duplicate_cidr", ["104.16.0.0/13", "104.16.0.0/13"]),
        ]
        for label, entries in bad_cases:
            with self.subTest(case=label):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.parse_and_validate_cf_ipv4_cidrs(entries)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)

        # Fetch errors: HTTP 500, timeout, empty body, unauthorized URL.
        with self.assertRaises(wp.WorkerPathError):
            wp.fetch_cloudflare_ipv4_cidrs(http_get=lambda _u, _t: (500, "err"))
        with self.assertRaises(wp.WorkerPathError):
            wp.fetch_cloudflare_ipv4_cidrs(http_get=lambda _u, _t: (_ for _ in ()).throw(TimeoutError("timeout")))
        with self.assertRaises(wp.WorkerPathError):
            wp.fetch_cloudflare_ipv4_cidrs(http_get=lambda _u, _t: (200, "   \n"))
        with self.assertRaises(wp.WorkerPathError):
            wp.fetch_cloudflare_ipv4_cidrs(url="https://evil.example/ips-v4", http_get=lambda _u, _t: (200, "104.16.0.0/13"))

        # JSON API format works cleanly.
        parsed_json = wp.fetch_cloudflare_ipv4_cidrs(
            url=wp.CF_IPS_API_URL, http_get=_make_cf_ips_http_get(SAMPLE_CF_IPV4_CIDRS)
        )
        self.assertEqual(parsed_json, SAMPLE_CF_IPV4_CIDRS)

    def test_rule2_readback_mismatch_triggers_auto_close(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()

        def _inject_extra_cidr(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool) -> None:
            if not is_close:
                env.instance["settings"]["ipConfiguration"]["authorizedNetworks"].append(
                    {"value": "198.51.100.42/32", "kind": "sql#aclEntry"}
                )

        cloudsql.on_patch_hook = _inject_extra_cidr
        rt = _make_runtime(cloudsql, cf_api)
        with self.assertRaises(wp.WorkerPathError) as ctx:
            self._run_open(cloudsql, cf_api, rt)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
        self.assertEqual(cloudsql.close_patch_attempts, 1)
        self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
        self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["connectorEnforcement"], "REQUIRED")

    def test_rule3_fourth_setting_mutation_caught_and_auto_closed(self) -> None:
        mutations = [
            ("databaseFlags", lambda s: s["databaseFlags"].append({"name": "max_connections", "value": "500"})),
            ("backupConfiguration", lambda s: s["backupConfiguration"].update(enabled=False)),
            ("deletionProtectionEnabled", lambda s: s.update(deletionProtectionEnabled=False)),
            ("tier", lambda s: s.update(tier="db-custom-4-16384")),
            ("dataDiskSizeGb", lambda s: s.update(dataDiskSizeGb="200")),
            ("denyMaintenancePeriods", lambda s: s.update(denyMaintenancePeriods=[])),
            ("ipConfiguration.ipv4Enabled", lambda s: s["ipConfiguration"].update(ipv4Enabled=False)),
            ("ipConfiguration.requireSsl", lambda s: s["ipConfiguration"].update(requireSsl=False)),
        ]
        for label, mutate in mutations:
            with self.subTest(setting=label):
                cloudsql = _FakeCloudSqlEnv()
                cf_api = _FakeCloudflareApi()

                def _hook(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool, _m=mutate) -> None:
                    if not is_close:
                        _m(env.instance["settings"])

                cloudsql.on_patch_hook = _hook
                rt = _make_runtime(cloudsql, cf_api)
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(cloudsql, cf_api, rt)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
                self.assertIn("SETTINGS_DRIFT_DETECTED", str(ctx.exception))
                self.assertEqual(cloudsql.close_patch_attempts, 1)
                self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])

    def test_rule6_every_verification_failure_and_timeout_triggers_auto_close(self) -> None:
        scenarios = [
            "patch_timeout",
            "direct_with_cert_fails",
            "no_cert_succeeds",
            "no_cert_fails_non_cert_reason",
            "wrong_password_succeeds",
            "controller_connector_fails",
            "m1c_connector_fails",
        ]
        for sc in scenarios:
            with self.subTest(scenario=sc):
                cloudsql = _FakeCloudSqlEnv()
                cf_api = _FakeCloudflareApi()
                rt = _make_runtime(cloudsql, cf_api)
                base_probe = _make_direct_pg_probe(cloudsql)

                if sc == "patch_timeout":
                    cloudsql.fail_open_patch_with = wp.WorkerPathError("gcloud patch timed out", exit_code=wp.EXIT_ERROR)
                elif sc == "direct_with_cert_fails":
                    def _p1(**kw: Any) -> int:
                        if kw.get("client_cert_pem") and kw.get("password") == CANARY_WORKER_PASS:
                            if cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"]:
                                raise RuntimeError("transient connection error")
                        return base_probe(**kw)
                    rt.direct_pg_probe = _p1
                elif sc == "no_cert_succeeds":
                    def _p2(**kw: Any) -> int:
                        if not kw.get("client_cert_pem"):
                            return 1  # Broken server accepted no-cert!
                        return base_probe(**kw)
                    rt.direct_pg_probe = _p2
                elif sc == "no_cert_fails_non_cert_reason":
                    def _p3(**kw: Any) -> int:
                        if not kw.get("client_cert_pem"):
                            raise TimeoutError("generic TCP timeout")  # NOT cert rejection!
                        return base_probe(**kw)
                    rt.direct_pg_probe = _p3
                elif sc == "wrong_password_succeeds":
                    def _p4(**kw: Any) -> int:
                        if kw.get("client_cert_pem") and kw.get("password") != CANARY_WORKER_PASS:
                            return 1  # Broken server accepted wrong password!
                        return base_probe(**kw)
                    rt.direct_pg_probe = _p4
                elif sc == "controller_connector_fails":
                    call_n = {"n": 0}
                    def _ctrl() -> int:
                        call_n["n"] += 1
                        if call_n["n"] == 1:
                            raise RuntimeError("controller connector down")
                        return 1
                    rt.controller_connector_probe = _ctrl
                elif sc == "m1c_connector_fails":
                    call_n = {"n": 0}
                    def _m1c() -> int:
                        call_n["n"] += 1
                        if call_n["n"] == 1:
                            raise RuntimeError("m1c proxy down")
                        return 1
                    rt.m1c_connector_probe = _m1c

                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(cloudsql, cf_api, rt)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
                self.assertEqual(cloudsql.close_patch_attempts, 1)
                self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
                self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["connectorEnforcement"], "REQUIRED")

    def test_rule6_sigint_and_sigterm_interrupt_triggers_auto_close_and_restores_handlers(self) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=sig.name):
                cloudsql = _FakeCloudSqlEnv()
                cf_api = _FakeCloudflareApi()
                orig_int = signal.getsignal(signal.SIGINT)
                orig_term = signal.getsignal(signal.SIGTERM)

                def _interrupt_after_patch(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool, _sig=sig) -> None:
                    if not is_close:
                        os.kill(os.getpid(), _sig)

                cloudsql.on_patch_hook = _interrupt_after_patch
                rt = _make_runtime(cloudsql, cf_api)
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(cloudsql, cf_api, rt)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_INTERRUPTED_ROLLED_BACK)
                self.assertEqual(cloudsql.close_patch_attempts, 1)
                self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
                self.assertEqual(signal.getsignal(signal.SIGINT), orig_int)
                self.assertEqual(signal.getsignal(signal.SIGTERM), orig_term)

    def test_rule6_auto_close_failure_returns_distinct_exit_code_and_safe_recovery_cmd(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cloudsql.fail_close_patch = True
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        rt.controller_connector_probe = lambda: (_ for _ in ()).throw(RuntimeError("ctrl fail"))

        se = io.StringIO()
        with contextlib.redirect_stderr(se):
            with self.assertRaises(wp.WorkerPathError) as ctx:
                self._run_open(cloudsql, cf_api, rt)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_CLOSE_FAILED)
        self.assertNotIn(wp.EXIT_CLOSE_FAILED, (wp.EXIT_OK, wp.EXIT_ERROR, wp.EXIT_REFUSED, wp.EXIT_OPEN_ROLLED_BACK))
        err_text = se.getvalue()
        self.assertIn("RECOVERY_COMMAND:", err_text)
        self.assertIn(wp.SAFE_RECOVERY_COMMAND, err_text)
        # Verify recovery command contains ZERO IP addresses and ZERO GCP project IDs!
        self.assertNotIn(CANARY_PUBLIC_IP, wp.SAFE_RECOVERY_COMMAND)
        self.assertNotIn(CANARY_PROJECT, wp.SAFE_RECOVERY_COMMAND)
        self.assertIsNone(fpc._IPV4_RE.search(wp.SAFE_RECOVERY_COMMAND))
        self.assertNotIn("--project", wp.SAFE_RECOVERY_COMMAND)
        _assert_no_canary_leaks(self, [err_text, str(ctx.exception)])


# ---------------------------------------------------------------------------
# 5. Subcommand 4: `connect` (Hyperdrive JSON Body + Probe Worker 0 Residue)
# ---------------------------------------------------------------------------
class TestConnectSubcommand(_OfflineTestCase):
    def test_connect_uses_api_json_body_reads_back_and_deletes_probe_worker_zero_residue(self) -> None:
        cloudsql = _FakeCloudSqlEnv(_base_instance_doc(ssl_mode=wp.TARGET_SSL_MODE, connector_enforcement="NOT_REQUIRED"))
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        rcpt = wp.cmd_connect(
            rt,
            cf_client=cf_client,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            cf_ca_cert_id="cf-ca-0001",
            cf_client_cert_id="cf-client-0002",
        )
        self.assertEqual(rcpt["status"], "CONNECT_OK")
        self.assertTrue(rcpt["caching_disabled"])
        self.assertEqual(rcpt["sslmode"], "verify-ca")
        self.assertTrue(rcpt["probe_worker"]["probe_query_ok"])
        self.assertTrue(rcpt["probe_worker"]["probe_worker_deleted"])
        self.assertEqual(rcpt["probe_worker"]["probe_worker_residue_count"], 0)
        self.assertEqual(cf_api.workers, set())

        # Rule 5: Password MUST be in CF REST API JSON body, NEVER in any CLI argv!
        hd_posts = [r for r in cf_api.requests if r["method"] == "POST" and r["url"].endswith("/hyperdrive/configs")]
        self.assertEqual(len(hd_posts), 1)
        self.assertEqual(json.loads(hd_posts[0]["body"])["origin"]["password"], CANARY_WORKER_PASS)
        all_argvs = [" ".join(c["args"]) for c in cf_api.wrangler_calls] + [" ".join(c) for c in cloudsql.calls]
        _assert_no_canary_leaks(self, [json.dumps(rcpt), *all_argvs])

    def test_connect_deletes_hyperdrive_on_bad_caching_readback(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        cf_api.force_hd_caching_enabled = True
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        with self.assertRaisesRegex(wp.WorkerPathError, "caching.disabled"):
            wp.cmd_connect(
                rt,
                cf_client=cf_client,
                worker_role="sv_trade",
                worker_password=CANARY_WORKER_PASS,
                cf_ca_cert_id="cf-ca-0001",
                cf_client_cert_id="cf-client-0002",
            )
        self.assertEqual(cf_api.hyperdrives, {}, "Misconfigured Hyperdrive MUST be deleted immediately!")

    def test_connect_deletes_probe_worker_even_when_probe_query_fails_and_catches_residue(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        cf_api.fail_probe_worker_query = True
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        with self.assertRaises(wp.WorkerPathError):
            wp.cmd_connect(
                rt,
                cf_client=cf_client,
                worker_role="sv_trade",
                worker_password=CANARY_WORKER_PASS,
                cf_ca_cert_id="cf-ca-0001",
                cf_client_cert_id="cf-client-0002",
            )
        self.assertEqual(cf_api.workers, set(), "Probe Worker MUST be deleted even when probe query fails!")

        # Residue readback fails closed if worker remains listed.
        cf_api2 = _FakeCloudflareApi()
        cf_api2.force_worker_residue = True
        rt2 = _make_runtime(cloudsql, cf_api2)
        cf_client2 = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api2.http_request,
        )
        with self.assertRaisesRegex(wp.WorkerPathError, "residue"):
            wp.cmd_connect(
                rt2,
                cf_client=cf_client2,
                worker_role="sv_trade",
                worker_password=CANARY_WORKER_PASS,
                cf_ca_cert_id="cf-ca-0001",
                cf_client_cert_id="cf-client-0002",
            )


# ---------------------------------------------------------------------------
# 6. Subcommand 5: `close` (Recovery + Verification)
# ---------------------------------------------------------------------------
class TestCloseSubcommand(_OfflineTestCase):
    def test_close_clears_networks_enforces_connector_keeps_ssl_and_verifies(self) -> None:
        open_doc = _base_instance_doc(
            ssl_mode=wp.TARGET_SSL_MODE,
            connector_enforcement="NOT_REQUIRED",
            authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
        )
        cloudsql = _FakeCloudSqlEnv(open_doc)
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        rcpt = wp.cmd_close(
            rt,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            client_cert_pem=CANARY_CLIENT_CERT_PEM,
            client_key_pem=CANARY_PRIV_KEY_PEM,
            pg_spec=pg_spec,
        )
        self.assertEqual(rcpt["status"], "CLOSE_OK")
        self.assertEqual(rcpt["readback"]["sslMode"], wp.TARGET_SSL_MODE)
        self.assertEqual(rcpt["readback"]["connectorEnforcement"], wp.CLOSED_CONNECTOR_ENFORCEMENT)
        self.assertEqual(rcpt["readback"]["authorizedNetworks_count"], 0)
        self.assertTrue(rcpt["verification"]["direct_with_cert_rejected"])
        self.assertTrue(rcpt["verification"]["m1c_connector_ok"])
        self.assertTrue(rcpt["verification"]["controller_connector_ok"])

    def test_close_fails_with_distinct_exit_code_if_direct_still_open_or_connector_broken(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        rt = _make_runtime(cloudsql, cf_api)
        rt.direct_pg_probe = lambda **kw: 1  # Direct still succeeds!
        se = io.StringIO()
        with contextlib.redirect_stderr(se):
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.cmd_close(
                    rt,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    client_cert_pem=CANARY_CLIENT_CERT_PEM,
                    client_key_pem=CANARY_PRIV_KEY_PEM,
                )
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_CLOSE_FAILED)
        self.assertIn(wp.SAFE_RECOVERY_COMMAND, se.getvalue())

        # Close also catches 4th-setting drift during close patch!
        cloudsql2 = _FakeCloudSqlEnv()

        def _drift_on_close(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool) -> None:
            if is_close:
                env.instance["settings"]["backupConfiguration"]["enabled"] = False

        cloudsql2.on_patch_hook = _drift_on_close
        rt2 = _make_runtime(cloudsql2, cf_api)
        se2 = io.StringIO()
        with contextlib.redirect_stderr(se2):
            with self.assertRaises(wp.WorkerPathError) as ctx2:
                wp.cmd_close(rt2)
        self.assertEqual(ctx2.exception.exit_code, wp.EXIT_CLOSE_FAILED)
        self.assertIn("SETTINGS_DRIFT_DETECTED", se2.getvalue())
        self.assertIn(wp.SAFE_RECOVERY_COMMAND, se2.getvalue())


# ---------------------------------------------------------------------------
# 7. Subcommand 6: `rotate` (Zero-Downtime + Rule 7 `1476` + Rule 8)
# ---------------------------------------------------------------------------
class TestRotateSubcommand(_OfflineTestCase):
    def _seed_connected_state(self, td: Path) -> tuple[_FakeCloudSqlEnv, _FakeCloudflareApi, wp.WorkerPathRuntime, wp.CloudflareApiClient, Path]:
        open_doc = _base_instance_doc(
            ssl_mode=wp.TARGET_SSL_MODE,
            connector_enforcement="NOT_REQUIRED",
            authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
        )
        cloudsql = _FakeCloudSqlEnv(open_doc)
        cloudsql.certs["sv-worker-old"] = {
            "commonName": "sv-worker-old",
            "cert": CANARY_CLIENT_CERT_PEM,
            "expirationTime": "2027-01-10T00:00:00Z",
            "sha1Fingerprint": "fp-old",
        }
        cf_api = _FakeCloudflareApi()
        cf_api.mtls_certs["cf-ca-0001"] = {"id": "cf-ca-0001", "name": "ca", "ca": True}
        cf_api.mtls_certs["cf-client-old"] = {"id": "cf-client-old", "name": "old", "ca": False}
        cf_api.hyperdrives["hd-0001"] = {
            "id": "hd-0001",
            "name": wp.DEFAULT_HYPERDRIVE_NAME,
            "origin": {"database": wp.FORMAL_DB, "user": "sv_trade"},
            "caching": {"disabled": True},
            "mtls": {
                "ca_certificate_id": "cf-ca-0001",
                "mtls_certificate_id": "cf-client-old",
                "sslmode": "verify-ca",
            },
        }
        rcpt_path = td / "receipt.json"
        rcpt_path.write_text(
            json.dumps(
                {
                    "worker_role": "sv_trade",
                    "cert_common_name": "sv-worker-old",
                    "cf_ca_cert_id": "cf-ca-0001",
                    "cf_client_cert_id": "cf-client-old",
                    "hyperdrive_id": "hd-0001",
                    "cert_expires_at": "2027-01-10T00:00:00Z",
                    "pending_cf_cert_deletions": [],
                }
            ),
            encoding="utf-8",
        )
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        return cloudsql, cf_api, rt, cf_client, rcpt_path

    def test_rotate_zero_downtime_order_issue_swap_verify_then_revoke(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cloudsql.next_cert_expiry = "2027-12-26T00:00:00Z"
            rcpt = wp.cmd_rotate(
                rt,
                cf_client=cf_client,
                receipt_path=rcpt_path,
                worker_password=CANARY_WORKER_PASS,
                new_cert_common_name="sv-worker-new",
            )
            self.assertEqual(rcpt["status"], "ROTATE_OK")
            self.assertTrue(rcpt["rotation_succeeded"])
            self.assertEqual(rcpt["cert_common_name"], "sv-worker-new")
            self.assertEqual(rcpt["cert_expires_at"], "2027-12-26T00:00:00Z")
            self.assertEqual(rcpt["pending_cf_cert_deletions"], [])
            # Verify strict zero-downtime order: new cert created BEFORE old cert revoked!
            self.assertIn("gcloud:cert_create:sv-worker-new", cloudsql.timeline)
            self.assertIn("gcloud:cert_delete:sv-worker-old", cloudsql.timeline)
            self.assertLess(
                cloudsql.timeline.index("gcloud:cert_create:sv-worker-new"),
                cloudsql.timeline.index("gcloud:cert_delete:sv-worker-old"),
            )
            self.assertIn("sv-worker-old", cloudsql.revoked_certs)
            self.assertNotIn("cf-client-old", cf_api.mtls_certs)
            _assert_no_canary_leaks(self, [rcpt_path.read_text(encoding="utf-8")])

    def test_rotate_rollback_keeps_old_cert_intact_if_new_cert_verification_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cf_api.fail_probe_worker_query = True
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_rotate(
                    rt,
                    cf_client=cf_client,
                    receipt_path=rcpt_path,
                    worker_password=CANARY_WORKER_PASS,
                    new_cert_common_name="sv-worker-new",
                )
            # Old cert MUST remain active on Hyperdrive AND NOT revoked on Cloud SQL!
            self.assertEqual(cf_api.hyperdrives["hd-0001"]["mtls"]["mtls_certificate_id"], "cf-client-old")
            self.assertIn("sv-worker-old", cloudsql.certs)
            self.assertNotIn("sv-worker-old", cloudsql.revoked_certs)
            self.assertIn("sv-worker-new", cloudsql.revoked_certs)

    def test_rule7_cf_error_1476_retries_and_resumes_without_failing_rotation(self) -> None:
        # Case A: Transient 1476 (2 failures then succeeds on 3rd try).
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cf_api.delete_1476_countdown["cf-client-old"] = 2
            sleeps: list[float] = []
            rt.sleep_fn = sleeps.append
            rcpt = wp.cmd_rotate(
                rt,
                cf_client=cf_client,
                receipt_path=rcpt_path,
                worker_password=CANARY_WORKER_PASS,
                new_cert_common_name="sv-worker-new-a",
                delete_retries=3,
                delete_backoff_sec=1.0,
            )
            self.assertEqual(rcpt["status"], "ROTATE_OK")
            self.assertEqual(rcpt["pending_cf_cert_deletions"], [])
            self.assertEqual(len(sleeps), 2)
            self.assertNotIn("cf-client-old", cf_api.mtls_certs)

        # Case B: Persistent 1476 -> rotation STILL SUCCEEDS (exit 0) + saved pending cleanup + resumable!
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cf_api.delete_1476_countdown["cf-client-old"] = -1  # Always 1476 during rotate
            env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)
            so, se = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(
                    [
                        "rotate",
                        "--receipt",
                        str(rcpt_path),
                        "--new-cert-common-name",
                        "sv-worker-new-b",
                        "--delete-retries",
                        "2",
                        "--delete-backoff-sec",
                        "0",
                    ],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc, wp.EXIT_OK, f"1476 MUST NOT fail rotation! stderr={se.getvalue()}")
            doc = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "ROTATE_OK_PENDING_CF_CERT_CLEANUP")
            self.assertTrue(doc["rotation_succeeded"])
            self.assertEqual(len(doc["pending_cf_cert_deletions"]), 1)
            self.assertEqual(doc["pending_cf_cert_deletions"][0]["cert_id"], "cf-client-old")
            self.assertEqual(doc["pending_cf_cert_deletions"][0]["error_code"], 1476)

            # Later, Cloudflare releases the cert -> resume cleanup succeeds!
            cf_api.delete_1476_countdown["cf-client-old"] = 0
            so2, se2 = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so2), contextlib.redirect_stderr(se2):
                rc2 = wp.main(
                    ["rotate", "--receipt", str(rcpt_path), "--resume-cleanup-only"],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc2, wp.EXIT_OK, se2.getvalue())
            doc2 = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc2["status"], "CLEANUP_OK")
            self.assertEqual(doc2["pending_cf_cert_deletions"], [])
            self.assertEqual(doc2["drained_cf_cert_ids"], ["cf-client-old"])
            self.assertNotIn("cf-client-old", cf_api.mtls_certs)


# ---------------------------------------------------------------------------
# 8. Rule 8: 30-Day Pre-Expiry Alerting (0 New D1 Tables) & Rule 5 Secret Security
# ---------------------------------------------------------------------------
class TestExpiryAlertAndSecretSecurity(_OfflineTestCase):
    def test_rule8_30_day_pre_expiry_alert_and_existing_channels_zero_d1_tables(self) -> None:
        cf_api = _FakeCloudflareApi()
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT,
            api_token=CANARY_CF_TOKEN,
            http_request=cf_api.http_request,
        )
        discord_posts: list[dict[str, Any]] = []

        def _fake_discord(url: str, headers: dict[str, str], body: bytes, timeout: float) -> tuple[int, str]:
            discord_posts.append({"url": url, "body": json.loads(body.decode("utf-8"))})
            return 204, ""

        # 45 days remaining -> ok, NO Discord alert
        ev_ok = wp.evaluate_cert_expiry("2027-02-09T12:00:00Z", now=FIXED_NOW, warn_days=30)
        self.assertEqual(ev_ok["status"], "ok")
        self.assertFalse(ev_ok["alert_required"])
        res_ok = wp.dispatch_cert_expiry_alert(
            ev_ok,
            discord_webhook_url=CANARY_DISCORD_WEBHOOK,
            kv_client=cf_client,
            kv_namespace_id="kv-ns-01",
            http_post=_fake_discord,
        )
        self.assertFalse(res_ok["discord_sent"])
        self.assertTrue(res_ok["kv_updated"])
        self.assertEqual(res_ok["new_d1_tables_created"], 0)
        self.assertEqual(len(discord_posts), 0)

        # 30 days remaining (boundary) -> warning, Discord alert sent!
        ev_warn = wp.evaluate_cert_expiry("2027-01-25T12:00:00Z", now=FIXED_NOW, warn_days=30)
        self.assertEqual(ev_warn["status"], "warning")
        self.assertTrue(ev_warn["alert_required"])
        res_warn = wp.dispatch_cert_expiry_alert(
            ev_warn,
            cert_common_name="sv-worker-expiring",
            discord_webhook_url=CANARY_DISCORD_WEBHOOK,
            kv_client=cf_client,
            kv_namespace_id="kv-ns-01",
            http_post=_fake_discord,
        )
        self.assertTrue(res_warn["discord_sent"])
        self.assertEqual(res_warn["new_d1_tables_created"], 0)
        self.assertEqual(len(discord_posts), 1)
        self.assertIn("sv-worker-expiring", discord_posts[0]["body"]["content"])
        _assert_no_canary_leaks(self, [json.dumps(res_warn), discord_posts[0]["body"]["content"]])

        # Expired (-2 days) -> expired, alert fires!
        ev_exp = wp.evaluate_cert_expiry("2026-12-24T12:00:00Z", now=FIXED_NOW, warn_days=30)
        self.assertEqual(ev_exp["status"], "expired")
        self.assertTrue(ev_exp["alert_required"])

        # Insecure http:// webhook rejected fail-closed without leaking URL.
        bad_hook = "http://discord.example/webhooks/1/secretPart978"
        with self.assertRaises(wp.WorkerPathError) as ctx:
            wp.dispatch_cert_expiry_alert(ev_warn, discord_webhook_url=bad_hook, http_post=_fake_discord)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertNotIn("secretPart978", str(ctx.exception))

    def test_rule5_insecure_0644_key_file_rejected_and_temp_files_zero_residue(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            bad_key = Path(td) / "world-readable.key"
            bad_key.write_text(CANARY_PRIV_KEY_PEM, encoding="utf-8")
            os.chmod(bad_key, 0o644)
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp._read_pem_file_if_set(str(bad_key), "--client-key-file", wp.SecretVault(), is_secret=True)
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)

            # Verify secure_temp_dir creates 0600 files and deletes everything even on exception.
            leaked_path: list[Path] = []
            with self.assertRaises(RuntimeError):
                with wp.secure_temp_dir("test-sec-") as sec_dir:
                    f = wp.write_0600_temp_file(sec_dir, "k.pem", CANARY_PRIV_KEY_PEM)
                    self.assertEqual(stat.S_IMODE(f.stat().st_mode), 0o600)
                    leaked_path.append(f)
                    raise RuntimeError("boom")
            self.assertFalse(leaked_path[0].exists())
            self.assertFalse(leaked_path[0].parent.exists())


# ---------------------------------------------------------------------------
# 9. Full-Lifecycle CLI Canary Zero-Leak Test (plan -> prepare -> open -> connect -> rotate -> close)
# ---------------------------------------------------------------------------
class TestFullLifecycleCliCanaryScan(_OfflineTestCase):
    def test_full_6_subcommand_cli_lifecycle_zero_canary_leaks(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi()
        pg_conn = _FakePgConnection(max_connections=200)
        discord_posts: list[dict[str, Any]] = []
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        rt.http_post = lambda url, hdrs, body, t: (discord_posts.append(json.loads(body.decode("utf-8"))) or (204, ""))

        env = _clean_env(
            CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT,
            CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN,
            DISCORD_WEBHOOK_URL=CANARY_DISCORD_WEBHOOK,
        )
        surfaces: list[str] = []

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            rcpt = td_path / "lifecycle.json"
            cert_file = td_path / "client.crt"
            cert_file.write_text(CANARY_CLIENT_CERT_PEM, encoding="utf-8")
            key_file = wp.write_0600_temp_file(td_path, "client.key", CANARY_PRIV_KEY_PEM)

            def _run_cli(argv: list[str]) -> tuple[int, str, str]:
                so, se = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = wp.main(argv, runtime=rt, env=env)
                surfaces.extend([so.getvalue(), se.getvalue()])
                return rc, so.getvalue(), se.getvalue()

            # 1. plan
            rc, out, err = _run_cli(["plan", "--worker-role", "sv_trade"])
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "PLAN_OK")

            # 2. prepare (with cert expiring in 20 days -> triggers Rule 8 alert!)
            cloudsql.next_cert_expiry = "2027-01-15T12:00:00Z"
            rc, out, err = _run_cli(
                ["prepare", *FORMAL_ARGS, "--worker-role", "sv_trade", "--receipt", str(rcpt), "--kv-namespace-id", "kv-mon"]
            )
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "PREPARE_OK")
            self.assertEqual(len(discord_posts), 1)
            self.assertIn(("kv-mon", wp.CERT_EXPIRY_KV_KEY), cf_api.kv_store)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            # 3. open
            rc, out, err = _run_cli(
                [
                    "open",
                    *FORMAL_ARGS,
                    "--worker-role",
                    "sv_trade",
                    "--client-cert-file",
                    str(cert_file),
                    "--client-key-file",
                    str(key_file),
                ]
            )
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "OPEN_OK")

            # 4. connect
            rc, out, err = _run_cli(["connect", "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "CONNECT_OK")
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            # 5. rotate (with 365-day new cert)
            cloudsql.next_cert_expiry = "2027-12-26T12:00:00Z"
            rc, out, err = _run_cli(["rotate", "--receipt", str(rcpt), "--new-cert-common-name", "sv-worker-rot2"])
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "ROTATE_OK")
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            # 6. close
            rc, out, err = _run_cli(
                [
                    "close",
                    *FORMAL_ARGS,
                    "--client-cert-file",
                    str(cert_file),
                    "--client-key-file",
                    str(key_file),
                ]
            )
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "CLOSE_OK")

        # Scan EVERY stdout, stderr, receipt, gcloud argv, wrangler argv, and Discord payload -> 0 leaks!
        surfaces.extend(" ".join(c) for c in cloudsql.calls)
        surfaces.extend(" ".join(c["args"]) for c in cf_api.wrangler_calls)
        surfaces.extend(json.dumps(p) for p in discord_posts)
        _assert_no_canary_leaks(self, surfaces)


# ---------------------------------------------------------------------------
# 10. Explicit End-to-End Reverse / Mutation Tests (Proving Every Guard Turns RED!)
# ---------------------------------------------------------------------------
class TestReverseMutationProofs(_OfflineTestCase):
    """Each test deliberately weakens ONE guard while invoking the real subcommand,
    proving the security assertion genuinely turns RED (AssertionError) when weakened."""

    def test_mutation_m1_weakened_split_patch_guard_turns_red_in_cmd_open(self) -> None:
        wrong_order = (
            wp.PatchStep(ssl_mode=None, authorized_networks=SAMPLE_CF_IPV4_CIDRS, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=None),
        )
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _assert_blocks_wrong_order() -> None:
            cs = _FakeCloudSqlEnv()
            rt = _make_runtime(cs, _FakeCloudflareApi())
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_open(
                    rt,
                    pg_spec=pg_spec,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    client_cert_pem=CANARY_CLIENT_CERT_PEM,
                    client_key_pem=CANARY_PRIV_KEY_PEM,
                    patch_steps_override=wrong_order,
                )
            self.assertEqual(cs.patch_calls, [])

        # Real guard passes:
        _assert_blocks_wrong_order()
        # Weakened guard lets cmd_open execute wrong-order patches -> turns RED!
        with mock.patch.object(wp, "validate_patch_sequence", lambda _steps: None):
            with self.assertRaises(AssertionError):
                _assert_blocks_wrong_order()

    def test_mutation_m2_weakened_cf_cidr_guard_turns_red_in_cmd_open(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _assert_blocks_open_world_cidr() -> None:
            cs = _FakeCloudSqlEnv()
            rt = _make_runtime(cs, _FakeCloudflareApi(), cf_cidrs=("0.0.0.0/0",))
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_open(
                    rt,
                    pg_spec=pg_spec,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    client_cert_pem=CANARY_CLIENT_CERT_PEM,
                    client_key_pem=CANARY_PRIV_KEY_PEM,
                )
            self.assertEqual(cs.patch_calls, [])

        _assert_blocks_open_world_cidr()
        with mock.patch.object(wp, "parse_and_validate_cf_ipv4_cidrs", lambda entries, **kw: tuple(entries)):
            with self.assertRaises(AssertionError):
                _assert_blocks_open_world_cidr()

    def test_mutation_m3_weakened_settings_diff_guard_turns_red_in_cmd_open(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _assert_catches_fourth_setting() -> None:
            cs = _FakeCloudSqlEnv()

            def _flip_del_prot(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool) -> None:
                if not is_close:
                    env.instance["settings"]["deletionProtectionEnabled"] = False

            cs.on_patch_hook = _flip_del_prot
            rt = _make_runtime(cs, _FakeCloudflareApi())
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_open(
                    rt,
                    pg_spec=pg_spec,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    client_cert_pem=CANARY_CLIENT_CERT_PEM,
                    client_key_pem=CANARY_PRIV_KEY_PEM,
                )
            self.assertEqual(cs.close_patch_attempts, 1)

        _assert_catches_fourth_setting()
        with mock.patch.object(wp, "assert_only_allowed_settings_changed", lambda _b, _a: None):
            with self.assertRaises(AssertionError):
                _assert_catches_fourth_setting()

    def test_mutation_m4_weakened_budget_and_role_guard_turns_red_in_cmd_prepare(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _assert_blocks_over_budget_prepare() -> None:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi()
            pg = _FakePgConnection(max_connections=75)
            rt = _make_runtime(cs, cf, pg)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_prepare(rt, cf_client=cli, pg_spec=pg_spec, worker_role="sv_trade", worker_password=CANARY_WORKER_PASS)
            self.assertFalse(pg.committed)

        _assert_blocks_over_budget_prepare()
        fake_budget = wp.ConnectionBudget("sv_trade", 25, 40, 20, 20, 200)
        with mock.patch.object(wp, "validate_connection_budget", lambda **kw: fake_budget):
            with self.assertRaises(AssertionError):
                _assert_blocks_over_budget_prepare()

    def test_mutation_m5_weakened_close_distinct_exit_code_turns_red_in_cmd_close(self) -> None:
        def _assert_distinct_close_exit_code() -> None:
            cs = _FakeCloudSqlEnv()
            cs.fail_close_patch = True
            rt = _make_runtime(cs, _FakeCloudflareApi())
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_close(rt)
            self.assertEqual(ctx.exception.exit_code, 4)
            self.assertNotEqual(ctx.exception.exit_code, wp.EXIT_ERROR)

        _assert_distinct_close_exit_code()
        with mock.patch.object(wp, "EXIT_CLOSE_FAILED", wp.EXIT_ERROR):
            with self.assertRaises(AssertionError):
                _assert_distinct_close_exit_code()

    def test_mutation_m6_weakened_1476_nonfatal_guard_turns_red_in_cmd_rotate(self) -> None:
        def _assert_1476_is_nonfatal_in_rotate() -> None:
            with tempfile.TemporaryDirectory() as td:
                helper = TestRotateSubcommand()
                cs, cf, rt, cli, rcpt_path = helper._seed_connected_state(Path(td))
                cf.delete_1476_countdown["cf-client-old"] = -1
                rcpt = wp.cmd_rotate(
                    rt,
                    cf_client=cli,
                    receipt_path=rcpt_path,
                    worker_password=CANARY_WORKER_PASS,
                    new_cert_common_name="sv-worker-mut6",
                    delete_retries=1,
                    delete_backoff_sec=0.0,
                )
                self.assertTrue(rcpt["rotation_succeeded"])
                self.assertEqual(len(rcpt["pending_cf_cert_deletions"]), 1)

        _assert_1476_is_nonfatal_in_rotate()
        with mock.patch.object(wp, "CF_CERT_IN_USE_ERROR_CODE", 9999):
            with self.assertRaises(wp.CloudflareApiError):
                _assert_1476_is_nonfatal_in_rotate()

    def test_mutation_m7_weakened_30_day_expiry_threshold_turns_red_in_cmd_plan(self) -> None:
        def _assert_25_day_cert_triggers_discord_in_plan(warn_days: int) -> None:
            with tempfile.TemporaryDirectory() as td:
                rcpt = Path(td) / "r.json"
                rcpt.write_text(json.dumps({"cert_expires_at": "2027-01-20T12:00:00Z", "cert_common_name": "sv-c1"}), encoding="utf-8")
                posts: list[str] = []
                rt = _make_runtime(_FakeCloudSqlEnv(), _FakeCloudflareApi())
                rt.http_post = lambda u, h, b, t: (posts.append(b.decode("utf-8")) or (204, ""))
                out = wp.cmd_plan(rt, receipt_path=rcpt, warn_days=warn_days, discord_webhook_url=CANARY_DISCORD_WEBHOOK)
                self.assertTrue(out["cert_expiry"]["alert_required"])
                self.assertEqual(len(posts), 1)

        _assert_25_day_cert_triggers_discord_in_plan(30)
        with self.assertRaises(AssertionError):
            _assert_25_day_cert_triggers_discord_in_plan(7)

    def test_mutation_m8_weakened_no_cert_reason_regex_turns_red_in_cmd_open(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _assert_rejects_non_cert_timeout() -> None:
            cs = _FakeCloudSqlEnv()
            rt = _make_runtime(cs, _FakeCloudflareApi())
            base_probe = _make_direct_pg_probe(cs)
            rt.direct_pg_probe = lambda **kw: (_ for _ in ()).throw(TimeoutError("tcp timeout")) if not kw.get("client_cert_pem") else base_probe(**kw)
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_open(
                    rt,
                    pg_spec=pg_spec,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    client_cert_pem=CANARY_CLIENT_CERT_PEM,
                    client_key_pem=CANARY_PRIV_KEY_PEM,
                )
            self.assertEqual(cs.close_patch_attempts, 1)

        _assert_rejects_non_cert_timeout()
        with mock.patch.object(wp, "_CERT_REJECTION_RE", mock.Mock(search=lambda _s: True)):
            with self.assertRaises(AssertionError):
                _assert_rejects_non_cert_timeout()

    def test_mutation_m9_weakened_hyperdrive_caching_readback_turns_red_in_cmd_connect(self) -> None:
        def _assert_rejects_caching_enabled_in_connect() -> None:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi()
            cf.force_hd_caching_enabled = True
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_connect(
                    rt,
                    cf_client=cli,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    cf_ca_cert_id="cf-ca-1",
                    cf_client_cert_id="cf-cl-1",
                )
            self.assertEqual(cf.hyperdrives, {})

        _assert_rejects_caching_enabled_in_connect()
        with mock.patch.object(wp, "verify_hyperdrive_readback", lambda *a, **kw: None):
            with self.assertRaises(AssertionError):
                _assert_rejects_caching_enabled_in_connect()


if __name__ == "__main__":
    unittest.main()
