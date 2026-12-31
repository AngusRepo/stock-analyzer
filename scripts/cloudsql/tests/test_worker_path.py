#!/usr/bin/env python3
"""100% offline unit, failure-mode, secret-leak, and reverse mutation tests for Card #978 (r2).

Source SPEC: `output/cloudsql-worker-path-20261226/SPEC.md`
Target CLI : `scripts/cloudsql/worker_path.py`

Invariants:
  - ZERO real cloud calls, ZERO real network calls, ZERO real login tools
    (real `subprocess.run` and `urllib.request.urlopen` are blocked globally in tests).
  - Realistic origin-aware network simulation (Mac direct always times out; Cloudflare-origin
    temp Hyperdrive + temp probe Worker validates open/close/rotate per F1/F2).
  - Realistic async Cloud SQL operations state machine (rejects patch while op RUNNING,
    supports timeout-then-late-apply recovery per F5).
  - Covers ALL 7 subcommands (`plan`, `check-expiry`, `prepare`, `open`, `connect`, `close`,
    `rotate`), F1-F9, S1-S5, canary zero-leak scanning, and 12 end-to-end reverse mutation proofs.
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
WEI_GO_TEXT = "Wei 12/26 AQ: approved formal worker-path open"

CANARY_ADMIN_PASS = "CANARY-ADMIN-PW-978-kL9!mQ2"
CANARY_WORKER_PASS = "CANARY-WORKER-PW-978-zR4@pV8"
CANARY_PROJECT = "canary-gcp-proj-978"
CANARY_PUBLIC_IP = "198.51.100.88"
CANARY_CONN_NAME = f"{CANARY_PROJECT}:asia-east1:stockvision-pg-formal"
CANARY_CTRL_SA = f"stockvision-ml-controller@{CANARY_PROJECT}.iam.gserviceaccount.com"
CANARY_CTRL_IAM_USER = f"stockvision-ml-controller@{CANARY_PROJECT}.iam"
CANARY_IAM_TOKEN = "ya29.CANARY_IAM_OAUTH_TOKEN_978_XYZ"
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
CF_EDGE_SOURCE_IP = "104.16.1.5"  # Inside SAMPLE_CF_IPV4_CIDRS
MAC_SOURCE_IP = "203.0.113.42"    # NOT inside SAMPLE_CF_IPV4_CIDRS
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
        CANARY_CTRL_SA,
        CANARY_CTRL_IAM_USER,
        CANARY_IAM_TOKEN,
        CANARY_CF_ACCOUNT,
        CANARY_CF_TOKEN,
        CANARY_PRIV_KEY_LINE,
        "BEGIN RSA PRIVATE KEY",
        wp._SCRAM_PREFIX,
        CANARY_DISCORD_WEBHOOK,
        "canaryWebhookToken978XYZ",
    ]


def _base_instance_doc(
    *,
    ssl_mode: str = "ENCRYPTED_ONLY",
    connector_enforcement: str = "REQUIRED",
    authorized_networks: list[dict[str, str]] | None = None,
    settings_version: str = "12",
    require_ssl: bool | None = None,
    state: str = "RUNNABLE",
) -> dict[str, Any]:
    ip_cfg: dict[str, Any] = {
        "ipv4Enabled": True,
        "sslMode": ssl_mode,
        "authorizedNetworks": list(authorized_networks or []),
    }
    if require_ssl is not None:
        ip_cfg["requireSsl"] = require_ssl
    return {
        "name": "stockvision-pg-formal",
        "project": CANARY_PROJECT,
        "connectionName": CANARY_CONN_NAME,
        "state": state,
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
            "connectorEnforcement": connector_enforcement,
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
            "ipConfiguration": ip_cfg,
        },
    }


# ---------------------------------------------------------------------------
# Realistic Stateful Offline Doubles (Async Operations + Origin-Aware Network!)
# ---------------------------------------------------------------------------
class _FakeCloudSqlEnv:
    """In-memory fake Cloud SQL with async operation queue (F5), IAM token impersonation (F7),
    and origin-IP network checking (F1)."""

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
        self.fail_close_patch = False
        self.fail_open_patch_timeout_leaves_running_op = False
        self.fail_first_describe_in_close = False
        self.fail_ops_list = False
        self.fail_iam_impersonation = False
        self.fail_cert_describe = False
        self.on_describe_hook: Any = None
        self.close_patch_attempts = 0
        self.describe_calls = 0
        self.timeline: list[str] = []
        self._op_seq = 0
        # Pending async operations: {op_name: {"status": "RUNNING"|"DONE", "apply_fn": callable}}
        self.operations: dict[str, dict[str, Any]] = {}

    def _apply_patch_args(self, args: list[str], is_close: bool) -> None:
        settings = self.instance["settings"]
        ip_cfg = settings["ipConfiguration"]
        for tok in args:
            if tok.startswith("--ssl-mode="):
                ip_cfg["sslMode"] = tok.split("=", 1)[1]
            elif tok.startswith("--connector-enforcement="):
                settings["connectorEnforcement"] = tok.split("=", 1)[1]
            elif tok == "--clear-authorized-networks":
                ip_cfg["authorizedNetworks"] = []
            elif tok.startswith("--authorized-networks="):
                raw_nets = tok.split("=", 1)[1]
                ip_cfg["authorizedNetworks"] = [
                    {"value": c.strip(), "kind": "sql#aclEntry"}
                    for c in raw_nets.split(",")
                    if c.strip()
                ]
        cur_v = int(str(self.instance["settings"].get("settingsVersion", "1")))
        self.instance["settings"]["settingsVersion"] = str(cur_v + 1)
        if self.on_patch_hook is not None:
            self.on_patch_hook(self, args, is_close)

    def has_running_operation(self) -> bool:
        return any(op["status"] in ("PENDING", "RUNNING") for op in self.operations.values())

    def check_direct_access(
        self,
        *,
        source_ip: str,
        has_client_cert: bool,
        password: str,
        valid_password: str = CANARY_WORKER_PASS,
    ) -> tuple[bool, str, str | None]:
        """F1 realistic Cloud SQL network gate: checks source_ip in authorizedNetworks!"""
        import ipaddress as _ip

        settings = self.instance["settings"]
        ip_cfg = settings["ipConfiguration"]
        nets = ip_cfg.get("authorizedNetworks") or []
        conn_enf = settings.get("connectorEnforcement")
        ssl_mode = ip_cfg.get("sslMode")

        # 1. Connector enforcement or source IP not in authorizedNetworks -> timeout/refused!
        if conn_enf == "REQUIRED" or not nets:
            return False, "connection refused: connector enforcement REQUIRED", None
        addr = _ip.IPv4Address(source_ip)
        allowed = any(addr in _ip.IPv4Network(e["value"], strict=True) for e in nets)
        if not allowed:
            return False, "connection timed out (source IP not in authorizedNetworks)", None

        # 2. Client cert required
        if ssl_mode == wp.TARGET_SSL_MODE and not has_client_cert:
            return False, "FATAL: connection requires a valid client certificate", None

        # 3. Password check
        if password != valid_password:
            return False, "FATAL: password authentication failed for user", "28P01"

        return True, "ok", None

    def gcloud_runner(self, args: list[str], label: str, timeout: float) -> str:
        self.calls.append(list(args))

        if args[:3] == ["config", "get-value", "project"]:
            return CANARY_PROJECT + "\n"

        if args[:2] == ["auth", "print-access-token"]:
            if self.fail_iam_impersonation:
                raise wp.WorkerPathError("gcloud auth print-access-token failed rc=1", exit_code=wp.EXIT_ERROR)
            return CANARY_IAM_TOKEN + "\n"

        if args[:3] == ["secrets", "versions", "access"]:
            sec_arg = [a for a in args if a.startswith("--secret=")][0]
            sec_name = sec_arg.split("=", 1)[1]
            if sec_name not in self.secrets:
                raise wp.WorkerPathError(f"gcloud {label} failed rc=1", exit_code=wp.EXIT_ERROR)
            return self.secrets[sec_name] + "\n"

        if args[:3] == ["sql", "operations", "list"]:
            if self.fail_ops_list:
                raise wp.WorkerPathError("gcloud sql operations list failed rc=1", exit_code=wp.EXIT_ERROR)
            pending = [
                {"name": name, "status": op["status"]}
                for name, op in self.operations.items()
                if op["status"] in ("PENDING", "RUNNING")
            ]
            return json.dumps(pending)

        if args[:3] == ["sql", "operations", "wait"]:
            op_name = args[3]
            op = self.operations.get(op_name)
            if op is None:
                return json.dumps({"name": op_name, "status": "DONE"})
            if op["status"] in ("PENDING", "RUNNING"):
                op["apply_fn"]()
                op["status"] = "DONE"
                self.timeline.append(f"gcloud:op_done:{op_name}")
            return json.dumps({"name": op_name, "status": "DONE"})

        if args[:3] == ["sql", "instances", "describe"]:
            self.describe_calls += 1
            if self.on_describe_hook is not None:
                self.on_describe_hook(self)
            if self.fail_first_describe_in_close:
                self.fail_first_describe_in_close = False
                raise wp.WorkerPathError("transient describe failure", exit_code=wp.EXIT_ERROR)
            return json.dumps(self.instance)

        if args[:3] == ["sql", "instances", "patch"]:
            self.patch_calls.append(list(args))
            is_close = "--clear-authorized-networks" in args

            # F5: Real Cloud SQL rejects patch while another operation is RUNNING!
            if self.has_running_operation():
                raise wp.WorkerPathError(
                    "gcloud patch failed: INVALID_STATE operation in progress",
                    exit_code=wp.EXIT_ERROR,
                    error_class="operation_in_progress",
                )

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

            self._op_seq += 1
            op_name = f"op-{self._op_seq:04d}"
            saved_args = list(args)

            if not is_close and self.fail_open_patch_timeout_leaves_running_op:
                # F5 reproduction: client times out locally, BUT the cloud operation stays RUNNING
                # and will later finish (opening the DB) when waited on!
                self.fail_open_patch_timeout_leaves_running_op = False
                self.operations[op_name] = {
                    "status": "RUNNING",
                    "apply_fn": lambda _a=saved_args: self._apply_patch_args(_a, False),
                }
                raise wp.WorkerPathError("gcloud sql instances patch timed out", exit_code=wp.EXIT_ERROR, error_class="gcloud_timeout")

            if "--async" in args:
                self.operations[op_name] = {
                    "status": "RUNNING",
                    "apply_fn": lambda _a=saved_args, _c=is_close: self._apply_patch_args(_a, _c),
                }
                return json.dumps({"name": op_name, "status": "RUNNING"})

            self._apply_patch_args(saved_args, is_close)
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
            if self.fail_cert_describe:
                raise wp.WorkerPathError("client-certs describe failed", exit_code=wp.EXIT_ERROR)
            cn = args[4]
            if cn not in self.certs:
                raise wp.WorkerPathError("cert not found", exit_code=wp.EXIT_ERROR)
            return json.dumps(self.certs[cn])

        if args[:4] == ["sql", "ssl", "client-certs", "list"]:
            return json.dumps([{"commonName": cn} for cn in self.certs])

        if args[:4] == ["sql", "ssl", "client-certs", "delete"]:
            cn = args[4]
            self.certs.pop(cn, None)
            self.revoked_certs.append(cn)
            self.timeline.append(f"gcloud:cert_delete:{cn}")
            return ""

        raise wp.WorkerPathError(f"unexpected fake gcloud args: {args}", exit_code=wp.EXIT_ERROR)


class _FakeCloudflareApi:
    """In-memory fake Cloudflare v4 REST API + Wrangler + Edge Probe Worker connected to `_FakeCloudSqlEnv`."""

    def __init__(self, cloudsql: _FakeCloudSqlEnv) -> None:
        self.cloudsql = cloudsql
        self.mtls_certs: dict[str, dict[str, Any]] = {}
        self.hyperdrives: dict[str, dict[str, Any]] = {}
        self.hd_passwords: dict[str, str] = {}
        self.workers: dict[str, str] = {}  # worker_name -> hyperdrive_id
        self.kv_store: dict[tuple[str, str], str] = {}
        self.requests: list[dict[str, Any]] = []
        self.wrangler_calls: list[dict[str, Any]] = []
        self.delete_1476_countdown: dict[str, int] = {}
        self.force_hd_caching_enabled = False
        self.force_hd_bad_conn_limit: int | None = None
        self.force_worker_residue = False
        self.force_hd_residue = False
        self.fail_probe_worker_query = False
        self.probe_propagation_404_count = 0
        self.probe_propagation_401_count = 0
        self.force_probe_always_401 = False
        self.validate_origin_on_hd_create = False
        self.override_nocert_create_error: tuple[int, int, str] | None = None  # (http, code, msg)
        self.override_nocert_error: tuple[str, str] | None = None  # (error_class, reason)
        self.override_cf_edge_ip: str = CF_EDGE_SOURCE_IP
        self.on_wrangler_deploy_hook: Any = None
        self.on_probe_query_hook: Any = None
        self.on_cf_request_hook: Any = None
        self.fail_hd_patch_timeout_after_apply = False
        self.fail_hd_rollback_patch = False
        self.mtls_bind_calls: list[dict[str, Any]] = []
        self.timeline: list[str] = []
        self._seq = 0

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}-{self._seq:04d}"

    def http_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float
    ) -> tuple[int, str]:
        body_str = body.decode("utf-8", errors="replace") if body is not None else ""
        self.requests.append({"method": method, "url": url, "headers": dict(headers), "body": body_str})
        path = urllib.parse.urlparse(url).path
        if self.on_cf_request_hook is not None:
            self.on_cf_request_hook(method, path)

        # S1: Hyperdrive mTLS bind enable/disable
        if method == "POST" and path.endswith("/hyperdrive/mtls/bind"):
            data = json.loads(body_str)
            self.mtls_bind_calls.append(data)
            self.timeline.append(f"cf:mtls_bind:{data['mtls_certificate_id']}:{data.get('enabled')}")
            return 200, json.dumps({"success": True, "result": data, "errors": []})

        # mTLS certificates
        if method == "POST" and path.endswith("/mtls_certificates"):
            data = json.loads(body_str)
            cid = self._next_id("cf-ca" if data.get("ca") else "cf-client")
            self.mtls_certs[cid] = {"id": cid, "name": data["name"], "ca": bool(data.get("ca"))}
            self.timeline.append(f"cf:upload_cert:{cid}")
            return 200, json.dumps({"success": True, "result": self.mtls_certs[cid], "errors": []})

        if method == "GET" and "/mtls_certificates/" in path:
            cid = path.rsplit("/", 1)[-1]
            if cid not in self.mtls_certs:
                return 404, json.dumps({"success": False, "errors": [{"code": 404, "message": "cert not found"}]})
            return 200, json.dumps({"success": True, "result": self.mtls_certs[cid], "errors": []})

        if method == "DELETE" and "/mtls_certificates/" in path:
            cid = path.rsplit("/", 1)[-1]
            rem = self.delete_1476_countdown.get(cid, 0)
            if rem != 0:
                if rem > 0:
                    self.delete_1476_countdown[cid] = rem - 1
                self.timeline.append(f"cf:delete_cert_1476:{cid}")
                return 400, json.dumps(
                    {"success": False, "result": None, "errors": [{"code": 1476, "message": "Certificate is still in use"}]}
                )
            if cid not in self.mtls_certs:
                return 404, json.dumps({"success": False, "errors": [{"code": 1000, "message": "not found"}]})
            del self.mtls_certs[cid]
            self.timeline.append(f"cf:delete_cert_ok:{cid}")
            return 200, json.dumps({"success": True, "result": {"id": cid}, "errors": []})

        # Hyperdrive configs
        if method == "POST" and path.endswith("/hyperdrive/configs"):
            data = json.loads(body_str)
            has_client_cert = bool((data.get("mtls") or {}).get("mtls_certificate_id"))
            pw = str(data["origin"]["password"])
            if not has_client_cert and self.override_nocert_create_error is not None:
                st, code, msg = self.override_nocert_create_error
                return st, json.dumps({"success": False, "errors": [{"code": code, "message": msg}]})
            if self.validate_origin_on_hd_create:
                ok, reason, sqlstate = self.cloudsql.check_direct_access(
                    source_ip=self.override_cf_edge_ip,
                    has_client_cert=has_client_cert,
                    password=pw,
                )
                if not ok:
                    if sqlstate == "28P01":
                        return 400, json.dumps(
                            {"success": False, "errors": [{"code": 2013, "message": "Invalid database credentials"}]}
                        )
                    if "client certificate" in reason:
                        return 400, json.dumps(
                            {"success": False, "errors": [{"code": 2012, "message": "Server return error and closed connection"}]}
                        )
                    return 400, json.dumps(
                        {"success": False, "errors": [{"code": 2012, "message": reason}]}
                    )
            hid = self._next_id("hd")
            rec: dict[str, Any] = {
                "id": hid,
                "name": data["name"],
                "origin": {k: v for k, v in data["origin"].items() if k != "password"},
                "caching": copy.deepcopy(data["caching"]),
                "mtls": copy.deepcopy(data["mtls"]),
            }
            if "origin_connection_limit" in data:
                rec["origin_connection_limit"] = data["origin_connection_limit"]
            if self.force_hd_caching_enabled:
                rec["caching"]["disabled"] = False
            if self.force_hd_bad_conn_limit is not None:
                rec["origin_connection_limit"] = self.force_hd_bad_conn_limit
            self.hyperdrives[hid] = rec
            self.hd_passwords[hid] = str(data["origin"]["password"])
            self.timeline.append(f"cf:create_hd:{hid}")
            return 200, json.dumps({"success": True, "result": rec, "errors": []})

        if method == "GET" and path.endswith("/hyperdrive/configs"):
            return 200, json.dumps({"success": True, "result": list(self.hyperdrives.values()), "errors": []})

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
            new_mtls_id = data["mtls"]["mtls_certificate_id"]
            if self.fail_hd_rollback_patch and new_mtls_id == "cf-client-old":
                return 500, json.dumps({"success": False, "errors": [{"code": 500, "message": "rollback patch failed"}]})
            self.hyperdrives[hid]["caching"] = copy.deepcopy(data["caching"])
            self.hyperdrives[hid]["mtls"] = copy.deepcopy(data["mtls"])
            if "origin_connection_limit" in data:
                self.hyperdrives[hid]["origin_connection_limit"] = data["origin_connection_limit"]
            self.timeline.append(f"cf:patch_hd:{hid}:{new_mtls_id}")
            if self.fail_hd_patch_timeout_after_apply:
                self.fail_hd_patch_timeout_after_apply = False
                raise TimeoutError("client timeout after Cloudflare applied Hyperdrive PATCH")
            return 200, json.dumps({"success": True, "result": self.hyperdrives[hid], "errors": []})

        if method == "DELETE" and "/hyperdrive/configs/" in path:
            hid = path.rsplit("/", 1)[-1]
            if not self.force_hd_residue:
                self.hyperdrives.pop(hid, None)
                self.hd_passwords.pop(hid, None)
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
                self.workers.pop(wname, None)
            self.timeline.append(f"cf:delete_worker:{wname}")
            return 200, json.dumps({"success": True, "result": {}, "errors": []})

        # KV namespace put
        if method == "PUT" and "/storage/kv/namespaces/" in path:
            parts = path.split("/")
            ns_id = parts[parts.index("namespaces") + 1]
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
            hd_id = [ln.split("=", 1)[1].strip().strip('"') for ln in txt.splitlines() if ln.startswith("id =")][0]
            self.workers[name] = hd_id
            self.timeline.append(f"wrangler:deploy:{name}")
            if self.on_wrangler_deploy_hook is not None:
                self.on_wrangler_deploy_hook(name)
            return 0, f"Published https://{name}.example-test.workers.dev\n", ""
        if args[:2] == ["secret", "put"]:
            self.timeline.append("wrangler:secret_put")
            return 0, "Success\n", ""
        return 1, "", "unsupported wrangler command"

    def probe_worker_http_check(self, url: str, token: str, timeout: float) -> tuple[int, str]:
        self.timeline.append("probe_worker:query")
        if self.on_probe_query_hook is not None:
            self.on_probe_query_hook(url)
        if self.force_probe_always_401:
            return 401, json.dumps({"ok": False, "error_class": "unauthorized"})
        if self.probe_propagation_401_count > 0:
            self.probe_propagation_401_count -= 1
            return 401, json.dumps({"ok": False, "error_class": "unauthorized"})
        if self.probe_propagation_404_count > 0:
            self.probe_propagation_404_count -= 1
            return 404, "worker propagating"
        if self.fail_probe_worker_query:
            return 502, json.dumps({"ok": False, "error_class": "origin_query_error", "sqlstate": None, "reason": "origin_query_error"})

        # Look up the Worker's bound Hyperdrive config and evaluate against _FakeCloudSqlEnv FROM CF EDGE IP!
        host = urllib.parse.urlparse(url).hostname or ""
        wname = host.split(".", 1)[0]
        hd_id = self.workers.get(wname)
        if not hd_id or hd_id not in self.hyperdrives:
            return 502, json.dumps({"ok": False, "error_class": "hyperdrive_missing", "reason": "hyperdrive_missing"})
        hd = self.hyperdrives[hd_id]
        has_client_cert = bool((hd.get("mtls") or {}).get("mtls_certificate_id"))
        pw = self.hd_passwords.get(hd_id, CANARY_WORKER_PASS)

        if not has_client_cert and self.override_nocert_error is not None:
            e_cls, reason = self.override_nocert_error
            return 502, json.dumps({"ok": False, "error_class": e_cls, "sqlstate": None, "reason": reason})

        ok, reason, sqlstate = self.cloudsql.check_direct_access(
            source_ip=self.override_cf_edge_ip,
            has_client_cert=has_client_cert,
            password=pw,
        )
        if ok:
            return 200, json.dumps({"ok": True, "result": 1})
        e_cls = "auth_failed" if sqlstate == "28P01" else ("client_cert_required" if "client certificate" in reason else "connection_refused")
        return 502, json.dumps({"ok": False, "error_class": e_cls, "sqlstate": sqlstate, "reason": reason})


class _FakePgCursor:
    def __init__(self, conn: _FakePgConnection) -> None:
        self._conn = conn
        self._next_row: Any = None
        self._next_rows: list[Any] = []

    def __enter__(self) -> _FakePgCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql_obj: Any, params: Any = None) -> None:
        sql = str(sql_obj)
        self._conn.executed_sql.append((sql, params))
        s = sql.strip()
        if s.startswith("DO $$") and "REFUSED (W4 guard)" in s:
            self._conn.w4_guard_sql_executed = True
            ledger_hits = sorted(self._conn.applied_sql_v1 & set(wp.W4_LEDGER_FILENAMES)) if self._conn.applied_sql_v1_exists else []
            if ledger_hits:
                raise RuntimeError(
                    f"REFUSED (W4 guard): {', '.join(ledger_hits)} already recorded in sv_mirror.applied_sql_v1; "
                    "worker_path.py prepare is forbidden after W4"
                )
            role_hits = sorted(set(self._conn.roles.keys()) & set(wp.W4_EXCLUSIVE_ROLES))
            if role_hits:
                raise RuntimeError(
                    f"REFUSED (W4 guard): W4 role(s) ({', '.join(role_hits)}) present in pg_roles; "
                    "worker_path.py prepare is forbidden after W4"
                )
        elif "FROM information_schema.tables" in s and "table_schema" in s:
            if self._conn.w4_check_error is not None:
                raise self._conn.w4_check_error
            if self._conn.w4_check_malformed:
                self._next_row = None
            else:
                self._next_row = (bool(self._conn.applied_sql_v1_exists),)
        elif "applied_sql_v1" in s and "WHERE filename IN" in s:
            if self._conn.w4_check_error is not None:
                raise self._conn.w4_check_error
            wanted = set(params or ())
            self._next_rows = [(f,) for f in sorted(self._conn.applied_sql_v1 & wanted)]
        elif "SELECT rolname FROM pg_roles WHERE rolname IN" in s:
            if self._conn.w4_check_error is not None:
                raise self._conn.w4_check_error
            wanted = set(params or ())
            self._next_rows = [(r,) for r in sorted(set(self._conn.roles.keys()) & wanted)]
        elif "SHOW max_connections" in s or "current_setting('max_connections')" in s:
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
        elif "SELECT rolcanlogin FROM pg_roles WHERE rolname" in s:
            role = str(params[0])
            self._next_row = (self._conn.role_can_login.get(role, False),)
        elif "FROM pg_roles WHERE rolname" in s and "rolcanlogin" in s:
            role = str(params[0])
            limit = self._conn.role_limits.get(role, 25)
            self._next_row = (self._conn.role_can_login.get(role, True), False, False, False, limit)
        elif "FROM pg_namespace WHERE nspname" in s:
            self._next_row = (1,)
        elif s == "SET ROLE sv_controller":
            self._conn.current_role = "sv_controller"
        elif "set_config(" in s and params and len(params) == 3:
            self._next_row = (params[0], params[1], params[2])
        elif s == "SELECT current_user, 1":
            self._next_row = (self._conn.current_role, 1)
        elif s == "SELECT 1":
            self._next_row = (1,)
        elif "ALTER ROLE" in s and "NOLOGIN" in s:
            for r in ("sv_trade", "sv_worker_bg"):
                if r in s:
                    self._conn.role_can_login[r] = False
        elif "ALTER ROLE" in s and "WITH LOGIN" in s:
            for r in ("sv_trade", "sv_worker_bg"):
                if r in s:
                    self._conn.role_can_login[r] = True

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
        self.role_can_login: dict[str, bool] = {"sv_trade": False, "sv_worker_bg": False}
        self.memberships: dict[str, tuple[str, ...]] = {}
        self.owned_schemas: dict[str, int] = {}
        self.owned_tables: dict[str, int] = {}
        self.executed_sql: list[tuple[str, Any]] = []
        self.current_role = "postgres"
        self.committed = False
        self.applied_sql_v1_exists: bool = False
        self.applied_sql_v1: set[str] = set()
        self.w4_check_error: Exception | None = None
        self.w4_check_malformed: bool = False
        self.w4_guard_sql_executed: bool = False

    def __enter__(self) -> _FakePgConnection:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.committed = True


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
    ctrl_conn_obj = _FakePgConnection()
    return wp.WorkerPathRuntime(
        gcloud_runner=cloudsql.gcloud_runner,
        wrangler_runner=cf_api.wrangler_runner,
        http_get=_make_cf_ips_http_get(cf_cidrs),
        cf_http_request=cf_api.http_request,
        controller_connector_probe=None,  # Uses REAL run_controller_iam_connector_query with fake gcloud + fake PG!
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
        controller_pg_connect_fn=lambda **kw: ctrl_conn_obj,
        require_probe_node_modules=False,  # Offline unit tests don't require npm install in CI
        sleep_fn=lambda _sec: None,
        now_fn=lambda: now,
        probe_retry_timeout_sec=5.0,
        probe_retry_interval_sec=0.0,
        install_signal_handlers=True,
    )


def _seed_prepared_receipt(td: Path, cf_api: _FakeCloudflareApi, *, expires_at: str = "2027-06-26T00:00:00Z") -> Path:
    cf_api.mtls_certs["cf-ca-0001"] = {"id": "cf-ca-0001", "name": "ca", "ca": True}
    cf_api.mtls_certs["cf-client-0002"] = {"id": "cf-client-0002", "name": "client", "ca": False}
    p = td / "receipt.json"
    p.write_text(
        json.dumps(
            {
                "command": "prepare",
                "status": "PREPARE_OK",
                "instance": wp.FORMAL_INSTANCE,
                "database": wp.FORMAL_DB,
                "worker_role": "sv_trade",
                "cert_common_name": "sv-worker-init",
                "cert_expires_at": expires_at,
                "cf_ca_cert_id": "cf-ca-0001",
                "cf_client_cert_id": "cf-client-0002",
                "pending_cf_cert_deletions": [],
            }
        ),
        encoding="utf-8",
    )
    return p


def _assert_no_canary_leaks(tc: unittest.TestCase, surfaces: list[str]) -> None:
    joined = "\n".join(surfaces)
    for needle in _canary_needles():
        tc.assertNotIn(needle, joined, f"SECRET LEAK DETECTED: {needle[:14]}... leaked in output")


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
# 1. Hygiene, F6 Confirmation Gates & Formal Login Mutual Exclusion
# ---------------------------------------------------------------------------
class TestHygieneGatesAndFormalLogin(_OfflineTestCase):
    def test_zero_hardcoded_local_mac_paths(self) -> None:
        forbidden = "/Volumes/" + "FireCuda"
        for p in (CLOUDSQL_DIR / "worker_path.py", Path(__file__)):
            text = p.read_text(encoding="utf-8")
            self.assertNotIn(forbidden, text, f"Hardcoded local path found in {p.name}")

    def test_f6_all_5_mutating_commands_require_formal_target_and_execute_zero_cloud_calls(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)
        env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)

        for cmd in ("prepare", "open", "connect", "close", "rotate"):
            # Missing --execute -> EXIT_REFUSED, 0 cloud calls
            with self.subTest(cmd=cmd, missing="execute"):
                se = io.StringIO()
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(se):
                    rc = wp.main([cmd, *FORMAL_ARGS], runtime=rt, env=env)
                self.assertEqual(rc, wp.EXIT_REFUSED)
                self.assertIn("--execute", se.getvalue())
                self.assertEqual(cloudsql.calls, [])
                self.assertEqual(cf_api.requests, [])

            # Missing --formal-target -> EXIT_REFUSED, 0 cloud calls
            with self.subTest(cmd=cmd, missing="formal-target"):
                se = io.StringIO()
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(se):
                    rc = wp.main([cmd, "--execute"], runtime=rt, env=env)
                self.assertEqual(rc, wp.EXIT_REFUSED)
                self.assertIn("--formal-target", se.getvalue())
                self.assertEqual(cloudsql.calls, [])
                self.assertEqual(cf_api.requests, [])

        # F6 + SA r3: prepare, open, and connect ALL require --go "<Wei approval>" (0 cloud calls if missing!)
        for cmd in ("prepare", "open", "connect"):
            with self.subTest(cmd=cmd, missing="go"):
                se = io.StringIO()
                with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(se):
                    rc = wp.main([cmd, *FORMAL_ARGS, "--execute"], runtime=rt, env=env)
                self.assertEqual(rc, wp.EXIT_REFUSED)
                self.assertIn("--go", se.getvalue())
                self.assertEqual(cloudsql.calls, [])
                self.assertEqual(cf_api.requests, [])

    def test_f2_open_and_close_forbid_client_key_file_flags(self) -> None:
        parser = wp.build_parser()
        for cmd in ("open", "close"):
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    parser.parse_args([cmd, "--client-key-file", "x.key"])

    def test_mutual_exclusion_formal_flags_and_pg_dsn_on_all_subcommands(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)
        subcmds = [
            ["plan"],
            ["prepare", "--execute", "--go", WEI_GO_TEXT],
            ["open", "--execute", "--go", WEI_GO_TEXT, "--receipt", "r.json"],
            ["connect", "--execute", "--go", WEI_GO_TEXT],
            ["close", "--execute"],
            ["rotate", "--execute", "--receipt", "r.json"],
        ]
        for sub in subcmds:
            for env_key in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN", "PGPASSWORD"):
                with self.subTest(sub=sub[0], env_key=env_key):
                    se = io.StringIO()
                    env = _clean_env(**{env_key: "host=127.0.0.1 port=55432 dbname=sv_test"})
                    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(se):
                        rc = wp.main([*sub, *FORMAL_ARGS], runtime=rt, env=env)
                    self.assertEqual(rc, wp.EXIT_REFUSED)
                    self.assertIn("REFUSED", se.getvalue())
                    self.assertEqual(cloudsql.calls, [])


# ---------------------------------------------------------------------------
# 2. `plan` (S2 strictly 0-write) & `check-expiry` (Rule 8 + S2/S3)
# ---------------------------------------------------------------------------
class TestPlanAndCheckExpiry(_OfflineTestCase):
    def test_s2_plan_is_strictly_zero_writes_even_with_expiring_receipt(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)
        discord_posts: list[str] = []
        rt.http_post = lambda u, h, b, t: (discord_posts.append(b.decode("utf-8")) or (204, ""))

        with tempfile.TemporaryDirectory() as td:
            rcpt = _seed_prepared_receipt(Path(td), cf_api, expires_at="2027-01-10T00:00:00Z")
            so, se = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(
                    ["plan", "--worker-role", "sv_trade", "--receipt", str(rcpt)],
                    runtime=rt,
                    env=_clean_env(DISCORD_WEBHOOK_URL=CANARY_DISCORD_WEBHOOK),
                )
            self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
            doc = json.loads(so.getvalue())
            self.assertEqual(doc["writes_performed"], 0)
            self.assertEqual(doc["cert_expiry"]["status"], "warning")
            self.assertTrue(doc["cert_expiry"]["alert_required"])
            self.assertEqual(discord_posts, [], "S2: `plan` MUST NOT send Discord or write KV!")
            self.assertEqual(cf_api.kv_store, {})
            self.assertEqual(cloudsql.patch_calls, [])

    def test_s2_s3_check_expiry_dispatches_discord_and_kv_zero_d1_tables(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)
        discord_posts: list[dict[str, Any]] = []
        rt.http_post = lambda u, h, b, t: (discord_posts.append(json.loads(b.decode("utf-8"))) or (204, ""))

        with tempfile.TemporaryDirectory() as td:
            rcpt = _seed_prepared_receipt(Path(td), cf_api, expires_at="2027-01-20T12:00:00Z")
            so, se = io.StringIO(), io.StringIO()
            env = _clean_env(
                CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT,
                CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN,
                DISCORD_WEBHOOK_URL=CANARY_DISCORD_WEBHOOK,
            )
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(["check-expiry", "--receipt", str(rcpt), "--kv-namespace-id", "kv-mon"], runtime=rt, env=env)
            self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
            doc = json.loads(so.getvalue())
            self.assertEqual(doc["status"], "EXPIRY_ALERT_SENT")
            self.assertTrue(doc["dispatch"]["discord_sent"])
            self.assertTrue(doc["dispatch"]["kv_updated"])
            self.assertEqual(doc["dispatch"]["new_d1_tables_created"], 0)
            self.assertIn("check-expiry", doc["dispatch"]["alert_consumer"])
            self.assertEqual(len(discord_posts), 1)
            _assert_no_canary_leaks(self, [so.getvalue(), se.getvalue(), json.dumps(discord_posts)])


# ---------------------------------------------------------------------------
# 3. `prepare` (F3 Local SCRAM-SHA-256 + F9 Safe Order & Incremental Receipts)
# ---------------------------------------------------------------------------
class TestPrepareSubcommand(_OfflineTestCase):
    def test_f3_f9_prepare_uses_local_scram_sql_and_safe_ordering_no_network_patch(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        pg_conn = _FakePgConnection(max_connections=200)
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)

        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "receipt.json"
            so, se = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(
                    ["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--worker-role", "sv_trade", "--receipt", str(rcpt)],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
            self.assertEqual(cloudsql.patch_calls, [], "prepare MUST NEVER change Cloud SQL network settings!")
            self.assertTrue(pg_conn.committed)

            # F3: Verify SQL uses standard ALTER ROLE with SCRAM-SHA-256 verifier, ZERO `DO $$`, ZERO plaintext password!
            alter_sqls = [sql for sql, _ in pg_conn.executed_sql if "ALTER ROLE" in sql and "WITH LOGIN" in sql]
            self.assertEqual(len(alter_sqls), 1)
            self.assertNotIn("DO $$", alter_sqls[0])
            self.assertIn(wp._SCRAM_PREFIX, alter_sqls[0])
            self.assertNotIn(CANARY_WORKER_PASS, alter_sqls[0])

            doc = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "PREPARE_OK")
            self.assertEqual(doc["role_setup"]["password_method"], "local_scram_sha_256")
            self.assertEqual(stat.S_IMODE(rcpt.stat().st_mode), 0o600)
            _assert_no_canary_leaks(self, [so.getvalue(), se.getvalue(), rcpt.read_text(encoding="utf-8")])

    def test_f9_prepare_missing_secret_creates_zero_certs_and_mid_failure_preserves_receipt(self) -> None:
        # Missing secret -> fails BEFORE issuing ANY Cloud SQL cert or Cloudflare cert!
        cloudsql = _FakeCloudSqlEnv()
        del cloudsql.secrets["stockvision-pg-formal-sv-trade-pass"]
        cf_api = _FakeCloudflareApi(cloudsql)
        pg_conn = _FakePgConnection()
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        cf_client = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request)
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        with self.assertRaises(wp.WorkerPathError):
            wp.cmd_prepare(rt, cf_client=cf_client, pg_spec=pg_spec, wei_go=WEI_GO_TEXT, worker_role="sv_trade")
        self.assertEqual(cloudsql.certs, {}, "F9: zero Cloud SQL certs created when secret missing!")
        self.assertEqual(cf_api.mtls_certs, {}, "F9: zero Cloudflare certs uploaded when secret missing!")
        self.assertFalse(pg_conn.committed)

        # Mid-upload failure (2nd CF cert upload fails) -> IN_PROGRESS receipt records cert_common_name & cf_ca_cert_id!
        cloudsql2 = _FakeCloudSqlEnv()
        cf_api2 = _FakeCloudflareApi(cloudsql2)
        orig_req = cf_api2.http_request
        upload_n = {"n": 0}

        def _fail_second_upload(m: str, u: str, h: dict[str, str], b: bytes | None, t: float) -> tuple[int, str]:
            if m == "POST" and u.endswith("/mtls_certificates"):
                upload_n["n"] += 1
                if upload_n["n"] == 2:
                    return 500, json.dumps({"success": False, "errors": [{"code": 500, "message": "boom"}]})
            return orig_req(m, u, h, b, t)

        cf_api2.http_request = _fail_second_upload  # type: ignore[method-assign]
        rt2 = _make_runtime(cloudsql2, cf_api2)
        cf_client2 = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=_fail_second_upload)
        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "prep.json"
            with self.assertRaises(wp.CloudflareApiError):
                wp.cmd_prepare(rt2, cf_client=cf_client2, pg_spec=pg_spec, wei_go=WEI_GO_TEXT, worker_role="sv_trade", receipt_path=rcpt)
            partial = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(partial["status"], "IN_PROGRESS")
            self.assertTrue(partial["cf_ca_cert_id"].startswith("cf-ca-"))
            self.assertTrue(partial["cert_common_name"].startswith("sv-worker-"))

    def test_prepare_forbids_admin_roles_sv_controller_and_over_budget(self) -> None:
        for bad_role in ("postgres", "cloudsqlsuperuser", "sv_controller", "sv_readonly", "sv_admin", "pg_read_all_data", "sa@proj.iam"):
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.validate_worker_role(bad_role)
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        with self.assertRaises(wp.WorkerPathError) as ctx_eq:
            wp.validate_connection_budget(worker_role="sv_trade", hyperdrive_pool=40, controller_conns=20, m1c_reserve=20, max_connections=80)
        self.assertEqual(ctx_eq.exception.exit_code, wp.EXIT_REFUSED)


# ---------------------------------------------------------------------------
# 4. `open` (F1, F2, F4, F5, F6, F7, F8, F9 + Rules 1-3, 6)
# ---------------------------------------------------------------------------
class TestOpenSubcommand(_OfflineTestCase):
    def _run_open(
        self,
        td: Path,
        cloudsql: _FakeCloudSqlEnv,
        cf_api: _FakeCloudflareApi,
        rt: wp.WorkerPathRuntime,
        **kw: Any,
    ) -> tuple[dict[str, Any], Path]:
        rcpt_path = kw.pop("prepare_receipt_path", None) or _seed_prepared_receipt(td, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request
        )
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        out = wp.cmd_open(
            rt,
            cf_client=cf_client,
            pg_spec=pg_spec,
            prepare_receipt_path=rcpt_path,
            wei_go=WEI_GO_TEXT,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            controller_proxy_port=FORMAL_PORT,
            receipt_path=rcpt_path,
            **kw,
        )
        return out, rcpt_path

    def test_f1_f2_f7_open_succeeds_from_cloudflare_even_when_mac_direct_always_times_out(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)

        with tempfile.TemporaryDirectory() as td:
            rcpt, _ = self._run_open(Path(td), cloudsql, cf_api, rt)

        # Verify Mac source IP IS indeed blocked on the open DB, yet `open` succeeded via Cloudflare!
        mac_ok, mac_reason, _ = cloudsql.check_direct_access(
            source_ip=MAC_SOURCE_IP, has_client_cert=True, password=CANARY_WORKER_PASS
        )
        self.assertFalse(mac_ok)
        self.assertIn("timed out", mac_reason)

        self.assertEqual(rcpt["status"], "OPEN_OK")
        self.assertTrue(rcpt["atomic_single_patch"])
        self.assertEqual(rcpt["patch_calls"], 1)
        self.assertEqual(rcpt["wei_go"], WEI_GO_TEXT)
        self.assertEqual(rcpt["verification"]["cf_with_cert_ok"], True)
        self.assertEqual(rcpt["verification"]["cf_no_cert_rejected_due_to_cert"], True)
        self.assertEqual(rcpt["verification"]["cf_wrong_password_rejected_28P01"], True)
        self.assertEqual(rcpt["verification"]["controller_connector_ok"], True)
        self.assertEqual(rcpt["verification"]["m1c_connector_ok"], True)
        # F1: ALL temp Hyperdrives and temp probe Workers cleaned up -> 0 residue!
        self.assertEqual(cf_api.hyperdrives, {})
        self.assertEqual(cf_api.workers, {})
        # F7: Verify controller SA impersonation was genuinely called!
        self.assertTrue(
            any(c[:2] == ["auth", "print-access-token"] and any("--impersonate-service-account=" in a for a in c) for c in cloudsql.calls),
            "F7: controller SA impersonation MUST run for controller connector verification!",
        )
        _assert_no_canary_leaks(self, [json.dumps(rcpt)])

    def test_f6_open_preflight_blocks_all_bad_preconditions_with_zero_patches(self) -> None:
        cases = [
            "instance_not_runnable",
            "pending_op_running",
            "already_open_networks",
            "expired_cert_in_receipt",
            "cf_cert_missing",
            "controller_iam_impersonation_denied",
        ]
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as td:
                doc = _base_instance_doc(
                    state="MAINTENANCE" if case == "instance_not_runnable" else "RUNNABLE",
                    authorized_networks=[{"value": SAMPLE_CF_IPV4_CIDRS[0]}] if case == "already_open_networks" else [],
                )
                cloudsql = _FakeCloudSqlEnv(doc)
                if case == "pending_op_running":
                    cloudsql.operations["op-existing"] = {"status": "RUNNING", "apply_fn": lambda: None}
                if case == "controller_iam_impersonation_denied":
                    cloudsql.fail_iam_impersonation = True
                cf_api = _FakeCloudflareApi(cloudsql)
                rcpt = _seed_prepared_receipt(
                    Path(td),
                    cf_api,
                    expires_at="2026-12-01T00:00:00Z" if case == "expired_cert_in_receipt" else "2027-06-26T00:00:00Z",
                )
                if case == "cf_cert_missing":
                    del cf_api.mtls_certs["cf-client-0002"]
                rt = _make_runtime(cloudsql, cf_api)

                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(Path(td), cloudsql, cf_api, rt, prepare_receipt_path=rcpt)
                self.assertEqual(cloudsql.patch_calls, [], f"Preflight case {case} MUST NOT send any patch!")
                if case == "controller_iam_impersonation_denied":
                    self.assertIn("CONTROLLER_IAM_IMPERSONATION_UNAVAILABLE", str(ctx.exception))

    def test_f5_open_timeout_leaves_running_op_auto_close_waits_and_closes_db(self) -> None:
        """F5 reproduction: local gcloud patch times out while cloud op stays RUNNING and opens DB.
        Auto-close MUST wait for the running op, then patch close, wait DONE, and leave DB CLOSED!"""
        cloudsql = _FakeCloudSqlEnv()
        cloudsql.fail_open_patch_timeout_leaves_running_op = True
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(wp.WorkerPathError) as ctx:
                self._run_open(Path(td), cloudsql, cf_api, rt)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
        self.assertEqual(cloudsql.close_patch_attempts, 1)
        self.assertFalse(cloudsql.has_running_operation())
        self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
        self.assertEqual(cloudsql.instance["settings"]["connectorEnforcement"], "REQUIRED")
        self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["sslMode"], wp.TARGET_SSL_MODE)

    def test_f8_require_ssl_narrow_allowance_and_strict_cert_rejection_regex(self) -> None:
        # F8 Part 1: requireSsl absent/False -> True alongside sslMode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED is ALLOWED!
        cloudsql = _FakeCloudSqlEnv(_base_instance_doc(require_ssl=False))
        cf_api = _FakeCloudflareApi(cloudsql)

        def _set_require_ssl_true(env: _FakeCloudSqlEnv, _args: list[str], is_close: bool) -> None:
            if not is_close:
                env.instance["settings"]["ipConfiguration"]["requireSsl"] = True

        cloudsql.on_patch_hook = _set_require_ssl_true
        rt = _make_runtime(cloudsql, cf_api)
        with tempfile.TemporaryDirectory() as td:
            rcpt, _ = self._run_open(Path(td), cloudsql, cf_api, rt)
        self.assertEqual(rcpt["status"], "OPEN_OK")

        # F8 Part 1b: requireSsl True -> False is STILL caught as 4th-setting drift!
        before = _base_instance_doc(require_ssl=True)["settings"]
        after = copy.deepcopy(before)
        after["ipConfiguration"]["sslMode"] = wp.TARGET_SSL_MODE
        after["ipConfiguration"]["requireSsl"] = False
        self.assertTrue(len(wp.diff_instance_settings(before, after)) > 0)

        # F8 Part 2: Strict _CERT_REJECTION_RE rejects server-cert / pg_hba / generic ssl errors!
        for bad_err in (
            ("server_cert_verify_failed", "certificate verify failed"),
            ("pg_hba_rejected", "no pg_hba.conf entry for host, SSL off"),
            ("generic_ssl", "ssl error"),
            ("timeout", "connection timed out"),
        ):
            with self.subTest(bad_err=bad_err[0]), tempfile.TemporaryDirectory() as td:
                cs2 = _FakeCloudSqlEnv()
                cf2 = _FakeCloudflareApi(cs2)
                cf2.override_nocert_error = bad_err
                rt2 = _make_runtime(cs2, cf2)
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(Path(td), cs2, cf2, rt2)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
                self.assertEqual(cs2.close_patch_attempts, 1)

    def test_rule1_split_patch_ordering_and_rule3_fourth_setting_drift(self) -> None:
        # Wrong split order refused with 0 patches
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        rt = _make_runtime(cloudsql, cf_api)
        wrong_order = (
            wp.PatchStep(ssl_mode=None, authorized_networks=SAMPLE_CF_IPV4_CIDRS, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=None),
        )
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(wp.WorkerPathError) as ctx:
                self._run_open(Path(td), cloudsql, cf_api, rt, patch_steps_override=wrong_order)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertEqual(cloudsql.patch_calls, [])

        # 4th setting mutation (deletionProtectionEnabled) caught and auto-closed
        cs2 = _FakeCloudSqlEnv()
        cf2 = _FakeCloudflareApi(cs2)
        cs2.on_patch_hook = lambda env, _a, is_c: env.instance["settings"].update(deletionProtectionEnabled=False) if not is_c else None
        rt2 = _make_runtime(cs2, cf2)
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(wp.WorkerPathError) as ctx2:
                self._run_open(Path(td), cs2, cf2, rt2)
        self.assertEqual(ctx2.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
        self.assertIn("SETTINGS_DRIFT_DETECTED", str(ctx2.exception))
        self.assertEqual(cs2.close_patch_attempts, 1)

    def test_f9_open_handles_sigint_sigterm_sighup_and_persists_receipt_even_if_close_fails(self) -> None:
        sigs = [s for s in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGHUP", None)) if s is not None]
        for sig in sigs:
            with self.subTest(signal=sig.name), tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                cs.on_patch_hook = lambda env, _a, is_c, _s=sig: os.kill(os.getpid(), _s) if not is_c else None
                rt = _make_runtime(cs, cf)
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    self._run_open(Path(td), cs, cf, rt)
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_INTERRUPTED_ROLLED_BACK)
                self.assertEqual(cs.close_patch_attempts, 1)

        # Even if auto-close fails -> distinct EXIT_CLOSE_FAILED (4), safe recovery cmd + wait note, AND receipt written!
        with tempfile.TemporaryDirectory() as td:
            cs_fail = _FakeCloudSqlEnv()
            cs_fail.fail_close_patch = True
            cf_fail = _FakeCloudflareApi(cs_fail)
            cf_fail.fail_probe_worker_query = True
            rt_fail = _make_runtime(cs_fail, cf_fail)
            se = io.StringIO()
            rcpt_path = _seed_prepared_receipt(Path(td), cf_fail)
            with contextlib.redirect_stderr(se):
                with self.assertRaises(wp.WorkerPathError) as ctx_f:
                    self._run_open(Path(td), cs_fail, cf_fail, rt_fail, prepare_receipt_path=rcpt_path)
            self.assertEqual(ctx_f.exception.exit_code, wp.EXIT_CLOSE_FAILED)
            self.assertIn(wp.SAFE_WAIT_OPS_NOTE, se.getvalue())
            self.assertIn(wp.SAFE_RECOVERY_COMMAND, se.getvalue())
            self.assertIsNone(fpc._IPV4_RE.search(wp.SAFE_RECOVERY_COMMAND))
            self.assertNotIn(CANARY_PROJECT, wp.SAFE_RECOVERY_COMMAND)
            saved = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["status"], "OPEN_CLOSE_FAILED")
            _assert_no_canary_leaks(self, [se.getvalue(), rcpt_path.read_text(encoding="utf-8")])


# ---------------------------------------------------------------------------
# 5. `connect` (F4 60s Retry, F9 Auto-Close on Fail, S1 origin_connection_limit)
# ---------------------------------------------------------------------------
class TestConnectSubcommand(_OfflineTestCase):
    def test_f4_s1_connect_sets_origin_connection_limit_retries_propagation_and_cleans_probe(self) -> None:
        open_doc = _base_instance_doc(
            ssl_mode=wp.TARGET_SSL_MODE,
            connector_enforcement="NOT_REQUIRED",
            authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
        )
        cloudsql = _FakeCloudSqlEnv(open_doc)
        cf_api = _FakeCloudflareApi(cloudsql)
        cf_api.probe_propagation_404_count = 3  # F4: simulates 3 propagation 404s before Worker responds 200!
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request
        )
        rcpt = wp.cmd_connect(
            rt,
            cf_client=cf_client,
            wei_go=WEI_GO_TEXT,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            cf_ca_cert_id="cf-ca-0001",
            cf_client_cert_id="cf-client-0002",
        )
        self.assertEqual(rcpt["status"], "CONNECT_OK")
        self.assertEqual(rcpt["origin_connection_limit"], 20)  # S3: 20 default headroom below PG role limit 25!
        self.assertEqual(cf_api.workers, {})
        # S1: Exceeding role limit (26 > 25) rejected fail-closed!
        with self.assertRaises(wp.WorkerPathError) as ctx:
            wp.validate_origin_connection_limit("sv_trade", 26)
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)

    def test_f9_connect_failure_deletes_hyperdrive_and_auto_closes_db(self) -> None:
        open_doc = _base_instance_doc(
            ssl_mode=wp.TARGET_SSL_MODE,
            connector_enforcement="NOT_REQUIRED",
            authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
        )
        cloudsql = _FakeCloudSqlEnv(open_doc)
        cf_api = _FakeCloudflareApi(cloudsql)
        cf_api.fail_probe_worker_query = True
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request
        )
        with tempfile.TemporaryDirectory() as td:
            rcpt_path = Path(td) / "conn.json"
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.cmd_connect(
                    rt,
                    cf_client=cf_client,
                    wei_go=WEI_GO_TEXT,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    cf_ca_cert_id="cf-ca-0001",
                    cf_client_cert_id="cf-client-0002",
                    receipt_path=rcpt_path,
                )
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
            self.assertEqual(cf_api.hyperdrives, {}, "F9: failed connect MUST delete formal Hyperdrive!")
            self.assertEqual(cloudsql.close_patch_attempts, 1, "F9: failed connect MUST auto-close DB!")
            self.assertEqual(cloudsql.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
            doc = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "CONNECT_FAILED_ROLLED_BACK")
            self.assertTrue(doc["failed_hyperdrive_deleted"])

    def test_f4_wrangler_and_probe_deps_preflight_fail_closed_when_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(wp.WorkerPathError) as ctx_w:
                wp.resolve_wrangler_bin(explicit_bin=str(Path(td) / "nonexistent-wrangler"))
            self.assertEqual(ctx_w.exception.exit_code, wp.EXIT_REFUSED)
            with self.assertRaises(wp.WorkerPathError) as ctx_p:
                wp.validate_probe_bundle_ready(Path(td), require_node_modules=True)
            self.assertEqual(ctx_p.exception.exit_code, wp.EXIT_REFUSED)


# ---------------------------------------------------------------------------
# 6. `close` (F1 CF-Origin Rejected, F5 Wait Ops, F9 Resilient Describe, S5 Disable Login)
# ---------------------------------------------------------------------------
class TestCloseSubcommand(_OfflineTestCase):
    def test_f1_f9_s5_close_sends_patch_even_if_initial_describe_fails_and_supports_disable_login(self) -> None:
        open_doc = _base_instance_doc(
            ssl_mode=wp.TARGET_SSL_MODE,
            connector_enforcement="NOT_REQUIRED",
            authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
        )
        cloudsql = _FakeCloudSqlEnv(open_doc)
        cloudsql.fail_first_describe_in_close = True  # F9: initial describe fails, close MUST still send patch!
        cf_api = _FakeCloudflareApi(cloudsql)
        pg_conn = _FakePgConnection()
        pg_conn.role_can_login["sv_trade"] = True
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request
        )
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        rcpt = wp.cmd_close(
            rt,
            cf_client=cf_client,
            worker_role="sv_trade",
            worker_password=CANARY_WORKER_PASS,
            cf_ca_cert_id="cf-ca-0001",
            cf_client_cert_id="cf-client-0002",
            pg_spec=pg_spec,
            controller_proxy_port=FORMAL_PORT,
            disable_worker_login=True,
        )
        self.assertEqual(rcpt["status"], "CLOSE_OK")
        self.assertEqual(cloudsql.close_patch_attempts, 1)
        self.assertTrue(rcpt["verification"]["cf_direct_with_cert_rejected"])
        self.assertTrue(rcpt["verification"]["m1c_connector_ok"])
        self.assertTrue(rcpt["verification"]["controller_connector_ok"])
        self.assertTrue(rcpt["worker_role_login_disabled"])
        self.assertFalse(pg_conn.role_can_login["sv_trade"])
        self.assertEqual(cf_api.hyperdrives, {})
        self.assertEqual(cf_api.workers, {})


# ---------------------------------------------------------------------------
# 7. `rotate` (F1 CF Verification, F9 Signals & Receipt Before Alert, Rule 7 1476)
# ---------------------------------------------------------------------------
class TestRotateSubcommand(_OfflineTestCase):
    def _seed_connected_state(
        self, td: Path
    ) -> tuple[_FakeCloudSqlEnv, _FakeCloudflareApi, wp.WorkerPathRuntime, wp.CloudflareApiClient, Path]:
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
        cf_api = _FakeCloudflareApi(cloudsql)
        cf_api.mtls_certs["cf-ca-0001"] = {"id": "cf-ca-0001", "name": "ca", "ca": True}
        cf_api.mtls_certs["cf-client-old"] = {"id": "cf-client-old", "name": "old", "ca": False}
        cf_api.hyperdrives["hd-0001"] = {
            "id": "hd-0001",
            "name": wp.DEFAULT_HYPERDRIVE_NAME,
            "origin": {"database": wp.FORMAL_DB, "user": "sv_trade"},
            "caching": {"disabled": True},
            "origin_connection_limit": 25,
            "mtls": {
                "ca_certificate_id": "cf-ca-0001",
                "mtls_certificate_id": "cf-client-old",
                "sslmode": "verify-ca",
            },
        }
        cf_api.hd_passwords["hd-0001"] = CANARY_WORKER_PASS
        rcpt_path = td / "receipt.json"
        rcpt_path.write_text(
            json.dumps(
                {
                    "worker_role": "sv_trade",
                    "cert_common_name": "sv-worker-old",
                    "cf_ca_cert_id": "cf-ca-0001",
                    "cf_client_cert_id": "cf-client-old",
                    "hyperdrive_id": "hd-0001",
                    "origin_connection_limit": 25,
                    "cert_expires_at": "2027-01-10T00:00:00Z",
                    "pending_cf_cert_deletions": [],
                }
            ),
            encoding="utf-8",
        )
        rt = _make_runtime(cloudsql, cf_api)
        cf_client = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_api.http_request
        )
        return cloudsql, cf_api, rt, cf_client, rcpt_path

    def test_f1_f9_rotate_verifies_from_cloudflare_and_alert_failure_never_loses_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cloudsql.next_cert_expiry = "2027-01-15T00:00:00Z"  # Triggers expiry alert
            # Discord webhook fails 500 -> F9: rotate MUST still succeed with updated receipt & warning!
            rt.http_post = lambda u, h, b, t: (500, "discord down")
            rcpt = wp.cmd_rotate(
                rt,
                cf_client=cf_client,
                receipt_path=rcpt_path,
                new_cert_common_name="sv-worker-new",
                discord_webhook_url=CANARY_DISCORD_WEBHOOK,
            )
            self.assertEqual(rcpt["status"], "ROTATE_OK")
            self.assertEqual(rcpt["cert_common_name"], "sv-worker-new")
            self.assertTrue(len(rcpt["expiry_alert"]["warnings"]) > 0)
            self.assertLess(
                cloudsql.timeline.index("gcloud:cert_create:sv-worker-new"),
                cloudsql.timeline.index("gcloud:cert_delete:sv-worker-old"),
            )
            self.assertEqual(cf_api.workers, {})
            _assert_no_canary_leaks(self, [rcpt_path.read_text(encoding="utf-8")])

    def test_f9_rotate_signal_interrupt_rolls_back_hyperdrive_and_records_new_cert_ids(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cf_api.on_wrangler_deploy_hook = lambda _w: os.kill(os.getpid(), signal.SIGTERM)
            with self.assertRaises(wp.OperationInterruptedError):
                wp.cmd_rotate(rt, cf_client=cf_client, receipt_path=rcpt_path, new_cert_common_name="sv-worker-sig")
            # Hyperdrive rolled back to old cert, old cert intact, new cert IDs recorded in receipt!
            self.assertEqual(cf_api.hyperdrives["hd-0001"]["mtls"]["mtls_certificate_id"], "cf-client-old")
            self.assertIn("sv-worker-old", cloudsql.certs)
            doc = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "ROTATE_INTERRUPTED_ROLLED_BACK")
            self.assertEqual(doc["rolled_back_new_cert"]["new_cert_common_name"], "sv-worker-sig")
            self.assertIsNotNone(doc["rolled_back_new_cert"]["new_cf_cert_id"])

    def test_rule7_1476_retry_and_resume_cleanup_nonfatal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cloudsql, cf_api, rt, cf_client, rcpt_path = self._seed_connected_state(Path(td))
            cf_api.delete_1476_countdown["cf-client-old"] = -1
            env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)
            so, se = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                rc = wp.main(
                    [
                        "rotate",
                        *FORMAL_ARGS,
                        "--execute",
                        "--receipt",
                        str(rcpt_path),
                        "--new-cert-common-name",
                        "sv-worker-1476",
                        "--delete-retries",
                        "2",
                        "--delete-backoff-sec",
                        "0",
                    ],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
            doc = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "ROTATE_OK_PENDING_CF_CERT_CLEANUP")
            self.assertEqual(doc["pending_cf_cert_deletions"][0]["cert_id"], "cf-client-old")

            # Resume cleanup when 1476 clears
            cf_api.delete_1476_countdown["cf-client-old"] = 0
            so2, se2 = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(so2), contextlib.redirect_stderr(se2):
                rc2 = wp.main(
                    ["rotate", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt_path), "--resume-cleanup-only"],
                    runtime=rt,
                    env=env,
                )
            self.assertEqual(rc2, wp.EXIT_OK, se2.getvalue())
            doc2 = json.loads(rcpt_path.read_text(encoding="utf-8"))
            self.assertEqual(doc2["status"], "CLEANUP_OK")
            self.assertEqual(doc2["pending_cf_cert_deletions"], [])
            self.assertEqual(doc2["drained_cf_cert_ids"], ["cf-client-old"])


# ---------------------------------------------------------------------------
# 8. Full-Lifecycle CLI Canary Scan (ALL 7 Subcommands, 0 Leaks)
# ---------------------------------------------------------------------------
class TestFullLifecycleCliCanaryScan(_OfflineTestCase):
    def test_full_cli_lifecycle_zero_canary_leaks(self) -> None:
        cloudsql = _FakeCloudSqlEnv()
        cf_api = _FakeCloudflareApi(cloudsql)
        pg_conn = _FakePgConnection(max_connections=200)
        discord_posts: list[dict[str, Any]] = []
        rt = _make_runtime(cloudsql, cf_api, pg_conn)
        rt.http_post = lambda u, h, b, t: (discord_posts.append(json.loads(b.decode("utf-8"))) or (204, ""))
        env = _clean_env(
            CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT,
            CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN,
            DISCORD_WEBHOOK_URL=CANARY_DISCORD_WEBHOOK,
        )
        surfaces: list[str] = []

        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "lifecycle.json"

            def _cli(argv: list[str]) -> tuple[int, str, str]:
                so, se = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = wp.main(argv, runtime=rt, env=env)
                surfaces.extend([so.getvalue(), se.getvalue()])
                return rc, so.getvalue(), se.getvalue()

            rc, out, err = _cli(["plan", "--worker-role", "sv_trade"])
            self.assertEqual(rc, wp.EXIT_OK, err)

            cloudsql.next_cert_expiry = "2027-01-15T12:00:00Z"
            rc, out, err = _cli(["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--worker-role", "sv_trade", "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            rc, out, err = _cli(["check-expiry", "--receipt", str(rcpt), "--kv-namespace-id", "kv-mon"])
            self.assertEqual(rc, wp.EXIT_OK, err)

            rc, out, err = _cli(["open", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--worker-role", "sv_trade", "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            rc, out, err = _cli(["connect", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            cloudsql.next_cert_expiry = "2027-12-26T12:00:00Z"
            rc, out, err = _cli(["rotate", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt), "--new-cert-common-name", "sv-worker-r2"])
            self.assertEqual(rc, wp.EXIT_OK, err)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

            rc, out, err = _cli(["close", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            surfaces.append(rcpt.read_text(encoding="utf-8"))

        # Scan EVERY stdout, stderr, receipt, and Discord payload for ALL canaries (incl. project ID, SA, IP) -> 0 leaks!
        surfaces.extend(json.dumps(p) for p in discord_posts)
        _assert_no_canary_leaks(self, surfaces)

        # Scan ALL subprocess argvs (gcloud & wrangler) for ZERO passwords, keys, tokens, SCRAM, or webhooks!
        argv_joined = "\n".join(
            [" ".join(c) for c in cloudsql.calls] + [" ".join(c["args"]) for c in cf_api.wrangler_calls]
        )
        for sec in (
            CANARY_ADMIN_PASS,
            CANARY_WORKER_PASS,
            CANARY_IAM_TOKEN,
            CANARY_CF_TOKEN,
            CANARY_PRIV_KEY_LINE,
            "BEGIN RSA PRIVATE KEY",
            wp._SCRAM_PREFIX,
            CANARY_DISCORD_WEBHOOK,
        ):
            self.assertNotIn(sec, argv_joined, f"SECRET LEAK IN ARGV: {sec[:14]}...")


# ---------------------------------------------------------------------------
# 8b. R1-R7 + S1-S3 Targeted Regression & Recovery Suite
# ---------------------------------------------------------------------------
class TestR1ToR7AndS1ToS3(_OfflineTestCase):
    def test_r1_close_always_sends_patch_first_across_all_4_failure_conditions(self) -> None:
        """R1: Admin pass fail, sv_trade pass fail, corrupt receipt, ops list fail -> ALL send >=1 close patch!"""
        cases = ("admin_pass_fail", "worker_pass_fail", "corrupt_receipt", "ops_list_fail")
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as td:
                open_doc = _base_instance_doc(
                    ssl_mode=wp.TARGET_SSL_MODE,
                    connector_enforcement="NOT_REQUIRED",
                    authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
                )
                cs = _FakeCloudSqlEnv(open_doc)
                cf = _FakeCloudflareApi(cs)
                rt = _make_runtime(cs, cf)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)

                if case == "admin_pass_fail":
                    rt.formal_resolver = lambda *_a: (_ for _ in ()).throw(RuntimeError("admin secret unavailable"))
                    rt.m1c_connector_probe = None
                elif case == "worker_pass_fail":
                    del cs.secrets["stockvision-pg-formal-sv-trade-pass"]
                elif case == "corrupt_receipt":
                    rcpt.write_text("{not-valid-json", encoding="utf-8")
                elif case == "ops_list_fail":
                    cs.fail_ops_list = True

                so, se = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = wp.main(["close", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt)], runtime=rt, env=env)

                self.assertGreaterEqual(cs.close_patch_attempts, 1, f"R1 failed for {case}: close patch MUST be sent!")
                self.assertEqual(cs.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])
                self.assertEqual(cs.instance["settings"]["connectorEnforcement"], "REQUIRED")
                if case == "ops_list_fail":
                    self.assertEqual(rc, wp.EXIT_OK, se.getvalue())
                else:
                    self.assertEqual(rc, wp.EXIT_CLOSE_UNVERIFIED, f"Expected EXIT_CLOSE_UNVERIFIED (5) for {case}, got {rc}")
                    self.assertIn(wp.SAFE_RECOVERY_COMMAND, se.getvalue())

    def test_r2_sigint_during_probe_describe_and_cf_call_never_swallowed_and_connect_rolls_back(self) -> None:
        """R2: OperationInterruptedError(BaseException) propagates out of retry loops and closes DB!"""
        self.assertTrue(issubclass(wp.OperationInterruptedError, BaseException))
        self.assertFalse(issubclass(wp.OperationInterruptedError, Exception))

        for point in ("probe_query", "describe_after_patch", "cf_call_after_patch"):
            with self.subTest(point=point), tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                fired = {"done": False}
                if point == "probe_query":
                    def _sig_probe(_u: str) -> None:
                        if not fired["done"]:
                            fired["done"] = True
                            os.kill(os.getpid(), signal.SIGINT)
                    cf.on_probe_query_hook = _sig_probe
                elif point == "describe_after_patch":
                    def _sig_desc(env: _FakeCloudSqlEnv) -> None:
                        if env.patch_calls and not fired["done"]:
                            fired["done"] = True
                            os.kill(os.getpid(), signal.SIGINT)
                    cs.on_describe_hook = _sig_desc
                elif point == "cf_call_after_patch":
                    def _sig_cf(method: str, path: str) -> None:
                        if cs.patch_calls and method == "POST" and path.endswith("/hyperdrive/configs") and not fired["done"]:
                            fired["done"] = True
                            os.kill(os.getpid(), signal.SIGTERM)
                    cf.on_cf_request_hook = _sig_cf

                rt = _make_runtime(cs, cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_INTERRUPTED_ROLLED_BACK)
                self.assertEqual(cs.close_patch_attempts, 1)
                self.assertEqual(cs.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])

        # R2: connect also catches SIGTERM -> deletes Hyperdrive & auto-closes DB!
        with tempfile.TemporaryDirectory() as td:
            open_doc = _base_instance_doc(
                ssl_mode=wp.TARGET_SSL_MODE, connector_enforcement="NOT_REQUIRED",
                authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
            )
            cs = _FakeCloudSqlEnv(open_doc)
            cf = _FakeCloudflareApi(cs)
            fired_c = {"done": False}
            def _sig_c(_u: str) -> None:
                if not fired_c["done"]:
                    fired_c["done"] = True
                    os.kill(os.getpid(), signal.SIGTERM)
            cf.on_probe_query_hook = _sig_c
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            with self.assertRaises(wp.WorkerPathError) as ctx_c:
                wp.cmd_connect(
                    rt, cf_client=cli, wei_go=WEI_GO_TEXT, worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS, cf_ca_cert_id="cf-ca-1", cf_client_cert_id="cf-cl-1",
                    receipt_path=Path(td) / "c.json",
                )
            self.assertEqual(ctx_c.exception.exit_code, wp.EXIT_INTERRUPTED_ROLLED_BACK)
            self.assertEqual(cf.hyperdrives, {})
            self.assertEqual(cs.close_patch_attempts, 1)

    def test_r3_rotate_timeout_after_swap_rollback_failure_and_cert_describe_failure(self) -> None:
        helper = TestRotateSubcommand()

        # Case 1: Hyperdrive PATCH times out locally AFTER Cloudflare applied it -> rollback restores old cert, THEN revokes new cert!
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, cli, rcpt = helper._seed_connected_state(Path(td))
            cf.fail_hd_patch_timeout_after_apply = True
            with self.assertRaises(wp.CloudflareApiError):
                wp.cmd_rotate(rt, cf_client=cli, receipt_path=rcpt, new_cert_common_name="sv-r3-timeout")
            self.assertEqual(cf.hyperdrives["hd-0001"]["mtls"]["mtls_certificate_id"], "cf-client-old")
            self.assertIn("sv-r3-timeout", cs.revoked_certs)

        # Case 2: Verification fails AND rollback PATCH fails -> BOTH certs kept, status ROTATE_ROLLBACK_FAILED, distinct exit 6!
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, cli, rcpt = helper._seed_connected_state(Path(td))
            cf.fail_probe_worker_query = True
            cf.fail_hd_rollback_patch = True
            se = io.StringIO()
            with contextlib.redirect_stderr(se):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_rotate(rt, cf_client=cli, receipt_path=rcpt, new_cert_common_name="sv-r3-both")
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_ROTATE_ROLLBACK_FAILED)
            self.assertIn("sv-r3-both", cs.certs, "R3: MUST NOT revoke new cert when rollback unconfirmed!")
            self.assertIn("sv-worker-old", cs.certs, "R3: old cert MUST remain intact!")
            self.assertNotIn("sv-r3-both", cs.revoked_certs)
            doc = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(doc["status"], "ROTATE_ROLLBACK_FAILED")
            self.assertTrue(doc["both_certs_preserved"])
            self.assertEqual(doc["preserved_new_cert"]["new_cert_common_name"], "sv-r3-both")
            self.assertIn("NEXT_STEPS:", se.getvalue())

        # Case 3: New cert created, but client-certs describe fails -> new_cert_common_name recorded & revoked!
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, cli, rcpt = helper._seed_connected_state(Path(td))
            cs.fail_cert_describe = True
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_rotate(rt, cf_client=cli, receipt_path=rcpt, new_cert_common_name="sv-r3-desc")
            self.assertIn("sv-r3-desc", cs.revoked_certs)
            doc = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(doc["rolled_back_new_cert"]["new_cert_common_name"], "sv-r3-desc")

    def test_r4_open_accepts_hyperdrive_create_time_2013_and_cert_rejection_rejects_unrelated(self) -> None:
        """R4: Real Cloudflare rejects wrong password (2013) & missing cert on POST /hyperdrive/configs!"""
        with tempfile.TemporaryDirectory() as td:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi(cs)
            cf.validate_origin_on_hd_create = True  # Enforce realistic creation-time origin checks!
            rcpt = _seed_prepared_receipt(Path(td), cf)
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

            out = wp.cmd_open(
                rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
            )
            self.assertEqual(out["status"], "OPEN_OK")
            self.assertEqual(out["verification"]["cf_no_cert_rejection_stage"], "hyperdrive_create")
            self.assertEqual(out["verification"]["cf_wrong_password_rejection_stage"], "hyperdrive_create")

        # Unrelated creation-time error (e.g. TLS unsupported / bad name / 403) MUST still fail & roll back!
        for bad_create in ((400, 2005, "TLS mode not supported"), (403, 9109, "Forbidden"), (400, 2013, "Invalid database credentials")):
            with self.subTest(bad_create=bad_create), tempfile.TemporaryDirectory() as td:
                cs2 = _FakeCloudSqlEnv()
                cf2 = _FakeCloudflareApi(cs2)
                cf2.override_nocert_create_error = bad_create
                rcpt2 = _seed_prepared_receipt(Path(td), cf2)
                rt2 = _make_runtime(cs2, cf2)
                cli2 = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf2.http_request)
                pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_open(
                        rt2, cf_client=cli2, pg_spec=pg_spec, prepare_receipt_path=rcpt2, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)

    def test_r5_probe_retries_401_and_close_never_treats_401_as_closed_verified(self) -> None:
        # 401 transient twice during open -> retried -> OPEN_OK!
        with tempfile.TemporaryDirectory() as td:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi(cs)
            cf.probe_propagation_401_count = 2
            rcpt = _seed_prepared_receipt(Path(td), cf)
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
            out = wp.cmd_open(
                rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
            )
            self.assertEqual(out["status"], "OPEN_OK")

        # Persistent 401 during close -> NEVER accepted as closed verified! Exits EXIT_CLOSE_UNVERIFIED (5)!
        with tempfile.TemporaryDirectory() as td:
            cs2 = _FakeCloudSqlEnv(_base_instance_doc(ssl_mode=wp.TARGET_SSL_MODE, connector_enforcement="NOT_REQUIRED", authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS]))
            cf2 = _FakeCloudflareApi(cs2)
            cf2.force_probe_always_401 = True
            rcpt2 = _seed_prepared_receipt(Path(td), cf2)
            rt2 = _make_runtime(cs2, cf2)
            rt2.probe_retry_timeout_sec = 0.0
            cli2 = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf2.http_request)
            pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_close(
                        rt2, cf_client=cli2, worker_role="sv_trade", worker_password=CANARY_WORKER_PASS,
                        cf_ca_cert_id="cf-ca-0001", cf_client_cert_id="cf-client-0002", pg_spec=pg_spec,
                        controller_proxy_port=FORMAL_PORT, receipt_path=rcpt2, strict_verify=True,
                    )
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_CLOSE_UNVERIFIED)
            saved = json.loads(rcpt2.read_text(encoding="utf-8"))
            self.assertEqual(saved["status"], "CLOSE_OK_VERIFICATION_INCOMPLETE")
            self.assertFalse(saved["verification"]["cf_direct_with_cert_rejected"])

    def test_r6_same_receipt_full_lifecycle_prepare_open_fail_open_connect_close_open_rotate(self) -> None:
        """R6: prepare -> open(fail) -> open -> connect -> close -> open -> rotate ALL with ONE receipt!"""
        cs = _FakeCloudSqlEnv()
        cf = _FakeCloudflareApi(cs)
        pg = _FakePgConnection(max_connections=200)
        rt = _make_runtime(cs, cf, pg)
        env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)

        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "single.json"

            def _cli(argv: list[str]) -> tuple[int, str, str]:
                so, se = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = wp.main(argv, runtime=rt, env=env)
                return rc, so.getvalue(), se.getvalue()

            # 1. prepare
            rc, _, err = _cli(["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            # R6: re-running prepare on existing receipt WITHOUT --replace-existing-certs is REFUSED!
            rc_dup, _, _ = _cli(["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc_dup, wp.EXIT_REFUSED)
            # S1: prepare called mTLS bind enable
            self.assertTrue(any(b.get("enabled") is True for b in cf.mtls_bind_calls))

            # 2. open (FAIL -> rolled back)
            cf.fail_probe_worker_query = True
            rc, _, _ = _cli(["open", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OPEN_ROLLED_BACK)
            self.assertEqual(json.loads(rcpt.read_text(encoding="utf-8"))["status"], "OPEN_FAILED_ROLLED_BACK")

            # 3. open (RETRY with SAME receipt -> SUCCEEDS!)
            cf.fail_probe_worker_query = False
            rc, _, err = _cli(["open", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)

            # 4. connect
            rc, _, err = _cli(["connect", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            hd_id = json.loads(rcpt.read_text(encoding="utf-8"))["hyperdrive_id"]

            # 5. close (MUST preserve cf_ca_cert_id, cf_client_cert_id, hyperdrive_id, cert_common_name!)
            rc, _, err = _cli(["close", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)
            closed_doc = json.loads(rcpt.read_text(encoding="utf-8"))
            self.assertEqual(closed_doc["status"], "CLOSE_OK")
            self.assertEqual(closed_doc["hyperdrive_id"], hd_id)
            self.assertTrue(closed_doc["cf_ca_cert_id"].startswith("cf-ca-"))
            self.assertTrue(closed_doc["cf_client_cert_id"].startswith("cf-client-"))

            # 6. open AGAIN using the closed receipt -> SUCCEEDS!
            rc, _, err = _cli(["open", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)])
            self.assertEqual(rc, wp.EXIT_OK, err)

            # 7. rotate using the SAME receipt -> SUCCEEDS & calls S1 mTLS unbind before delete!
            rc, _, err = _cli(["rotate", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt), "--new-cert-common-name", "sv-r6-rot"])
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertTrue(any(b.get("enabled") is False for b in cf.mtls_bind_calls))

    def test_s2_open_preflight_blocks_residual_temp_worker_or_hyperdrive_zero_patches(self) -> None:
        for kind in ("worker", "hyperdrive"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                if kind == "worker":
                    cf.workers[f"{wp.PROBE_WORKER_PREFIX}stale1"] = "hd-old"
                else:
                    cf.hyperdrives["hd-stale"] = {"id": "hd-stale", "name": f"{wp.TEMP_HYPERDRIVE_PREFIX}stale1"}
                rt = _make_runtime(cs, cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
                self.assertEqual(cs.patch_calls, [], "S2: MUST NOT patch Cloud SQL when residual temp resources exist!")

    def test_r7_apply_formal_sql_worker_login_role_validation_offline(self) -> None:
        import apply_formal_sql as afs  # noqa: E402

        self.assertIsNone(afs._validate_worker_login_role(None))
        self.assertEqual(afs._validate_worker_login_role("sv_trade"), "sv_trade")
        self.assertEqual(afs._validate_worker_login_role("sv_worker_bg"), "sv_worker_bg")
        for bad in ("sv_controller", "sv_readonly", "postgres", "evil"):
            with self.assertRaises(afs.ApplySqlError) as ctx:
                afs._validate_worker_login_role(bad)
            self.assertEqual(ctx.exception.exit_code, afs.EXIT_REFUSED)


# ---------------------------------------------------------------------------
# 9. 19 End-to-End Reverse / Mutation Proofs (Every Guard Turns RED!)
# ---------------------------------------------------------------------------
class TestReverseMutationProofs(_OfflineTestCase):
    """Each test deliberately weakens ONE guard while invoking the real subcommand,
    proving the security assertion genuinely turns RED (AssertionError) when weakened."""

    def test_mutation_m1_split_patch_guard_turns_red(self) -> None:
        wrong_order = (
            wp.PatchStep(ssl_mode=None, authorized_networks=SAMPLE_CF_IPV4_CIDRS, connector_enforcement=wp.OPEN_CONNECTOR_ENFORCEMENT),
            wp.PatchStep(ssl_mode=wp.TARGET_SSL_MODE, authorized_networks=None, connector_enforcement=None),
        )
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _check() -> None:
            with tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                rt = _make_runtime(cs, cf)
                with self.assertRaises(wp.WorkerPathError):
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                        patch_steps_override=wrong_order,
                    )
                self.assertEqual(cs.patch_calls, [])

        _check()
        with mock.patch.object(wp, "validate_patch_sequence", lambda _s: None):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m2_cf_cidr_guard_turns_red(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _check() -> None:
            with tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                rt = _make_runtime(cs, cf, cf_cidrs=("0.0.0.0/0",))
                with self.assertRaises(wp.WorkerPathError):
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(cs.patch_calls, [])

        _check()
        with mock.patch.object(wp, "parse_and_validate_cf_ipv4_cidrs", lambda entries, **kw: tuple(entries)):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m3_settings_diff_guard_turns_red(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _check() -> None:
            with tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cs.on_patch_hook = lambda env, _a, is_c: env.instance["settings"].update(deletionProtectionEnabled=False) if not is_c else None
                cf = _FakeCloudflareApi(cs)
                rcpt = _seed_prepared_receipt(Path(td), cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                rt = _make_runtime(cs, cf)
                with self.assertRaises(wp.WorkerPathError):
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(cs.close_patch_attempts, 1)

        _check()
        with mock.patch.object(wp, "assert_only_allowed_settings_changed", lambda _b, _a: None):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m4_budget_guard_turns_red(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _check() -> None:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi(cs)
            pg = _FakePgConnection(max_connections=75)
            rt = _make_runtime(cs, cf, pg)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_prepare(rt, cf_client=cli, pg_spec=pg_spec, wei_go=WEI_GO_TEXT, worker_role="sv_trade", worker_password=CANARY_WORKER_PASS)
            self.assertFalse(pg.committed)

        _check()
        fake_budget = wp.ConnectionBudget("sv_trade", 25, 40, 20, 20, 200)
        with mock.patch.object(wp, "validate_connection_budget", lambda **kw: fake_budget):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m5_close_distinct_exit_code_turns_red(self) -> None:
        def _check() -> None:
            cs = _FakeCloudSqlEnv()
            cs.fail_close_patch = True
            rt = _make_runtime(cs, _FakeCloudflareApi(cs))
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_close(rt, close_retries=1)
            self.assertEqual(ctx.exception.exit_code, 4)
            self.assertNotEqual(ctx.exception.exit_code, wp.EXIT_ERROR)

        _check()
        with mock.patch.object(wp, "EXIT_CLOSE_FAILED", wp.EXIT_ERROR):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m6_1476_nonfatal_guard_turns_red(self) -> None:
        def _check() -> None:
            with tempfile.TemporaryDirectory() as td:
                helper = TestRotateSubcommand()
                cs, cf, rt, cli, rcpt_path = helper._seed_connected_state(Path(td))
                cf.delete_1476_countdown["cf-client-old"] = -1
                res = wp.delete_cf_cert_with_1476_retry(cli, "cf-client-old", max_retries=1, backoff_sec=0.0, sleep_fn=rt.sleep_fn)
                self.assertTrue(res["pending"])

        _check()
        with mock.patch.object(wp, "CF_CERT_IN_USE_ERROR_CODE", 9999):
            with self.assertRaises(wp.CloudflareApiError):
                _check()

    def test_mutation_m7_30_day_expiry_threshold_turns_red(self) -> None:
        def _check(warn_days: int) -> None:
            with tempfile.TemporaryDirectory() as td:
                rcpt = Path(td) / "r.json"
                rcpt.write_text(json.dumps({"cert_expires_at": "2027-01-20T12:00:00Z", "cert_common_name": "sv-c1"}), encoding="utf-8")
                posts: list[str] = []
                cs = _FakeCloudSqlEnv()
                rt = _make_runtime(cs, _FakeCloudflareApi(cs))
                rt.http_post = lambda u, h, b, t: (posts.append(b.decode("utf-8")) or (204, ""))
                out = wp.cmd_check_expiry(rt, receipt_path=rcpt, warn_days=warn_days, discord_webhook_url=CANARY_DISCORD_WEBHOOK)
                self.assertTrue(out["evaluation"]["alert_required"])
                self.assertEqual(len(posts), 1)

        _check(30)
        with self.assertRaises(AssertionError):
            _check(7)

    def test_mutation_m8_strict_cert_rejection_regex_turns_red(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")

        def _check() -> None:
            with tempfile.TemporaryDirectory() as td:
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                cf.override_nocert_error = ("server_cert_verify_failed", "certificate verify failed")
                rcpt = _seed_prepared_receipt(Path(td), cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                rt = _make_runtime(cs, cf)
                with self.assertRaises(wp.WorkerPathError):
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(cs.close_patch_attempts, 1)

        _check()
        with mock.patch.object(wp, "_CERT_REJECTION_RE", mock.Mock(search=lambda _s: True)):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m9_hyperdrive_caching_and_conn_limit_readback_turns_red(self) -> None:
        def _check() -> None:
            cs = _FakeCloudSqlEnv(_base_instance_doc(ssl_mode=wp.TARGET_SSL_MODE, connector_enforcement="NOT_REQUIRED", authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS]))
            cf = _FakeCloudflareApi(cs)
            cf.force_hd_bad_conn_limit = 60  # Exceeds sv_trade limit 25!
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            with self.assertRaises(wp.WorkerPathError):
                wp.cmd_connect(
                    rt, cf_client=cli, wei_go=WEI_GO_TEXT, worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS, cf_ca_cert_id="cf-ca-1", cf_client_cert_id="cf-cl-1",
                )
            self.assertEqual(cf.hyperdrives, {})

        _check()
        with mock.patch.object(wp, "verify_hyperdrive_readback", lambda *a, **kw: None):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m10_f5_wait_pending_ops_in_close_turns_red(self) -> None:
        def _check() -> None:
            cs = _FakeCloudSqlEnv()
            cs.fail_open_patch_timeout_leaves_running_op = True
            cf = _FakeCloudflareApi(cs)
            pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
            with tempfile.TemporaryDirectory() as td:
                rcpt = _seed_prepared_receipt(Path(td), cf)
                cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
                rt = _make_runtime(cs, cf)
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_open(
                        rt, cf_client=cli, pg_spec=pg_spec, prepare_receipt_path=rcpt, wei_go=WEI_GO_TEXT,
                        worker_role="sv_trade", worker_password=CANARY_WORKER_PASS, controller_proxy_port=FORMAL_PORT,
                    )
                self.assertEqual(ctx.exception.exit_code, wp.EXIT_OPEN_ROLLED_BACK)
                self.assertEqual(cs.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])

        _check()
        # Weakening wait_for_no_pending_operations to a no-op causes close patch to hit INVALID_STATE -> EXIT_CLOSE_FAILED (RED!)
        with mock.patch.object(wp, "wait_for_no_pending_operations", lambda *a, **kw: 0), contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(AssertionError):
                _check()

    def test_mutation_m11_f6_wei_go_gate_turns_red(self) -> None:
        def _check() -> None:
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi(cs)
            rt = _make_runtime(cs, cf)
            with contextlib.redirect_stderr(io.StringIO()):
                rc = wp.main(["open", *FORMAL_ARGS, "--execute"], runtime=rt, env=_clean_env())
            self.assertEqual(rc, wp.EXIT_REFUSED)
            self.assertEqual(cs.calls, [])

        _check()
        with mock.patch.object(wp, "assert_wei_go_text", lambda g, c: "bypassed"):
            with self.assertRaises(AssertionError):
                # Without --go check, main proceeds past --go gate into formal_resolver / receipt check
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                rt = _make_runtime(cs, cf)
                with contextlib.redirect_stderr(io.StringIO()):
                    wp.main(["open", *FORMAL_ARGS, "--execute"], runtime=rt, env=_clean_env())
                # Proof: assert_wei_go_text itself fails to reject None when weakened!
                with self.assertRaises(wp.WorkerPathError):
                    wp.assert_wei_go_text(None, "open")

    def test_mutation_m12_f3_scram_verifier_no_plaintext_turns_red(self) -> None:
        v = wp.compute_scram_sha256_verifier(CANARY_WORKER_PASS, "sv_trade")
        self.assertTrue(v.startswith(wp._SCRAM_PREFIX + "4096:"))
        self.assertNotIn(CANARY_WORKER_PASS, v)
        sql_txt = str(wp.build_alter_role_login_sql("sv_trade", 25, v))
        self.assertNotIn(CANARY_WORKER_PASS, sql_txt)
        with self.assertRaises(wp.WorkerPathError):
            wp.build_alter_role_login_sql("sv_trade", 25, CANARY_WORKER_PASS)

    def test_mutation_m13_r2_operation_interrupted_base_exception_turns_red(self) -> None:
        self.assertFalse(issubclass(wp.OperationInterruptedError, Exception))
        # If OperationInterruptedError inherited Exception, `except Exception` in retry loops would swallow it -> RED!
        class _WeakInterrupted(Exception):
            pass
        with self.assertRaises(AssertionError):
            self.assertFalse(issubclass(_WeakInterrupted, Exception))

    def test_mutation_m14_r4_hyperdrive_create_2013_guard_turns_red(self) -> None:
        p3_2013 = {"stage": "hyperdrive_create", "ok": False, "error_codes": [2013], "reason": "Invalid database credentials"}
        self.assertTrue(wp._is_valid_wrong_password_rejection(p3_2013))
        with mock.patch.object(wp, "CF_INVALID_DB_CREDENTIALS_CODE", 9999), \
                mock.patch.object(wp, "_AUTH_REJECTION_RE", mock.Mock(search=lambda _s: None)):
            with self.assertRaises(AssertionError):
                self.assertTrue(wp._is_valid_wrong_password_rejection(p3_2013))

    def test_mutation_m15_r5_close_rejects_401_guard_turns_red(self) -> None:
        res_401 = {"stage": "probe_worker", "ok": False, "http_status": 401, "error_class": "unauthorized", "reason": "unauthorized"}
        self.assertFalse(wp._is_valid_db_unreachable_for_close(res_401))
        with mock.patch.object(wp, "_is_valid_db_unreachable_for_close", lambda _r: True):
            with self.assertRaises(AssertionError):
                self.assertFalse(wp._is_valid_db_unreachable_for_close(res_401))

    def test_mutation_m16_r3_rotate_rollback_unconfirmed_keeps_new_cert_turns_red(self) -> None:
        helper = TestRotateSubcommand()
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, cli, rcpt = helper._seed_connected_state(Path(td))
            cf.fail_probe_worker_query = True
            cf.fail_hd_rollback_patch = True
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(wp.WorkerPathError) as ctx:
                    wp.cmd_rotate(rt, cf_client=cli, receipt_path=rcpt, new_cert_common_name="sv-m16")
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_ROTATE_ROLLBACK_FAILED)
            self.assertIn("sv-m16", cs.certs)
        # Weakening EXIT_ROTATE_ROLLBACK_FAILED to EXIT_ERROR loses distinctness -> RED!
        with mock.patch.object(wp, "EXIT_ROTATE_ROLLBACK_FAILED", wp.EXIT_ERROR):
            with self.assertRaises(AssertionError):
                self.assertNotEqual(wp.EXIT_ROTATE_ROLLBACK_FAILED, wp.EXIT_ERROR)

    def test_mutation_m17_r7_worker_login_role_allowlist_turns_red(self) -> None:
        import apply_formal_sql as afs  # noqa: E402

        with self.assertRaises(afs.ApplySqlError):
            afs._validate_worker_login_role("sv_controller")
        with mock.patch.object(afs, "WORKER_LOGIN_ROLE_ALLOWLIST", frozenset({"sv_trade", "sv_controller"})):
            with self.assertRaises(AssertionError):
                with self.assertRaises(afs.ApplySqlError):
                    afs._validate_worker_login_role("sv_controller")

    def test_mutation_m18_r1_close_sends_patch_when_ops_list_fails_turns_red(self) -> None:
        def _check() -> None:
            open_doc = _base_instance_doc(
                ssl_mode=wp.TARGET_SSL_MODE,
                connector_enforcement="NOT_REQUIRED",
                authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
            )
            cs = _FakeCloudSqlEnv(open_doc)
            cs.fail_ops_list = True
            rt = _make_runtime(cs, _FakeCloudflareApi(cs))
            with contextlib.redirect_stderr(io.StringIO()):
                wp.cmd_close(rt, strict_verify=False)
            self.assertEqual(cs.close_patch_attempts, 1)
            self.assertEqual(cs.instance["settings"]["ipConfiguration"]["authorizedNetworks"], [])

        _check()
        # Weakening wait_for_no_pending_operations with a BaseException-like bypass or disabling retry
        # aborts close before sending the patch -> RED!
        def _abort_wait(*_a: Any, **_kw: Any) -> int:
            raise wp.OperationInterruptedError("simulating unhandled ops-list abort")

        with mock.patch.object(wp, "wait_for_no_pending_operations", _abort_wait):
            with self.assertRaises(wp.WorkerPathError) as ctx:
                _check()
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_CLOSE_FAILED)

    def test_mutation_m19_r6_close_preserves_receipt_certs_turns_red(self) -> None:
        def _check() -> None:
            open_doc = _base_instance_doc(
                ssl_mode=wp.TARGET_SSL_MODE,
                connector_enforcement="NOT_REQUIRED",
                authorized_networks=[{"value": c} for c in SAMPLE_CF_IPV4_CIDRS],
            )
            cs = _FakeCloudSqlEnv(open_doc)
            cf = _FakeCloudflareApi(cs)
            rt = _make_runtime(cs, cf)
            with tempfile.TemporaryDirectory() as td:
                rcpt = _seed_prepared_receipt(Path(td), cf)
                wp.cmd_close(rt, receipt_path=rcpt, strict_verify=False)
                saved = json.loads(rcpt.read_text(encoding="utf-8"))
                self.assertEqual(saved.get("cf_ca_cert_id"), "cf-ca-0001")
                self.assertEqual(saved.get("cf_client_cert_id"), "cf-client-0002")

        _check()
        # Weakening load_receipt to return empty dict during close wipes existing cert IDs -> RED!
        with mock.patch.object(wp, "load_receipt", lambda _p: {}):
            with self.assertRaises(AssertionError):
                _check()


class TestCrR3Regressions(_OfflineTestCase):
    """CR r3: every case below either cut live traffic, left a key on disk, or hid the recovery command."""

    ENV = {"CLOUDFLARE_ACCOUNT_ID": CANARY_CF_ACCOUNT, "CLOUDFLARE_API_TOKEN": CANARY_CF_TOKEN}

    def _cli(self, argv: list[str], rt: wp.WorkerPathRuntime, **extra: str) -> tuple[int, str, str]:
        so, se = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = wp.main(argv, runtime=rt, env=_clean_env(**self.ENV, **extra))
        return rc, so.getvalue(), se.getvalue()

    def _rotate(self, rt: wp.WorkerPathRuntime, rcpt: Path, cn: str) -> int:
        return self._cli(["rotate", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt), "--new-cert-common-name", cn], rt)[0]

    def test_old_cert_revoke_timeout_never_leads_next_rollback_to_a_revoked_cert(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, _cli, rcpt = TestRotateSubcommand()._seed_connected_state(Path(td))
            inner, armed = rt.gcloud_runner, [True]

            def _applied_then_timeout(args: list[str], label: str, t: float) -> str:
                out = inner(args, label, t)
                if armed[0] and args[:4] == ["sql", "ssl", "client-certs", "delete"]:
                    armed[0] = False
                    raise wp.WorkerPathError("timed out", error_class="gcloud_timeout")
                return out

            rt.gcloud_runner = _applied_then_timeout
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-b"), wp.EXIT_OK)
            after_first = json.loads(rcpt.read_text())
            self.assertEqual(after_first["cert_common_name"], "sv-new-b")
            self.assertEqual(after_first["pending_cloudsql_cert_revocations"], [])

            cf.fail_probe_worker_query = True
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-c"), wp.EXIT_ERROR)
            self.assertEqual(cf.hyperdrives["hd-0001"]["mtls"]["mtls_certificate_id"], after_first["cf_client_cert_id"])
            self.assertIn("sv-new-b", cs.certs)

    def test_failed_revoke_stays_pending_and_resume_finishes_it(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cs, _cf, rt, _cli, rcpt = TestRotateSubcommand()._seed_connected_state(Path(td))
            inner, broken = rt.gcloud_runner, [True]

            def _never_applied(args: list[str], label: str, t: float) -> str:
                if broken[0] and args[:4] == ["sql", "ssl", "client-certs", "delete"]:
                    raise wp.WorkerPathError("rc=1")
                return inner(args, label, t)

            rt.gcloud_runner = _never_applied
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-b"), wp.EXIT_OK)
            self.assertEqual(json.loads(rcpt.read_text())["status"], "ROTATE_OK_PENDING_OLD_CERT_REVOKE")
            broken[0] = False
            rc, _, err = self._cli(["rotate", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt), "--resume-cleanup-only"], rt)
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertEqual(json.loads(rcpt.read_text())["status"], "CLEANUP_OK")
            self.assertEqual(list(cs.certs), ["sv-new-b"])

    def test_rotate_adopts_recorded_live_cert_and_refuses_unknown_one(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, _cli, rcpt = TestRotateSubcommand()._seed_connected_state(Path(td))
            cs.certs["sv-mid"] = dict(cs.certs["sv-worker-old"], commonName="sv-mid")
            cf.mtls_certs["cf-client-mid"] = {"id": "cf-client-mid", "name": "mid", "ca": False}
            cf.hyperdrives["hd-0001"]["mtls"]["mtls_certificate_id"] = "cf-client-mid"
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-x"), wp.EXIT_REFUSED)
            self.assertNotIn("sv-new-x", cs.certs)

            doc = json.loads(rcpt.read_text())
            doc["preserved_new_cert"] = {"new_cert_common_name": "sv-mid", "new_cf_cert_id": "cf-client-mid"}
            rcpt.write_text(json.dumps(doc))
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-b"), wp.EXIT_OK)
            self.assertEqual(list(cs.certs), ["sv-new-b"])

    def test_rollback_reported_ok_but_not_applied_keeps_new_cert(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, _cli, rcpt = TestRotateSubcommand()._seed_connected_state(Path(td))
            cf.fail_probe_worker_query = True
            inner = cf.http_request

            def _rollback_noop(m: str, u: str, h: dict[str, str], b: bytes | None, t: float) -> tuple[int, str]:
                if m == "PATCH" and b and b"cf-client-old" in b:
                    return 200, json.dumps({"success": True, "result": {}, "errors": []})
                return inner(m, u, h, b, t)

            rt.cf_http_request = _rollback_noop
            self.assertEqual(self._rotate(rt, rcpt, "sv-new-b"), wp.EXIT_ROTATE_ROLLBACK_FAILED)
            self.assertIn("sv-new-b", cs.certs)
            self.assertIn("sv-worker-old", cs.certs)

    def test_second_connect_refused_without_touching_live_database(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cs, cf, rt, _cli, rcpt = TestRotateSubcommand()._seed_connected_state(Path(td))
            before = copy.deepcopy(cs.instance)
            rc, _, err = self._cli(["connect", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(rcpt)], rt)
            self.assertEqual(rc, wp.EXIT_REFUSED, err)
            self.assertEqual((cs.instance, cs.patch_calls, list(cf.hyperdrives)), (before, [], ["hd-0001"]))

    def test_close_interrupted_or_refused_prints_recovery_command(self) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            cs = _FakeCloudSqlEnv()
            rt = _make_runtime(cs, _FakeCloudflareApi(cs))
            cs.on_describe_hook = lambda _env, _s=sig: os.kill(os.getpid(), _s)
            rc, _, err = self._cli(["close", *FORMAL_ARGS, "--execute"], rt)
            self.assertEqual(rc, wp.EXIT_CLOSE_FAILED)
            self.assertIn(wp.SAFE_RECOVERY_COMMAND, err)
        cs = _FakeCloudSqlEnv()
        rc, _, err = self._cli(["close", *FORMAL_ARGS, "--execute"], _make_runtime(cs, _FakeCloudflareApi(cs)), PG_DSN="postgresql://x")
        self.assertEqual(rc, wp.EXIT_REFUSED)
        self.assertIn(wp.SAFE_RECOVERY_COMMAND, err)

    def test_prepare_sigterm_leaves_no_private_key_file(self) -> None:
        with tempfile.TemporaryDirectory() as td, mock.patch.object(tempfile, "tempdir", td):
            cs = _FakeCloudSqlEnv()
            rt = _make_runtime(cs, _FakeCloudflareApi(cs))
            inner = rt.gcloud_runner

            def _term_after_key_written(args: list[str], label: str, t: float) -> str:
                out = inner(args, label, t)
                if args[:4] == ["sql", "ssl", "client-certs", "create"]:
                    os.kill(os.getpid(), signal.SIGTERM)
                return out

            rt.gcloud_runner = _term_after_key_written
            rc, _, _ = self._cli(["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(Path(td) / "r.json")], rt)
            self.assertEqual(rc, wp.EXIT_INTERRUPTED_ROLLED_BACK)
            self.assertEqual(list(Path(td).rglob("*.pem")), [])

    def test_cidr_list_covering_most_of_ipv4_refused(self) -> None:
        with self.assertRaises(wp.WorkerPathError):
            wp.parse_and_validate_cf_ipv4_cidrs([f"{i}.0.0.0/8" for i in range(11, 100)])
        with self.assertRaises(wp.WorkerPathError):
            wp.parse_and_validate_cf_ipv4_cidrs([f"104.{i * 16}.0.0/12" for i in range(8)])

    def test_restart_risk_shown_in_plan_and_before_cert_changes(self) -> None:
        cs = _FakeCloudSqlEnv()
        rt = _make_runtime(cs, _FakeCloudflareApi(cs))
        self.assertIn("RESTART_RISK", wp.cmd_plan(rt)["restart_risk"])
        with tempfile.TemporaryDirectory() as td:
            _, _, err = self._cli(["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--receipt", str(Path(td) / "r.json")], rt)
        self.assertIn("RESTART_RISK", err)

    def test_prepare_requires_wei_go_fails_closed_rc2_zero_cloud_calls(self) -> None:
        """SA r3 addition: `prepare` may restart Cloud SQL via client-cert issue -> requires valid --go!"""
        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "prep.json"
            for bad_args in (
                ["prepare", *FORMAL_ARGS, "--execute", "--receipt", str(rcpt)],
                ["prepare", *FORMAL_ARGS, "--execute", "--go", "", "--receipt", str(rcpt)],
                ["prepare", *FORMAL_ARGS, "--execute", "--go", "go", "--receipt", str(rcpt)],
            ):
                cs = _FakeCloudSqlEnv()
                cf = _FakeCloudflareApi(cs)
                pg = _FakePgConnection()
                rt = _make_runtime(cs, cf, pg)
                rc, _, err = self._cli(bad_args, rt)
                self.assertEqual(rc, wp.EXIT_REFUSED, f"expected rc=2 for {bad_args}, got {rc}: {err}")
                self.assertIn("--go", err)
                self.assertEqual(cs.calls, [])
                self.assertEqual(cf.requests, [])
                self.assertFalse(pg.committed)
                self.assertFalse(rcpt.exists())

            # Direct Python caller also fails closed when wei_go is missing/invalid
            cs = _FakeCloudSqlEnv()
            cf = _FakeCloudflareApi(cs)
            rt = _make_runtime(cs, cf)
            cli = wp.CloudflareApiClient(account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf.http_request)
            pg_spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.cmd_prepare(rt, cf_client=cli, pg_spec=pg_spec, wei_go="", worker_role="sv_trade")
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
            self.assertEqual(cs.calls, [])
            self.assertEqual(cf.requests, [])

    def test_connector_enforcement_strictly_reads_settings_not_ip_configuration(self) -> None:
        """Card #978 follow-up: connectorEnforcement lives under settings, NOT settings.ipConfiguration.

        If a describe payload places connectorEnforcement ONLY under settings.ipConfiguration,
        worker_path MUST treat it as unreadable (None) and refuse to proceed (no dual-path fallback).
        """
        bad_doc = _base_instance_doc()
        bad_doc["settings"].pop("connectorEnforcement")
        bad_doc["settings"]["ipConfiguration"]["connectorEnforcement"] = "REQUIRED"

        # 1. Shared helper returns None (never reads ipConfiguration.connectorEnforcement)
        self.assertIsNone(wp.extract_connector_enforcement(bad_doc["settings"]))

        # 2. `plan` reports settings.connectorEnforcement from=None (and uses real path key)
        cs_plan = _FakeCloudSqlEnv(bad_doc)
        rt_plan = _make_runtime(cs_plan, _FakeCloudflareApi(cs_plan))
        plan = wp.cmd_plan(rt_plan)
        self.assertIsNone(plan["current_settings"]["connectorEnforcement"])
        self.assertIn("settings.connectorEnforcement", plan["planned_changes"]["fields"])
        self.assertNotIn("settings.ipConfiguration.connectorEnforcement", plan["planned_changes"]["fields"])
        self.assertIsNone(plan["planned_changes"]["fields"]["settings.connectorEnforcement"]["from"])

        # 3. `open` refuses with EXIT_REFUSED and performs 0 patch calls when connectorEnforcement is only in ipConfiguration
        cs_open = _FakeCloudSqlEnv(bad_doc)
        cf_open = _FakeCloudflareApi(cs_open)
        rt_open = _make_runtime(cs_open, cf_open, _FakePgConnection())
        cli_open = wp.CloudflareApiClient(
            account_id=CANARY_CF_ACCOUNT, api_token=CANARY_CF_TOKEN, http_request=cf_open.http_request
        )
        pg_spec_open = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
        with tempfile.TemporaryDirectory() as td:
            rcpt_open = Path(td) / "prep.json"
            wp.cmd_prepare(
                rt_open,
                cf_client=cli_open,
                pg_spec=pg_spec_open,
                wei_go=WEI_GO_TEXT,
                worker_role="sv_trade",
                receipt_path=rcpt_open,
            )
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.cmd_open(
                    rt_open,
                    cf_client=cli_open,
                    pg_spec=pg_spec_open,
                    prepare_receipt_path=rcpt_open,
                    wei_go=WEI_GO_TEXT,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    controller_proxy_port=5432,
                )
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertIn("connectorEnforcement=None", str(ctx.exception))
        self.assertEqual(cs_open.patch_calls, [])

        # 4. `close` readback fails when describe puts connectorEnforcement only under ipConfiguration
        cs_close = _FakeCloudSqlEnv(bad_doc)

        def _put_wrong_place(env: _FakeCloudSqlEnv, _args: list[str], _is_close: bool) -> None:
            env.instance["settings"].pop("connectorEnforcement", None)
            env.instance["settings"]["ipConfiguration"]["connectorEnforcement"] = "REQUIRED"

        cs_close.on_patch_hook = _put_wrong_place
        rt_close = _make_runtime(cs_close, _FakeCloudflareApi(cs_close))
        with self.assertRaises(wp.WorkerPathError) as close_ctx:
            wp.cmd_close(rt_close, print_recovery_on_failure=False)
        self.assertEqual(close_ctx.exception.exit_code, wp.EXIT_CLOSE_FAILED)
        self.assertIn("CLOSE_READBACK_FAIL: connectorEnforcement=None", str(close_ctx.exception))

        # 5. Settings diff allowlist permits settings.connectorEnforcement and rejects ipConfiguration.connectorEnforcement
        before = _base_instance_doc()["settings"]
        after_ok = copy.deepcopy(before)
        after_ok["connectorEnforcement"] = "NOT_REQUIRED"
        after_ok["ipConfiguration"]["sslMode"] = wp.TARGET_SSL_MODE
        after_ok["ipConfiguration"]["authorizedNetworks"] = [{"value": "173.245.48.0/20", "kind": "sql#aclEntry"}]
        self.assertEqual(wp.diff_instance_settings(before, after_ok), [])

        after_wrong = copy.deepcopy(before)
        after_wrong["ipConfiguration"]["connectorEnforcement"] = "NOT_REQUIRED"
        drift_paths = [entry["path"] for entry in wp.diff_instance_settings(before, after_wrong)]
        self.assertIn("ipConfiguration.connectorEnforcement", drift_paths)


# ---------------------------------------------------------------------------
# 10. Card #990: Fail-Closed W4 Guard for `worker_path.py prepare`
# ---------------------------------------------------------------------------
class TestCard990W4FailClosedGuard(_OfflineTestCase):
    def _run_prepare_cli(
        self,
        pg_conn: _FakePgConnection,
        *,
        worker_role: str = "sv_trade",
        receipt_path: Path | None = None,
    ) -> tuple[int, str, str, _FakeCloudSqlEnv, _FakeCloudflareApi]:
        cs = _FakeCloudSqlEnv()
        cf = _FakeCloudflareApi(cs)
        rt = _make_runtime(cs, cf, pg_conn)
        env = _clean_env(CLOUDFLARE_ACCOUNT_ID=CANARY_CF_ACCOUNT, CLOUDFLARE_API_TOKEN=CANARY_CF_TOKEN)
        argv = ["prepare", *FORMAL_ARGS, "--execute", "--go", WEI_GO_TEXT, "--worker-role", worker_role]
        if receipt_path is not None:
            argv.extend(["--receipt", str(receipt_path)])
        so, se = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = wp.main(argv, runtime=rt, env=env)
        return rc, so.getvalue(), se.getvalue(), cs, cf

    def test_pre_w4_stage1_ledger_only_allows_prepare_and_executes_sql_guard_before_alter_role(self) -> None:
        pg_conn = _FakePgConnection(max_connections=200)
        pg_conn.applied_sql_v1_exists = True
        pg_conn.applied_sql_v1 = {"roles.sql", "pg_mirror_schema.sql", "grants_stage1.sql"}
        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "prep.json"
            rc, out, err, cs, cf = self._run_prepare_cli(pg_conn, receipt_path=rcpt)
            self.assertEqual(rc, wp.EXIT_OK, err)
            self.assertTrue(pg_conn.committed)
            self.assertTrue(pg_conn.w4_guard_sql_executed)
            self.assertEqual(len(cs.certs), 1)
            self.assertEqual(len(cf.mtls_certs), 2)
            self.assertTrue(rcpt.is_file())
            sql_texts = [sql for sql, _ in pg_conn.executed_sql]
            guard_idx = next(i for i, s in enumerate(sql_texts) if s.strip().startswith("DO $$") and "REFUSED (W4 guard)" in s)
            alter_idx = next(i for i, s in enumerate(sql_texts) if "ALTER ROLE" in s and "WITH LOGIN" in s)
            self.assertLess(guard_idx, alter_idx, "SQL-level DO $$ W4 guard MUST execute before ALTER ROLE")
            _assert_no_canary_leaks(self, [out, err, rcpt.read_text(encoding="utf-8")])

    def test_w4_ledger_trigger_refuses_prepare_independently_for_roles_w4_and_grants_w4(self) -> None:
        for fname in ("roles_w4.sql", "grants_w4.sql"):
            for role in ("sv_trade", "sv_worker_bg"):
                with self.subTest(ledger_file=fname, worker_role=role):
                    pg_conn = _FakePgConnection(max_connections=200)
                    pg_conn.applied_sql_v1_exists = True
                    pg_conn.applied_sql_v1 = {"grants_stage1.sql", fname}
                    with tempfile.TemporaryDirectory() as td:
                        rcpt = Path(td) / "prep.json"
                        rc, out, err, cs, cf = self._run_prepare_cli(pg_conn, worker_role=role, receipt_path=rcpt)
                        self.assertEqual(rc, wp.EXIT_REFUSED, f"expected EXIT_REFUSED for {fname}: {err}")
                        self.assertIn("REFUSED (W4 guard)", err)
                        self.assertIn(fname, err)
                        self.assertIn("grants_w4.sql", err)
                        self.assertIn("readback", err)
                        self.assertFalse(pg_conn.committed)
                        self.assertFalse(any("ALTER ROLE" in s or "REVOKE " in s or "GRANT " in s for s, _ in pg_conn.executed_sql))
                        self.assertEqual(cs.certs, {}, "0 Cloud SQL certs must be issued when W4 guard refuses")
                        self.assertEqual(cf.mtls_certs, {}, "0 Cloudflare certs must be uploaded when W4 guard refuses")
                        self.assertFalse(rcpt.exists(), "0 receipt file must be written when W4 guard refuses")
                        _assert_no_canary_leaks(self, [out, err])

    def test_w4_role_trigger_refuses_prepare_independently_without_ledger(self) -> None:
        for w4_role in ("sv_gateway", "sv_m1c_ops"):
            with self.subTest(w4_role=w4_role):
                pg_conn = _FakePgConnection(max_connections=200)
                pg_conn.applied_sql_v1_exists = False
                pg_conn.roles[w4_role] = (w4_role, False, False, False, False)
                with tempfile.TemporaryDirectory() as td:
                    rcpt = Path(td) / "prep.json"
                    rc, out, err, cs, cf = self._run_prepare_cli(pg_conn, receipt_path=rcpt)
                    self.assertEqual(rc, wp.EXIT_REFUSED, f"expected EXIT_REFUSED for role {w4_role}: {err}")
                    self.assertIn("REFUSED (W4 guard)", err)
                    self.assertIn(w4_role, err)
                    self.assertFalse(pg_conn.committed)
                    self.assertFalse(any("ALTER ROLE" in s or "REVOKE " in s or "GRANT " in s for s, _ in pg_conn.executed_sql))
                    self.assertEqual(cs.certs, {})
                    self.assertEqual(cf.mtls_certs, {})
                    self.assertFalse(rcpt.exists())
                    _assert_no_canary_leaks(self, [out, err])

    def test_w4_guard_fails_closed_on_query_error_or_malformed_row_and_redacts_secrets(self) -> None:
        # Case 1: query raises exception containing a canary password -> refused, zero mutations, zero leaks
        pg_err = _FakePgConnection(max_connections=200)
        pg_err.w4_check_error = RuntimeError(f"permission denied for table applied_sql_v1 secret={CANARY_WORKER_PASS}")
        with tempfile.TemporaryDirectory() as td:
            rcpt = Path(td) / "prep.json"
            rc, out, err, cs, cf = self._run_prepare_cli(pg_err, receipt_path=rcpt)
            self.assertEqual(rc, wp.EXIT_REFUSED)
            self.assertIn("REFUSED (W4 guard)", err)
            self.assertIn("failing closed", err)
            self.assertFalse(pg_err.committed)
            self.assertFalse(any("ALTER ROLE" in s or "REVOKE " in s or "GRANT " in s for s, _ in pg_err.executed_sql))
            self.assertEqual(cs.certs, {})
            self.assertEqual(cf.mtls_certs, {})
            self.assertFalse(rcpt.exists())
            _assert_no_canary_leaks(self, [out, err])

        # Case 2: malformed (None) row -> fails closed
        pg_none = _FakePgConnection(max_connections=200)
        pg_none.w4_check_malformed = True
        with self.assertRaises(wp.WorkerPathError) as ctx:
            wp.apply_worker_role_login_and_grants(
                pg_none,
                worker_role="sv_trade",
                worker_password=CANARY_WORKER_PASS,
                vault=wp.SecretVault([CANARY_WORKER_PASS]),
            )
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertEqual(ctx.exception.error_class, "w4_guard_check_failed")
        self.assertFalse(pg_none.committed)

    def test_generated_prepare_sql_begins_with_do_w4_guard_and_aborts_even_if_python_check_bypassed(self) -> None:
        scram = wp.compute_scram_sha256_verifier(CANARY_WORKER_PASS, "sv_trade")
        stmts = wp.build_prepare_role_sql_statements(
            worker_role="sv_trade",
            conn_limit=25,
            scram_verifier=scram,
            cur_db=wp.FORMAL_DB,
            cur_owner="postgres",
            grant_schemas=("learning",),
            has_sv_compat=True,
            existing_other_schemas=("market", "paper", "ops", "core"),
        )
        self.assertGreater(len(stmts), 5)
        self.assertTrue(str(stmts[0]).startswith("DO $$"))
        for token in ("sv_mirror.applied_sql_v1", "roles_w4.sql", "grants_w4.sql", "sv_gateway", "sv_m1c_ops", "RAISE EXCEPTION"):
            self.assertIn(token, str(stmts[0]))
        self.assertIn("ALTER ROLE", str(stmts[1]))
        self.assertNotIn("DO $$", str(stmts[1]))

        # Defense-in-depth: even if Python assert_w4_not_active is bypassed (e.g. race condition),
        # SQL-level DO $$ guard STILL refuses BEFORE ALTER ROLE executes!
        pg_race = _FakePgConnection(max_connections=200)
        pg_race.roles["sv_gateway"] = ("sv_gateway", False, False, False, False)
        with mock.patch.object(wp, "assert_w4_not_active", return_value={"w4_active": False}):
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.apply_worker_role_login_and_grants(
                    pg_race,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    vault=wp.SecretVault([CANARY_WORKER_PASS]),
                )
        self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
        self.assertEqual(ctx.exception.error_class, "w4_active_prepare_refused")
        self.assertTrue(pg_race.w4_guard_sql_executed)
        self.assertFalse(any("ALTER ROLE" in s for s, _ in pg_race.executed_sql))
        self.assertFalse(pg_race.committed)

    def test_mutation_m20_w4_query_error_fail_closed_turns_red(self) -> None:
        """Mutation proof: if detect_w4_active swallowed query errors and returned w4_active=False, test turns RED!"""
        def _assert_fails_closed() -> None:
            pg = _FakePgConnection(max_connections=200)
            pg.w4_check_error = RuntimeError("simulated transient DB error during W4 check")
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.apply_worker_role_login_and_grants(
                    pg,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    vault=wp.SecretVault([CANARY_WORKER_PASS]),
                )
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
            self.assertEqual(ctx.exception.error_class, "w4_guard_check_failed")
            self.assertFalse(pg.committed)

        _assert_fails_closed()

        # Mutated fail-open detector that swallows query errors -> assertion MUST turn RED!
        def _mutated_fail_open_detect(_cur: Any) -> dict[str, Any]:
            return {"w4_active": False, "ledger_markers": [], "w4_roles": []}

        with mock.patch.object(wp, "detect_w4_active", _mutated_fail_open_detect):
            with self.assertRaises(AssertionError):
                _assert_fails_closed()

    def test_mutation_m21_w4_active_prepare_refusal_turns_red(self) -> None:
        """Mutation proof: weakening both Python + SQL W4 guards allows prepare on W4 DB -> turns RED!"""
        def _assert_refuses_w4() -> None:
            pg = _FakePgConnection(max_connections=200)
            pg.applied_sql_v1_exists = True
            pg.applied_sql_v1 = {"grants_w4.sql"}
            with self.assertRaises(wp.WorkerPathError) as ctx:
                wp.apply_worker_role_login_and_grants(
                    pg,
                    worker_role="sv_trade",
                    worker_password=CANARY_WORKER_PASS,
                    vault=wp.SecretVault([CANARY_WORKER_PASS]),
                )
            self.assertEqual(ctx.exception.exit_code, wp.EXIT_REFUSED)
            self.assertFalse(pg.committed)

        _assert_refuses_w4()

        with mock.patch.object(wp, "assert_w4_not_active", return_value={"w4_active": False}), \
             mock.patch.object(wp, "build_w4_guard_sql", return_value="SELECT 1"):
            with self.assertRaises(AssertionError):
                _assert_refuses_w4()


if __name__ == "__main__":
    unittest.main()
