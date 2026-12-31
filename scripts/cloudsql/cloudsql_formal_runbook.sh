#!/usr/bin/env bash
# ==============================================================================
# Card #685 (S0-6): Formal Cloud SQL PostgreSQL 16 Instance Runbook (r2)
# ==============================================================================
# Source adaptation:
#   Adapted from eval-581-phase2/cloudsql_runbook.sh
#   (source SHA-256: 4f25e7c725773645320343982a01d035ff117124f416aac198804e3d30374f8d)
#   and hardened with Card #678 Phase 2c r2 + PR #658 CR r1 findings:
#     - F1: roles.sql compatible with Cloud SQL cloudsqlsuperuser (non-superuser)
#     - F2: fully idempotent/resumable `create` (--async + wait + skip existing
#           secret version/instance) + standalone `set-admin-password` with
#           operation DONE polling
#     - F3: zero fail-open in G9/W-2 `readback` (locked spec constants, edition,
#           retainedBackups=7, authorizedNetworks=[], connectorEnforcement=REQUIRED,
#           active/upcoming first-Saturday deny coverage, safe `update-deny-period`,
#           DB+role readback in `create-db` and `readback-db`)
#     - F4: project ID resolved before first cloud call for stderr redaction;
#           all psycopg errors sanitized (0 IP/password leaks); Secret Manager +
#           NUL-delimited stdin pipe (0 bash 3.2 heredoc disk writes, 0 DSN argv)
#     - F5: `create-db` enables `pg_stat_statements` extension
#
# CRITICAL SAFETY INVARIANT:
#   This script manages the FORMAL production-path Cloud SQL instance.
#   It NEVER deletes the instance on failure and contains ZERO delete commands.
#   Instance is provisioned with `--deletion-protection` (zero extra cost).
#
# Manual Rollback / Decommission (REQUIRES explicit Wei go; NEVER automated):
#   1. Obtain explicit Wei authorization (AQ) before any decommission or tier change.
#   2. Verify zero active traffic (`db:routing:v1:*` all `d1_only` / drained).
#   3. Disable deletion protection manually via gcloud sql instances patch --no-deletion-protection.
#   4. Delete instance manually, destroy/disable Secret Manager secret versions, and run readback.
#
# Usage:
#   ./cloudsql_formal_runbook.sh plan                                         # default, 0 cloud calls
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh create                         # W-2: authorizedNetworks=[] & connectorEnforcement=REQUIRED (no /32)
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh set-admin-password
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh readback
#   CONFIRM_RUN=1 APPLY_ROLES=1 ./cloudsql_formal_runbook.sh create-db
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh readback-db
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh update-deny-period
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh update-authorized-ip --clear [--enforce-connector]
#   CONFIRM_RUN=1 CLEAR_AUTHORIZED_NETWORKS=1 ./cloudsql_formal_runbook.sh update-authorized-ip
# ==============================================================================

set -euo pipefail

# Disable gcloud local file logging to prevent credential/project metadata leakage on disk (E1)
export CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true

# Ensure gcloud uses external Python venv when system python is absent
if [[ -z "${CLOUDSDK_PYTHON:-}" && -x "/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python" ]]; then
  export CLOUDSDK_PYTHON="/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROLES_SQL_PATH="${ROLES_SQL_PATH:-${SCRIPT_DIR}/roles.sql}"
PG_VENV_PY="${PG_VENV_PY:-/Volumes/FireCuda/CloudCode/venv-eval-581-pg/bin/python}"
if [[ ! -x "$PG_VENV_PY" ]]; then
  PG_VENV_PY="python3"
fi

# Locked formal Cloud SQL instance specification (SPEC §8, design §1.5 & §3.2)
# Spec constants are intentionally fixed so env overrides cannot silently relax G9 readback.
INSTANCE="${CLOUDSQL_FORMAL_INSTANCE:-stockvision-pg-formal}"
readonly REGION="asia-east1"
readonly TIER="db-custom-2-8192"
readonly EDITION="ENTERPRISE"
readonly DB_VERSION="POSTGRES_16"
readonly AVAILABILITY_TYPE="zonal"
readonly STORAGE_TYPE="SSD"
readonly STORAGE_SIZE_GB="50"
readonly STORAGE_AUTO_INCREASE_LIMIT_GB="100"
readonly BACKUP_START_TIME="19:00"
# Cross-region Asia multi-region backup (defends against single-region asia-east1 outage)
BACKUP_LOCATION="${FORMAL_BACKUP_LOCATION:-asia}"
readonly RETAINED_BACKUPS_COUNT="7"
readonly RETAINED_TX_LOG_DAYS="7"
readonly MAINT_DAY="SAT"
readonly MAINT_HOUR_UTC="4"
readonly DENY_TIME="00:00:00"
readonly SSL_MODE="ENCRYPTED_ONLY"
readonly CONNECTOR_ENFORCEMENT="REQUIRED"
readonly DB_FLAGS="log_min_duration_statement=1000,timezone=UTC,log_error_verbosity=terse"
DB_NAME="${CLOUDSQL_FORMAL_DB:-stockvision}"
ADMIN_USER="${CLOUDSQL_FORMAL_ADMIN_USER:-postgres}"
ADMIN_PASS_SECRET="${CLOUDSQL_FORMAL_ADMIN_PASS_SECRET:-stockvision-pg-formal-admin-pass}"
WAIT_TIMEOUT_SEC="${WAIT_TIMEOUT_SEC:-1800}"
WAIT_POLL_SEC="${WAIT_POLL_SEC:-5}"

# Tracked temporary files + secret cleanup trap (prevents unredacted TMPDIR leftovers on SIGINT/TERM)
_TMP_FILES=()
_REDACT_PROJECT="${PROJECT_ID:-${CLOUDSDK_CORE_PROJECT:-}}"
_REDACT_HOST=""

make_tracked_tmp() {
  local f
  f="$(mktemp)"
  _TMP_FILES+=("$f")
  printf '%s' "$f"
}

cleanup_all() {
  local f
  if [[ "${#_TMP_FILES[@]}" -gt 0 ]]; then
    for f in "${_TMP_FILES[@]}"; do
      [[ -n "$f" ]] && rm -f "$f"
    done
  fi
  unset PG_PASS ACCESS_TOKEN AUTHORIZED_NET TARGET_PROJECT PG_HOST _REDACT_PROJECT _REDACT_HOST
}
trap cleanup_all EXIT INT TERM

# ------------------------------------------------------------------------------
# E1 Redaction helper (F4): masks project ID (env or gcloud config), connection
# names (<proj>:<region>:<inst>), --project flags, 12-digit project numbers,
# SA emails, GCS buckets, IPv4/CIDRs, DSNs, workers.dev URLs, and 32-hex tokens.
# ------------------------------------------------------------------------------
redact_stderr() {
  local proj="${_REDACT_PROJECT:-${PROJECT_ID:-${CLOUDSDK_CORE_PROJECT:-}}}"
  local bkt="${FORMAL_BACKUP_BUCKET:-}"
  local auth_ip="${FORMAL_AUTHORIZED_IP:-}"
  local host_ip="${_REDACT_HOST:-}"
  P2C_REDACT_PROJECT="$proj" \
  P2C_REDACT_BUCKET="$bkt" \
  P2C_REDACT_IP="$auth_ip" \
  P2C_REDACT_HOST="$host_ip" \
  python3 -c '
import os, re, sys

proj = os.environ.get("P2C_REDACT_PROJECT", "").strip()
bkt = os.environ.get("P2C_REDACT_BUCKET", "").strip()
auth_ip = os.environ.get("P2C_REDACT_IP", "").strip()
host_ip = os.environ.get("P2C_REDACT_HOST", "").strip()

patterns = [
    (0, re.compile(r"postgres(?:ql)?://[^\s\x27\"]+", re.IGNORECASE)),
    (0, re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", re.IGNORECASE)),
    (0, re.compile(r"projects/[A-Za-z0-9._-]+")),
    (1, re.compile(r"(?i)(--project(?:=|\s+))[^\s\x27\"]+")),
    (1, re.compile(r"(?i)(project\s*:\s*[\x27\"]?)[^\s\x27\",\]\)]+")),
    (2, re.compile(r"(?i)(project\s*\[)[^\]]+(\])")),
    (0, re.compile(r"\b[a-z][a-z0-9-]{4,29}:[a-z]+-[a-z0-9-]+:[A-Za-z0-9._-]+\b")),
    (0, re.compile(r"gs://[A-Za-z0-9._-]+(?:/[^\s\x27\"]*)?")),
    (0, re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev")),
    (0, re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b")),
    (0, re.compile(r"\b\d{12}\b")),
    (0, re.compile(r"(?i)\b[0-9a-f]{32}\b")),
]

for line in sys.stdin:
    out = line
    for mode, pat in patterns:
        if mode == 2:
            out = pat.sub(r"\1<redacted>\2", out)
        elif mode == 1:
            out = pat.sub(r"\1<redacted>", out)
        else:
            out = pat.sub("<redacted>", out)
    for lit in (proj, bkt, auth_ip, host_ip):
        if lit:
            out = out.replace(lit, "<redacted>")
    sys.stderr.write(out)
'
}

# Wrapper for gcloud invocations: redirects stderr through redact_stderr without swallowing exit code.
run_gcloud() {
  local err_file rc
  err_file="$(make_tracked_tmp)"
  set +e
  gcloud "$@" 2>"$err_file"
  rc=$?
  set -e
  if [[ -s "$err_file" ]]; then
    redact_stderr < "$err_file"
  fi
  rm -f "$err_file"
  return "$rc"
}

# F4(a): Resolve active GCP project ID BEFORE the first cloud call so redact_stderr
# always masks it even when PROJECT_ID / CLOUDSDK_CORE_PROJECT env vars are unset.
ensure_redact_project() {
  if [[ -n "$_REDACT_PROJECT" && "$_REDACT_PROJECT" != "(unset)" ]]; then
    return 0
  fi
  local err_file proj_val rc
  err_file="$(make_tracked_tmp)"
  set +e
  proj_val="$(gcloud config get-value project --verbosity=error 2>"$err_file" | tr -d '[:space:]')"
  rc=$?
  set -e
  if [[ "$rc" -eq 0 && -n "$proj_val" && "$proj_val" != "(unset)" ]]; then
    _REDACT_PROJECT="$proj_val"
  fi
  if [[ -s "$err_file" ]]; then
    redact_stderr < "$err_file"
  fi
  rm -f "$err_file"
}

# Compute active or next upcoming first Saturday -> Monday of month in Asia/Taipei (UTC+8).
# F3 fix: if today (TW) is before or inside the current month's first weekend (today < sat + 2d),
# keep THIS month's first weekend so running update-deny-period on Sat/Sun NEVER strips active protection!
compute_next_first_weekend() {
  local ref_date="${DENY_REF_DATE:-}"
  python3 - "$ref_date" <<'PY'
import datetime as dt
import sys

ref_raw = sys.argv[1].strip() if len(sys.argv) > 1 else ""
if ref_raw:
    today = dt.date.fromisoformat(ref_raw)
else:
    tw_now = dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)
    today = tw_now.date()

def first_sat(year: int, month: int) -> dt.date:
    d = dt.date(year, month, 1)
    offset = (5 - d.weekday()) % 7
    return d + dt.timedelta(days=offset)

y, m = today.year, today.month
sat = first_sat(y, m)
end_date = sat + dt.timedelta(days=2)
# Only advance to next month once this month's first Sat–Sun window has fully ended (Monday+)
if today >= end_date:
    m += 1
    if m > 12:
        m = 1
        y += 1
    sat = first_sat(y, m)
    end_date = sat + dt.timedelta(days=2)
print(f"{sat.isoformat()} {end_date.isoformat()}")
PY
}

validate_deny_dates() {
  local start_d="$1"
  local end_d="$2"
  python3 - "$start_d" "$end_d" <<'PY'
import datetime as dt
import sys

s_raw, e_raw = sys.argv[1], sys.argv[2]
try:
    import re as _re
    for _raw in (s_raw, e_raw):
        if not _re.fullmatch(r"\d{4}-\d{2}-\d{2}", _raw, _re.ASCII):
            raise ValueError(_raw)
    sd = dt.date.fromisoformat(s_raw)
    ed = dt.date.fromisoformat(e_raw)
except ValueError:
    sys.stderr.write(f"ERROR: Invalid deny maintenance dates (expected YYYY-MM-DD): start={s_raw!r} end={e_raw!r}\n")
    sys.exit(1)

delta = (ed - sd).days
if delta < 1 or delta > 90:
    sys.stderr.write(f"ERROR: Deny maintenance period span must be 1..90 days, got {delta} days ({sd}..{ed})\n")
    sys.exit(1)
PY
}

# Validate FORMAL_AUTHORIZED_IP: single valid host IPv4 or /32 CIDR; strictly FORBIDS 0.0.0.0/0 & multi-CIDR.
validate_authorized_ip() {
  local raw="${1:-}"
  if [[ -z "$raw" ]]; then
    echo "ERROR: FORMAL_AUTHORIZED_IP is required (single Mac Studio IPv4 or IPv4/32; 0.0.0.0/0 is strictly forbidden)." >&2
    return 1
  fi
  if [[ "$raw" == *"0.0.0.0/0"* || "$raw" == *","* ]]; then
    echo "ABORT: Invalid FORMAL_AUTHORIZED_IP — 0.0.0.0/0 and multi-CIDR lists (e.g. CF IPs) are strictly forbidden during Stage 0b." >&2
    return 1
  fi
  python3 - "$raw" <<'PY'
import ipaddress
import sys

raw = sys.argv[1].strip()
try:
    if "/" in raw:
        net = ipaddress.IPv4Network(raw, strict=True)
        if net.prefixlen != 32 or str(net) == "0.0.0.0/0" or str(net) == "0.0.0.0/32":
            raise ValueError("must be non-zero /32 single host")
        print(str(net))
    else:
        addr = ipaddress.IPv4Address(raw)
        if str(addr) == "0.0.0.0":
            raise ValueError("0.0.0.0 forbidden")
        print(f"{addr}/32")
except Exception as exc:
    sys.stderr.write(f"ABORT: Invalid FORMAL_AUTHORIZED_IP ({exc})\n")
    sys.exit(1)
PY
}

validate_backup_location() {
  local loc="$1"
  if [[ -z "$loc" || "$loc" == "$REGION" ]]; then
    echo "ABORT: FORMAL_BACKUP_LOCATION must be cross-region (got '${loc}', same as instance region '${REGION}'). Use e.g. 'asia' or another Asia region." >&2
    return 1
  fi
}

wait_for_instance_runnable() {
  local inst="$1"
  local start_ts now_ts elapsed cur_state
  start_ts="$(date +%s)"
  while true; do
    if cur_state="$(run_gcloud sql instances describe "$inst" --format='value(state)' --verbosity=error)"; then
      cur_state="${cur_state:-UNKNOWN}"
    else
      cur_state="DESCRIBE_ERR"
    fi
    now_ts="$(date +%s)"
    elapsed=$((now_ts - start_ts))
    echo "  wait_for_instance_runnable: elapsed_s=${elapsed} state=${cur_state}"
    if [[ "$cur_state" == "RUNNABLE" ]]; then
      return 0
    fi
    if [[ "$cur_state" == "FAILED" ]]; then
      echo "ERROR: Formal instance entered FAILED state (elapsed_s=${elapsed}; formal instance is NEVER auto-deleted)." >&2
      return 1
    fi
    if [[ "$elapsed" -ge "$WAIT_TIMEOUT_SEC" ]]; then
      echo "ERROR: Timed out waiting for RUNNABLE (elapsed_s=${elapsed}, last_state=${cur_state}; formal instance is NEVER auto-deleted)." >&2
      return 1
    fi
    sleep "$WAIT_POLL_SEC"
  done
}

# F2 + F4 + Suggestion #1/#2: Set admin password from Secret Manager via Cloud SQL Admin API v1
# (NUL-delimited stdin pipe -> 0 disk heredoc, 0 argv exposure) and poll operation until DONE!
do_set_admin_password() {
  ensure_redact_project
  TARGET_PROJECT="$_REDACT_PROJECT"
  if [[ -z "$TARGET_PROJECT" || "$TARGET_PROJECT" == "(unset)" ]]; then
    echo "ERROR: Unable to resolve GCP project ID for Cloud SQL Admin API password update." >&2
    return 1
  fi

  PG_PASS="$(run_gcloud secrets versions access latest --secret="$ADMIN_PASS_SECRET" --verbosity=error)"
  if [[ -z "$PG_PASS" ]]; then
    echo "ERROR: Failed to read latest password version from Secret Manager '${ADMIN_PASS_SECRET}'." >&2
    return 1
  fi
  echo "  admin_pass_loaded_len=${#PG_PASS}"

  ACCESS_TOKEN="$(run_gcloud auth print-access-token --verbosity=error | tr -d '[:space:]')"
  if [[ -z "$ACCESS_TOKEN" ]]; then
    echo "ERROR: Failed to obtain gcloud access token for Cloud SQL Admin API." >&2
    return 1
  fi

  local api_base err_file api_rc
  api_base="${CLOUDSQL_ADMIN_API_BASE:-https://sqladmin.googleapis.com}"
  api_base="${api_base%/}"
  err_file="$(make_tracked_tmp)"

  set +e
  # printf is a bash builtin -> 0 argv leak, 0 TMPDIR heredoc file on bash 3.2!
  printf '%s\0%s\0%s\0%s\0%s\0%s\0%s\0%s' \
    "$api_base" "$TARGET_PROJECT" "$INSTANCE" "$ADMIN_USER" "$PG_PASS" "$ACCESS_TOKEN" "$WAIT_TIMEOUT_SEC" "$WAIT_POLL_SEC" \
  | python3 -c '
import json, sys, time, urllib.error, urllib.parse, urllib.request

parts = sys.stdin.buffer.read().decode("utf-8").split("\0")
if len(parts) != 8:
    sys.stderr.write("ERROR: Invalid stdin payload for admin password API\n")
    sys.exit(1)
api_base, project_raw, instance_raw, user_raw, password, tok, timeout_s, poll_s = parts
timeout_sec = int(timeout_s)
poll_sec = float(poll_s)
project = urllib.parse.quote(project_raw, safe="")
instance = urllib.parse.quote(instance_raw, safe="")
user = urllib.parse.quote(user_raw, safe="")

url = f"{api_base}/v1/projects/{project}/instances/{instance}/users?name={user}"
body = json.dumps({"password": password}).encode("utf-8")
headers = {"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}

try:
    req = urllib.request.Request(url, data=body, method="PUT", headers=headers)
    with urllib.request.urlopen(req, timeout=60) as resp:
        status = getattr(resp, "status", 200)
        resp_body = resp.read().decode("utf-8", errors="replace")
        if status < 200 or status >= 300:
            sys.stderr.write(f"ERROR: Cloud SQL Admin API returned HTTP {status}\n")
            sys.exit(1)
        data = json.loads(resp_body) if resp_body.strip() else {}
        if data.get("error"):
            sys.stderr.write("ERROR: Cloud SQL Admin API returned operation error\n")
            sys.exit(1)

    op_status = str(data.get("status") or "DONE")
    op_name = str(data.get("name") or "")
    start_t = time.monotonic()
    while op_status != "DONE" and op_name:
        if (time.monotonic() - start_t) >= timeout_sec:
            sys.stderr.write(f"ERROR: Timed out polling password operation (last_status={op_status})\n")
            sys.exit(1)
        time.sleep(min(poll_sec, 5.0))
        op_q = urllib.parse.quote(op_name, safe="")
        op_url = f"{api_base}/v1/projects/{project}/operations/{op_q}"
        op_req = urllib.request.Request(op_url, method="GET", headers={"Authorization": f"Bearer {tok}"})
        with urllib.request.urlopen(op_req, timeout=60) as op_resp:
            op_data = json.loads(op_resp.read().decode("utf-8", errors="replace") or "{}")
            if op_data.get("error"):
                sys.stderr.write("ERROR: Cloud SQL Admin API password operation failed\n")
                sys.exit(1)
            op_status = str(op_data.get("status") or "UNKNOWN")

    if op_status != "DONE":
        sys.stderr.write(f"ERROR: Cloud SQL Admin API password operation did not reach DONE (status={op_status})\n")
        sys.exit(1)
    print(f"admin_password_api_status={status} op_status={op_status}")
except urllib.error.HTTPError as exc:
    sys.stderr.write(f"ERROR: Cloud SQL Admin API HTTP {exc.code}\n")
    sys.exit(1)
except Exception as exc:
    sys.stderr.write(f"ERROR: Cloud SQL Admin API request failed ({type(exc).__name__})\n")
    sys.exit(1)
' 2>"$err_file"
  api_rc=$?
  set -e
  if [[ -s "$err_file" ]]; then
    redact_stderr < "$err_file"
  fi
  rm -f "$err_file"
  unset PG_PASS ACCESS_TOKEN
  return "$api_rc"
}

# Resolve PG admin connection params into NUL-delimited stdin (0 password-in-CLI-Usage, F4c).
# In cloud mode: fetches password from Secret Manager & host IP from instances describe, sslmode=require.
# In local PG16 test mode: honors PG_ADMIN_DSN env var (never printed, passed via stdin).
run_pg_admin_python() {
  local mode="$1"
  local apply_roles="$2"
  local err_file rc py_code conn_mode pg_dsn pg_host pg_pass pg_ssl
  err_file="$(make_tracked_tmp)"

  if [[ -n "${PG_ADMIN_DSN:-}" ]]; then
    conn_mode="dsn"
    pg_dsn="$PG_ADMIN_DSN"
    pg_host=""
    pg_pass=""
    pg_ssl=""
  else
    ensure_redact_project
    conn_mode="cloud"
    pg_dsn=""
    pg_host="$(run_gcloud sql instances describe "$INSTANCE" --format='value(ipAddresses[0].ipAddress)' --verbosity=error | tr -d '[:space:]')"
    if [[ -z "$pg_host" ]]; then
      echo "ERROR: Failed to resolve Cloud SQL instance IP for '${INSTANCE}'." >&2
      return 1
    fi
    _REDACT_HOST="$pg_host"
    pg_pass="$(run_gcloud secrets versions access latest --secret="$ADMIN_PASS_SECRET" --verbosity=error)"
    if [[ -z "$pg_pass" ]]; then
      echo "ERROR: Failed to fetch admin password from Secret Manager '${ADMIN_PASS_SECRET}'." >&2
      return 1
    fi
    pg_ssl="require"
  fi

  py_code='
import re, sys
from pathlib import Path

parts = sys.stdin.buffer.read().decode("utf-8").split("\0")
if len(parts) != 10:
    sys.stderr.write("ERROR: Invalid stdin payload for DB operation\n")
    sys.exit(1)
mode, db_name, apply_roles_s, roles_path_s, conn_mode, pg_dsn, pg_host, admin_user, pg_pass, pg_ssl = parts
apply_roles = apply_roles_s == "1"
roles_path = Path(roles_path_s)

from urllib.parse import unquote, urlparse

def _sanitize_exc(msg: str) -> str:
    out = re.sub(r"postgres(?:ql)?://[^\s\x27\"]+", "<redacted>", msg, flags=re.I)
    out = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b", "<redacted>", out)
    secrets = [pg_pass, pg_host, pg_dsn]
    if pg_dsn:
        try:
            parsed = urlparse(pg_dsn)
            if parsed.password:
                secrets.extend([parsed.password, unquote(parsed.password)])
            if parsed.hostname:
                secrets.append(parsed.hostname)
        except Exception:
            pass
    for secret in secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out

def _connect(target_db: str, autocommit: bool = False):
    import psycopg  # type: ignore

    if conn_mode == "dsn":
        # Override dbname while preserving all other DSN params for local test clusters
        return psycopg.connect(pg_dsn, dbname=target_db, autocommit=autocommit)
    return psycopg.connect(
        host=pg_host,
        port=5432,
        user=admin_user,
        password=pg_pass,
        dbname=target_db,
        sslmode=pg_ssl or "require",
        connect_timeout=15,
        autocommit=autocommit,
    )

EXPECTED_ROLES = {
    "sv_trade": (25, {"statement_timeout=5s", "lock_timeout=2s", "default_transaction_read_only=off"}),
    "sv_worker_bg": (15, {"statement_timeout=60s", "lock_timeout=5s", "default_transaction_read_only=off"}),
    "sv_controller": (20, {"statement_timeout=120s", "lock_timeout=10s", "default_transaction_read_only=off"}),
    "sv_readonly": (5, {"statement_timeout=10s", "lock_timeout=2s", "default_transaction_read_only=on"}),
}

def _verify_roles(cur) -> list[str]:
    errs = []
    cur.execute(
        """
        SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig
          FROM pg_roles
         WHERE rolname IN (\x27sv_trade\x27, \x27sv_worker_bg\x27, \x27sv_controller\x27, \x27sv_readonly\x27)
         ORDER BY rolname
        """
    )
    rows = {str(r[0]): r for r in cur.fetchall()}
    missing = sorted(set(EXPECTED_ROLES) - set(rows))
    if missing:
        errs.append(f"missing_roles={missing}")
        return errs
    for rname, (exp_lim, exp_cfg) in EXPECTED_ROLES.items():
        _, can_login, is_super, can_createdb, can_createrole, conn_lim, rolcfg = rows[rname]
        if can_login:
            errs.append(f"{rname}: rolcanlogin=True (Stage 0 MUST be NOLOGIN)")
        if is_super:
            errs.append(f"{rname}: rolsuper=True")
        if can_createdb:
            errs.append(f"{rname}: rolcreatedb=True")
        if can_createrole:
            errs.append(f"{rname}: rolcreaterole=True")
        if int(conn_lim) != exp_lim:
            errs.append(f"{rname}: rolconnlimit={conn_lim} != {exp_lim}")
        actual_cfg = set(rolcfg or [])
        allowed_cfgs = [exp_cfg]
        if rname == "sv_controller":
            # Stage 1 grants_stage1.sql:167 adds search_path=learning, sv_mirror to sv_controller.
            allowed_cfgs.append(exp_cfg | {"search_path=learning, sv_mirror"})
        if actual_cfg not in allowed_cfgs:
            errs.append(f"{rname}: rolconfig={sorted(actual_cfg)} != {sorted(exp_cfg)}")
    return errs

def _verify_controller_login_limits(cur) -> tuple[list[str], int]:
    """Card #1053: verify CONNECTION LIMIT 20 on all LOGIN members of sv_controller (zero account names printed)."""
    import os as _os

    errs = []
    cur.execute(
        """
        SELECT r.rolconnlimit
          FROM pg_roles r
         WHERE r.rolcanlogin = true
           AND r.rolsuper = false
           AND r.rolcreaterole = false
           AND r.rolcreatedb = false
           AND pg_has_role(r.oid, \x27sv_controller\x27, \x27MEMBER\x27)
         ORDER BY r.oid
        """
    )
    rows = cur.fetchall()
    exp_limit = EXPECTED_ROLES["sv_controller"][0]
    require_logins = _os.environ.get("REQUIRE_CONTROLLER_LOGINS", "0") == "1"
    if require_logins and len(rows) == 0:
        errs.append("controller_login_members=0 (expected >=1 LOGIN member of sv_controller)")
    for idx, (conn_lim,) in enumerate(rows, 1):
        if int(conn_lim) != exp_limit:
            errs.append(f"controller_login_#{idx}: rolconnlimit={conn_lim} != {exp_limit}")
    return errs, len(rows)

try:
    if mode == "create-db":
        with _connect("postgres", autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db_name,))
                exists = cur.fetchone() is not None
                if not exists:
                    cur.execute(
                        f"CREATE DATABASE \"{db_name}\" "
                        "WITH ENCODING \x27UTF8\x27 LC_COLLATE \x27C\x27 LC_CTYPE \x27C\x27 TEMPLATE template0"
                    )
                    print(f"created_database={db_name}")
                else:
                    print(f"database_already_exists={db_name}")
                cur.execute(f"ALTER DATABASE \"{db_name}\" SET timezone = \x27UTC\x27")
                if apply_roles:
                    sql_text = roles_path.read_text(encoding="utf-8")
                    cur.execute(sql_text)
                    print("roles_applied=true")

        # Enable pg_stat_statements (F5c) inside the target database
        with _connect(db_name, autocommit=True) as dconn:
            with dconn.cursor() as dcur:
                try:
                    dcur.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                    print("pg_stat_statements_extension=enabled")
                except Exception as ext_exc:
                    print(f"pg_stat_statements_extension=deferred ({type(ext_exc).__name__})")

    # Mandatory G9 DB + TimeZone + Role readback on target database
    errors = []
    with _connect(db_name, autocommit=True) as dconn:
        with dconn.cursor() as dcur:
            dcur.execute(
                "SELECT datcollate, datctype, pg_encoding_to_char(encoding) "
                "FROM pg_database WHERE datname = %s",
                (db_name,),
            )
            row = dcur.fetchone()
            if not row:
                errors.append(f"database {db_name!r} missing in pg_database")
            else:
                datcollate, datctype, enc = str(row[0]), str(row[1]), str(row[2])
                print(f"db_readback: datname={db_name} encoding={enc} datcollate={datcollate} datctype={datctype}")
                if datcollate != "C" or datctype != "C" or enc.upper() != "UTF8":
                    errors.append(f"expected UTF8/C/C, got {enc}/{datcollate}/{datctype}")
            dcur.execute("SELECT current_setting(\x27TimeZone\x27)")
            tz_val = str((dcur.fetchone() or [""])[0])
            print(f"db_timezone_readback: timezone={tz_val}")
            if tz_val.upper() != "UTC":
                errors.append(f"current_setting(TimeZone)={tz_val!r} != UTC")
            if apply_roles or mode == "readback-db":
                role_errs = _verify_roles(dcur)
                errors.extend(role_errs)
                if not role_errs:
                    print("roles_readback=PASS (4/4 NOLOGIN, rolconnlimit & rolconfig exact)")
                login_errs, login_count = _verify_controller_login_limits(dcur)
                errors.extend(login_errs)
                if not login_errs:
                    print(f"controller_login_connlimit_readback=PASS (checked={login_count}, limit=20)")

    if errors:
        for e in errors:
            sys.stderr.write(f"DB_READBACK_FAIL: {e}\n")
        sys.exit(1)
    if mode == "create-db":
        print("CREATE_DB_READBACK_PASS=true")
    else:
        print("DB_READBACK_PASS=true")
except Exception as exc:
    sys.stderr.write(f"ERROR: {type(exc).__name__}: {_sanitize_exc(str(exc))}\n")
    sys.exit(1)
'

  set +e
  printf '%s\0%s\0%s\0%s\0%s\0%s\0%s\0%s\0%s\0%s' \
    "$mode" "$DB_NAME" "$apply_roles" "$ROLES_SQL_PATH" "$conn_mode" "$pg_dsn" "$pg_host" "$ADMIN_USER" "$pg_pass" "$pg_ssl" \
  | "$PG_VENV_PY" -c "$py_code" 2>"$err_file"
  rc=$?
  set -e
  if [[ -s "$err_file" ]]; then
    redact_stderr < "$err_file"
  fi
  rm -f "$err_file"
  unset pg_dsn pg_pass pg_host
  return "$rc"
}

# Resolve deny period dates (env override or computed active/next first Saturday -> Monday)
read -r COMPUTED_DENY_START COMPUTED_DENY_END <<< "$(compute_next_first_weekend)"
DENY_START_DATE="${DENY_START_DATE:-$COMPUTED_DENY_START}"
DENY_END_DATE="${DENY_END_DATE:-$COMPUTED_DENY_END}"

ACTION="${1:-plan}"

if [[ "$ACTION" == "plan" || "$ACTION" == "help" || "$ACTION" == "--help" || "$ACTION" == "-h" ]]; then
  cat <<EOF
==============================================================================
Card #685 (S0-6) Formal Cloud SQL Runbook — SAFE DRY PLAN (0 cloud calls)
==============================================================================
Instance:              ${INSTANCE} (FORMAL — --deletion-protection, NEVER auto-deleted)
Engine / Edition:      ${DB_VERSION} / ${EDITION}
Region / Tier / HA:    ${REGION} / ${TIER} / availability=${AVAILABILITY_TYPE} (No HA until R4)
Storage:               ${STORAGE_TYPE} ${STORAGE_SIZE_GB} GiB (--storage-auto-increase --storage-auto-increase-limit=${STORAGE_AUTO_INCREASE_LIMIT_GB})
Backup / PITR:         daily ${BACKUP_START_TIME} UTC, retained=${RETAINED_BACKUPS_COUNT}, PITR=${RETAINED_TX_LOG_DAYS}d, cross-region location=${BACKUP_LOCATION}
Maintenance Window:    ${MAINT_DAY} ${MAINT_HOUR_UTC}:00 UTC (Saturday 12:00 TW)
Deny Maint Period:     ${DENY_START_DATE}..${DENY_END_DATE} ${DENY_TIME} UTC (active/next first Sat–Sun; monthly update via update-deny-period)
SSL / Network:         --ssl-mode=${SSL_MODE} (never --require-ssl); W-2/S-C posture: authorizedNetworks=[] & connectorEnforcement=${CONNECTOR_ENFORCEMENT} (M1-c via local cloud-sql-proxy; re-adding /32 is forbidden)
Observability / Flags: --insights-config-query-insights-enabled; --database-flags=${DB_FLAGS}
Database Collation:    CREATE DATABASE "${DB_NAME}" WITH ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0; (+ pg_stat_statements)
Secrets Hygiene (E1):  Secret Manager + NUL-delimited stdin pipe ONLY (0 argv passwords, 0 heredoc disk writes); stderr redacted
Roles (B1/B2):         ${ROLES_SQL_PATH} (4 roles, ALL NOLOGIN in Stage 0, cloudsqlsuperuser-compatible)

Subcommands (mutating/live actions require CONFIRM_RUN=1):
  plan                  Show this plan (default; 0 cloud calls)
  create                Idempotent/resumable create (--async + wait + existing secret/instance reuse + set-admin-password)
  set-admin-password    Apply latest Secret Manager password via Cloud SQL Admin API v1 PUT + poll operation to DONE
  readback              Fail-closed G9/W-2 instance readback (edition, retainedBackups=7, authorizedNetworks=[], connectorEnforcement=REQUIRED, active/upcoming deny, SSL, flags)
  create-db             Create UTF8/C/C template0 DB + TimeZone=UTC + pg_stat_statements + optional APPLY_ROLES=1 + full G9 DB/role readback
  readback-db           Fail-closed G9 DB collation/TimeZone + 4-role NOLOGIN/rolconnlimit/rolconfig readback
  update-deny-period    Patch --deny-maintenance-period-* safely (refuses stripping an active deny period)
  update-authorized-ip  Clear mode ONLY (--clear or CLEAR_AUTHORIZED_NETWORKS=1; optional --enforce-connector) + fail-closed readback of authorizedNetworks=[] & connectorEnforcement (refuses re-adding /32)

Manual Rollback / Decommission (REQUIRES explicit Wei go; NEVER automated in script):
  1. Obtain explicit Wei AQ approval; verify all domains routed to d1_only.
  2. Manually disable --deletion-protection, delete instance, disable/destroy secret versions, and verify readback.
EOF
  exit 0
fi

if [[ "${CONFIRM_RUN:-0}" != "1" ]]; then
  echo "REFUSED: Set CONFIRM_RUN=1 to execute '${ACTION}' (safety guard prevents accidental cloud mutations)." >&2
  exit 1
fi

case "$ACTION" in
  create)
    if [[ -n "${FORMAL_AUTHORIZED_IP:-}" ]]; then
      echo "REFUSED: Re-adding /32 or any IP via FORMAL_AUTHORIZED_IP is strictly forbidden in create (W-2 / SECURITY_REVIEW S-C). Unset FORMAL_AUTHORIZED_IP; create enforces connectorEnforcement=${CONNECTOR_ENFORCEMENT} with authorizedNetworks=[]." >&2
      exit 1
    fi
    validate_backup_location "$BACKUP_LOCATION"
    validate_deny_dates "$DENY_START_DATE" "$DENY_END_DATE"
    ensure_redact_project

    echo "[1/4] Ensuring Cloud SQL Admin API (sqladmin.googleapis.com) is enabled..."
    run_gcloud services enable sqladmin.googleapis.com --quiet --no-user-output-enabled --verbosity=error

    echo "[2/4] Ensuring 256-bit CSPRNG admin password exists in GCP Secret Manager (idempotent, 0 argv exposure)..."
    sec_err="$(make_tracked_tmp)"
    set +e
    gcloud secrets describe "$ADMIN_PASS_SECRET" --verbosity=error >/dev/null 2>"$sec_err"
    sec_rc=$?
    set -e
    if [[ "$sec_rc" -ne 0 ]]; then
      if grep -qiE "NOT_FOUND|404|was not found|does not exist" "$sec_err" || [[ ! -s "$sec_err" ]]; then
        rm -f "$sec_err"
        run_gcloud secrets create "$ADMIN_PASS_SECRET" --replication-policy="automatic" --no-user-output-enabled --verbosity=error
      else
        redact_stderr < "$sec_err"
        rm -f "$sec_err"
        echo "ERROR: Failed to inspect Secret Manager '${ADMIN_PASS_SECRET}' (non-NOT_FOUND error)." >&2
        exit 1
      fi
    else
      rm -f "$sec_err"
    fi

    EXISTING_VER="$(run_gcloud secrets versions list "$ADMIN_PASS_SECRET" --filter='state=ENABLED' --format='value(name)' --limit=1 --verbosity=error | tr -d '[:space:]')"
    if [[ -n "$EXISTING_VER" ]]; then
      echo "  reusing existing ENABLED secret version (0 new versions added)"
    else
      PG_PASS="$(openssl rand -hex 32)"
      echo "  generated_admin_pass_len=${#PG_PASS}"
      printf '%s' "$PG_PASS" | run_gcloud secrets versions add "$ADMIN_PASS_SECRET" --data-file=- --no-user-output-enabled --verbosity=error >/dev/null
      unset PG_PASS
    fi

    echo "[3/4] Ensuring FORMAL Cloud SQL ${DB_VERSION} (${EDITION}) instance '${INSTANCE}' exists in ${REGION} (--async, idempotent)..."
    desc_err="$(make_tracked_tmp)"
    set +e
    CUR_STATE="$(gcloud sql instances describe "$INSTANCE" --format='value(state)' --verbosity=error 2>"$desc_err" | tr -d '[:space:]')"
    desc_rc=$?
    set -e
    if [[ "$desc_rc" -eq 0 ]]; then
      rm -f "$desc_err"
      echo "  instance '${INSTANCE}' already exists (state=${CUR_STATE:-UNKNOWN}); skipping create and resuming wait/password steps."
    elif grep -qiE "NOT_FOUND|404|does not exist|was not found" "$desc_err"; then
      rm -f "$desc_err"
      run_gcloud sql instances create "$INSTANCE" \
        --database-version="$DB_VERSION" \
        --edition="$EDITION" \
        --region="$REGION" \
        --tier="$TIER" \
        --availability-type="$AVAILABILITY_TYPE" \
        --storage-type="$STORAGE_TYPE" \
        --storage-size="$STORAGE_SIZE_GB" \
        --storage-auto-increase \
        --storage-auto-increase-limit="$STORAGE_AUTO_INCREASE_LIMIT_GB" \
        --backup-start-time="$BACKUP_START_TIME" \
        --backup-location="$BACKUP_LOCATION" \
        --enable-point-in-time-recovery \
        --retained-backups-count="$RETAINED_BACKUPS_COUNT" \
        --retained-transaction-log-days="$RETAINED_TX_LOG_DAYS" \
        --maintenance-window-day="$MAINT_DAY" \
        --maintenance-window-hour="$MAINT_HOUR_UTC" \
        --deny-maintenance-period-start-date="$DENY_START_DATE" \
        --deny-maintenance-period-end-date="$DENY_END_DATE" \
        --deny-maintenance-period-time="$DENY_TIME" \
        --ssl-mode="$SSL_MODE" \
        --connector-enforcement="$CONNECTOR_ENFORCEMENT" \
        --insights-config-query-insights-enabled \
        --database-flags="$DB_FLAGS" \
        --deletion-protection \
        --async \
        --no-user-output-enabled \
        --verbosity=error
    else
      if [[ -s "$desc_err" ]]; then
        redact_stderr < "$desc_err"
      fi
      rm -f "$desc_err"
      echo "ERROR: Failed to inspect existing Cloud SQL instance '${INSTANCE}' (non-NOT_FOUND error)." >&2
      exit 1
    fi

    wait_for_instance_runnable "$INSTANCE"

    echo "[4/4] Applying '${ADMIN_USER}' password from Secret Manager via Cloud SQL Admin API v1 (operation polled to DONE)..."
    do_set_admin_password
    echo "FORMAL_CREATE_OK: instance=${INSTANCE} region=${REGION} tier=${TIER} (0 secrets printed; run 'readback' and 'create-db' next)."
    ;;

  set-admin-password)
    echo "[1/1] Setting '${ADMIN_USER}' password from Secret Manager '${ADMIN_PASS_SECRET}' on '${INSTANCE}'..."
    do_set_admin_password
    echo "SET_ADMIN_PASSWORD_OK: instance=${INSTANCE}"
    ;;

  readback)
    ensure_redact_project
    echo "[1/1] Running fail-closed G9 settings readback on '${INSTANCE}'..."
    DESC_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format=json --verbosity=error)"
    if [[ -z "$DESC_JSON" ]]; then
      echo "READBACK_FAIL: empty describe output for instance '${INSTANCE}'" >&2
      exit 1
    fi

    DESC_JSON="$DESC_JSON" \
    DENY_REF_DATE="${DENY_REF_DATE:-}" \
    python3 - \
      "$REGION" "$TIER" "$EDITION" "$STORAGE_SIZE_GB" "$STORAGE_AUTO_INCREASE_LIMIT_GB" \
      "$MAINT_DAY" "$MAINT_HOUR_UTC" "$RETAINED_BACKUPS_COUNT" "$RETAINED_TX_LOG_DAYS" "$SSL_MODE" "$CONNECTOR_ENFORCEMENT" <<'PY'
import datetime as dt
import json
import os
import sys

(
    exp_region,
    exp_tier,
    exp_edition,
    exp_size,
    exp_limit,
    exp_day,
    exp_hour,
    exp_retained_backups,
    exp_pitr_days,
    exp_ssl,
    exp_connector_enforcement,
) = sys.argv[1:12]

data = json.loads(os.environ["DESC_JSON"])
settings = data.get("settings") or {}
backup = settings.get("backupConfiguration") or {}
ret_settings = backup.get("backupRetentionSettings") or {}
retained_backups = ret_settings.get("retainedBackups")
pitr = backup.get("transactionLogRetentionDays")
ip_cfg = settings.get("ipConfiguration") or {}
maint = settings.get("maintenanceWindow") or {}
denies = settings.get("denyMaintenancePeriods") or []
insights = settings.get("insightsConfig") or {}
flags = {str(f["name"]).lower(): str(f["value"]) for f in (settings.get("databaseFlags") or []) if "name" in f and "value" in f}

errors = []
if data.get("databaseVersion") != "POSTGRES_16":
    errors.append(f"databaseVersion={data.get('databaseVersion')!r} != 'POSTGRES_16'")
if data.get("region") != exp_region:
    errors.append(f"region={data.get('region')!r} != {exp_region!r}")
if settings.get("tier") != exp_tier:
    errors.append(f"tier={settings.get('tier')!r} != {exp_tier!r}")
if str(settings.get("edition") or "").upper() != exp_edition.upper():
    errors.append(f"edition={settings.get('edition')!r} != {exp_edition!r}")
if settings.get("availabilityType") != "ZONAL":
    errors.append(f"availabilityType={settings.get('availabilityType')!r} != 'ZONAL'")
if int(settings.get("dataDiskSizeGb") or 0) < int(exp_size):
    errors.append(f"dataDiskSizeGb={settings.get('dataDiskSizeGb')!r} < {exp_size}")
if settings.get("storageAutoResize") is not True:
    errors.append(f"storageAutoResize={settings.get('storageAutoResize')!r} != True")
if int(settings.get("storageAutoResizeLimit") or 0) != int(exp_limit):
    errors.append(f"storageAutoResizeLimit={settings.get('storageAutoResizeLimit')!r} != {exp_limit}")
if backup.get("enabled") is not True:
    errors.append("backupConfiguration.enabled != True")
if backup.get("pointInTimeRecoveryEnabled") is not True:
    errors.append("pointInTimeRecoveryEnabled != True")
if int(pitr or 0) != int(exp_pitr_days):
    errors.append(f"transactionLogRetentionDays={pitr!r} != {exp_pitr_days}")
if int(retained_backups or 0) != int(exp_retained_backups):
    errors.append(f"backupRetentionSettings.retainedBackups={retained_backups!r} != {exp_retained_backups}")
bkp_loc = str(backup.get("location") or "")
if not bkp_loc or bkp_loc == exp_region:
    errors.append(f"backupConfiguration.location={bkp_loc!r} must be cross-region (not {exp_region!r})")

# Cloud SQL API represents SAT as 6 (1=Mon..7=Sun) or "SAT" depending on projection
mw_day = maint.get("day")
if str(mw_day).upper() not in ("6", exp_day.upper()):
    errors.append(f"maintenanceWindow.day={mw_day!r} != SAT/6")
if int(maint.get("hour") if maint.get("hour") is not None else -1) != int(exp_hour):
    errors.append(f"maintenanceWindow.hour={maint.get('hour')!r} != {exp_hour}")

def api_date(raw):
    """Cloud SQL API returns deny dates without zero padding (e.g. 2027-1-2); accept Y-M-D strictly (#780)."""
    import re as _re
    m = _re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", str(raw or "").strip(), _re.ASCII)
    if not m:
        raise ValueError(f"bad API date {raw!r}")
    return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))


# F3: Deny maintenance period MUST cover active/next upcoming first Saturday 04:00-05:00 UTC!
ref_raw = os.environ.get("DENY_REF_DATE", "").strip()
if ref_raw:
    today_tw = dt.date.fromisoformat(ref_raw)
else:
    today_tw = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).date()

def _first_sat(y: int, m: int) -> dt.date:
    d = dt.date(y, m, 1)
    return d + dt.timedelta(days=(5 - d.weekday()) % 7)

target_sat = _first_sat(today_tw.year, today_tw.month)
if today_tw >= (target_sat + dt.timedelta(days=2)):
    ny, nm = (today_tw.year + 1, 1) if today_tw.month == 12 else (today_tw.year, today_tw.month + 1)
    target_sat = _first_sat(ny, nm)

maint_slot_start = dt.datetime(target_sat.year, target_sat.month, target_sat.day, 4, 0, 0)
maint_slot_end = dt.datetime(target_sat.year, target_sat.month, target_sat.day, 5, 0, 0)
deny_covered = False
for p in denies:
    try:
        sd = api_date(p.get("startDate"))
        ed = api_date(p.get("endDate"))
        t_raw = str(p.get("time") or "00:00:00")
        t_parts = [int(x) for x in t_raw.split(":")[:3]]
        while len(t_parts) < 3:
            t_parts.append(0)
        p_start = dt.datetime(sd.year, sd.month, sd.day, t_parts[0], t_parts[1], t_parts[2])
        p_end = dt.datetime(ed.year, ed.month, ed.day, t_parts[0], t_parts[1], t_parts[2])
        if p_start <= maint_slot_start and p_end >= maint_slot_end:
            deny_covered = True
            # no break: every period must parse, so the verdict never depends on list order (#732 CR r2)
    except Exception as exc:
        errors.append(f"denyMaintenancePeriods entry unparseable ({type(exc).__name__}): {p!r}")
        continue
if not denies:
    errors.append("denyMaintenancePeriods is empty")
elif not deny_covered:
    errors.append(f"denyMaintenancePeriods does not cover next first Saturday {target_sat.isoformat()} 04:00-05:00 UTC")

if ip_cfg.get("sslMode") != exp_ssl:
    errors.append(f"ipConfiguration.sslMode={ip_cfg.get('sslMode')!r} != {exp_ssl!r}")

# W-2 / S-C (Stage 1 S1-6): authorizedNetworks MUST be empty [] and connectorEnforcement MUST be REQUIRED!
raw_auth_nets = ip_cfg.get("authorizedNetworks")
if raw_auth_nets is None:
    auth_nets = []
elif isinstance(raw_auth_nets, list):
    auth_nets = raw_auth_nets
else:
    auth_nets = [raw_auth_nets]
    errors.append(f"ipConfiguration.authorizedNetworks has unexpected type {type(raw_auth_nets).__name__}")

if len(auth_nets) != 0:
    errors.append(
        f"authorizedNetworks count={len(auth_nets)} != 0 "
        "(W-2/S-C requires authorizedNetworks=[]; /32 and all public CIDRs are forbidden)"
    )

conn_enf = str(settings.get("connectorEnforcement") or "").strip().upper()
if conn_enf != exp_connector_enforcement.upper():
    errors.append(
        f"settings.connectorEnforcement={conn_enf or 'UNSET'!r} != {exp_connector_enforcement!r} "
        "(W-2/S-C requires connectorEnforcement=REQUIRED)"
    )

if insights.get("queryInsightsEnabled") is not True:
    errors.append("insightsConfig.queryInsightsEnabled != True")
if flags.get("log_min_duration_statement") != "1000":
    errors.append(f"flag log_min_duration_statement={flags.get('log_min_duration_statement')!r} != '1000'")
if str(flags.get("timezone", "")).upper() != "UTC":
    errors.append(f"flag timezone={flags.get('timezone')!r} != 'UTC'")
if str(flags.get("log_error_verbosity", "")).lower() != "terse":
    errors.append(f"flag log_error_verbosity={flags.get('log_error_verbosity')!r} != 'terse'")

# Redacted summary (zero IPs, zero project IDs)
print(
    f"readback_summary: version={data.get('databaseVersion')} region={data.get('region')} "
    f"edition={settings.get('edition')} tier={settings.get('tier')} avail={settings.get('availabilityType')} "
    f"disk_gb={settings.get('dataDiskSizeGb')}/{settings.get('storageAutoResizeLimit')} "
    f"retained_backups={retained_backups} pitr_days={pitr} backup_loc={bkp_loc} "
    f"maint=SAT@{maint.get('hour')}UTC deny_periods={len(denies)} deny_covered={deny_covered} "
    f"ssl={ip_cfg.get('sslMode')} authorizedNetworks={'[]' if len(auth_nets) == 0 else f'count={len(auth_nets)}'} "
    f"connectorEnforcement={conn_enf or 'UNSET'} insights={insights.get('queryInsightsEnabled')} "
    f"log_error_verbosity={flags.get('log_error_verbosity') or 'UNSET'}"
)
if errors:
    for err in errors:
        sys.stderr.write(f"READBACK_FAIL: {err}\n")
    sys.exit(1)
print("READBACK_PASS=true")
PY
    ;;

  create-db)
    if [[ ! "$DB_NAME" =~ ^[a-z][a-z0-9_]{0,62}$ ]]; then
      echo "ERROR: Unsafe database name '${DB_NAME}'" >&2
      exit 1
    fi
    echo "[1/2] Creating database '${DB_NAME}' (UTF8 / LC_COLLATE='C' / LC_CTYPE='C' / template0 / TimeZone=UTC / pg_stat_statements)..."
    run_pg_admin_python "create-db" "${APPLY_ROLES:-0}"
    ;;

  readback-db)
    if [[ ! "$DB_NAME" =~ ^[a-z][a-z0-9_]{0,62}$ ]]; then
      echo "ERROR: Unsafe database name '${DB_NAME}'" >&2
      exit 1
    fi
    echo "[1/1] Running fail-closed G9 DB collation/TimeZone & 4-role readback on '${DB_NAME}'..."
    run_pg_admin_python "readback-db" "1"
    ;;

  update-deny-period)
    validate_deny_dates "$DENY_START_DATE" "$DENY_END_DATE"
    ensure_redact_project

    echo "[1/3] Checking existing denyMaintenancePeriods to ensure active protection is never stripped..."
    CUR_DENY_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format='json(settings.denyMaintenancePeriods)' --verbosity=error)"
    CUR_DENY_JSON="$CUR_DENY_JSON" DENY_REF_DATE="${DENY_REF_DATE:-}" \
    python3 - "$DENY_START_DATE" "$DENY_END_DATE" <<'PY'
import datetime as dt
import json
import os
import sys

def api_date(raw):
    """Cloud SQL API returns deny dates without zero padding (e.g. 2027-1-2); accept Y-M-D strictly (#780)."""
    import re as _re
    m = _re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", str(raw or "").strip(), _re.ASCII)
    if not m:
        raise ValueError(f"bad API date {raw!r}")
    return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))


new_start = dt.date.fromisoformat(sys.argv[1])
new_end = dt.date.fromisoformat(sys.argv[2])
ref_raw = os.environ.get("DENY_REF_DATE", "").strip()
today_tw = dt.date.fromisoformat(ref_raw) if ref_raw else (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).date()

data = json.loads(os.environ.get("CUR_DENY_JSON") or "{}")
periods = (data.get("settings") or {}).get("denyMaintenancePeriods") or []
for p in periods:
    try:
        sd = api_date(p.get("startDate"))
        ed = api_date(p.get("endDate"))
    except Exception:
        # Fail closed: an unparseable existing period could be the active one (#780).
        sys.stderr.write(f"REFUSED: cannot parse existing deny period {p!r}; refusing to replace it.\n")
        sys.exit(1)
    if sd <= today_tw < ed:
        if not (new_start <= today_tw < new_end):
            sys.stderr.write(
                f"REFUSED: Active deny maintenance period ({sd}..{ed}) covers today ({today_tw}); "
                f"new period ({new_start}..{new_end}) would strip active protection.\n"
            )
            sys.exit(1)
PY

    echo "[2/3] Patching deny maintenance period on '${INSTANCE}' to ${DENY_START_DATE}..${DENY_END_DATE} ${DENY_TIME} UTC..."
    run_gcloud sql instances patch "$INSTANCE" \
      --deny-maintenance-period-start-date="$DENY_START_DATE" \
      --deny-maintenance-period-end-date="$DENY_END_DATE" \
      --deny-maintenance-period-time="$DENY_TIME" \
      --quiet \
      --no-user-output-enabled \
      --verbosity=error

    echo "[3/3] Reading back updated denyMaintenancePeriods..."
    DENY_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format='json(settings.denyMaintenancePeriods)' --verbosity=error)"
    DENY_JSON="$DENY_JSON" python3 - "$DENY_START_DATE" "$DENY_END_DATE" <<'PY'
import datetime as dt
import json
import os
import sys


def api_date(raw):
    """Cloud SQL API returns deny dates without zero padding (e.g. 2027-1-2); accept Y-M-D strictly (#780)."""
    import re as _re
    m = _re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", str(raw or "").strip(), _re.ASCII)
    if not m:
        raise ValueError(f"bad API date {raw!r}")
    return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))


exp_start, exp_end = sys.argv[1], sys.argv[2]
data = json.loads(os.environ.get("DENY_JSON") or "{}")
periods = (data.get("settings") or {}).get("denyMaintenancePeriods") or []
def _same(p):
    try:
        return api_date(p.get("startDate")) == api_date(exp_start) and api_date(p.get("endDate")) == api_date(exp_end)
    except ValueError:
        return False


matched = any(_same(p) for p in periods)
if not matched:
    sys.stderr.write(f"DENY_READBACK_FAIL: expected {exp_start}..{exp_end}, got {periods!r}\n")
    sys.exit(1)
print(f"DENY_PERIOD_UPDATE_PASS: start={exp_start} end={exp_end}")
PY
    ;;

  update-authorized-ip)
    shift
    CLEAR_MODE="${CLEAR_AUTHORIZED_NETWORKS:-0}"
    ENFORCE_CONN_MODE="${ENFORCE_CONNECTOR:-0}"
    while [[ "$#" -gt 0 ]]; do
      case "$1" in
        --clear)
          CLEAR_MODE="1"
          ;;
        --enforce-connector)
          ENFORCE_CONN_MODE="1"
          ;;
        *)
          echo "REFUSED: Unsupported argument '${1}' for update-authorized-ip (re-adding /32 or arbitrary CIDRs is forbidden under W-2/S-C; only '--clear' and '--enforce-connector' are allowed)." >&2
          exit 1
          ;;
      esac
      shift
    done

    # W-2 / SECURITY_REVIEW S-C: NEVER allow adding /32 (or any CIDR) back to authorizedNetworks!
    if [[ -n "${FORMAL_AUTHORIZED_IP:-}" ]]; then
      echo "REFUSED: Re-adding /32 or any IP via FORMAL_AUTHORIZED_IP is strictly forbidden (W-2 / SECURITY_REVIEW S-C). Unset FORMAL_AUTHORIZED_IP and run 'update-authorized-ip --clear' (M1-c connects via local cloud-sql-proxy)." >&2
      exit 1
    fi
    if [[ "$CLEAR_MODE" != "1" ]]; then
      echo "REFUSED: update-authorized-ip only supports clear mode (pass '--clear' or set CLEAR_AUTHORIZED_NETWORKS=1). Re-adding /32 authorized networks is forbidden (W-2 / S-C)." >&2
      exit 1
    fi

    ensure_redact_project
    PATCH_ARGS=(sql instances patch "$INSTANCE" --clear-authorized-networks)
    if [[ "$ENFORCE_CONN_MODE" == "1" ]]; then
      PATCH_ARGS+=(--connector-enforcement="$CONNECTOR_ENFORCEMENT")
      echo "[1/2] Clearing authorizedNetworks=[] and setting connectorEnforcement=${CONNECTOR_ENFORCEMENT} on '${INSTANCE}'..."
    else
      echo "[1/2] Clearing authorizedNetworks=[] on '${INSTANCE}'..."
    fi
    PATCH_ARGS+=(--quiet --no-user-output-enabled --verbosity=error)
    run_gcloud "${PATCH_ARGS[@]}"

    echo "[2/2] Reading back authorizedNetworks and connectorEnforcement..."
    IP_CFG_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format='json(settings.ipConfiguration,settings.connectorEnforcement)' --verbosity=error)"
    IP_CFG_JSON="$IP_CFG_JSON" \
    REQUIRE_CONN_ENF="$ENFORCE_CONN_MODE" \
    EXP_CONN_ENF="$CONNECTOR_ENFORCEMENT" \
    python3 - <<'PY'
import json
import os
import sys

require_conn_enf = os.environ.get("REQUIRE_CONN_ENF", "0") == "1"
exp_conn_enf = os.environ.get("EXP_CONN_ENF", "REQUIRED").strip().upper()
data = json.loads(os.environ.get("IP_CFG_JSON") or "{}")
settings = data.get("settings") or {}
ip_cfg = settings.get("ipConfiguration") or {}

raw_nets = ip_cfg.get("authorizedNetworks")
if raw_nets is None:
    nets = []
elif isinstance(raw_nets, list):
    nets = raw_nets
else:
    sys.stderr.write(f"AUTH_IP_READBACK_FAIL: unexpected authorizedNetworks type {type(raw_nets).__name__}\n")
    sys.exit(1)

conn_enf = str(settings.get("connectorEnforcement") or "").strip().upper()
errors = []
if len(nets) != 0:
    errors.append(f"expected authorizedNetworks=[], got count={len(nets)}")
if require_conn_enf and conn_enf != exp_conn_enf:
    errors.append(f"expected connectorEnforcement={exp_conn_enf}, got {conn_enf or 'UNSET'!r}")

print(f"ip_config_readback: authorizedNetworks={'[]' if len(nets) == 0 else f'count={len(nets)}'} connectorEnforcement={conn_enf or 'UNSET'}")
if errors:
    for err in errors:
        sys.stderr.write(f"AUTH_IP_READBACK_FAIL: {err}\n")
    sys.exit(1)
print(f"AUTHORIZED_IP_CLEAR_PASS: authorizedNetworks=[] connectorEnforcement={conn_enf or 'UNSET'}")
PY
    ;;

  *)
    echo "Unknown subcommand: '${ACTION}' (allowed: plan | create | set-admin-password | readback | create-db | readback-db | update-deny-period | update-authorized-ip)" >&2
    exit 1
    ;;
esac
