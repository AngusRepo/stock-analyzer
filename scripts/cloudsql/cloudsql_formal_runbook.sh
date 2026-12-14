#!/usr/bin/env bash
# ==============================================================================
# Card #685 (S0-6): Formal Cloud SQL PostgreSQL 16 Instance Runbook
# ==============================================================================
# Source adaptation:
#   Adapted from eval-581-phase2/cloudsql_runbook.sh
#   (source SHA-256: 4f25e7c725773645320343982a01d035ff117124f416aac198804e3d30374f8d)
#   and hardened with Card #678 Phase 2c r2 lessons (stderr redaction, no fail-open,
#   zero secrets in CLI argv, strict readback verification).
#
# CRITICAL SAFETY INVARIANT:
#   This script manages the FORMAL production-path Cloud SQL instance.
#   It NEVER deletes the instance on failure and contains ZERO delete commands.
#
# Official Google Cloud SQL Deny Maintenance Period Note (verified via gcloud CLI & docs):
#   Google Cloud SQL `--deny-maintenance-period-start-date` / `--deny-maintenance-period-end-date`
#   supports ONLY a single date range (`YYYY-MM-DD`, 1..90 days) or annually recurring (`MM-DD`),
#   NOT monthly recurring periods. Therefore:
#     - `create` sets the initial deny period covering next month's first Saturday–Sunday
#       (protecting monthly-strategy-mining Sat 10:00 TW + active8-oof-monthly Sun 02:00 TW).
#     - M1-c runs `CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh update-deny-period` once a month
#       to advance the deny window to the upcoming month's first Saturday–Sunday.
#
# Guardrails enforced:
#   - C3 / C3b: Sat 12:00 TW (SAT 04:00 UTC) maintenance + deny period + 7d PITR + cross-region backup
#   - B1 / B2:  Query Insights + log_min_duration_statement=1000 (+ roles.sql NOLOGIN in Stage 0)
#   - A9:       TimeZone=UTC (instance flag + ALTER DATABASE SET timezone = 'UTC')
#   - GUARDRAIL-NEW (Collation): CREATE DATABASE ... ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0
#   - E1:       --ssl-mode=ENCRYPTED_ONLY (never deprecated --require-ssl), authorized networks = Mac Studio IP ONLY
#               (never 0.0.0.0/0, no CF IPs during Stage 0b), passwords via Secret Manager / stdin ONLY (never argv),
#               --no-user-output-enabled --verbosity=error, CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true,
#               all gcloud stderr routed through redact_stderr.
#   - D6:       Default subcommand is safe `plan` (0 cloud calls); mutating/live commands require CONFIRM_RUN=1.
#
# Usage:
#   ./cloudsql_formal_runbook.sh plan                                         # default, 0 cloud calls
#   CONFIRM_RUN=1 FORMAL_AUTHORIZED_IP=<ip/32> ./cloudsql_formal_runbook.sh create
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh readback
#   CONFIRM_RUN=1 PG_ADMIN_DSN=... ./cloudsql_formal_runbook.sh create-db
#   CONFIRM_RUN=1 ./cloudsql_formal_runbook.sh update-deny-period
# ==============================================================================

set -euo pipefail

# Disable gcloud local file logging to prevent credential/project metadata leakage on disk (E1)
export CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true

# Ensure gcloud uses FireCuda Python when Homebrew default python3.13 is absent on Mac Studio
if [[ -z "${CLOUDSDK_PYTHON:-}" && -x "/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python" ]]; then
  export CLOUDSDK_PYTHON="/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROLES_SQL_PATH="${ROLES_SQL_PATH:-${SCRIPT_DIR}/roles.sql}"
PG_VENV_PY="${PG_VENV_PY:-/Volumes/FireCuda/CloudCode/venv-eval-581-pg/bin/python}"
if [[ ! -x "$PG_VENV_PY" ]]; then
  PG_VENV_PY="python3"
fi

# Formal Cloud SQL instance configuration (SPEC §8, migration-design-and-guardrails.md §1.5 & §3.2)
INSTANCE="${CLOUDSQL_FORMAL_INSTANCE:-stockvision-pg-formal}"
REGION="${CLOUDSQL_FORMAL_REGION:-asia-east1}"
TIER="${CLOUDSQL_FORMAL_TIER:-db-custom-2-8192}"
EDITION="${CLOUDSQL_FORMAL_EDITION:-ENTERPRISE}"
DB_VERSION="POSTGRES_16"
AVAILABILITY_TYPE="zonal"
STORAGE_TYPE="SSD"
STORAGE_SIZE_GB="50"
STORAGE_AUTO_INCREASE_LIMIT_GB="100"
BACKUP_START_TIME="19:00"
# Cross-region Asia multi-region backup (defends against single-region asia-east1 outage; never single-region asia-east1)
BACKUP_LOCATION="${FORMAL_BACKUP_LOCATION:-asia}"
RETAINED_BACKUPS_COUNT="7"
RETAINED_TX_LOG_DAYS="7"
MAINT_DAY="SAT"
MAINT_HOUR_UTC="4"
DENY_TIME="00:00:00"
SSL_MODE="ENCRYPTED_ONLY"
DB_FLAGS="log_min_duration_statement=1000,TimeZone=UTC"
DB_NAME="${CLOUDSQL_FORMAL_DB:-stockvision}"
ADMIN_USER="${CLOUDSQL_FORMAL_ADMIN_USER:-postgres}"
ADMIN_PASS_SECRET="${CLOUDSQL_FORMAL_ADMIN_PASS_SECRET:-stockvision-pg-formal-admin-pass}"
WAIT_TIMEOUT_SEC="${WAIT_TIMEOUT_SEC:-1800}"
WAIT_POLL_SEC="${WAIT_POLL_SEC:-5}"

# ------------------------------------------------------------------------------
# E1 Redaction helper: masks project ID, 12-digit project numbers, SA emails,
# GCS buckets, IPv4/CIDRs, DSNs, workers.dev URLs, and 32-hex tokens on stderr.
# ------------------------------------------------------------------------------
redact_stderr() {
  local proj="${PROJECT_ID:-${CLOUDSDK_CORE_PROJECT:-}}"
  local bkt="${FORMAL_BACKUP_BUCKET:-}"
  local auth_ip="${FORMAL_AUTHORIZED_IP:-}"
  P2C_REDACT_PROJECT="$proj" P2C_REDACT_BUCKET="$bkt" P2C_REDACT_IP="$auth_ip" python3 -c '
import os, re, sys

proj = os.environ.get("P2C_REDACT_PROJECT", "").strip()
bkt = os.environ.get("P2C_REDACT_BUCKET", "").strip()
auth_ip = os.environ.get("P2C_REDACT_IP", "").strip()

patterns = [
    re.compile(r"postgres(?:ql)?://[^\s\x27\"]+", re.IGNORECASE),
    re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", re.IGNORECASE),
    re.compile(r"projects/[A-Za-z0-9._-]+"),
    re.compile(r"(?i)(project\s*\[)[^\]]+(\])"),
    re.compile(r"gs://[A-Za-z0-9._-]+(?:/[^\s\x27\"]*)?"),
    re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev"),
    re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b"),
    re.compile(r"\b\d{12}\b"),
    re.compile(r"(?i)\b[0-9a-f]{32}\b"),
]

for line in sys.stdin:
    out = line
    # Apply structured patterns FIRST (so SA emails, gs:// buckets, and DSNs are masked as whole tokens)
    for pat in patterns:
        if pat.groups == 2:
            out = pat.sub(r"\1<redacted>\2", out)
        else:
            out = pat.sub("<redacted>", out)
    if proj:
        out = out.replace(proj, "<redacted>")
    if bkt:
        out = out.replace(bkt, "<redacted>")
    if auth_ip:
        out = out.replace(auth_ip, "<redacted>")
    sys.stderr.write(out)
'
}

# Wrapper for gcloud invocations: redirects stderr through redact_stderr without swallowing exit code.
run_gcloud() {
  local err_file rc
  err_file="$(mktemp)"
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

# Compute next upcoming first Saturday -> first Sunday of month in Asia/Taipei (UTC+8).
# Returns "<YYYY-MM-DD> <YYYY-MM-DD>" (2-day window covering Sat 00:00 through Sun 23:59).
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
    # weekday(): Mon=0..Sat=5..Sun=6
    offset = (5 - d.weekday()) % 7
    return d + dt.timedelta(days=offset)

y, m = today.year, today.month
sat = first_sat(y, m)
if sat <= today:
    m += 1
    if m > 12:
        m = 1
        y += 1
    sat = first_sat(y, m)
# End date = Monday (so Sat 00:00 -> Mon 00:00 covers full Sat & Sun in Cloud SQL deny semantics)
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

# Validate FORMAL_AUTHORIZED_IP: must be a single valid Mac Studio IPv4 or /32 CIDR; strictly FORBIDS 0.0.0.0/0.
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
        if net.prefixlen != 32 or str(net) == "0.0.0.0/0":
            raise ValueError("must be /32 single host")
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

# Resolve deny period dates (env override or computed next first Saturday -> Monday)
read -r COMPUTED_DENY_START COMPUTED_DENY_END <<< "$(compute_next_first_weekend)"
DENY_START_DATE="${DENY_START_DATE:-$COMPUTED_DENY_START}"
DENY_END_DATE="${DENY_END_DATE:-$COMPUTED_DENY_END}"

ACTION="${1:-plan}"

if [[ "$ACTION" == "plan" || "$ACTION" == "help" || "$ACTION" == "--help" || "$ACTION" == "-h" ]]; then
  cat <<EOF
==============================================================================
Card #685 (S0-6) Formal Cloud SQL Runbook — SAFE DRY PLAN (0 cloud calls)
==============================================================================
Instance:              ${INSTANCE} (FORMAL — NEVER auto-deleted on failure)
Engine / Edition:      ${DB_VERSION} / ${EDITION}
Region / Tier / HA:    ${REGION} / ${TIER} / availability=${AVAILABILITY_TYPE} (No HA until R4)
Storage:               ${STORAGE_TYPE} ${STORAGE_SIZE_GB} GiB (--storage-auto-increase --storage-auto-increase-limit=${STORAGE_AUTO_INCREASE_LIMIT_GB})
Backup / PITR:         daily ${BACKUP_START_TIME} UTC, retained=${RETAINED_BACKUPS_COUNT}, PITR=${RETAINED_TX_LOG_DAYS}d, cross-region location=${BACKUP_LOCATION}
Maintenance Window:    ${MAINT_DAY} ${MAINT_HOUR_UTC}:00 UTC (Saturday 12:00 TW)
Deny Maint Period:     ${DENY_START_DATE}..${DENY_END_DATE} ${DENY_TIME} UTC (next first Sat–Sun; updated monthly via update-deny-period)
SSL / Network:         --ssl-mode=${SSL_MODE} (never --require-ssl); Mac Studio IP/32 ONLY via FORMAL_AUTHORIZED_IP (0.0.0.0/0 forbidden)
Observability / Flags: --insights-config-query-insights-enabled; --database-flags=${DB_FLAGS}
Database Collation:    CREATE DATABASE "${DB_NAME}" WITH ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;
Secrets Hygiene (E1):  Secret Manager + stdin ONLY (0 passwords in argv); CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true; stderr redacted
Roles (B1/B2):         ${ROLES_SQL_PATH} (4 roles, ALL NOLOGIN in Stage 0)

Subcommands (mutating/live actions require CONFIRM_RUN=1):
  plan                Show this plan (default; 0 cloud calls)
  create              Create formal Cloud SQL PG 16 Enterprise instance + store admin password in Secret Manager
  readback            Fail-closed readback verifying ALL G9 settings (flags, SSL, no 0.0.0.0/0, PITR, backup, maint, deny)
  create-db           Create UTF8 / LC_COLLATE='C' / LC_CTYPE='C' / template0 DB + TimeZone=UTC + collation readback
  update-deny-period  Patch --deny-maintenance-period-* to next month's first Sat–Sun (M1-c monthly maintenance step)
EOF
  exit 0
fi

if [[ "${CONFIRM_RUN:-0}" != "1" ]]; then
  echo "REFUSED: Set CONFIRM_RUN=1 to execute '${ACTION}' (safety guard prevents accidental cloud mutations)." >&2
  exit 1
fi

case "$ACTION" in
  create)
    # Clear sensitive variables on exit; NEVER delete the formal Cloud SQL instance on failure.
    trap 'unset PG_PASS ACCESS_TOKEN AUTHORIZED_NET TARGET_PROJECT' EXIT

    validate_backup_location "$BACKUP_LOCATION"
    validate_deny_dates "$DENY_START_DATE" "$DENY_END_DATE"
    AUTHORIZED_NET="$(validate_authorized_ip "${FORMAL_AUTHORIZED_IP:-}")"

    echo "[1/4] Ensuring Cloud SQL Admin API (sqladmin.googleapis.com) is enabled..."
    run_gcloud services enable sqladmin.googleapis.com --quiet --no-user-output-enabled --verbosity=error

    echo "[2/4] Generating 256-bit CSPRNG admin password into GCP Secret Manager via stdin (0 argv exposure)..."
    PG_PASS="$(openssl rand -hex 32)"
    echo "  admin_pass_len=${#PG_PASS}"
    if ! run_gcloud secrets describe "$ADMIN_PASS_SECRET" --verbosity=error >/dev/null; then
      run_gcloud secrets create "$ADMIN_PASS_SECRET" --replication-policy="automatic" --no-user-output-enabled --verbosity=error
    fi
    printf '%s' "$PG_PASS" | run_gcloud secrets versions add "$ADMIN_PASS_SECRET" --data-file=- --no-user-output-enabled --verbosity=error >/dev/null

    echo "[3/4] Creating FORMAL Cloud SQL ${DB_VERSION} (${EDITION}) instance '${INSTANCE}' in ${REGION}..."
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
      --authorized-networks="$AUTHORIZED_NET" \
      --insights-config-query-insights-enabled \
      --database-flags="$DB_FLAGS" \
      --no-user-output-enabled \
      --verbosity=error

    wait_for_instance_runnable "$INSTANCE"

    echo "[4/4] Setting '${ADMIN_USER}' password via Cloud SQL Admin API v1 (in-memory HTTPS PUT; 0 argv exposure, 0 TTY dependency)..."
    TARGET_PROJECT="${PROJECT_ID:-${CLOUDSDK_CORE_PROJECT:-}}"
    if [[ -z "$TARGET_PROJECT" ]]; then
      TARGET_PROJECT="$(run_gcloud config get-value project --verbosity=error | tr -d '[:space:]')"
    fi
    if [[ -z "$TARGET_PROJECT" || "$TARGET_PROJECT" == "(unset)" ]]; then
      echo "ERROR: Unable to resolve GCP project ID for Cloud SQL Admin API password update." >&2
      exit 1
    fi
    ACCESS_TOKEN="$(run_gcloud auth print-access-token --verbosity=error | tr -d '[:space:]')"
    if [[ -z "$ACCESS_TOKEN" ]]; then
      echo "ERROR: Failed to obtain gcloud access token for Cloud SQL Admin API." >&2
      exit 1
    fi
    API_BASE="${CLOUDSQL_ADMIN_API_BASE:-https://sqladmin.googleapis.com}"
    API_BASE="${API_BASE%/}"

    err_file="$(mktemp)"
    set +e
    # Pass password and access token strictly via stdin JSON (0 argv exposure, 0 files on disk)
    python3 -c '
import json, sys, urllib.error, urllib.parse, urllib.request

payload = json.loads(sys.stdin.read())
api_base = payload["api_base"]
project = urllib.parse.quote(payload["project"], safe="")
instance = urllib.parse.quote(payload["instance"], safe="")
user = urllib.parse.quote(payload["user"], safe="")
url = f"{api_base}/v1/projects/{project}/instances/{instance}/users?name={user}"
body = json.dumps({"password": payload["password"]}).encode("utf-8")
tok = payload["token"]
req = urllib.request.Request(
    url,
    data=body,
    method="PUT",
    headers={
        "Authorization": f"Bearer {tok}",
        "Content-Type": "application/json",
    },
)
try:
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
        op_status = data.get("status", "DONE")
        print(f"admin_password_api_status={status} op_status={op_status}")
except urllib.error.HTTPError as exc:
    sys.stderr.write(f"ERROR: Cloud SQL Admin API HTTP {exc.code}\n")
    sys.exit(1)
except Exception as exc:
    sys.stderr.write(f"ERROR: Cloud SQL Admin API request failed ({type(exc).__name__})\n")
    sys.exit(1)
' <<EOF 2>"$err_file"
{"api_base":"${API_BASE}","project":"${TARGET_PROJECT}","instance":"${INSTANCE}","user":"${ADMIN_USER}","password":"${PG_PASS}","token":"${ACCESS_TOKEN}"}
EOF
    api_rc=$?
    set -e
    if [[ -s "$err_file" ]]; then
      redact_stderr < "$err_file"
    fi
    rm -f "$err_file"
    unset PG_PASS ACCESS_TOKEN AUTHORIZED_NET TARGET_PROJECT
    if [[ "$api_rc" -ne 0 ]]; then
      exit "$api_rc"
    fi
    echo "FORMAL_CREATE_OK: instance=${INSTANCE} region=${REGION} tier=${TIER} (0 secrets printed; run 'readback' and 'create-db' next)."
    ;;

  readback)
    echo "[1/1] Running fail-closed G9 settings readback on '${INSTANCE}'..."
    DESC_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format=json --verbosity=error)"
    if [[ -z "$DESC_JSON" ]]; then
      echo "READBACK_FAIL: empty describe output for instance '${INSTANCE}'" >&2
      exit 1
    fi

    DESC_JSON="$DESC_JSON" python3 - "$REGION" "$TIER" "$STORAGE_SIZE_GB" "$STORAGE_AUTO_INCREASE_LIMIT_GB" "$MAINT_DAY" "$MAINT_HOUR_UTC" "$RETAINED_TX_LOG_DAYS" "$SSL_MODE" <<'PY'
import json
import os
import sys

(
    exp_region,
    exp_tier,
    exp_size,
    exp_limit,
    exp_day,
    exp_hour,
    exp_pitr_days,
    exp_ssl,
) = sys.argv[1:9]

data = json.loads(os.environ["DESC_JSON"])
settings = data.get("settings") or {}
backup = settings.get("backupConfiguration") or {}
pitr = backup.get("transactionLogRetentionDays")
ip_cfg = settings.get("ipConfiguration") or {}
maint = settings.get("maintenanceWindow") or {}
denies = settings.get("denyMaintenancePeriods") or []
insights = settings.get("insightsConfig") or {}
flags = {f["name"]: str(f["value"]) for f in (settings.get("databaseFlags") or []) if "name" in f and "value" in f}

errors = []
if data.get("databaseVersion") != "POSTGRES_16":
    errors.append(f"databaseVersion={data.get('databaseVersion')!r} != 'POSTGRES_16'")
if data.get("region") != exp_region:
    errors.append(f"region={data.get('region')!r} != {exp_region!r}")
if settings.get("tier") != exp_tier:
    errors.append(f"tier={settings.get('tier')!r} != {exp_tier!r}")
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
bkp_loc = str(backup.get("location") or "")
if not bkp_loc or bkp_loc == exp_region:
    errors.append(f"backupConfiguration.location={bkp_loc!r} must be cross-region (not {exp_region!r})")

# Cloud SQL API represents SAT as 6 (1=Mon..7=Sun) or "SAT" depending on projection
mw_day = maint.get("day")
if str(mw_day).upper() not in ("6", exp_day.upper()):
    errors.append(f"maintenanceWindow.day={mw_day!r} != SAT/6")
if int(maint.get("hour") if maint.get("hour") is not None else -1) != int(exp_hour):
    errors.append(f"maintenanceWindow.hour={maint.get('hour')!r} != {exp_hour}")
if not denies:
    errors.append("denyMaintenancePeriods is empty")

if ip_cfg.get("sslMode") != exp_ssl:
    errors.append(f"ipConfiguration.sslMode={ip_cfg.get('sslMode')!r} != {exp_ssl!r}")
auth_nets = ip_cfg.get("authorizedNetworks") or []
for net in auth_nets:
    val = str(net.get("value") or "")
    if val == "0.0.0.0/0":
        errors.append("FORBIDDEN authorizedNetwork 0.0.0.0/0 detected")
if not auth_nets:
    errors.append("authorizedNetworks is empty (expected Mac Studio IP/32)")

if insights.get("queryInsightsEnabled") is not True:
    errors.append("insightsConfig.queryInsightsEnabled != True")
if flags.get("log_min_duration_statement") != "1000":
    errors.append(f"flag log_min_duration_statement={flags.get('log_min_duration_statement')!r} != '1000'")
if str(flags.get("TimeZone", flags.get("timezone", ""))).upper() != "UTC":
    errors.append(f"flag TimeZone={flags.get('TimeZone')!r} != 'UTC'")

# Redacted summary (zero IPs, zero project IDs)
print(
    f"readback_summary: version={data.get('databaseVersion')} region={data.get('region')} "
    f"tier={settings.get('tier')} avail={settings.get('availabilityType')} "
    f"disk_gb={settings.get('dataDiskSizeGb')}/{settings.get('storageAutoResizeLimit')} "
    f"pitr_days={pitr} backup_loc={bkp_loc} maint=SAT@{maint.get('hour')}UTC "
    f"deny_periods={len(denies)} ssl={ip_cfg.get('sslMode')} "
    f"auth_nets_count={len(auth_nets)} insights={insights.get('queryInsightsEnabled')}"
)
if errors:
    for err in errors:
        sys.stderr.write(f"READBACK_FAIL: {err}\n")
    sys.exit(1)
print("READBACK_PASS=true")
PY
    ;;

  create-db)
    # Create UTF8 / LC_COLLATE='C' / LC_CTYPE='C' / TEMPLATE template0 DB + TimeZone=UTC + collation readback.
    # Credentials arrive ONLY via PG_ADMIN_DSN env var (never CLI argv).
    if [[ -z "${PG_ADMIN_DSN:-}" ]]; then
      echo "ERROR: PG_ADMIN_DSN env var is required for 'create-db' (connects to maintenance 'postgres' DB; never pass passwords in argv)." >&2
      exit 1
    fi
    if [[ ! "$DB_NAME" =~ ^[a-z][a-z0-9_]{0,62}$ ]]; then
      echo "ERROR: Unsafe database name '${DB_NAME}'" >&2
      exit 1
    fi

    echo "[1/2] Creating database '${DB_NAME}' with ENCODING='UTF8', LC_COLLATE='C', LC_CTYPE='C', TEMPLATE=template0..."
    "$PG_VENV_PY" - "$DB_NAME" "${APPLY_ROLES:-0}" "$ROLES_SQL_PATH" <<'PY'
import os
import sys
from pathlib import Path

db_name = sys.argv[1]
apply_roles = sys.argv[2] == "1"
roles_path = Path(sys.argv[3])
dsn = os.environ.get("PG_ADMIN_DSN", "").strip()
if not dsn:
    sys.stderr.write("ERROR: PG_ADMIN_DSN missing\n")
    sys.exit(1)

import psycopg  # type: ignore

# autocommit=True required for CREATE DATABASE
with psycopg.connect(dsn, autocommit=True) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db_name,))
        exists = cur.fetchone() is not None
        if not exists:
            cur.execute(
                f'CREATE DATABASE "{db_name}" '
                "WITH ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
            )
            print(f"created_database={db_name}")
        else:
            print(f"database_already_exists={db_name}")
        cur.execute(f'ALTER DATABASE "{db_name}" SET timezone = \'UTC\'')
        cur.execute(
            "SELECT datcollate, datctype, pg_encoding_to_char(encoding) "
            "FROM pg_database WHERE datname = %s",
            (db_name,),
        )
        row = cur.fetchone()
        if not row:
            sys.stderr.write(f"CREATE_DB_FAIL: readback row missing for {db_name}\n")
            sys.exit(1)
        datcollate, datctype, enc = str(row[0]), str(row[1]), str(row[2])
        print(f"db_readback: datname={db_name} encoding={enc} datcollate={datcollate} datctype={datctype}")
        if datcollate != "C" or datctype != "C" or enc.upper() != "UTF8":
            sys.stderr.write(
                f"CREATE_DB_FAIL: expected UTF8/C/C, got encoding={enc} datcollate={datcollate} datctype={datctype}\n"
            )
            sys.exit(1)
        if apply_roles:
            sql_text = roles_path.read_text(encoding="utf-8")
            cur.execute(sql_text)
            print("roles_applied=true")
print("CREATE_DB_READBACK_PASS=true")
PY
    ;;

  update-deny-period)
    validate_deny_dates "$DENY_START_DATE" "$DENY_END_DATE"
    echo "[1/2] Patching deny maintenance period on '${INSTANCE}' to ${DENY_START_DATE}..${DENY_END_DATE} ${DENY_TIME} UTC..."
    run_gcloud sql instances patch "$INSTANCE" \
      --deny-maintenance-period-start-date="$DENY_START_DATE" \
      --deny-maintenance-period-end-date="$DENY_END_DATE" \
      --deny-maintenance-period-time="$DENY_TIME" \
      --quiet \
      --no-user-output-enabled \
      --verbosity=error

    echo "[2/2] Reading back updated denyMaintenancePeriods..."
    DENY_JSON="$(run_gcloud sql instances describe "$INSTANCE" --format='json(settings.denyMaintenancePeriods)' --verbosity=error)"
    DENY_JSON="$DENY_JSON" python3 - "$DENY_START_DATE" "$DENY_END_DATE" <<'PY'
import json
import os
import sys

exp_start, exp_end = sys.argv[1], sys.argv[2]
data = json.loads(os.environ.get("DENY_JSON") or "{}")
periods = (data.get("settings") or {}).get("denyMaintenancePeriods") or []
matched = any(
    str(p.get("startDate")) == exp_start and str(p.get("endDate")) == exp_end
    for p in periods
)
if not matched:
    sys.stderr.write(f"DENY_READBACK_FAIL: expected {exp_start}..{exp_end}, got {periods!r}\n")
    sys.exit(1)
print(f"DENY_PERIOD_UPDATE_PASS: start={exp_start} end={exp_end}")
PY
    ;;

  *)
    echo "Unknown subcommand: '${ACTION}' (allowed: plan | create | readback | create-db | update-deny-period)" >&2
    exit 1
    ;;
esac
