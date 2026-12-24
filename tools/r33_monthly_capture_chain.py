"""R33 monthly 3y full capture chain CLI (board #113).

Chains the pre-monthly-training capture steps into one fail-stop local CLI:
  S0 preflight        read-only calendar, run_id, claim absence, clean HEAD == controller SHA, CD idle, imports, disk
  S1 capture          Modal finlab_v4_training_capture (7-key payload, persist call_id before wait, resume via from_id)
  S2 capture check    read-only GCS manifest/calendar/parquet date columns/aux/long/required files
  S3 sequence-refresh check manifest first; else POST /finlab/backfill/sequence-refresh once & poll manifest
  S4 PIT receipt      run T1/T2/T4/T5 junit (no -k), run services.pit_certification, write-once upload + readback
  S5 readiness        POST /walk_forward/oof/r33-readiness (read-only; warnings logged, never block)
  S6 trigger          only with --through-trigger; re-check controller SHA == S0, POST Worker active8-oof-monthly

Subcommands:
  plan  read-only preview of resolved end_date, run_id, S0 checks, and current remote state
  run   execute S0..S5 (or S0..S6 with --through-trigger), appending every step to chain_state.json

Fail-stop: any failure prints `STOPPED at S<n>: <reason>`, writes state, and exits with code 10+n.
No --skip and no --force flags exist.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import hashlib
from importlib.machinery import all_suffixes
import importlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import Any, Callable

REPO = Path(__file__).resolve().parents[1]
for _entry in (str(REPO / "ml-controller"), str(REPO / "ml-service"), str(REPO / "tools" / "release"), str(REPO / "tools")):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

SCHEMA_VERSION = "r33-monthly-capture-chain-state-v1"
STEPS = ("S0", "S1", "S2", "S3", "S4", "S5", "S6")
STEP_NUM = {step: idx for idx, step in enumerate(STEPS)}

AUTHORIZATION_RE = re.compile(r"^wei-go-\d{8}-[a-z0-9-]+$")
RUN_ID_RE = re.compile(r"^finlab-v4-3y-[a-z0-9-]+$")

CAPTURE_YEARS = 3
CAPTURE_LANES = (
    "daily_price",
    "chip_diversity",
    "institutional_amount_summary",
    "revenue",
    "fundamental_factor_diversity",
    "training_shareholding",
    "broker_flow_diversity",
)
CAPTURE_START_DATE = "2020-05-04"
CAPTURE_GCS_PREFIX = "finlab/v4/backfill"
CLAIM_PREFIX = "finlab/v4/training-capture-claims"
SEQUENCE_RUNS_PREFIX = "universal/sequence_long/runs"
SEQUENCE_MANIFEST_SCHEMA = "finlab-long-history-sequence-prep-v2"

CAPTURE_PAYLOAD_ALLOWED_KEYS = frozenset({
    "run_id",
    "years",
    "lanes",
    "source_start_date",
    "training_capture_start_date",
    "source_end_date",
    "fundamental_training_fields_only",
    "gcs_bucket",
    "gcs_prefix",
    "output_dir",
})

MODAL_APP_NAME = "stockvision-ml"
MODAL_CAPTURE_FUNCTION = "finlab_v4_training_capture"
CAPTURE_WAIT_TIMEOUT_S = 4 * 3600
SEQUENCE_POLL_INTERVAL_S = 60.0
SEQUENCE_POLL_TIMEOUT_S = 45 * 60.0

READ_RETRY_MAX = 2
READ_RETRY_INTERVAL_S = 30.0
GCS_READ_TIMEOUT_S = 60.0
HTTP_READ_TIMEOUT_S = 60.0
READINESS_TIMEOUT_S = 600.0
HTTP_WRITE_TIMEOUT_S = 120.0

MIN_FREE_DISK_BYTES = 10 * 1024 * 1024 * 1024
CD_WORKFLOWS = ("deploy-controller.yml", "deploy-cloudflare.yml")
ACTIVE_CD_STATUSES = frozenset({"in_progress", "waiting", "queued", "requested", "pending"})

REQUIRED_IMPORTS = (
    "polars",
    "pytest",
    "torch",
    "neuralforecast",
    "httpx",
    "modal",
    "google.cloud.storage",
    "google.api_core.exceptions",
)
LANE_INVENTORY_PATH_MARKERS: dict[str, tuple[str, ...]] = {
    "institutional_amount_summary": ("/raw/institutional_amount_summary_full_vintage/",),
}
AUX_DAILY_FIELD_SPECS = (
    ("margin", ("margin_balance", "margin")),
    ("short", ("short_balance", "short")),
    ("pe", ("pe",)),
    ("pb", ("pb",)),
    ("dividend_yield", ("dividend_yield",)),
)

PIT_CONTROLLER_TESTS = (
    "tests/test_pit_truncation_equivalence.py",
    "tests/test_pit_revision_fixture.py",
)
PIT_SERVICE_TESTS = (
    "tests/test_pit_lag_contract.py",
    "tests/test_sequence_scale_invariance.py",
)

REHEARSAL_RUN_ID = "finlab-v4-3y-r33full-20261204"
REHEARSAL_END_DATE = "2026-12-04"
REHEARSAL_AUTHORIZATION = "rehearsal-readonly"

CODE_DIRS = ("ml-controller", "ml-service", "tools")
SECRET_ENV_NAMES = (
    "ML_CONTROLLER_SECRET",
    "ML_CONTROLLER_TOKEN",
    "STOCKVISION_AUTH_TOKEN",
    "CF_API_TOKEN",
    "MODAL_TOKEN_ID",
    "MODAL_TOKEN_SECRET",
    "FINLAB_API_KEY",
    "GH_TOKEN",
    "GITHUB_TOKEN",
)
PROJECT_ENV_NAMES = ("GCP_PROJECT_ID", "GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT")
SA_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]*gserviceaccount\.com\b", re.IGNORECASE)
DEFAULT_DEPLOY_FREEZE_NOTICE = "controller／Modal deploy 凍結開始，到 bundle 封存讀回為止"


def _default_project_ids() -> tuple[str, ...]:
    """Read default GCP project ID from runtime_context if available (no hardcoded ID here)."""
    try:
        mod = importlib.import_module("runtime_context")
        proj = str(getattr(mod, "PROJECT", "") or "").strip()
        return (proj,) if proj else ()
    except Exception:
        return ()


class TransientReadError(RuntimeError):
    """Retryable transport or 5xx error on a read-only call."""


class WriteOnceConflictError(RuntimeError):
    """GCS if_generation_match=0 conflict (object already exists)."""


class StepStopped(Exception):
    """Raised internally when a step fails its pass contract."""

    def __init__(self, step: str, reason: str, *, evidence_files: dict[str, str] | None = None,
                 evidence_path: Path | None = None, details: dict[str, Any] | None = None,
                 event_status: str = "failed"):
        super().__init__(reason)
        self.step = step
        self.reason = reason
        self.evidence_files = dict(evidence_files or {})
        self.evidence_path = evidence_path
        self.details = dict(details or {})
        self.event_status = event_status


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _taipei_today() -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _redaction_rules(env: dict[str, str] | None = None, bucket_name: str = "") -> list[tuple[str, str]]:
    source_env = env if env is not None else dict(os.environ)
    rules: list[tuple[str, str]] = []
    buckets: list[str] = []
    for candidate in (bucket_name, source_env.get("GCS_BUCKET_NAME", "")):
        val = str(candidate or "").strip()
        if val and val not in buckets:
            buckets.append(val)
    for val in sorted(buckets, key=len, reverse=True):
        rules.append((val, "<models-bucket>"))
    projects: list[str] = list(_default_project_ids())
    for key in PROJECT_ENV_NAMES:
        val = str(source_env.get(key) or "").strip()
        if val and val not in projects:
            projects.append(val)
    for val in sorted(projects, key=len, reverse=True):
        rules.append((val, "<gcp-project>"))
    secrets: list[str] = []
    for key in SECRET_ENV_NAMES:
        val = str(source_env.get(key) or "").strip()
        if len(val) >= 4 and val not in secrets:
            secrets.append(val)
    for val in sorted(secrets, key=len, reverse=True):
        rules.append((val, "<redacted>"))
    return rules


def sanitize_text(text: str, *, env: dict[str, str] | None = None, bucket_name: str = "") -> str:
    out = SA_EMAIL_RE.sub("<service-account>", str(text))
    for needle, replacement in _redaction_rules(env=env, bucket_name=bucket_name):
        if needle:
            out = out.replace(needle, replacement)
    return out


def sanitize_obj(value: Any, *, env: dict[str, str] | None = None, bucket_name: str = "") -> Any:
    if isinstance(value, str):
        return sanitize_text(value, env=env, bucket_name=bucket_name)
    if isinstance(value, list):
        return [sanitize_obj(item, env=env, bucket_name=bucket_name) for item in value]
    if isinstance(value, tuple):
        return [sanitize_obj(item, env=env, bucket_name=bucket_name) for item in value]
    if isinstance(value, dict):
        return {
            sanitize_text(str(k), env=env, bucket_name=bucket_name): sanitize_obj(v, env=env, bucket_name=bucket_name)
            for k, v in value.items()
        }
    return value


def _write_json(path: Path, payload: Any, *, env: dict[str, str] | None = None, bucket_name: str = "") -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    clean = sanitize_obj(payload, env=env, bucket_name=bucket_name)
    raw = (json.dumps(clean, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(raw)
    tmp.replace(path)
    return _sha256_bytes(raw)


def _is_timeout_exception(exc: Exception) -> bool:
    if isinstance(exc, TimeoutError):
        return True
    try:
        import httpx
        if isinstance(exc, httpx.TimeoutException):
            return True
    except Exception:
        pass
    return type(exc).__name__ in {
        "TimeoutError",
        "ReadTimeout",
        "WriteTimeout",
        "ConnectTimeout",
        "PoolTimeout",
        "TimeoutException",
    }


def _is_retryable_read_exception(exc: Exception, *, retry_on_timeout: bool = True) -> bool:
    if not retry_on_timeout and _is_timeout_exception(exc):
        return False
    if isinstance(exc, (TransientReadError, TimeoutError, ConnectionError, OSError)):
        return True
    try:
        import httpx
        if isinstance(exc, httpx.TransportError):
            return True
    except Exception:
        pass
    name = type(exc).__name__
    if name in {"ServiceUnavailable", "InternalServerError", "BadGateway", "GatewayTimeout", "TooManyRequests"}:
        return True
    code = getattr(exc, "code", None) or getattr(exc, "status_code", None)
    if isinstance(code, int) and 500 <= code < 600:
        return True
    return False


def read_with_retry(
    fn: Callable[[], Any],
    *,
    label: str,
    max_retries: int = READ_RETRY_MAX,
    retry_interval_s: float = READ_RETRY_INTERVAL_S,
    sleep: Callable[[float], None] = time.sleep,
    retry_on_timeout: bool = True,
) -> Any:
    """Retry read-only operations on transport errors or HTTP 5xx only (max 2 retries, 30s)."""
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            result = fn()
            if isinstance(result, dict) and isinstance(result.get("http_status"), int):
                status = result["http_status"]
                if 500 <= status < 600:
                    raise TransientReadError(f"{label}:http_{status}")
            return result
        except Exception as exc:
            last_exc = exc
            if not _is_retryable_read_exception(exc, retry_on_timeout=retry_on_timeout) or attempt >= max_retries:
                raise
            sleep(retry_interval_s)
    assert last_exc is not None
    raise last_exc


def resolve_end_date(
    run_day: str,
    *,
    read_holiday: Callable[[str], str | None],
    max_lookback_days: int = 14,
) -> str:
    """Walk backwards from run_day (inclusive) to find the last TW trading day (excluding weekends & holiday:*)."""
    from services.tw_trading_calendar import is_trading_day

    base = date.fromisoformat(run_day)
    for offset in range(0, max_lookback_days + 1):
        candidate = (base - timedelta(days=offset)).isoformat()
        if is_trading_day(candidate, read_holiday=read_holiday):
            return candidate
    raise RuntimeError(f"trading_day_not_found_within_{max_lookback_days}_days:{run_day}")


def first_trading_day_on_or_after(
    start_day: str,
    *,
    read_holiday: Callable[[str], str | None],
    max_forward_days: int = 14,
) -> str:
    from services.tw_trading_calendar import is_trading_day

    base = date.fromisoformat(start_day)
    for offset in range(0, max_forward_days + 1):
        candidate = (base + timedelta(days=offset)).isoformat()
        if is_trading_day(candidate, read_holiday=read_holiday):
            return candidate
    raise RuntimeError(f"trading_day_not_found_after:{start_day}")


def default_run_id(end_date: str) -> str:
    return f"finlab-v4-3y-r33full-{end_date.replace('-', '')}"


def build_capture_payload(run_id: str, end_date: str) -> dict[str, Any]:
    payload = {
        "run_id": run_id,
        "years": CAPTURE_YEARS,
        "lanes": ",".join(CAPTURE_LANES),
        "source_start_date": CAPTURE_START_DATE,
        "training_capture_start_date": CAPTURE_START_DATE,
        "source_end_date": end_date,
        "fundamental_training_fields_only": True,
    }
    unknown = sorted(set(payload) - CAPTURE_PAYLOAD_ALLOWED_KEYS)
    if unknown:
        raise ValueError("capture_payload_unknown_keys:" + ",".join(unknown))
    return payload


def _checkout_changes(repo: Path = REPO) -> list[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def git(*args: str) -> list[str]:
        out = subprocess.check_output(
            ["git", "-C", str(repo), "-c", "core.fsmonitor=false", *args],
            env=env,
        )
        return [p for p in out.decode("utf-8", "replace").split("\0") if p]

    changes = [entry[3:] if entry[2:3] == " " else entry for entry in git("status", "--porcelain", "-z", "--untracked-files=no")]
    changes += [entry[2:] for entry in git("ls-files", "-v", "-z") if entry[:1].islower() or entry[:1] == "S"]
    suffixes = tuple(all_suffixes())
    changes += [
        path
        for path in git("ls-files", "-z", "--others", "--", *CODE_DIRS)
        if (path.endswith(suffixes + ("/",)) or os.path.islink(repo / path))
        and not any(part == "__pycache__" or part.startswith(".") for part in path.rstrip("/").split("/"))
    ]
    return sorted(set(changes))


def _default_local_head(repo: Path = REPO) -> str:
    return subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()


def _default_active_cd_runs() -> list[dict[str, Any]]:
    active: list[dict[str, Any]] = []
    for wf in CD_WORKFLOWS:
        proc = subprocess.run(
            ["gh", "run", "list", "--workflow", wf, "--limit", "10", "--json", "databaseId,status,workflowName,headSha"],
            cwd=str(REPO),
            capture_output=True,
            text=True,
            timeout=30,
        )
        if proc.returncode != 0:
            raise TransientReadError(f"gh_run_list_failed:{wf}:{proc.stderr.strip()[:120]}")
        runs = json.loads(proc.stdout or "[]")
        for run in runs:
            if str(run.get("status") or "").lower() in ACTIVE_CD_STATUSES:
                active.append({
                    "workflow": wf,
                    "status": run.get("status"),
                    "id": run.get("databaseId"),
                })
    return active


def _default_check_imports(modules: tuple[str, ...] = REQUIRED_IMPORTS) -> list[str]:
    missing: list[str] = []
    for mod in modules:
        try:
            importlib.import_module(mod)
        except Exception:
            missing.append(mod)
    return missing


def _default_free_disk_bytes(path: Path) -> int:
    target = path
    while not target.exists() and target != target.parent:
        target = target.parent
    return shutil.disk_usage(target).free


def _default_http_request(url: str, *, method: str = "GET", body: Any = None,
                          headers: dict[str, str] | None = None, timeout: float = HTTP_READ_TIMEOUT_S) -> dict[str, Any]:
    import httpx
    resp = httpx.request(method, url, json=body, headers=headers or {}, timeout=timeout, follow_redirects=False)
    try:
        parsed = json.loads(resp.content)
    except ValueError:
        parsed = resp.content.decode("utf-8", errors="replace")
    return {"http_status": resp.status_code, "body": parsed}


def _default_kv_holiday(key: str) -> str | None:
    from services import kv_client
    return kv_client.get(key, strict=True)


def _default_required_price_sessions() -> int:
    from services.active8_prep_lifecycle import _r33_required_price_sessions
    return int(_r33_required_price_sessions())


def _default_gcs_bucket(bucket_name: str):
    from google.cloud import storage
    return storage.Client().bucket(bucket_name)


def _default_gcs_exists(bucket_name: str, blob_path: str, timeout: float = GCS_READ_TIMEOUT_S) -> bool:
    return bool(_default_gcs_bucket(bucket_name).blob(blob_path).exists(timeout=timeout))


def _default_gcs_download_bytes(bucket_name: str, blob_path: str, timeout: float = GCS_READ_TIMEOUT_S) -> bytes:
    return _default_gcs_bucket(bucket_name).blob(blob_path).download_as_bytes(timeout=timeout)


def _default_gcs_upload_write_once(bucket_name: str, blob_path: str, data: bytes,
                                   content_type: str = "application/json", timeout: float = GCS_READ_TIMEOUT_S) -> None:
    from google.api_core.exceptions import PreconditionFailed
    blob = _default_gcs_bucket(bucket_name).blob(blob_path)
    try:
        blob.upload_from_string(data, content_type=content_type, if_generation_match=0, timeout=timeout)
    except PreconditionFailed as exc:
        raise WriteOnceConflictError(f"gcs_write_once_exists:{blob_path}") from exc


def _default_modal_spawn_capture(payload: dict[str, Any]) -> str:
    import modal
    fn = modal.Function.from_name(MODAL_APP_NAME, MODAL_CAPTURE_FUNCTION)
    call = fn.spawn(payload)
    fc_id = getattr(call, "object_id", None) or getattr(call, "function_call_id", None)
    if not fc_id:
        raise RuntimeError("modal_spawn_missing_function_call_id")
    return str(fc_id)


def _default_modal_wait_call(function_call_id: str, timeout_s: float) -> dict[str, Any]:
    import modal
    call = modal.FunctionCall.from_id(function_call_id)
    result = call.get(timeout=timeout_s)
    if not isinstance(result, dict):
        raise RuntimeError(f"modal_capture_non_dict_result:{type(result).__name__}")
    return result


def _default_run_subprocess(argv: list[str], cwd: Path, env: dict[str, str]) -> tuple[int, str, str]:
    proc = subprocess.run(argv, cwd=str(cwd), env=env, capture_output=True, text=True)
    return proc.returncode, proc.stdout, proc.stderr


def _default_inspect_capture_inventory(bucket_name: str, sequence_gcs_prefix: str, run_date: str) -> dict[str, Any]:
    from services.capture_inventory import inspect_capture_inventory
    bucket = _default_gcs_bucket(bucket_name)
    return inspect_capture_inventory(
        bucket,
        sequence_gcs_prefix=sequence_gcs_prefix,
        run_date=run_date,
        per_field_auxiliary=True,
        require_aligned_history=True,
    )


@dataclass
class ChainDeps:
    env: dict[str, str] = field(default_factory=lambda: dict(os.environ))
    repo: Path = REPO
    today: Callable[[], str] = _taipei_today
    now_utc: Callable[[], str] = _utc_now
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    read_holiday: Callable[[str], str | None] = _default_kv_holiday
    local_head: Callable[[], str] = _default_local_head
    checkout_changes: Callable[[], list[str]] = _checkout_changes
    active_cd_runs: Callable[[], list[dict[str, Any]]] = _default_active_cd_runs
    check_imports: Callable[[tuple[str, ...]], list[str]] = _default_check_imports
    free_disk_bytes: Callable[[Path], int] = _default_free_disk_bytes
    http_request: Callable[..., dict[str, Any]] = _default_http_request
    gcs_exists: Callable[[str, str, float], bool] = _default_gcs_exists
    gcs_download_bytes: Callable[[str, str, float], bytes] = _default_gcs_download_bytes
    gcs_upload_write_once: Callable[[str, str, bytes, str, float], None] = _default_gcs_upload_write_once
    modal_spawn_capture: Callable[[dict[str, Any]], str] = _default_modal_spawn_capture
    modal_wait_call: Callable[[str, float], dict[str, Any]] = _default_modal_wait_call
    run_subprocess: Callable[[list[str], Path, dict[str, str]], tuple[int, str, str]] = _default_run_subprocess
    inspect_capture_inventory: Callable[[str, str, str], dict[str, Any]] = _default_inspect_capture_inventory
    required_price_sessions: Callable[[], int] = _default_required_price_sessions
    python_executable: str = sys.executable
    retry_interval_s: float = READ_RETRY_INTERVAL_S
    sequence_poll_interval_s: float = SEQUENCE_POLL_INTERVAL_S
    sequence_poll_timeout_s: float = SEQUENCE_POLL_TIMEOUT_S
    capture_wait_timeout_s: float = CAPTURE_WAIT_TIMEOUT_S


class ChainStateStore:
    """Append-only state persistence in `<state_dir>/chain_state.json`."""

    def __init__(self, state_dir: Path, *, env: dict[str, str], bucket_name: str):
        self.state_dir = state_dir
        self.path = state_dir / "chain_state.json"
        self.env = env
        self.bucket_name = bucket_name
        self._data: dict[str, Any] = {}
        self._prior_event_count = 0

    def exists(self) -> bool:
        return self.path.exists()

    def load(self) -> dict[str, Any]:
        self._data = json.loads(self.path.read_text(encoding="utf-8"))
        self._prior_event_count = len(self._data.get("events") or [])
        return self._data

    def init_new(self, *, run_id: str, end_date: str, authorization: str,
                 rehearsal: bool, through_trigger: bool) -> dict[str, Any]:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self._data = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "end_date": end_date,
            "authorization": authorization,
            "rehearsal": rehearsal,
            "through_trigger": through_trigger,
            "created_at": _utc_now(),
            "events": [],
        }
        self._prior_event_count = 0
        self._flush()
        return self._data

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    def events_for_run(self, run_id: str) -> list[dict[str, Any]]:
        return [ev for ev in (self._data.get("events") or []) if ev.get("run_id") == run_id]

    def latest_step_event(self, run_id: str, step: str, *, statuses: set[str] | None = None) -> dict[str, Any] | None:
        for ev in reversed(self.events_for_run(run_id)):
            if ev.get("step") == step and (statuses is None or ev.get("status") in statuses):
                return ev
        return None

    def step_passed(self, run_id: str, step: str) -> bool:
        ev = self.latest_step_event(run_id, step, statuses={"passed", "failed"})
        return bool(ev and ev.get("status") == "passed")

    def append_event(self, event: dict[str, Any]) -> None:
        events = list(self._data.get("events") or [])
        if len(events) < self._prior_event_count:
            raise RuntimeError("chain_state_append_only_violation")
        events.append(sanitize_obj(event, env=self.env, bucket_name=self.bucket_name))
        self._data["events"] = events
        self._flush()
        self._prior_event_count = len(events)

    def _flush(self) -> None:
        _write_json(self.path, self._data, env=self.env, bucket_name=self.bucket_name)


def _controller_url(env: dict[str, str]) -> str:
    return str(env.get("ML_CONTROLLER_URL") or env.get("ML_CONTROLLER_PUBLIC_URL") or "").strip().rstrip("/")


def _controller_token(env: dict[str, str]) -> str:
    return str(env.get("ML_CONTROLLER_SECRET") or env.get("ML_CONTROLLER_TOKEN") or "").strip()


def _worker_url(env: dict[str, str]) -> str:
    return str(env.get("STOCKVISION_WORKER_URL") or "").strip().rstrip("/")


def _worker_token(env: dict[str, str]) -> str:
    return str(env.get("STOCKVISION_AUTH_TOKEN") or "").strip()


def _bucket_name(env: dict[str, str]) -> str:
    return str(env.get("GCS_BUCKET_NAME") or "").strip()


def _parquet_min_date(raw_bytes: bytes) -> str:
    import polars as pl
    frame = pl.read_parquet(io.BytesIO(raw_bytes), columns=["date"])
    if frame.height == 0 or "date" not in frame.columns:
        raise ValueError("parquet_date_column_empty")
    min_val = frame["date"].cast(pl.String).min()
    if not min_val:
        raise ValueError("parquet_date_min_empty")
    return str(min_val)[:10]


def _inspect_institutional_amount_summary_net_parquet(
    raw_bytes: bytes,
) -> tuple[str | None, str | None, int, list[str]]:
    """Inspect 7th-lane net_amount.parquet using capture_inventory's official-column contract."""
    import polars as pl
    from services.capture_inventory import (
        OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS,
        first_market_amount_covered_date,
    )

    first_date, actual_cols = first_market_amount_covered_date(raw_bytes)
    if actual_cols != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
        return None, None, 0, actual_cols
    frame = pl.read_parquet(io.BytesIO(raw_bytes))
    listed = pl.col(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS[0]).cast(pl.Float64, strict=False)
    otc = pl.col(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS[1]).cast(pl.Float64, strict=False)
    days = (
        frame.select(
            pl.col("date").cast(pl.String).str.slice(0, 10).alias("date"),
            (listed.is_finite() & otc.is_finite()).fill_null(False).alias("ok"),
        )
        .filter(pl.col("ok"))["date"]
        .unique()
    )
    if len(days) == 0:
        return None, None, 0, actual_cols
    return first_date, str(days.max()), int(len(days)), actual_cols


def _parse_registered_lanes(raw: Any, *, field_label: str) -> tuple[str, ...] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        items = [part.strip() for part in stripped.split(",")]
    elif isinstance(raw, (list, tuple)):
        if len(raw) == 0:
            return None
        if any(not isinstance(item, str) for item in raw):
            raise ValueError(f"rehearsal_registered_lanes_invalid:{field_label}")
        items = [item.strip() for item in raw]
    else:
        raise ValueError(f"rehearsal_registered_lanes_invalid:{field_label}")
    if any(not item for item in items) or len(set(items)) != len(items):
        raise ValueError(f"rehearsal_registered_lanes_malformed:{field_label}")
    unknown = sorted(set(items) - set(CAPTURE_LANES))
    if unknown:
        raise ValueError(f"rehearsal_registered_lanes_unknown:{field_label}:" + ",".join(unknown))
    return tuple(items)


def _resolve_rehearsal_required_lanes(
    claim_doc: dict[str, Any],
    manifest: dict[str, Any],
) -> tuple[tuple[str, ...], str]:
    """Resolve rehearsal required lanes from claim and/or manifest registration (never from produced datasets)."""
    try:
        claim_lanes = _parse_registered_lanes(claim_doc.get("lanes"), field_label="claim.lanes")
        claim_req = _parse_registered_lanes(claim_doc.get("requested_lanes"), field_label="claim.requested_lanes")
        manifest_req = _parse_registered_lanes(manifest.get("requested_lanes"), field_label="manifest.requested_lanes")
        manifest_lanes = _parse_registered_lanes(manifest.get("lanes"), field_label="manifest.lanes")
    except ValueError as exc:
        raise StepStopped("S2", str(exc)) from exc

    if claim_lanes is not None and claim_req is not None and set(claim_lanes) != set(claim_req):
        raise StepStopped("S2", "rehearsal_registered_lanes_mismatch:claim_lanes_vs_claim_requested_lanes")
    resolved_claim = claim_lanes if claim_lanes is not None else claim_req

    if manifest_req is not None and manifest_lanes is not None and set(manifest_req) != set(manifest_lanes):
        raise StepStopped("S2", "rehearsal_registered_lanes_mismatch:manifest_requested_lanes_vs_manifest_lanes")
    resolved_manifest = manifest_req if manifest_req is not None else manifest_lanes

    if resolved_claim is not None and resolved_manifest is not None and set(resolved_claim) != set(resolved_manifest):
        raise StepStopped(
            "S2",
            f"rehearsal_registered_lanes_mismatch:claim={sorted(resolved_claim)}:manifest={sorted(resolved_manifest)}",
        )
    if resolved_claim is not None:
        return resolved_claim, "claim"
    if resolved_manifest is not None:
        return resolved_manifest, "manifest.requested_lanes"
    raise StepStopped("S2", "rehearsal_registered_lanes_missing:neither_claim_nor_manifest_declares_lanes")


def _format_unverified_lanes(unverified_lanes: list[str] | tuple[str, ...]) -> str:
    return f"rehearsal_unverified_lanes=[{','.join(unverified_lanes)}]"


def _inventory_issues_outside_lanes(
    issues: list[Any],
    unverified_lanes: list[str] | tuple[str, ...],
) -> list[Any]:
    allowed_markers = tuple(
        marker
        for lane in unverified_lanes
        for marker in LANE_INVENTORY_PATH_MARKERS.get(lane, ())
    )
    if not allowed_markers:
        return list(issues)
    outside: list[Any] = []
    for item in issues:
        if not isinstance(item, dict):
            outside.append(item)
            continue
        path = str(item.get("path") or "")
        if not any(marker in path for marker in allowed_markers):
            outside.append(item)
    return outside


def _extract_sequence_sources(manifest: dict[str, Any]) -> list[str]:
    source = manifest.get("source")
    if isinstance(source, dict) and isinstance(source.get("source_gcs_prefixes"), list):
        return [str(p).rstrip("/") for p in source["source_gcs_prefixes"] if p]
    return []


def _validate_sequence_manifest(
    manifest: dict[str, Any],
    *,
    bucket_name: str,
    run_id: str,
    seq_prefix: str,
) -> list[str]:
    errors: list[str] = []
    if manifest.get("status") != "ready":
        errors.append(f"status={manifest.get('status')}")
    if manifest.get("schema_version") != SEQUENCE_MANIFEST_SCHEMA:
        errors.append(f"schema_version={manifest.get('schema_version')}")
    expected_source = f"gs://{bucket_name}/{CAPTURE_GCS_PREFIX}/{run_id}"
    sources = _extract_sequence_sources(manifest)
    if sources != [expected_source]:
        errors.append(f"source_mismatch:count={len(sources)}")
    out_prefix = manifest.get("output_gcs_prefix")
    if out_prefix is not None and str(out_prefix).rstrip("/") != seq_prefix:
        errors.append(f"output_gcs_prefix={out_prefix}")
    return errors


def _pit_binding_fields(
    receipt_doc: dict[str, Any],
    *,
    ignore_lanes: tuple[str, ...] = (),
    include_certified: bool = True,
) -> dict[str, Any]:
    inner = receipt_doc.get("receipt") if isinstance(receipt_doc.get("receipt"), dict) else receipt_doc
    ignored = set(ignore_lanes)
    out: dict[str, Any] = {}
    if include_certified and "point_in_time_vintage_certified" in inner:
        out["point_in_time_vintage_certified"] = inner.get("point_in_time_vintage_certified")
    for k in (
        "schema_version",
        "contract_version",
        "contract_sha256",
        "capture_run_root",
        "sequence_manifest_checksum",
        "sequence_gcs_prefix",
        "auxiliary_field_captures",
        "revision_mask_sha256",
    ):
        if k in inner:
            out[k] = inner.get(k)
    if "lane_manifests" in inner:
        lm = inner.get("lane_manifests")
        if isinstance(lm, dict):
            out["lane_manifests"] = {k: v for k, v in lm.items() if k not in ignored}
        else:
            out["lane_manifests"] = lm
    if isinstance(inner.get("capture"), dict):
        cap = inner["capture"]
        out["capture"] = {
            k: cap.get(k)
            for k in ("capture_id", "business_date", "sequence_manifest_checksum")
            if k in cap
        }
    if isinstance(inner.get("lanes"), dict):
        out["lanes"] = {k: v for k, v in inner["lanes"].items() if k not in ignored}
    if isinstance(inner.get("revision_masks"), dict):
        out["revision_masks"] = {
            k: {fk: fv for fk, fv in v.items() if fk in ("file", "sha256", "cells", "verified")}
            if isinstance(v, dict)
            else v
            for k, v in inner["revision_masks"].items()
        }
    return out


def _check_gcs_upload_metadata(manifest: dict[str, Any], expected_prefix: str) -> list[str]:
    errors: list[str] = []
    upload = manifest.get("gcs_upload") if isinstance(manifest.get("gcs_upload"), dict) else manifest.get("gcs_upload_raw")
    if not isinstance(upload, dict):
        return ["gcs_upload_missing"]
    total = upload.get("total_objects")
    objects = upload.get("objects")
    skipped = upload.get("skipped_objects")
    prefix = str(upload.get("prefix") or "").rstrip("/")
    if not isinstance(total, int) or isinstance(total, bool) or total <= 0:
        errors.append(f"gcs_upload_total_invalid:{total}")
    if not isinstance(objects, int) or isinstance(objects, bool) or objects != total:
        errors.append(f"gcs_upload_incomplete:objects={objects}:total={total}")
    if not isinstance(skipped, int) or isinstance(skipped, bool) or skipped != 0:
        errors.append(f"gcs_upload_skipped_nonzero:{skipped}")
    if prefix != expected_prefix:
        errors.append(f"gcs_upload_prefix_mismatch:{prefix}")
    if "complete" in upload and upload.get("complete") is not True:
        errors.append("gcs_upload_complete_false")
    if "prefix_ok" in upload and upload.get("prefix_ok") is not True:
        errors.append("gcs_upload_prefix_ok_false")
    return errors


def _parse_trigger_result(raw_result: Any) -> tuple[str | None, str | None]:
    """Parse Worker `active8-oof-monthly` trigger `result` (string token format or dict)."""
    if isinstance(raw_result, dict):
        cadence = raw_result.get("cadence")
        status = raw_result.get("status")
        return (
            str(cadence) if isinstance(cadence, str) else None,
            str(status) if isinstance(status, str) else None,
        )
    if isinstance(raw_result, str):
        tokens: dict[str, str] = {}
        for part in raw_result.split():
            if "=" in part:
                k, v = part.split("=", 1)
                if k:
                    tokens[k] = v
        return tokens.get("cadence"), tokens.get("status")
    return None, None


def _read_health_source_sha(deps: ChainDeps) -> tuple[str, dict[str, Any]]:
    ctrl_url = _controller_url(deps.env)
    token = _controller_token(deps.env)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    reply = read_with_retry(
        lambda: deps.http_request(f"{ctrl_url}/health", method="GET", headers=headers, timeout=HTTP_READ_TIMEOUT_S),
        label="controller_health",
        retry_interval_s=deps.retry_interval_s,
        sleep=deps.sleep,
    )
    if reply.get("http_status") != 200 or not isinstance(reply.get("body"), dict):
        raise RuntimeError(f"controller_health_http_{reply.get('http_status')}")
    body = reply["body"]
    source_sha = str((body.get("provenance") or {}).get("sourceSha") or "").strip()
    if not source_sha:
        raise RuntimeError("controller_health_missing_source_sha")
    return source_sha, body


class MonthlyCaptureChainRunner:
    def __init__(
        self,
        *,
        deps: ChainDeps,
        state_dir: Path,
        authorization: str | None,
        end_date_arg: str | None,
        run_id_arg: str | None,
        resume: bool,
        rehearsal: bool,
        through_trigger: bool,
    ):
        self.deps = deps
        self.state_dir = state_dir.resolve()
        self.authorization = authorization
        self.end_date_arg = end_date_arg
        self.run_id_arg = run_id_arg
        self.resume = resume
        self.rehearsal = rehearsal
        self.through_trigger = through_trigger
        self.bucket = _bucket_name(deps.env)
        self.store = ChainStateStore(self.state_dir, env=deps.env, bucket_name=self.bucket)
        self.context: dict[str, Any] = {}

    def _say(self, message: str, *, stream=None) -> None:
        clean = sanitize_text(message, env=self.deps.env, bucket_name=self.bucket)
        print(clean, file=stream or sys.stdout, flush=True)

    def _save_evidence(self, filename: str, payload: Any) -> tuple[Path, str]:
        path = self.state_dir / filename
        sha = _write_json(path, payload, env=self.deps.env, bucket_name=self.bucket)
        return path, sha

    def _gcs_exists_ro(self, blob_path: str) -> bool:
        return bool(
            read_with_retry(
                lambda: self.deps.gcs_exists(self.bucket, blob_path, GCS_READ_TIMEOUT_S),
                label=f"gcs_exists:{blob_path}",
                retry_interval_s=self.deps.retry_interval_s,
                sleep=self.deps.sleep,
            )
        )

    def _gcs_download_ro(self, blob_path: str) -> bytes:
        return read_with_retry(
            lambda: self.deps.gcs_download_bytes(self.bucket, blob_path, GCS_READ_TIMEOUT_S),
            label=f"gcs_read:{blob_path}",
            retry_interval_s=self.deps.retry_interval_s,
            sleep=self.deps.sleep,
        )

    def _read_holiday_ro(self, key: str) -> str | None:
        return read_with_retry(
            lambda: self.deps.read_holiday(key),
            label=f"kv_holiday:{key}",
            retry_interval_s=self.deps.retry_interval_s,
            sleep=self.deps.sleep,
        )

    def _resolve_target(self) -> tuple[str, str]:
        if self.rehearsal:
            if self.end_date_arg and self.end_date_arg != REHEARSAL_END_DATE:
                raise StepStopped("S0", f"rehearsal_end_date_must_be_{REHEARSAL_END_DATE}:got={self.end_date_arg}")
            if self.run_id_arg and self.run_id_arg != REHEARSAL_RUN_ID:
                raise StepStopped("S0", f"rehearsal_run_id_must_be_{REHEARSAL_RUN_ID}:got={self.run_id_arg}")
            return REHEARSAL_END_DATE, REHEARSAL_RUN_ID

        today = self.deps.today()
        computed_end_date = resolve_end_date(today, read_holiday=self._read_holiday_ro)
        if self.end_date_arg and self.end_date_arg != computed_end_date:
            raise StepStopped("S0", f"end_date_mismatch:expected={computed_end_date}:actual={self.end_date_arg}")
        end_date = computed_end_date
        expected_prefix = default_run_id(end_date)
        run_id = self.run_id_arg or expected_prefix
        if not run_id.startswith(expected_prefix):
            raise StepStopped("S0", f"run_id_date_prefix_mismatch:expected_prefix={expected_prefix}:actual={run_id}")
        return end_date, run_id

    def _init_or_load_state(self, *, end_date: str, run_id: str) -> None:
        if self.store.exists():
            prior = self.store.load()
            prior_run_id = prior.get("run_id")
            prior_auth = prior.get("authorization")
            if prior_run_id == run_id:
                if not self.resume:
                    raise StepStopped("S0", f"state_exists_pass_resume:{run_id}")
                upgrading_to_trigger = (
                    self.through_trigger
                    and not prior.get("through_trigger")
                    and all(self.store.step_passed(run_id, s) for s in STEPS[:-1])
                )
                if self.authorization and self.authorization != prior_auth:
                    if upgrading_to_trigger and AUTHORIZATION_RE.fullmatch(self.authorization):
                        prior["through_trigger"] = True
                    else:
                        raise StepStopped("S0", "resume_authorization_mismatch")
                else:
                    self.authorization = prior_auth
                # Restore saved S0 source_sha and S2 rehearsal_unverified_lanes if available for resume checks
                s0_ev = self.store.latest_step_event(run_id, "S0", statuses={"passed"})
                if s0_ev and (s0_ev.get("details") or {}).get("source_sha"):
                    self.context["source_sha"] = s0_ev["details"]["source_sha"]
                if self.rehearsal:
                    s2_ev = self.store.latest_step_event(run_id, "S2", statuses={"passed"})
                    if s2_ev and isinstance((s2_ev.get("details") or {}).get("rehearsal_unverified_lanes"), list):
                        self.context["rehearsal_unverified_lanes"] = list(
                            s2_ev["details"]["rehearsal_unverified_lanes"]
                        )
            else:
                # Switching run_id requires a brand-new authorization string (SPEC §1.1 & §1.4).
                if not self.authorization or self.authorization == prior_auth:
                    raise StepStopped("S0", f"new_run_id_requires_new_authorization:prior_run_id={prior_run_id}")
                if not self.rehearsal and not AUTHORIZATION_RE.fullmatch(self.authorization):
                    raise StepStopped("S0", f"authorization_format_invalid:{self.authorization}")
                # Check all historical authorizations in events as well
                used_auths = {prior_auth} | {
                    ev.get("authorization") for ev in (prior.get("events") or []) if ev.get("authorization")
                }
                if self.authorization in used_auths:
                    raise StepStopped("S0", "authorization_already_used_for_another_run_id")
                prior["run_id"] = run_id
                prior["end_date"] = end_date
                prior["authorization"] = self.authorization
                prior["rehearsal"] = self.rehearsal
                prior["through_trigger"] = self.through_trigger
                self.store.append_event({
                    "step": "S0",
                    "run_id": run_id,
                    "status": "run_switched",
                    "authorization": self.authorization,
                    "prior_run_id": prior_run_id,
                    "started_at": self.deps.now_utc(),
                    "finished_at": self.deps.now_utc(),
                    "reason": None,
                    "evidence_files": {},
                })
        else:
            if self.resume:
                raise StepStopped("S0", "resume_requested_but_state_missing")
            auth = self.authorization or (REHEARSAL_AUTHORIZATION if self.rehearsal else "")
            if not self.rehearsal:
                if not auth:
                    raise StepStopped("S0", "authorization_required")
                if not AUTHORIZATION_RE.fullmatch(auth):
                    raise StepStopped("S0", f"authorization_format_invalid:{auth}")
            self.authorization = auth
            self.store.init_new(
                run_id=run_id,
                end_date=end_date,
                authorization=auth,
                rehearsal=self.rehearsal,
                through_trigger=self.through_trigger,
            )

    def _validate_env_secrets(self) -> None:
        missing: list[str] = []
        if len(self.bucket) == 0:
            missing.append("GCS_BUCKET_NAME")
        if len(_controller_url(self.deps.env)) == 0:
            missing.append("ML_CONTROLLER_URL")
        if len(_controller_token(self.deps.env)) == 0:
            missing.append("ML_CONTROLLER_SECRET")
        if self.through_trigger and not self.rehearsal:
            if len(_worker_url(self.deps.env)) == 0:
                missing.append("STOCKVISION_WORKER_URL")
            if len(_worker_token(self.deps.env)) == 0:
                missing.append("STOCKVISION_AUTH_TOKEN")
        if missing:
            raise StepStopped("S0", "missing_required_env:" + ",".join(missing))

    def _run_s0(self, *, end_date: str, run_id: str, check_claim_absent: bool) -> dict[str, Any]:
        self._validate_env_secrets()
        if not RUN_ID_RE.fullmatch(run_id) or "-3y-" not in run_id:
            raise StepStopped("S0", f"run_id_invalid:{run_id}")

        changes = self.deps.checkout_changes()
        if changes:
            raise StepStopped("S0", "worktree_dirty:" + ",".join(changes[:8]))

        local_head = self.deps.local_head()
        try:
            source_sha, _health = _read_health_source_sha(self.deps)
        except Exception as exc:
            raise StepStopped("S0", f"controller_health_failed:{exc}") from exc
        if local_head != source_sha:
            raise StepStopped("S0", f"head_source_sha_mismatch:local={local_head}:controller={source_sha}")

        try:
            active_cd = read_with_retry(
                lambda: self.deps.active_cd_runs(),
                label="cd_workflow_runs",
                retry_interval_s=self.deps.retry_interval_s,
                sleep=self.deps.sleep,
            )
        except Exception as exc:
            raise StepStopped("S0", f"cd_status_check_failed:{exc}") from exc
        if active_cd:
            raise StepStopped("S0", f"cd_workflow_active:{len(active_cd)}")

        missing_imports = self.deps.check_imports(REQUIRED_IMPORTS)
        if missing_imports:
            raise StepStopped("S0", "missing_python_imports:" + ",".join(missing_imports))

        free_bytes = self.deps.free_disk_bytes(self.state_dir)
        if free_bytes < MIN_FREE_DISK_BYTES:
            raise StepStopped("S0", f"insufficient_disk_space:free_bytes={free_bytes}:required={MIN_FREE_DISK_BYTES}")

        claim_path = f"{CLAIM_PREFIX}/{run_id}.json"
        claim_exists = self._gcs_exists_ro(claim_path)
        if check_claim_absent and not self.rehearsal and claim_exists:
            raise StepStopped("S0", f"claim_already_exists:{claim_path}")

        self.context["source_sha"] = source_sha
        evidence = {
            "end_date": end_date,
            "run_id": run_id,
            "rehearsal": self.rehearsal,
            "local_head": local_head,
            "controller_source_sha": source_sha,
            "claim_path": claim_path,
            "claim_exists": claim_exists,
            "claim_absence_checked": check_claim_absent and not self.rehearsal,
            "active_cd_runs": active_cd,
            "checked_imports": list(REQUIRED_IMPORTS),
            "free_disk_bytes": free_bytes,
            "env_secret_lengths": {
                "GCS_BUCKET_NAME": len(self.bucket),
                "ML_CONTROLLER_URL": len(_controller_url(self.deps.env)),
                "ML_CONTROLLER_SECRET": len(_controller_token(self.deps.env)),
                "STOCKVISION_WORKER_URL": len(_worker_url(self.deps.env)),
                "STOCKVISION_AUTH_TOKEN": len(_worker_token(self.deps.env)),
            },
        }
        ev_path, ev_sha = self._save_evidence("s0_preflight.json", evidence)
        return {
            "evidence_files": {"s0_preflight.json": ev_sha},
            "evidence_path": ev_path,
            "details": {"source_sha": source_sha, "end_date": end_date, "run_id": run_id},
        }

    def _run_s1(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        claim_path = f"{CLAIM_PREFIX}/{run_id}.json"
        if self.rehearsal:
            if not self._gcs_exists_ro(claim_path):
                raise StepStopped("S1", f"rehearsal_claim_missing:{claim_path}")
            claim_doc = json.loads(self._gcs_download_ro(claim_path).decode("utf-8"))
            if claim_doc.get("run_id") != run_id:
                raise StepStopped("S1", f"rehearsal_claim_run_id_mismatch:{claim_doc.get('run_id')}")
            ev_path, ev_sha = self._save_evidence("s1_capture_rehearsal.json", {
                "mode": "rehearsal",
                "claim_path": claim_path,
                "claim": claim_doc,
            })
            return {
                "evidence_files": {"s1_capture_rehearsal.json": ev_sha},
                "evidence_path": ev_path,
                "details": {"rehearsal": True, "claim_path": claim_path},
            }

        # Refuse reusing a run_id whose S1 previously failed (claim permanently held).
        prior_failed = self.store.latest_step_event(run_id, "S1", statuses={"failed"})
        if prior_failed is not None:
            raise StepStopped("S1", f"s1_failed_run_id_cannot_be_reused:{run_id}")

        spawned_ev = self.store.latest_step_event(run_id, "S1", statuses={"spawned"})
        if spawned_ev is not None:
            fc_id = str((spawned_ev.get("details") or {}).get("function_call_id") or "")
            if not fc_id:
                raise StepStopped("S1", "s1_spawned_event_missing_function_call_id")
            resumed_call = True
        else:
            payload = build_capture_payload(run_id, end_date)
            try:
                fc_id = self.deps.modal_spawn_capture(payload)
            except Exception as exc:
                raise StepStopped("S1", f"modal_spawn_failed:{exc}") from exc
            if not fc_id:
                raise StepStopped("S1", "modal_spawn_empty_function_call_id")
            # Persist function_call_id IMMEDIATELY before waiting so resume never re-spawns.
            now = self.deps.now_utc()
            self.store.append_event({
                "step": "S1",
                "run_id": run_id,
                "authorization": self.authorization,
                "started_at": now,
                "finished_at": now,
                "status": "spawned",
                "reason": None,
                "evidence_files": {},
                "details": {"function_call_id": fc_id, "payload": payload},
            })
            resumed_call = False

        try:
            result = self.deps.modal_wait_call(fc_id, self.deps.capture_wait_timeout_s)
        except Exception as exc:
            # F2: wait-side transport/timeout errors are non-terminal so --resume
            # reconnects to `fc_id` via FunctionCall.from_id without locking `run_id`.
            raise StepStopped(
                "S1",
                f"modal_wait_interrupted:{type(exc).__name__}:{exc}",
                details={"function_call_id": fc_id},
                event_status="wait_interrupted",
            ) from exc

        ev_path, ev_sha = self._save_evidence("s1_capture_result.json", {
            "function_call_id": fc_id,
            "resumed_call": resumed_call,
            "result": result,
        })
        ev_files = {"s1_capture_result.json": ev_sha}

        if result.get("status") != "success":
            raise StepStopped("S1", f"capture_status_not_success:{result.get('status')}",
                              evidence_files=ev_files, evidence_path=ev_path)
        if result.get("exit_code") != 0:
            raise StepStopped("S1", f"capture_exit_code_nonzero:{result.get('exit_code')}",
                              evidence_files=ev_files, evidence_path=ev_path)
        if result.get("backfill_status") != "ready":
            raise StepStopped("S1", f"capture_backfill_status_not_ready:{result.get('backfill_status')}",
                              evidence_files=ev_files, evidence_path=ev_path)
        blockers = result.get("source_key_blockers")
        if blockers != []:
            raise StepStopped("S1", f"capture_source_key_blockers_nonempty:{len(blockers or [])}",
                              evidence_files=ev_files, evidence_path=ev_path)

        claim = result.get("claim") if isinstance(result.get("claim"), dict) else {}
        claim_state = claim.get("state")
        claim_inner = claim.get("claim") if isinstance(claim.get("claim"), dict) else {}
        if claim_state == "claimed":
            pass
        elif claim_state == "reentered":
            if claim_inner.get("function_call_id") != fc_id:
                raise StepStopped("S1", f"capture_claim_reentered_foreign_call:{claim_inner.get('function_call_id')}",
                                  evidence_files=ev_files, evidence_path=ev_path)
        else:
            raise StepStopped("S1", f"capture_claim_state_invalid:{claim_state}",
                              evidence_files=ev_files, evidence_path=ev_path)

        expected_sha = self.context.get("source_sha")
        claim_sha = claim_inner.get("source_sha")
        if not expected_sha or claim_sha != expected_sha:
            raise StepStopped("S1", f"capture_claim_source_sha_mismatch:expected={expected_sha}:actual={claim_sha}",
                              evidence_files=ev_files, evidence_path=ev_path)

        return {
            "evidence_files": ev_files,
            "evidence_path": ev_path,
            "details": {"function_call_id": fc_id, "claim_state": claim_state, "source_sha": claim_sha},
        }

    def _run_s2(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        from services.capture_inventory import (
            INSTITUTIONAL_AMOUNT_SUMMARY_FIELDS,
            INSTITUTIONAL_AMOUNT_SUMMARY_SCHEMA,
            OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS,
        )
        from services.training_session_calendar import price_session_dates

        capture_root = f"{CAPTURE_GCS_PREFIX}/{run_id}"
        raw_root = f"{capture_root}/raw"
        price_root = f"{raw_root}/daily_price_full_vintage"
        chip_root = f"{raw_root}/chip_diversity_full_vintage"
        inst_amount_root = f"{raw_root}/institutional_amount_summary_full_vintage"
        aux_root = f"{raw_root}/training_auxiliary_full_vintage"
        long_root = f"{raw_root}/training_long_full_vintage"

        try:
            manifest = json.loads(self._gcs_download_ro(f"{capture_root}/manifest.json").decode("utf-8"))
            claim_doc = (
                json.loads(self._gcs_download_ro(f"{CLAIM_PREFIX}/{run_id}.json").decode("utf-8"))
                if self.rehearsal
                else None
            )
        except Exception as exc:
            raise StepStopped("S2", f"capture_gcs_read_failed:{type(exc).__name__}:{exc}") from exc

        if self.rehearsal:
            if not isinstance(claim_doc, dict):
                raise StepStopped("S2", "rehearsal_claim_invalid_shape")
            required_lanes, required_lanes_source = _resolve_rehearsal_required_lanes(claim_doc, manifest)
            rehearsal_unverified_lanes = [lane for lane in CAPTURE_LANES if lane not in set(required_lanes)]
        else:
            required_lanes = CAPTURE_LANES
            required_lanes_source = "capture_lanes_contract"
            rehearsal_unverified_lanes = []
        self.context["rehearsal_unverified_lanes"] = list(rehearsal_unverified_lanes)

        check_inst_amount_lane = "institutional_amount_summary" in set(required_lanes)
        try:
            calendar = json.loads(self._gcs_download_ro(f"{price_root}/training_calendar.json").decode("utf-8"))
            close_bytes = self._gcs_download_ro(f"{price_root}/close.parquet")
            mv_bytes = self._gcs_download_ro(f"{price_root}/market_value.parquet")
            foreign_bytes = self._gcs_download_ro(f"{chip_root}/foreign_net.parquet")
            aux_manifest = json.loads(self._gcs_download_ro(f"{aux_root}/manifest.json").decode("utf-8"))
            broker_receipt = json.loads(self._gcs_download_ro(f"{long_root}/broker.json").decode("utf-8"))
            holding_receipt = json.loads(self._gcs_download_ro(f"{long_root}/holding.json").decode("utf-8"))
        except Exception as exc:
            raise StepStopped("S2", f"capture_gcs_read_failed:{type(exc).__name__}:{exc}") from exc

        required_seq_files = (
            f"{price_root}/adj_close.parquet",
            f"{price_root}/adj_open.parquet",
            f"{price_root}/manifest.json",
        )
        missing_seq_files = [path for path in required_seq_files if not self._gcs_exists_ro(path)]

        sessions = len(price_session_dates(close_bytes))
        required_sessions = self.deps.required_price_sessions()
        price_start = _parquet_min_date(close_bytes)
        market_value_start = _parquet_min_date(mv_bytes)
        institutional_start = _parquet_min_date(foreign_bytes)
        broker_start = str(broker_receipt.get("start") or "")[:10]
        holding_start = str(holding_receipt.get("start") or "")[:10]

        aux_fields_raw = aux_manifest.get("fields") if isinstance(aux_manifest.get("fields"), dict) else {}
        aux_starts: dict[str, str | None] = {}
        for label, aliases in AUX_DAILY_FIELD_SPECS:
            found_date = None
            for alias in aliases:
                entry = aux_fields_raw.get(alias)
                if isinstance(entry, dict) and entry.get("start_date"):
                    found_date = str(entry["start_date"])[:10]
                    break
            aux_starts[label] = found_date

        first_expected_session = first_trading_day_on_or_after(CAPTURE_START_DATE, read_holiday=self._read_holiday_ro)

        datasets = manifest.get("datasets") if isinstance(manifest.get("datasets"), list) else []
        produced_lanes = sorted({
            str(item.get("lane"))
            for item in datasets
            if isinstance(item, dict) and item.get("lane") and (item.get("artifacts") or item.get("finlab_rows"))
        })
        missing_lanes = sorted(set(required_lanes) - set(produced_lanes))

        failures: list[str] = []
        institutional_amount_start: str | None = None
        inst_amount_check: dict[str, Any]
        if check_inst_amount_lane:
            expected_inst_files = (
                f"{inst_amount_root}/manifest.json",
                *(f"{inst_amount_root}/{field}.parquet" for field in INSTITUTIONAL_AMOUNT_SUMMARY_FIELDS),
            )
            missing_inst_files = [path for path in expected_inst_files if not self._gcs_exists_ro(path)]
            if missing_inst_files:
                failures.append("institutional_amount_summary_missing_files=" + ",".join(missing_inst_files))
            inst_amount_manifest: dict[str, Any] | None = None
            inst_manifest_path = f"{inst_amount_root}/manifest.json"
            if inst_manifest_path not in missing_inst_files:
                try:
                    inst_amount_manifest = json.loads(self._gcs_download_ro(inst_manifest_path).decode("utf-8"))
                except Exception as exc:
                    raise StepStopped("S2", f"capture_gcs_read_failed:{type(exc).__name__}:{exc}") from exc
                if inst_amount_manifest.get("schema_version") != INSTITUTIONAL_AMOUNT_SUMMARY_SCHEMA:
                    failures.append(
                        f"institutional_amount_summary_schema_mismatch={inst_amount_manifest.get('schema_version')}"
                    )
                if inst_amount_manifest.get("columns") != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
                    failures.append(
                        "institutional_amount_summary_manifest_columns_mismatch:"
                        f"expected={list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS)}:"
                        f"actual={inst_amount_manifest.get('columns')}"
                    )
            inst_net_path = f"{inst_amount_root}/net_amount.parquet"
            inst_end: str | None = None
            inst_days = 0
            inst_cols: list[str] = []
            if inst_net_path not in missing_inst_files:
                try:
                    inst_amount_bytes = self._gcs_download_ro(inst_net_path)
                except Exception as exc:
                    raise StepStopped("S2", f"capture_gcs_read_failed:{type(exc).__name__}:{exc}") from exc
                institutional_amount_start, inst_end, inst_days, inst_cols = (
                    _inspect_institutional_amount_summary_net_parquet(inst_amount_bytes)
                )
                if inst_cols != list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS):
                    failures.append(
                        "institutional_amount_summary_columns_mismatch:"
                        f"expected={list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS)}:actual={inst_cols}"
                    )
                else:
                    if not institutional_amount_start or institutional_amount_start > first_expected_session:
                        failures.append(
                            f"source_starts_after_expected:institutional_amount_summary="
                            f"{institutional_amount_start}>{first_expected_session}"
                        )
                    if not inst_end or inst_end < end_date:
                        failures.append(
                            f"institutional_amount_summary_end_date_short:expected={end_date}:actual={inst_end}"
                        )
                    if inst_days < required_sessions:
                        failures.append(
                            f"institutional_amount_summary_sessions_insufficient:{inst_days}<{required_sessions}"
                        )
            inst_amount_check = {
                "checked": True,
                "missing_files": missing_inst_files,
                "start_date": institutional_amount_start,
                "end_date": inst_end,
                "covered_sessions": inst_days,
                "columns": inst_cols,
            }
        else:
            inst_amount_check = {
                "checked": False,
                "reason": "rehearsal_lane_not_registered",
            }

        source_starts = {
            "price": price_start,
            "market_value": market_value_start,
            "institutional": institutional_start,
            "institutional_amount_summary": institutional_amount_start,
            "broker": broker_start,
            "holding": holding_start,
            "aux_daily": aux_starts,
        }

        if manifest.get("backfill_status") != "ready":
            failures.append(f"backfill_status={manifest.get('backfill_status')}")
        blockers = manifest.get("source_key_blockers") or []
        if len(blockers) != 0:
            failures.append(f"blockers={len(blockers)}")
        failures.extend(_check_gcs_upload_metadata(manifest, capture_root))
        if missing_lanes:
            failures.append("missing_lanes=" + ",".join(missing_lanes))
        if sessions < required_sessions:
            failures.append(f"sessions_insufficient:{sessions}<{required_sessions}")
        if str(calendar.get("end") or "")[:10] != end_date:
            failures.append(f"calendar_end_mismatch:expected={end_date}:actual={calendar.get('end')}")

        for name, start_val in (
            ("price", price_start),
            ("market_value", market_value_start),
            ("institutional", institutional_start),
            ("broker", broker_start),
        ):
            if not start_val or start_val > first_expected_session:
                failures.append(f"source_starts_after_expected:{name}={start_val}>{first_expected_session}")

        if broker_start and broker_start > price_start:
            failures.append(f"broker_starts_after_price:{broker_start}>{price_start}")

        for label, start_val in aux_starts.items():
            if not start_val:
                failures.append(f"aux_daily_missing:{label}")
            elif start_val > price_start:
                failures.append(f"aux_daily_starts_after_price:{label}={start_val}>{price_start}")

        if missing_seq_files:
            failures.append("missing_sequence_inputs=" + ",".join(missing_seq_files))

        report = {
            "capture_root": capture_root,
            "backfill_status": manifest.get("backfill_status"),
            "blocker_count": len(blockers),
            "sessions": sessions,
            "required_sessions": required_sessions,
            "calendar_start": calendar.get("start"),
            "calendar_end": calendar.get("end"),
            "first_expected_session": first_expected_session,
            "required_lanes": list(required_lanes),
            "required_lanes_source": required_lanes_source,
            "produced_lanes": produced_lanes,
            "missing_lanes": missing_lanes,
            "rehearsal_unverified_lanes": list(rehearsal_unverified_lanes),
            "institutional_amount_summary_check": inst_amount_check,
            "source_starts": source_starts,
            "missing_sequence_inputs": missing_seq_files,
            "failures": failures,
        }
        ev_path, ev_sha = self._save_evidence("s2_capture_check.json", report)
        ev_files = {"s2_capture_check.json": ev_sha}

        if failures:
            starts_summary = json.dumps(source_starts, ensure_ascii=False, sort_keys=True)
            raise StepStopped(
                "S2",
                f"{';'.join(failures)} | source_starts={starts_summary}",
                evidence_files=ev_files,
                evidence_path=ev_path,
                details={
                    "source_starts": source_starts,
                    "failures": failures,
                    "rehearsal_unverified_lanes": list(rehearsal_unverified_lanes),
                },
            )

        if self.rehearsal and rehearsal_unverified_lanes:
            self._say(f"[S2] {_format_unverified_lanes(rehearsal_unverified_lanes)}")
            self.store.data["rehearsal_unverified_lanes"] = list(rehearsal_unverified_lanes)

        return {
            "evidence_files": ev_files,
            "evidence_path": ev_path,
            "details": {
                "sessions": sessions,
                "source_starts": source_starts,
                "required_lanes": list(required_lanes),
                "required_lanes_source": required_lanes_source,
                "rehearsal_unverified_lanes": list(rehearsal_unverified_lanes),
            },
        }

    def _run_s3(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        seq_prefix = f"{SEQUENCE_RUNS_PREFIX}/{run_id}"
        manifest_path = f"{seq_prefix}/prep/sequence_manifest.json"
        expected_source = f"gs://{self.bucket}/{CAPTURE_GCS_PREFIX}/{run_id}"

        def try_read_manifest() -> dict[str, Any] | None:
            if not self._gcs_exists_ro(manifest_path):
                return None
            return json.loads(self._gcs_download_ro(manifest_path).decode("utf-8-sig"))

        existing = try_read_manifest()
        if existing is not None:
            if existing.get("status") == "ready":
                errs = _validate_sequence_manifest(existing, bucket_name=self.bucket, run_id=run_id, seq_prefix=seq_prefix)
                if errs:
                    raise StepStopped("S3", "sequence_manifest_invalid:" + ",".join(errs))
                ev_path, ev_sha = self._save_evidence("s3_sequence_manifest.json", {
                    "posted": False,
                    "reused_ready_manifest": True,
                    "sequence_gcs_prefix": seq_prefix,
                    "manifest": existing,
                })
                return {
                    "evidence_files": {"s3_sequence_manifest.json": ev_sha},
                    "evidence_path": ev_path,
                    "details": {"sequence_gcs_prefix": seq_prefix, "posted": False},
                }

        if self.rehearsal:
            raise StepStopped("S3", f"rehearsal_sequence_manifest_not_ready:{manifest_path}")

        prior_post = self.store.latest_step_event(run_id, "S3", statuses={"post_attempted", "posted"})
        posted_now = False
        post_response: dict[str, Any] | None = None
        if prior_post is None:
            ctrl_url = _controller_url(self.deps.env)
            token = _controller_token(self.deps.env)
            body = {"status": "success", "run_id": run_id, "run_date": end_date}
            # F3: persist `post_attempted` BEFORE calling POST so a timeout/exception
            # never causes --resume to send a second POST (SPEC §1.1 / §1.2 S3).
            attempt_now = self.deps.now_utc()
            self.store.append_event({
                "step": "S3",
                "run_id": run_id,
                "authorization": self.authorization,
                "started_at": attempt_now,
                "finished_at": attempt_now,
                "status": "post_attempted",
                "reason": None,
                "evidence_files": {},
                "details": {"run_date": end_date},
            })
            reply = self.deps.http_request(
                f"{ctrl_url}/finlab/backfill/sequence-refresh",
                method="POST",
                body=body,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                timeout=HTTP_WRITE_TIMEOUT_S,
            )
            post_response = reply.get("body") if isinstance(reply.get("body"), dict) else {"raw": reply.get("body")}
            posted_now = True
            if reply.get("http_status") == 200 and post_response.get("status") == "skipped":
                raise StepStopped("S3", f"sequence_refresh_skipped:{post_response.get('reason')}")
            now = self.deps.now_utc()
            self.store.append_event({
                "step": "S3",
                "run_id": run_id,
                "authorization": self.authorization,
                "started_at": now,
                "finished_at": now,
                "status": "posted",
                "reason": None,
                "evidence_files": {},
                "details": {"http_status": reply.get("http_status"), "response_status": post_response.get("status")},
            })
            if reply.get("http_status") != 200:
                raise StepStopped("S3", f"sequence_refresh_http_{reply.get('http_status')}")
            if post_response.get("status") != "spawned":
                raise StepStopped("S3", f"sequence_refresh_status_invalid:{post_response.get('status')}")
            if str(post_response.get("output_gcs_prefix") or "").rstrip("/") != seq_prefix:
                raise StepStopped("S3", f"sequence_refresh_prefix_mismatch:{post_response.get('output_gcs_prefix')}")
            src_prefixes = [str(p).rstrip("/") for p in (post_response.get("source_gcs_prefixes") or [])]
            if src_prefixes != [expected_source]:
                raise StepStopped("S3", f"sequence_refresh_sources_mismatch:count={len(src_prefixes)}")

        deadline = self.deps.clock() + self.deps.sequence_poll_timeout_s
        while True:
            manifest = try_read_manifest()
            if manifest is not None:
                status = manifest.get("status")
                if status == "ready":
                    errs = _validate_sequence_manifest(manifest, bucket_name=self.bucket, run_id=run_id, seq_prefix=seq_prefix)
                    if errs:
                        raise StepStopped("S3", "sequence_manifest_invalid:" + ",".join(errs))
                    ev_path, ev_sha = self._save_evidence("s3_sequence_manifest.json", {
                        "posted": posted_now,
                        "post_response": post_response,
                        "sequence_gcs_prefix": seq_prefix,
                        "manifest": manifest,
                    })
                    return {
                        "evidence_files": {"s3_sequence_manifest.json": ev_sha},
                        "evidence_path": ev_path,
                        "details": {"sequence_gcs_prefix": seq_prefix, "posted": posted_now},
                    }
                if status in {"failed", "error"}:
                    raise StepStopped("S3", f"sequence_manifest_status_{status}")
            if self.deps.clock() >= deadline:
                raise StepStopped("S3", f"sequence_manifest_timeout:{manifest_path}")
            self.deps.sleep(self.deps.sequence_poll_interval_s)

    def _run_s4(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        seq_prefix = f"{SEQUENCE_RUNS_PREFIX}/{run_id}"
        expected_capture_root = f"{CAPTURE_GCS_PREFIX}/{run_id}"
        ctl_junit = self.state_dir / "pit_ctl.xml"
        svc_junit = self.state_dir / "pit_svc.xml"
        local_receipt = self.state_dir / "pit_certification.json"

        sub_env = dict(self.deps.env)
        sub_env["PYTHONPATH"] = f"{self.deps.repo}:{self.deps.repo / 'ml-controller'}:{self.deps.repo / 'ml-service'}"

        ctl_argv = [
            self.deps.python_executable, "-m", "pytest",
            *PIT_CONTROLLER_TESTS,
            f"--junitxml={ctl_junit}",
        ]
        svc_argv = [
            self.deps.python_executable, "-m", "pytest",
            *PIT_SERVICE_TESTS,
            f"--junitxml={svc_junit}",
        ]
        assert "-k" not in ctl_argv and "-k" not in svc_argv

        rc_ctl, out_ctl, err_ctl = self.deps.run_subprocess(ctl_argv, self.deps.repo / "ml-controller", sub_env)
        if rc_ctl != 0:
            ev_path, ev_sha = self._save_evidence("s4_pit_failure.json", {
                "stage": "pytest_controller", "rc": rc_ctl, "stdout_tail": out_ctl[-2000:], "stderr_tail": err_ctl[-2000:],
            })
            raise StepStopped("S4", f"pit_controller_pytest_failed:rc={rc_ctl}",
                              evidence_files={"s4_pit_failure.json": ev_sha}, evidence_path=ev_path)

        rc_svc, out_svc, err_svc = self.deps.run_subprocess(svc_argv, self.deps.repo / "ml-service", sub_env)
        if rc_svc != 0:
            ev_path, ev_sha = self._save_evidence("s4_pit_failure.json", {
                "stage": "pytest_service", "rc": rc_svc, "stdout_tail": out_svc[-2000:], "stderr_tail": err_svc[-2000:],
            })
            raise StepStopped("S4", f"pit_service_pytest_failed:rc={rc_svc}",
                              evidence_files={"s4_pit_failure.json": ev_sha}, evidence_path=ev_path)

        cert_argv = [
            self.deps.python_executable, "-m", "services.pit_certification",
            "--bucket", self.bucket,
            "--sequence-prefix", seq_prefix,
            "--run-date", end_date,
            "--junit", str(ctl_junit),
            "--junit", str(svc_junit),
            "--output", str(local_receipt),
        ]
        rc_cert, out_cert, err_cert = self.deps.run_subprocess(cert_argv, self.deps.repo / "ml-controller", sub_env)
        parsed_cli: dict[str, Any] = {}
        for line in reversed([ln.strip() for ln in out_cert.splitlines() if ln.strip()]):
            try:
                candidate = json.loads(line)
                if isinstance(candidate, dict):
                    parsed_cli = candidate
                    break
            except ValueError:
                continue

        unverified_lanes = list(self.context.get("rehearsal_unverified_lanes") or []) if self.rehearsal else []
        rehearsal_tolerated_pit_reasons: list[str] = []
        if parsed_cli.get("capture_run_root") != expected_capture_root:
            if rc_cert != 0 and not parsed_cli:
                raise StepStopped("S4", f"pit_certification_cli_failed:rc={rc_cert}:reasons={parsed_cli.get('reasons')}")
            raise StepStopped(
                "S4",
                f"pit_capture_run_root_mismatch:expected={expected_capture_root}:actual={parsed_cli.get('capture_run_root')}",
            )

        if rc_cert == 0 and parsed_cli.get("point_in_time_vintage_certified") is True and parsed_cli.get("reasons") == []:
            pass
        elif self.rehearsal and unverified_lanes:
            reasons = parsed_cli.get("reasons")
            allowed_lane_reasons = {f"lane_manifest_unbound:{lane}" for lane in unverified_lanes}
            allowed_all = allowed_lane_reasons | {"capture_inventory_not_ready"}
            if (
                not isinstance(reasons, list)
                or not reasons
                or any(r not in allowed_all for r in reasons)
                or not any(r in allowed_lane_reasons for r in reasons)
            ):
                raise StepStopped("S4", f"pit_certification_cli_failed:rc={rc_cert}:reasons={reasons}")
            if "capture_inventory_not_ready" in reasons:
                try:
                    inv = read_with_retry(
                        lambda: self.deps.inspect_capture_inventory(self.bucket, seq_prefix, end_date),
                        label="rehearsal_s4_inventory",
                        retry_interval_s=self.deps.retry_interval_s,
                        sleep=self.deps.sleep,
                    )
                except Exception as exc:
                    raise StepStopped("S4", f"rehearsal_pit_inventory_read_failed:{type(exc).__name__}:{exc}") from exc
                issues = inv.get("issues") if isinstance(inv, dict) else None
                if not isinstance(issues, list) or not issues:
                    raise StepStopped("S4", "rehearsal_pit_inventory_issues_missing")
                outside = _inventory_issues_outside_lanes(issues, unverified_lanes)
                if outside:
                    raise StepStopped(
                        "S4",
                        f"rehearsal_pit_inventory_issues_outside_unverified_lanes:{len(outside)}",
                    )
            rehearsal_tolerated_pit_reasons = list(reasons)
        else:
            if rc_cert != 0:
                raise StepStopped("S4", f"pit_certification_cli_failed:rc={rc_cert}:reasons={parsed_cli.get('reasons')}")
            if parsed_cli.get("point_in_time_vintage_certified") is not True:
                raise StepStopped("S4", f"pit_not_certified:reasons={parsed_cli.get('reasons')}")
            if parsed_cli.get("reasons") != []:
                raise StepStopped("S4", f"pit_reasons_nonempty:{parsed_cli.get('reasons')}")

        if not local_receipt.exists():
            raise StepStopped("S4", "pit_certification_local_output_missing")

        local_bytes = local_receipt.read_bytes()
        local_sha = _sha256_bytes(local_bytes)
        receipt_gcs_path = f"{expected_capture_root}/pit_certification.json"

        if self.rehearsal:
            if not self._gcs_exists_ro(receipt_gcs_path):
                raise StepStopped("S4", f"rehearsal_gcs_pit_receipt_missing:{receipt_gcs_path}")
            remote_bytes = self._gcs_download_ro(receipt_gcs_path)
            local_doc = json.loads(local_bytes.decode("utf-8"))
            remote_doc = json.loads(remote_bytes.decode("utf-8"))
            remote_inner = remote_doc.get("receipt") if isinstance(remote_doc.get("receipt"), dict) else remote_doc
            include_certified = not bool(unverified_lanes)
            local_bind = _pit_binding_fields(
                local_doc,
                ignore_lanes=tuple(unverified_lanes),
                include_certified=include_certified,
            )
            remote_bind = _pit_binding_fields(
                remote_doc,
                ignore_lanes=tuple(unverified_lanes),
                include_certified=include_certified,
            )
            if local_bind != remote_bind or remote_inner.get("point_in_time_vintage_certified") is not True:
                raise StepStopped("S4", "rehearsal_pit_receipt_binding_mismatch")
            if rehearsal_tolerated_pit_reasons:
                self._say(
                    f"[S4] rehearsal tolerated PIT gaps strictly in {_format_unverified_lanes(unverified_lanes)}: "
                    f"{rehearsal_tolerated_pit_reasons}"
                )
            ev_path, ev_sha = self._save_evidence("s4_pit_receipt_summary.json", {
                "mode": "rehearsal",
                "uploaded": False,
                "receipt_gcs_path": receipt_gcs_path,
                "local_sha256": local_sha,
                "remote_sha256": _sha256_bytes(remote_bytes),
                "binding_match": True,
                "rehearsal_unverified_lanes": list(unverified_lanes),
                "rehearsal_tolerated_pit_reasons": rehearsal_tolerated_pit_reasons,
                "cli_output": parsed_cli,
            })
            return {
                "evidence_files": {"s4_pit_receipt_summary.json": ev_sha, "pit_certification.json": local_sha},
                "evidence_path": ev_path,
                "details": {
                    "receipt_gcs_path": receipt_gcs_path,
                    "local_sha256": local_sha,
                    "uploaded": False,
                    "rehearsal_unverified_lanes": list(unverified_lanes),
                    "rehearsal_tolerated_pit_reasons": rehearsal_tolerated_pit_reasons,
                },
            }

        upload_outcome = "uploaded"
        effective_sha = local_sha
        prior_upload = self.store.latest_step_event(run_id, "S4", statuses={"upload_attempted"})
        reused_prior = False
        if prior_upload is not None:
            prior_details = prior_upload.get("details") or {}
            prior_sha = prior_details.get("local_sha256")
            prior_path = prior_details.get("receipt_gcs_path")
            if prior_sha and prior_path == receipt_gcs_path and self._gcs_exists_ro(receipt_gcs_path):
                existing_bytes = self._gcs_download_ro(receipt_gcs_path)
                if _sha256_bytes(existing_bytes) == prior_sha:
                    local_doc = json.loads(local_bytes.decode("utf-8"))
                    remote_doc = json.loads(existing_bytes.decode("utf-8"))
                    if _pit_binding_fields(local_doc) == _pit_binding_fields(remote_doc):
                        local_receipt.write_bytes(existing_bytes)
                        effective_sha = prior_sha
                        upload_outcome = "reused_prior_upload"
                        reused_prior = True

        if not reused_prior:
            upload_now = self.deps.now_utc()
            self.store.append_event({
                "step": "S4",
                "run_id": run_id,
                "authorization": self.authorization,
                "started_at": upload_now,
                "finished_at": upload_now,
                "status": "upload_attempted",
                "reason": None,
                "evidence_files": {},
                "details": {"receipt_gcs_path": receipt_gcs_path, "local_sha256": local_sha},
            })
            try:
                self.deps.gcs_upload_write_once(
                    self.bucket, receipt_gcs_path, local_bytes, "application/json", GCS_READ_TIMEOUT_S
                )
            except WriteOnceConflictError:
                existing_bytes = self._gcs_download_ro(receipt_gcs_path)
                if existing_bytes != local_bytes:
                    raise StepStopped("S4", f"pit_receipt_write_once_conflict:{receipt_gcs_path}")
                upload_outcome = "identical_existing"

        readback_bytes = self._gcs_download_ro(receipt_gcs_path)
        readback_sha = _sha256_bytes(readback_bytes)
        if readback_sha != effective_sha:
            raise StepStopped("S4", f"pit_receipt_readback_sha256_mismatch:local={effective_sha}:remote={readback_sha}")

        ev_path, ev_sha = self._save_evidence("s4_pit_receipt_summary.json", {
            "mode": "live",
            "upload_outcome": upload_outcome,
            "receipt_gcs_path": receipt_gcs_path,
            "local_sha256": effective_sha,
            "readback_sha256": readback_sha,
            "cli_output": parsed_cli,
        })
        return {
            "evidence_files": {"s4_pit_receipt_summary.json": ev_sha, "pit_certification.json": effective_sha},
            "evidence_path": ev_path,
            "details": {"receipt_gcs_path": receipt_gcs_path, "receipt_sha256": effective_sha, "upload_outcome": upload_outcome},
        }

    def _run_s5(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        seq_prefix = f"{SEQUENCE_RUNS_PREFIX}/{run_id}"
        ctrl_url = _controller_url(self.deps.env)
        token = _controller_token(self.deps.env)
        try:
            reply = read_with_retry(
                lambda: self.deps.http_request(
                    f"{ctrl_url}/walk_forward/oof/r33-readiness",
                    method="POST",
                    body={"end_date": end_date},
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    timeout=READINESS_TIMEOUT_S,
                ),
                label="r33_readiness",
                retry_interval_s=self.deps.retry_interval_s,
                sleep=self.deps.sleep,
                retry_on_timeout=False,
            )
        except Exception as exc:
            raise StepStopped("S5", f"readiness_request_failed:{exc}") from exc

        if reply.get("http_status") != 200 or not isinstance(reply.get("body"), dict):
            raise StepStopped("S5", f"readiness_http_{reply.get('http_status')}")

        body = reply["body"]
        warnings = list(body.get("warnings") or [])
        ev_path, ev_sha = self._save_evidence("s5_readiness.json", body)
        ev_files = {"s5_readiness.json": ev_sha}

        if warnings:
            self._say(f"[S5] readiness warnings (non-blocking): {json.dumps(warnings, ensure_ascii=False)}")

        unverified_lanes = list(self.context.get("rehearsal_unverified_lanes") or []) if self.rehearsal else []
        checks_by_name = {
            c.get("name"): c for c in (body.get("checks") or []) if isinstance(c, dict) and c.get("name")
        }

        if not (self.rehearsal and unverified_lanes):
            if body.get("verdict") != "ready":
                raise StepStopped("S5", f"readiness_verdict_not_ready:{body.get('verdict')}",
                                  evidence_files=ev_files, evidence_path=ev_path)
            blocking = body.get("blocking_checks")
            if blocking != []:
                raise StepStopped("S5", f"readiness_blocking_checks:{blocking}",
                                  evidence_files=ev_files, evidence_path=ev_path)

            seq_check = checks_by_name.get("sequence_selection") or {}
            if seq_check.get("status") != "pass":
                raise StepStopped("S5", f"readiness_sequence_selection_not_pass:{seq_check.get('status')}",
                                  evidence_files=ev_files, evidence_path=ev_path)
            selected_prefix = str(seq_check.get("selected_sequence_gcs_prefix") or "").rstrip("/")
            if selected_prefix != seq_prefix:
                raise StepStopped("S5", f"readiness_selected_prefix_mismatch:expected={seq_prefix}:actual={selected_prefix}",
                                  evidence_files=ev_files, evidence_path=ev_path)
            selected_sessions = seq_check.get("selected_price_sessions")
            required_sessions = self.deps.required_price_sessions()
            if not isinstance(selected_sessions, int) or selected_sessions < required_sessions:
                raise StepStopped("S5", f"readiness_sessions_insufficient:{selected_sessions}<{required_sessions}",
                                  evidence_files=ev_files, evidence_path=ev_path)

            pit_check = checks_by_name.get("pit_certification") or {}
            if pit_check.get("status") != "pass":
                raise StepStopped("S5", f"readiness_pit_certification_not_pass:{pit_check.get('status')}",
                                  evidence_files=ev_files, evidence_path=ev_path)

            return {
                "evidence_files": ev_files,
                "evidence_path": ev_path,
                "details": {
                    "verdict": "ready",
                    "selected_sequence_gcs_prefix": selected_prefix,
                    "selected_price_sessions": selected_sessions,
                    "warnings": warnings,
                    "rehearsal_unverified_lanes": list(unverified_lanes),
                },
            }

        # Rehearsal mode with unverified legacy lanes (e.g. 12/04 lacking 7th lane):
        # sequence_selection stays strictly fail-closed; only pit_certification and
        # capture_inventory gaps proven to stem exclusively from unverified_lanes are tolerated.
        seq_check = checks_by_name.get("sequence_selection") or {}
        if seq_check.get("status") != "pass":
            raise StepStopped("S5", f"readiness_sequence_selection_not_pass:{seq_check.get('status')}",
                              evidence_files=ev_files, evidence_path=ev_path)
        selected_prefix = str(seq_check.get("selected_sequence_gcs_prefix") or "").rstrip("/")
        if selected_prefix != seq_prefix:
            raise StepStopped("S5", f"readiness_selected_prefix_mismatch:expected={seq_prefix}:actual={selected_prefix}",
                              evidence_files=ev_files, evidence_path=ev_path)
        selected_sessions = seq_check.get("selected_price_sessions")
        required_sessions = self.deps.required_price_sessions()
        if not isinstance(selected_sessions, int) or selected_sessions < required_sessions:
            raise StepStopped("S5", f"readiness_sessions_insufficient:{selected_sessions}<{required_sessions}",
                              evidence_files=ev_files, evidence_path=ev_path)

        blocking = body.get("blocking_checks")
        if not isinstance(blocking, list):
            raise StepStopped("S5", f"readiness_blocking_checks_invalid:{blocking}",
                              evidence_files=ev_files, evidence_path=ev_path)
        allowed_blocking = {"pit_certification", "capture_inventory"}
        unexpected_blocking = [name for name in blocking if name not in allowed_blocking]
        if unexpected_blocking:
            raise StepStopped("S5", f"readiness_blocking_checks:{unexpected_blocking}",
                              evidence_files=ev_files, evidence_path=ev_path)

        pit_check = checks_by_name.get("pit_certification") or {}
        if pit_check.get("status") != "pass":
            pit_reasons = pit_check.get("reasons")
            pit_binding_reasons = pit_check.get("binding_reasons") or []
            allowed_pit_lane = {f"lane_manifest_unbound:{lane}" for lane in unverified_lanes}
            allowed_pit_all = allowed_pit_lane | {"receipt_flag_not_derived"}
            if (
                pit_check.get("status") != "fail"
                or bool(pit_binding_reasons)
                or not isinstance(pit_reasons, list)
                or not pit_reasons
                or any(r not in allowed_pit_all for r in pit_reasons)
                or not any(r in allowed_pit_lane for r in pit_reasons)
            ):
                raise StepStopped(
                    "S5",
                    f"readiness_pit_certification_not_pass:{pit_check.get('status')}:reasons={pit_reasons}",
                    evidence_files=ev_files,
                    evidence_path=ev_path,
                )

        inv_check = checks_by_name.get("capture_inventory") or {}
        if "capture_inventory" in blocking or (inv_check and inv_check.get("status") != "pass"):
            inv_issues = (inv_check.get("inventory") or {}).get("issues")
            if not isinstance(inv_issues, list) or not inv_issues or _inventory_issues_outside_lanes(inv_issues, unverified_lanes):
                raise StepStopped(
                    "S5",
                    f"readiness_capture_inventory_issues_outside_unverified_lanes:{inv_check.get('status')}",
                    evidence_files=ev_files,
                    evidence_path=ev_path,
                )

        verdict = body.get("verdict")
        if verdict == "ready" and blocking == []:
            pass
        elif verdict == "not_ready" and blocking:
            self._say(
                f"[S5] rehearsal tolerated readiness blocking_checks={blocking} strictly in "
                f"{_format_unverified_lanes(unverified_lanes)}"
            )
        else:
            raise StepStopped("S5", f"readiness_verdict_not_ready:{verdict}",
                              evidence_files=ev_files, evidence_path=ev_path)

        return {
            "evidence_files": ev_files,
            "evidence_path": ev_path,
            "details": {
                "verdict": verdict,
                "selected_sequence_gcs_prefix": selected_prefix,
                "selected_price_sessions": selected_sessions,
                "warnings": warnings,
                "rehearsal_unverified_lanes": list(unverified_lanes),
                "rehearsal_tolerated_blocking_checks": list(blocking),
            },
        }

    def _run_s6(self, *, end_date: str, run_id: str) -> dict[str, Any]:
        if self.rehearsal or not self.through_trigger:
            raise StepStopped("S6", "trigger_not_authorized_for_this_mode")
        # F1: if trigger was already attempted without passing, never auto-re-POST on --resume;
        # operator must inspect Worker scheduler run log / ops D1 ticket first.
        prior_attempt = self.store.latest_step_event(run_id, "S6", statuses={"trigger_attempted"})
        if prior_attempt is not None:
            raise StepStopped(
                "S6",
                "trigger_already_attempted_inspect_scheduler_run_log",
                details={"prior_attempt_at": prior_attempt.get("started_at")},
            )
        expected_sha = self.context.get("source_sha")
        if not expected_sha:
            s0_ev = self.store.latest_step_event(run_id, "S0", statuses={"passed"})
            expected_sha = (s0_ev.get("details") or {}).get("source_sha") if s0_ev else None
        try:
            current_sha, _health = _read_health_source_sha(self.deps)
        except Exception as exc:
            raise StepStopped("S6", f"trigger_precheck_health_failed:{exc}") from exc
        if not expected_sha or current_sha != expected_sha:
            raise StepStopped("S6", f"controller_source_sha_changed:s0={expected_sha}:now={current_sha}")

        worker_url = _worker_url(self.deps.env)
        worker_token = _worker_token(self.deps.env)
        url = f"{worker_url}/api/admin/trigger/active8-oof-monthly?sync=1&date={end_date}"
        triggered_at = self.deps.now_utc()
        # F1: persist `trigger_attempted` BEFORE calling POST so --resume cannot double-trigger.
        self.store.append_event({
            "step": "S6",
            "run_id": run_id,
            "authorization": self.authorization,
            "started_at": triggered_at,
            "finished_at": triggered_at,
            "status": "trigger_attempted",
            "reason": None,
            "evidence_files": {},
            "details": {"controller_source_sha": current_sha, "end_date": end_date},
        })
        reply = self.deps.http_request(
            url,
            method="POST",
            headers={"Authorization": f"Bearer {worker_token}"},
            timeout=HTTP_WRITE_TIMEOUT_S,
        )
        body = reply.get("body") if isinstance(reply.get("body"), dict) else {"raw": reply.get("body")}
        ev_path, ev_sha = self._save_evidence("s6_trigger.json", {
            "triggered_at": triggered_at,
            "http_status": reply.get("http_status"),
            "controller_source_sha": current_sha,
            "response": body,
        })
        ev_files = {"s6_trigger.json": ev_sha}

        if reply.get("http_status") != 200 or body.get("success") is not True:
            raise StepStopped("S6", f"trigger_failed:http={reply.get('http_status')}:success={body.get('success')}",
                              evidence_files=ev_files, evidence_path=ev_path)
        cadence, status = _parse_trigger_result(body.get("result"))
        if cadence != "monthly" or status != "spawned":
            raise StepStopped(
                "S6",
                f"trigger_result_invalid:cadence={cadence}:status={status}",
                evidence_files=ev_files,
                evidence_path=ev_path,
            )

        self._say(DEFAULT_DEPLOY_FREEZE_NOTICE)
        return {
            "evidence_files": ev_files,
            "evidence_path": ev_path,
            "details": {
                "triggered_at": triggered_at,
                "controller_source_sha": current_sha,
                "cadence": cadence,
                "status": status,
                "deploy_freeze_notice": DEFAULT_DEPLOY_FREEZE_NOTICE,
            },
        }

    def _reverify_passed_step(self, step: str, *, end_date: str, run_id: str) -> None:
        """Read-only re-verification of an already-passed step on --resume (SPEC §1.1)."""
        ev = self.store.latest_step_event(run_id, step, statuses={"passed"})
        if ev is None:
            raise StepStopped(step, "resume_reverify_missing_passed_event")
        ev_files = ev.get("evidence_files") or {}
        for rel_name, expected_sha in ev_files.items():
            path = self.state_dir / rel_name
            if not path.exists():
                raise StepStopped(step, f"resume_evidence_missing:{rel_name}")
            actual_sha = _sha256_file(path)
            if actual_sha != expected_sha:
                raise StepStopped(step, f"resume_evidence_sha_mismatch:{rel_name}")

        if step == "S0":
            self._validate_env_secrets()
            if self.deps.checkout_changes():
                raise StepStopped("S0", "resume_worktree_dirty")
            source_sha, _ = _read_health_source_sha(self.deps)
            if self.deps.local_head() != source_sha:
                raise StepStopped("S0", "resume_head_source_sha_mismatch")
            saved_sha = (ev.get("details") or {}).get("source_sha")
            if saved_sha and saved_sha != source_sha:
                raise StepStopped("S0", f"resume_source_sha_drifted:saved={saved_sha}:now={source_sha}")
            self.context["source_sha"] = source_sha
        elif step == "S1":
            claim_path = f"{CLAIM_PREFIX}/{run_id}.json"
            if not self._gcs_exists_ro(claim_path):
                raise StepStopped("S1", f"resume_claim_missing:{claim_path}")
            claim_doc = json.loads(self._gcs_download_ro(claim_path).decode("utf-8"))
            if claim_doc.get("run_id") != run_id:
                raise StepStopped("S1", "resume_claim_run_id_mismatch")
            saved_sha = (ev.get("details") or {}).get("source_sha")
            if saved_sha and claim_doc.get("source_sha") != saved_sha:
                raise StepStopped("S1", "resume_claim_source_sha_mismatch")
        elif step == "S2":
            capture_root = f"{CAPTURE_GCS_PREFIX}/{run_id}"
            manifest = json.loads(self._gcs_download_ro(f"{capture_root}/manifest.json").decode("utf-8"))
            if manifest.get("backfill_status") != "ready":
                raise StepStopped("S2", "resume_capture_manifest_not_ready")
            if self.rehearsal:
                claim_doc = json.loads(self._gcs_download_ro(f"{CLAIM_PREFIX}/{run_id}.json").decode("utf-8"))
                if not isinstance(claim_doc, dict):
                    raise StepStopped("S2", "rehearsal_claim_invalid_shape")
                required_lanes, _src = _resolve_rehearsal_required_lanes(claim_doc, manifest)
                unverified_lanes = [lane for lane in CAPTURE_LANES if lane not in set(required_lanes)]
                saved_unverified = (ev.get("details") or {}).get("rehearsal_unverified_lanes")
                if isinstance(saved_unverified, list) and saved_unverified != unverified_lanes:
                    raise StepStopped("S2", "resume_rehearsal_unverified_lanes_mismatch")
                self.context["rehearsal_unverified_lanes"] = list(unverified_lanes)
        elif step == "S3":
            seq_prefix = f"{SEQUENCE_RUNS_PREFIX}/{run_id}"
            manifest = json.loads(self._gcs_download_ro(f"{seq_prefix}/prep/sequence_manifest.json").decode("utf-8-sig"))
            errs = _validate_sequence_manifest(manifest, bucket_name=self.bucket, run_id=run_id, seq_prefix=seq_prefix)
            if errs:
                raise StepStopped("S3", "resume_sequence_manifest_invalid:" + ",".join(errs))
        elif step == "S4":
            receipt_gcs_path = f"{CAPTURE_GCS_PREFIX}/{run_id}/pit_certification.json"
            if not self._gcs_exists_ro(receipt_gcs_path):
                raise StepStopped("S4", f"resume_pit_receipt_missing:{receipt_gcs_path}")
            if not self.rehearsal:
                remote_sha = _sha256_bytes(self._gcs_download_ro(receipt_gcs_path))
                expected_receipt_sha = (ev.get("details") or {}).get("receipt_sha256")
                if expected_receipt_sha and remote_sha != expected_receipt_sha:
                    raise StepStopped("S4", "resume_pit_receipt_sha_mismatch")
        elif step == "S5":
            # S5 is read-only; re-run it live so readiness is never trusted blindly from cache.
            self._run_s5(end_date=end_date, run_id=run_id)

    def _execute_step(self, step: str, *, end_date: str, run_id: str) -> dict[str, Any]:
        if step == "S0":
            return self._run_s0(end_date=end_date, run_id=run_id, check_claim_absent=True)
        if step == "S1":
            return self._run_s1(end_date=end_date, run_id=run_id)
        if step == "S2":
            return self._run_s2(end_date=end_date, run_id=run_id)
        if step == "S3":
            return self._run_s3(end_date=end_date, run_id=run_id)
        if step == "S4":
            return self._run_s4(end_date=end_date, run_id=run_id)
        if step == "S5":
            return self._run_s5(end_date=end_date, run_id=run_id)
        if step == "S6":
            return self._run_s6(end_date=end_date, run_id=run_id)
        raise ValueError(f"unknown_step:{step}")

    def plan(self) -> int:
        if self.rehearsal and self.through_trigger:
            self._say("ERROR: --rehearsal and --through-trigger cannot be combined", stream=sys.stderr)
            return 2
        try:
            end_date, run_id = self._resolve_target()
        except StepStopped as stopped:
            self._say(f"STOPPED at {stopped.step}: {stopped.reason}")
            return 10 + STEP_NUM[stopped.step]

        s0_status = "passed"
        s0_reason = None
        s0_details: dict[str, Any] = {}
        try:
            self._validate_env_secrets()
            if not RUN_ID_RE.fullmatch(run_id) or "-3y-" not in run_id:
                raise StepStopped("S0", f"run_id_invalid:{run_id}")
            changes = self.deps.checkout_changes()
            if changes:
                raise StepStopped("S0", "worktree_dirty:" + ",".join(changes[:8]))
            local_head = self.deps.local_head()
            source_sha, _ = _read_health_source_sha(self.deps)
            if local_head != source_sha:
                raise StepStopped("S0", f"head_source_sha_mismatch:local={local_head}:controller={source_sha}")
            active_cd = read_with_retry(
                lambda: self.deps.active_cd_runs(),
                label="cd_workflow_runs",
                retry_interval_s=self.deps.retry_interval_s,
                sleep=self.deps.sleep,
            )
            if active_cd:
                raise StepStopped("S0", f"cd_workflow_active:{len(active_cd)}")
            missing_imports = self.deps.check_imports(REQUIRED_IMPORTS)
            if missing_imports:
                raise StepStopped("S0", "missing_python_imports:" + ",".join(missing_imports))
            free_bytes = self.deps.free_disk_bytes(self.state_dir)
            if free_bytes < MIN_FREE_DISK_BYTES:
                raise StepStopped("S0", f"insufficient_disk_space:free_bytes={free_bytes}")
            claim_path = f"{CLAIM_PREFIX}/{run_id}.json"
            claim_exists = self._gcs_exists_ro(claim_path)
            if not self.rehearsal and claim_exists:
                raise StepStopped("S0", f"claim_already_exists:{claim_path}")
            seq_exists = self._gcs_exists_ro(f"{SEQUENCE_RUNS_PREFIX}/{run_id}/prep/sequence_manifest.json")
            pit_exists = self._gcs_exists_ro(f"{CAPTURE_GCS_PREFIX}/{run_id}/pit_certification.json")
            s0_details = {
                "local_head": local_head,
                "controller_source_sha": source_sha,
                "claim_exists": claim_exists,
                "sequence_manifest_exists": seq_exists,
                "pit_receipt_exists": pit_exists,
                "free_disk_bytes": free_bytes,
            }
        except StepStopped as stopped:
            s0_status = "failed"
            s0_reason = stopped.reason

        active_steps = list(STEPS if (self.through_trigger and not self.rehearsal) else STEPS[:-1])
        summary = {
            "command": "plan",
            "read_only": True,
            "rehearsal": self.rehearsal,
            "through_trigger": self.through_trigger,
            "end_date": end_date,
            "run_id": run_id,
            "capture_prefix": f"gs://<models-bucket>/{CAPTURE_GCS_PREFIX}/{run_id}",
            "sequence_gcs_prefix": f"{SEQUENCE_RUNS_PREFIX}/{run_id}",
            "steps": active_steps,
            "s0_preflight": {"status": s0_status, "reason": s0_reason, **s0_details},
        }
        self._say(json.dumps(sanitize_obj(summary, env=self.deps.env, bucket_name=self.bucket), ensure_ascii=False, indent=2))
        return 0 if s0_status == "passed" else 10

    def run(self) -> int:
        if self.rehearsal and self.through_trigger:
            self._say("ERROR: --rehearsal and --through-trigger cannot be combined", stream=sys.stderr)
            return 2

        try:
            end_date, run_id = self._resolve_target()
            self._init_or_load_state(end_date=end_date, run_id=run_id)
        except StepStopped as stopped:
            self._say(f"STOPPED at {stopped.step}: {stopped.reason}")
            return 10 + STEP_NUM[stopped.step]

        active_steps = STEPS if (self.through_trigger and not self.rehearsal) else STEPS[:-1]
        for step in active_steps:
            started_at = self.deps.now_utc()
            step_ok = True
            stop_reason = ""
            stop_event_status = "failed"
            stop_evidence_path: Path | None = None
            stop_evidence_files: dict[str, str] = {}
            stop_details: dict[str, Any] = {}
            try:
                if self.resume and self.store.step_passed(run_id, step):
                    self._reverify_passed_step(step, end_date=end_date, run_id=run_id)
                    self._say(f"[{step}] re-verified (already passed)")
                else:
                    outcome = self._execute_step(step, end_date=end_date, run_id=run_id)
                    self.store.append_event({
                        "step": step,
                        "run_id": run_id,
                        "authorization": self.authorization,
                        "started_at": started_at,
                        "finished_at": self.deps.now_utc(),
                        "status": "passed",
                        "reason": None,
                        "evidence_files": outcome.get("evidence_files") or {},
                        "details": outcome.get("details") or {},
                    })
                    self._say(f"[{step}] passed")
            except StepStopped as stopped:
                step_ok = False
                stop_reason = stopped.reason
                stop_event_status = stopped.event_status
                stop_evidence_path = stopped.evidence_path
                stop_evidence_files = stopped.evidence_files
                stop_details = stopped.details
            except Exception as exc:
                step_ok = False
                stop_reason = f"{type(exc).__name__}:{exc}"

            if not step_ok:
                self.store.append_event({
                    "step": step,
                    "run_id": run_id,
                    "authorization": self.authorization,
                    "started_at": started_at,
                    "finished_at": self.deps.now_utc(),
                    "status": stop_event_status,
                    "reason": stop_reason,
                    "evidence_files": stop_evidence_files,
                    "details": stop_details,
                })
                self._say(f"STOPPED at {step}: {stop_reason}")
                if stop_evidence_path is not None:
                    self._say(f"evidence: {stop_evidence_path}")
                else:
                    self._say(f"evidence: {self.store.path}")
                return 10 + STEP_NUM[step]

        if self.rehearsal:
            unverified = list(self.context.get("rehearsal_unverified_lanes") or [])
            if unverified:
                self._say(
                    f"[DONE] rehearsal completed (partial; NOT all {len(CAPTURE_LANES)} lanes verified) "
                    f"for {run_id} (S0..S5, 0 cloud writes) {_format_unverified_lanes(unverified)}"
                )
            else:
                self._say(
                    f"[DONE] rehearsal passed for {run_id} (S0..S5, 0 cloud writes) "
                    f"{_format_unverified_lanes(unverified)}"
                )
        elif not self.through_trigger:
            self._say(f"[DONE] S0..S5 passed for {run_id}; S6 not run (no --through-trigger).")
            self._say(
                f"Next (after Wei go for S6): python tools/r33_monthly_capture_chain.py run "
                f"--state-dir {self.state_dir} --resume --through-trigger"
            )
        else:
            self._say(f"[DONE] S0..S6 passed for {run_id}")
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="r33_monthly_capture_chain.py",
        description="R33 monthly 3y full capture fail-stop chain CLI (board #113).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan", help="Read-only plan and S0 preflight check.")
    p_plan.add_argument("--state-dir", type=Path, required=True)
    p_plan.add_argument("--end-date", default=None)
    p_plan.add_argument("--run-id", default=None)
    p_plan.add_argument("--rehearsal", action="store_true")
    p_plan.add_argument("--through-trigger", action="store_true")

    p_run = sub.add_parser("run", help="Execute S0..S5 (or S0..S6 with --through-trigger).")
    p_run.add_argument("--state-dir", type=Path, required=True)
    p_run.add_argument("--authorization", default=None)
    p_run.add_argument("--end-date", default=None)
    p_run.add_argument("--run-id", default=None)
    p_run.add_argument("--resume", action="store_true")
    p_run.add_argument("--rehearsal", action="store_true")
    p_run.add_argument("--through-trigger", action="store_true")
    return parser


def main(argv: list[str] | None = None, *, deps: ChainDeps | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    runner = MonthlyCaptureChainRunner(
        deps=deps or ChainDeps(),
        state_dir=args.state_dir,
        authorization=getattr(args, "authorization", None),
        end_date_arg=args.end_date,
        run_id_arg=args.run_id,
        resume=bool(getattr(args, "resume", False)),
        rehearsal=bool(args.rehearsal),
        through_trigger=bool(args.through_trigger),
    )
    if args.command == "plan":
        return runner.plan()
    return runner.run()


if __name__ == "__main__":
    raise SystemExit(main())
