"""C3↔C7 detached subprocess adapter and read-only CU balance provider.

Implements the SA 2026-12-16 specification (SPEC §9) and CR r2 fixes (F1-F3, S2, S6):
- Wraps C3's blocking ``R33ColabRunner.run()`` and ``reconnect()`` inside a detached
  subprocess (``start_new_session=True`` / POSIX ``setsid``) so 5-minute launchd
  poller exits never terminate a running Colab session monitor.
- Exposes non-blocking ``start_session`` / ``poll_session`` / ``stop_session`` and
  ``preflight_errors`` to ``ColabPoller``.
- Resolves ``colab`` binary across ``PATH`` and ``~/.local/bin/colab`` (uv tool install).
- Detects worker death including PID reuse (via process start-time comparison and
  15-minute worker heartbeat staleness) and automatically spawns a detached C3
  ``reconnect()`` worker when C3 ``session_state.json`` records a live ``active_session``
  and ``run.json`` records ``code_tar_sha256`` (zero new ``colab new``, D5-compliant).
- Surfaces redacted C3 alerts (e.g. ``runner_idle_45m``, D9×D5 readback alerts) from
  ``status.json`` so ``ColabPoller`` forwards them to GitHub card + Discord.
- Never writes TOTP codes, Keychain secrets, or GCS bucket names to job specs,
  status files, or subprocess argv.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import errno
import fcntl
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Literal, Mapping, Sequence, TYPE_CHECKING

from .auth_store import AuthorizationGrant
from .keychain import (
    DEFAULT_BUCKET_NAME_ACCOUNT,
    DEFAULT_KEYCHAIN_SERVICE,
    PrivateFileIsolationError,
    load_poller_secrets_config,
    open_verified_private_file_fd,
    read_verified_private_json,
    resolve_public_api_quota_project,
    validate_executable_isolation,
    validate_runtime_user_isolation,
    validate_shared_boot_ledger_permissions,
    verify_private_file_fstat,
)
from .redact import redact_sensitive_text

if TYPE_CHECKING:
    from .poller import (
        CuBalanceSnapshot,
        ExternalRequest,
        RunnerAlert,
        RunnerSessionResult,
        RunnerState,
        RunnerStatus,
    )

from scripts.r33_colab.runner import (
    DEFAULT_GPU_TYPE,
    GPU_WAIT_MAX_ATTEMPTS as DEFAULT_GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_POLL_INTERVAL_S as DEFAULT_GPU_WAIT_POLL_INTERVAL_S,
    HARD_PUBLIC_API_MAX_RUNTIME_S,
    VALID_GPU_TYPES,
)

ADAPTER_STATUS_SCHEMA_VERSION = "r33-colab-c3-adapter-status-v1"
ADAPTER_JOB_SPEC_SCHEMA_VERSION = "r33-colab-c3-adapter-job-v1"
ADAPTER_RECEIPT_SCHEMA_VERSION = "r33-colab-c3-adapter-receipt-v1"
STAGE_MANIFEST_SCHEMA_VERSION = "r33-colab-stage-manifest-v1"
VALID_BOOT_BACKENDS: tuple[str, ...] = ("cli", "public_api")
DEFAULT_BOOT_BACKEND = "cli"
DEFAULT_WORKER_STALE_TIMEOUT_SECONDS = 900.0  # 15 minutes
DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS = 60.0
DEFAULT_MAX_RECONNECT_ATTEMPTS = 5
DEFAULT_TERMINATE_GRACE_SECONDS = 3.0
DEFAULT_TERMINATE_POLL_INTERVAL_SECONDS = 0.1
DEFAULT_TERMINATE_KILL_VERIFY_SECONDS = 1.0
DEFAULT_RUNNER_LOCK_FILENAME = ".r33_colab_runner.lock"
_STAGE_STREAM_CHUNK_BYTES = 1024 * 1024  # 1 MiB streaming download/hash chunks (S1)


def get_runner_lock_filename() -> str:
    """Import ``RUNNER_LOCK_FILENAME`` from C3 ``scripts.r33_colab.runner`` when installed (F1)."""
    try:
        runner_mod = importlib.import_module("scripts.r33_colab.runner")
        lock_name = getattr(runner_mod, "RUNNER_LOCK_FILENAME", None)
        if isinstance(lock_name, str) and lock_name.strip():
            return lock_name.strip()
    except Exception:
        pass
    return DEFAULT_RUNNER_LOCK_FILENAME


class SessionStopUnverifiedError(RuntimeError):
    """Raised by ``stop_session`` when a Public API VM is not confirmed gone (may still burn CU)."""


class RunnerLockProbeError(RuntimeError):
    """Fail-closed error raised when probing C3's exclusive runner lock fails (e.g. EACCES/ELOOP)."""


class ConfirmedWorkerNotStartedError(RuntimeError):
    """Raised when detached worker spawn is positively confirmed to have failed before any OS process started."""


@dataclass(frozen=True)
class PreparedC3Session:
    """Pre-launch session files written before committing grant consumption (Card #1042 SA Ruling #2 & #3)."""

    session_id: str
    run_key: str
    session_dir: Path
    job_spec_path: Path
    status_path: Path
    receipt_path: Path
    log_path: Path
    initial_status: dict[str, Any]


def cleanup_run_stage_inputs(runs_root: Path, run_key: str) -> bool:
    """Best-effort cleanup of large ``<runs_root>/<run_key>/stage/inputs`` cache after run settlement.

    Preserves ``status.json``, ``stage_items_manifest.json``, ``job_spec.json``, ``run.json``,
    ``session_state.json``, and audit receipts under ``<runs_root>/<run_key>/`` (Wei 2026-12-18 AQ).
    Returns True if the ``stage/inputs`` directory existed and was removed.
    """
    clean_key = str(run_key or "").strip()
    if not clean_key or "/" in clean_key or "\\" in clean_key or clean_key in {".", ".."}:
        return False
    root_resolved = Path(runs_root).resolve()
    inputs_dir = root_resolved / clean_key / "stage" / "inputs"
    try:
        if not inputs_dir.resolve().is_relative_to(root_resolved):
            return False
    except OSError:
        return False
    if inputs_dir.is_symlink() or not inputs_dir.is_dir():
        return False
    shutil.rmtree(inputs_dir, ignore_errors=True)
    return not inputs_dir.exists()


def is_runner_lock_held(
    runs_root: Path,
    *,
    lock_filename: str | None = None,
) -> bool:
    """Probe C3's exclusive ``fcntl.flock`` on ``<runs_root>/<RUNNER_LOCK_FILENAME>`` without blocking (F1/S1).

    Opens the lock file with ``O_CREAT|O_RDWR|O_NOFOLLOW`` (0600), tests ``LOCK_EX|LOCK_NB``, and
    immediately unlocks and closes if acquired. Returns True iff another process holds the lock.
    Raises ``RunnerLockProbeError`` (fail-closed) on unexpected ``OSError`` (e.g. EACCES/ELOOP)
    so preflight never silently proceeds and consumes Wei's TOTP.
    """
    lock_dir = Path(runs_root)
    if not lock_dir.is_dir():
        return False
    lock_name = str(lock_filename or get_runner_lock_filename()).strip()
    lock_path = lock_dir / lock_name
    open_flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    fd: int | None = None
    try:
        fd = os.open(str(lock_path), open_flags, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) or isinstance(
                exc, BlockingIOError
            ):
                return True
            raise RunnerLockProbeError(f"runner_lock_probe_failed:errno={exc.errno}") from exc
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        return False
    except RunnerLockProbeError:
        raise
    except OSError as exc:
        raise RunnerLockProbeError(f"runner_lock_probe_failed:errno={exc.errno}") from exc
    finally:
        if fd is not None:
            os.close(fd)

C3_GRANT_KIND_MAP: dict[str, Literal["initial", "resume"]] = {
    "go": "initial",
    "resume": "resume",
}

_SAFE_SESSION_TOKEN_RE = re.compile(r"[^a-z0-9-]+")
_COHORT_PATH_SEGMENT_RE = re.compile(r"(?:^|/)(?:oof_cohorts|cohorts)/([^/]+)(?:/|$)")
_COLAB_USAGE_BALANCE_RE = re.compile(
    r"Current balance:\s*([0-9]+(?:\.[0-9]+)?)\s*compute units",
    re.IGNORECASE,
)


def extract_cohort_from_path(path: str) -> str | None:
    """Return cohort segment embedded in a cohort-scoped GCS/relative path, if any."""
    normalized = str(path or "").strip().replace("\\", "/")
    match = _COHORT_PATH_SEGMENT_RE.search(normalized)
    if not match:
        return None
    return match.group(1).strip() or None


def path_matches_cohort(path: str, expected_cohort_id: str) -> bool:
    """Return False if ``path`` embeds a cohort segment belonging to a different cohort."""
    embedded = extract_cohort_from_path(path)
    if embedded is None:
        return True
    return embedded == str(expected_cohort_id or "").strip()


@dataclass(frozen=True)
class PlannedStageObject:
    """One GCS input object planned for Mac-side staging and SHA-256 verification."""

    gcs_path: str
    rel_path: str
    category: str
    cohort_id: str


def _normalize_rel_gcs_path(raw: str) -> str:
    cleaned = str(raw or "").strip().replace("\\", "/").lstrip("/")
    if not cleaned or cleaned.startswith("../") or "/../" in cleaned or cleaned.endswith("/..") or cleaned == "..":
        raise ValueError(f"invalid_stage_path:{raw!r}")
    return cleaned


def _path_under_prefix(rel_path: str, prefix: str) -> bool:
    norm_rel = str(rel_path or "").strip("/")
    norm_prefix = str(prefix or "").strip("/")
    if not norm_prefix:
        return True
    return norm_rel == norm_prefix or norm_rel.startswith(f"{norm_prefix}/")


def _resolve_capture_parquet_path(
    name_or_path: str,
    capture_root: str,
    gcs_store: Any,
) -> str | None:
    cleaned = str(name_or_path or "").strip().replace("\\", "/").lstrip("/")
    if not cleaned:
        return None
    if "/" in cleaned:
        if cleaned.startswith("./") and capture_root:
            cleaned = f"{capture_root}/{cleaned[2:]}"
        if gcs_store.exists(cleaned):
            return cleaned
        if capture_root and not _path_under_prefix(cleaned, capture_root):
            joined = f"{capture_root}/{cleaned}"
            if gcs_store.exists(joined):
                return joined
        return cleaned
    fname = cleaned if cleaned.endswith(".parquet") else f"{cleaned}.parquet"
    return f"{capture_root}/{fname}" if capture_root else fname


def _extract_capture_parquet_entries(
    cap_manifest_doc: Mapping[str, Any] | None,
    cap_entry: Mapping[str, Any] | None,
    capture_root: str,
    gcs_store: Any,
) -> list[str]:
    """Collect parquet paths referenced by a prep ``*_capture`` entry and its capture manifest (F2)."""
    candidates: list[str] = []

    def _add_candidate(raw: str) -> None:
        resolved = _resolve_capture_parquet_path(raw, capture_root, gcs_store)
        if resolved and resolved not in candidates:
            candidates.append(resolved)

    if isinstance(cap_entry, Mapping):
        entry_checksums = cap_entry.get("checksums")
        if isinstance(entry_checksums, Mapping):
            for key in sorted(entry_checksums.keys()):
                _add_candidate(str(key))

    if isinstance(cap_manifest_doc, Mapping):
        man_checksums = cap_manifest_doc.get("checksums")
        if isinstance(man_checksums, Mapping):
            for key in sorted(man_checksums.keys()):
                _add_candidate(str(key))

        man_fields = cap_manifest_doc.get("fields")
        if isinstance(man_fields, Mapping):
            for field_name in sorted(man_fields.keys()):
                field_meta = man_fields[field_name]
                if isinstance(field_meta, Mapping) and str(field_meta.get("path") or "").strip():
                    _add_candidate(str(field_meta["path"]))
                else:
                    _add_candidate(str(field_name))

        for list_key in ("files", "parquet_files", "outputs", "output_checksums"):
            raw_section = cap_manifest_doc.get(list_key)
            if isinstance(raw_section, Mapping):
                for key in sorted(raw_section.keys()):
                    val = raw_section[key]
                    if isinstance(val, Mapping) and str(val.get("path") or "").strip():
                        _add_candidate(str(val["path"]))
                    elif str(key).endswith(".parquet") or "/" not in str(key):
                        _add_candidate(str(key))
            elif isinstance(raw_section, (list, tuple)):
                for item in raw_section:
                    if isinstance(item, str) and item.strip():
                        _add_candidate(item)
                    elif isinstance(item, Mapping):
                        p = str(item.get("path") or item.get("gcs_path") or item.get("rel_path") or "").strip()
                        if p:
                            _add_candidate(p)

    return candidates


_MARKET_ARM_TO_BLOCKS: Mapping[str, tuple[str, ...]] = {
    "mkt0": (),
    "mkt9": ("history",),
    "mkt16": ("history", "capture_extra"),
    "mkt18": ("history", "capture_extra", "us_credit"),
    "mkt16o": ("history", "capture_extra", "official_flow"),
    "mkt18o": ("history", "capture_extra", "us_credit", "official_flow"),
}
_MARKET_ARM_SUFFIX_RE = re.compile(r"(?:^|_)(mkt(?:0|9|16o|18o|16|18))$", re.IGNORECASE)
_PRICE_MANIFEST_SUFFIX = "daily_price_full_vintage/manifest.json"
_OFFICIAL_FLOW_FOLDER = "institutional_amount_summary_full_vintage"
_US_QUOTE_REQUIRED_FIELDS: tuple[str, ...] = ("sox", "gspc", "vix", "dxy")
_US_CREDIT_REQUIRED_FIELDS: tuple[str, ...] = ("hyg", "iei")


def _extract_gcs_rel_from_uri(uri: Any) -> str | None:
    text = str(uri or "").strip()
    if not text:
        return None
    if text.startswith("gs://"):
        parts = text.split("/", 3)
        if len(parts) < 4 or not parts[3].strip():
            return None
        return parts[3].strip().lstrip("/")
    return text.lstrip("/")


def _load_market_arm_blocks_map() -> dict[str, tuple[str, ...]]:
    """Load arm -> required market blocks from repo contract JSON with static fallback."""
    out = dict(_MARKET_ARM_TO_BLOCKS)
    try:
        contract_path = Path(__file__).resolve().parents[3] / "data" / "feature_registry" / "market_conditioner_contract_v1.json"
        if contract_path.is_file():
            doc = json.loads(contract_path.read_text(encoding="utf-8"))
            feat_block = {
                str(row.get("feature_id")): str(row.get("block"))
                for row in (doc.get("features") or ())
                if isinstance(row, Mapping) and row.get("status") == "available" and row.get("feature_id") and row.get("block")
            }
            for arm_name, spec in (doc.get("arms") or {}).items():
                if not isinstance(spec, Mapping):
                    continue
                blocks = tuple(
                    sorted({feat_block[f] for f in (spec.get("add") or ()) if f in feat_block})
                )
                out[str(arm_name).lower()] = blocks
    except Exception:
        pass
    return out


def _resolve_required_market_blocks(request: ExternalRequest) -> tuple[str, ...]:
    """Derive required market_conditioner blocks (history/capture_extra/us_credit/official_flow) from request & roster."""
    payload = request.payload if isinstance(request.payload, Mapping) else {}
    tokens: list[str] = []

    def _extend_tokens(raw: Any) -> None:
        if isinstance(raw, (list, tuple, set)):
            for item in raw:
                tok = str(item or "").strip()
                if tok and tok not in tokens:
                    tokens.append(tok)

    # Load canonical challenger slot/base maps from ml-controller when available.
    # Fail closed: a roster import error must stop planning, never shrink the market file list.
    ctrl_root = str(Path(__file__).resolve().parents[3] / "ml-controller")
    if ctrl_root not in sys.path:
        sys.path.insert(0, ctrl_root)
    from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_RETIRED_CHALLENGER_SLOTS
    from services.formal_feature_contract import R33_PROFILE

    slots_map = dict(R33_CHALLENGER_SLOTS)
    retired_slots = set(R33_RETIRED_CHALLENGER_SLOTS)
    r33_profile = str(R33_PROFILE)

    if request.request_kind == "oof":
        _extend_tokens(payload.get("models"))
        _extend_tokens(payload.get("model_set"))
        _extend_tokens(request.candidate_models)
        if payload.get("challenger_models_disabled") is not True:
            explicit_ch = payload.get("challenger_models")
            if not explicit_ch:
                explicit_ch = payload.get("challengers")
            if isinstance(explicit_ch, (list, tuple)) and explicit_ch:
                _extend_tokens(explicit_ch)
            elif str(payload.get("model_profile_schema_version") or "").strip() == r33_profile:
                # Controller-generated R33 OOF requests omit challenger_models -> all active R33 lifecycle slots run!
                for slot, name in sorted(slots_map.items()):
                    if slot not in retired_slots:
                        _extend_tokens([name])
    else:
        contract = payload.get("release_training_contract")
        if isinstance(contract, Mapping):
            _extend_tokens(contract.get("models"))
        _extend_tokens(payload.get("promotion_eligible_models"))
        _extend_tokens(payload.get("models"))
        _extend_tokens(request.candidate_models)

    arm_blocks_map = _load_market_arm_blocks_map()
    needed_blocks: set[str] = set()
    for tok in tokens:
        canonical = slots_map.get(tok, tok)
        match = _MARKET_ARM_SUFFIX_RE.search(canonical)
        if not match:
            match = _MARKET_ARM_SUFFIX_RE.search(tok)
        if match:
            arm = match.group(1).lower()
            needed_blocks.update(arm_blocks_map.get(arm, ()))
    return tuple(sorted(needed_blocks))


def _plan_market_conditioner_objects(
    *,
    manifest_doc: Mapping[str, Any],
    required_blocks: Sequence[str],
    gcs_store: Any,
    add_obj: Callable[..., None],
    check_manifest_cohorts: Callable[[Mapping[str, Any]], None],
    explicit_gcs_by_rel: Mapping[str, str],
    errors: list[str],
) -> None:
    """Plan every sealed market-conditioner object read by ``ml-service/app/market_conditioner.py``.

    Covers all 4 blocks (``history``, ``capture_extra``, ``us_credit``, ``official_flow``) so all
    6 arms (``mkt0/mkt9/mkt16/mkt18/mkt16o/mkt18o``) build cleanly with zero manual ``stage_items``.
    Fails closed (appending ``stage_items_gcs_missing``) whenever any required manifest or data
    file for a needed block is absent from GCS.
    """
    needed = set(required_blocks)
    if not needed:
        return

    def _add_market_file(rel_path: str) -> str | None:
        try:
            norm_rel = _normalize_rel_gcs_path(rel_path)
        except ValueError:
            errors.append("stage_items_gcs_missing")
            return None
        eff_gcs = explicit_gcs_by_rel.get(norm_rel, norm_rel)
        add_obj(eff_gcs, rel_path_raw=norm_rel, category="capture", counts_as_data=True)
        return eff_gcs

    price_cap = manifest_doc.get("price_capture")
    global_cap = manifest_doc.get("global_capture")
    inst_cap = manifest_doc.get("institutional_capture")

    price_manifest_raw = (
        str(price_cap.get("capture_manifest_path") or "").strip()
        if isinstance(price_cap, Mapping)
        else ""
    )
    if not price_manifest_raw:
        errors.append("stage_items_gcs_missing")
        return

    try:
        price_manifest_norm = _normalize_rel_gcs_path(price_manifest_raw)
    except ValueError:
        errors.append("stage_items_gcs_missing")
        return

    price_root = price_manifest_norm.rsplit("/", 1)[0] if "/" in price_manifest_norm else ""
    if not price_root:
        errors.append("stage_items_gcs_missing")
        return

    # Price capture manifest + close.parquet + optional daily_history.json snapshot.
    price_manifest_gcs = _add_market_file(price_manifest_norm)
    _add_market_file(f"{price_root}/close.parquet")
    has_daily_history = False
    if price_manifest_gcs and gcs_store.exists(price_manifest_gcs):
        price_doc = gcs_store.read_json(price_manifest_gcs)
        if isinstance(price_doc, Mapping):
            check_manifest_cohorts(price_doc)
            if str(price_doc.get("daily_history_sha256") or "").strip():
                has_daily_history = True
                _add_market_file(f"{price_root}/daily_history.json")
    else:
        errors.append("stage_items_gcs_missing")

    # Shared breadth manifest + per-day official_breadth/*.json (needed by history, capture_extra, us_credit, official_flow).
    breadth_rel = f"{price_root}/training_breadth.json"
    breadth_gcs = _add_market_file(breadth_rel)
    if isinstance(global_cap, Mapping):
        alt_breadth = str(global_cap.get("breadth_manifest_path") or "").strip()
        if alt_breadth and alt_breadth.lstrip("/") != breadth_rel:
            _add_market_file(alt_breadth)
    if breadth_gcs and gcs_store.exists(breadth_gcs):
        breadth_doc = gcs_store.read_json(breadth_gcs)
        if isinstance(breadth_doc, Mapping):
            check_manifest_cohorts(breadth_doc)
            b_sources = breadth_doc.get("sources")
            if not isinstance(b_sources, list) or not b_sources:
                errors.append("stage_items_gcs_missing")
            elif not has_daily_history and (needed & {"history", "capture_extra"}):
                for item in b_sources:
                    day = str(item.get("date") or "").strip() if isinstance(item, Mapping) else ""
                    if not day:
                        errors.append("stage_items_gcs_missing")
                    else:
                        _add_market_file(f"{price_root}/official_breadth/{day}.json")
        else:
            errors.append("stage_items_gcs_missing")
    else:
        errors.append("stage_items_gcs_missing")

    # Block: history (training_calendar + official_calendar/*.json + training_us_quotes + us_quotes/*.json + us_component parquet)
    if "history" in needed:
        cal_rel = f"{price_root}/training_calendar.json"
        cal_gcs = _add_market_file(cal_rel)
        if cal_gcs and gcs_store.exists(cal_gcs):
            cal_doc = gcs_store.read_json(cal_gcs)
            if isinstance(cal_doc, Mapping):
                check_manifest_cohorts(cal_doc)
                c_sources = cal_doc.get("sources")
                if not isinstance(c_sources, list) or not c_sources:
                    errors.append("stage_items_gcs_missing")
                elif not has_daily_history:
                    for item in c_sources:
                        if not isinstance(item, Mapping):
                            errors.append("stage_items_gcs_missing")
                            continue
                        market = str(item.get("market") or "").strip()
                        month = str(item.get("month") or "").strip()
                        if not market or not month:
                            errors.append("stage_items_gcs_missing")
                        else:
                            _add_market_file(f"{price_root}/official_calendar/{market}-{month}.json")
            else:
                errors.append("stage_items_gcs_missing")
        else:
            errors.append("stage_items_gcs_missing")

        us_q_rel = f"{price_root}/training_us_quotes.json"
        us_q_gcs = _add_market_file(us_q_rel)
        us_q_fields: list[str] = list(_US_QUOTE_REQUIRED_FIELDS)
        if us_q_gcs and gcs_store.exists(us_q_gcs):
            us_q_doc = gcs_store.read_json(us_q_gcs)
            if isinstance(us_q_doc, Mapping):
                check_manifest_cohorts(us_q_doc)
                q_sources = us_q_doc.get("sources")
                if isinstance(q_sources, Mapping):
                    for k in sorted(q_sources.keys()):
                        if str(k) not in us_q_fields:
                            us_q_fields.append(str(k))
            else:
                errors.append("stage_items_gcs_missing")
        else:
            errors.append("stage_items_gcs_missing")
        for field_name in us_q_fields:
            _add_market_file(f"{price_root}/us_quotes/{field_name}.json")

        us_comp = global_cap.get("us_component") if isinstance(global_cap, Mapping) else None
        us_rel = _extract_gcs_rel_from_uri(
            us_comp.get("gcs_uri") if isinstance(us_comp, Mapping) else None
        )
        if not us_rel:
            errors.append("stage_items_gcs_missing")
        else:
            _add_market_file(us_rel)

    # Block: capture_extra (institutional_capture manifest + foreign_net.parquet)
    if "capture_extra" in needed:
        inst_manifest_raw = (
            str(inst_cap.get("capture_manifest_path") or "").strip()
            if isinstance(inst_cap, Mapping)
            else ""
        )
        if not inst_manifest_raw:
            errors.append("stage_items_gcs_missing")
        else:
            try:
                inst_norm = _normalize_rel_gcs_path(inst_manifest_raw)
                inst_root = inst_norm.rsplit("/", 1)[0] if "/" in inst_norm else ""
                _add_market_file(inst_norm)
                if inst_root:
                    _add_market_file(f"{inst_root}/foreign_net.parquet")
                else:
                    errors.append("stage_items_gcs_missing")
            except ValueError:
                errors.append("stage_items_gcs_missing")

    # Block: us_credit (training_us_credit.json + us_credit/{hyg,iei}.json)
    if "us_credit" in needed:
        cred_rel = f"{price_root}/training_us_credit.json"
        cred_gcs = _add_market_file(cred_rel)
        cred_fields: list[str] = list(_US_CREDIT_REQUIRED_FIELDS)
        if cred_gcs and gcs_store.exists(cred_gcs):
            cred_doc = gcs_store.read_json(cred_gcs)
            if isinstance(cred_doc, Mapping):
                check_manifest_cohorts(cred_doc)
                cr_sources = cred_doc.get("sources")
                if isinstance(cr_sources, Mapping):
                    for k in sorted(cr_sources.keys()):
                        if str(k) not in cred_fields:
                            cred_fields.append(str(k))
            else:
                errors.append("stage_items_gcs_missing")
        else:
            errors.append("stage_items_gcs_missing")
        for field_name in cred_fields:
            _add_market_file(f"{price_root}/us_credit/{field_name}.json")

    # Block: official_flow (raw/institutional_amount_summary_full_vintage/{manifest.json,net_amount.parquet})
    if "official_flow" in needed:
        if not price_manifest_norm.endswith(_PRICE_MANIFEST_SUFFIX):
            errors.append("stage_items_gcs_missing")
        else:
            raw_root = price_manifest_norm[: -len(_PRICE_MANIFEST_SUFFIX)].rstrip("/")
            amount_root = (
                f"{raw_root}/{_OFFICIAL_FLOW_FOLDER}" if raw_root else _OFFICIAL_FLOW_FOLDER
            )
            _add_market_file(f"{amount_root}/manifest.json")
            _add_market_file(f"{amount_root}/net_amount.parquet")


def plan_stage_objects_for_request(
    request: ExternalRequest,
    gcs_store: Any | None,
) -> tuple[list[PlannedStageObject], list[str]]:
    """Derive and validate the cohort-bound stage list directly from ``request`` + GCS (F2 SA ruling).

    Covers (aligned with ``ml-service/modal_app.py:_walk_forward_prewarm_targets``,
    ``timexer_job.py``, and ``alstm_training.py``):
    - Request JSON (+ full-fit canonical alias)
    - Canonical prep manifest, ``output_checksums``, ``prep/*`` objects, and ``batch_count`` shards
    - TimeXer feature source: prep manifest ``source_checksums``, ``{source_gcs_prefix}/prep/immutable_receipt.json``,
      its ``output_checksums`` and ``feature_names_path`` (category ``prep_source``, never ``prep``)
    - Sequence manifests & shards from both request ``sequence_gcs_prefix`` (category ``sequence``)
      and any differing prep-manifest ``sequence_gcs_prefix`` (category ``prep_source``)
    - Every ``*_capture`` declaring ``capture_manifest_path`` plus its listed parquet files (category ``capture``)

    Fail-closed error codes (empty list means ready for TOTP / staging):
    - ``stage_items_manifest_missing`` / ``stage_gcs_store_missing``: no GCS store available
    - ``stage_items_cohort_mismatch``: payload, prep/sequence/source/capture prefix, manifest metadata,
      or any item references a cohort_id different from ``request.cohort_id``
    - ``stage_items_empty``: no prep/sequence/input stage items resolved for this request
    - ``stage_items_gcs_missing``: one or more planned objects do not exist in GCS
    """
    errors: list[str] = []
    if gcs_store is None:
        return [], ["stage_items_manifest_missing", "stage_gcs_store_missing"]

    expected_cohort = str(request.cohort_id or "").strip()
    if not expected_cohort:
        return [], ["stage_items_cohort_mismatch"]

    payload = request.payload if isinstance(request.payload, Mapping) else {}
    payload_cohort = str(payload.get("cohort_id") or "").strip()
    if payload_cohort and payload_cohort != expected_cohort:
        errors.append("stage_items_cohort_mismatch")

    try:
        req_rel_path = _normalize_rel_gcs_path(request.request_path)
    except ValueError:
        return [], ["stage_items_gcs_missing"]

    if not path_matches_cohort(req_rel_path, expected_cohort):
        errors.append("stage_items_cohort_mismatch")

    # Top-level prefixes recognized by C3 `_validate_stage_binding` rule 5:
    # ONLY items under these prefixes may carry category="prep" or category="sequence".
    top_prep_prefix = str(
        payload.get("prep_gcs_prefix")
        or (payload.get("gcs_prefix") if request.request_kind == "full_fit" else "")
        or ""
    ).strip().strip("/")
    top_seq_prefix = str(payload.get("sequence_gcs_prefix") or "").strip().strip("/")

    def _prep_category_for(path_str: str) -> str:
        return "prep" if (not top_prep_prefix or _path_under_prefix(path_str, top_prep_prefix)) else "prep_source"

    def _seq_category_for(path_str: str) -> str:
        return "sequence" if (not top_seq_prefix or _path_under_prefix(path_str, top_seq_prefix)) else "prep_source"

    planned_by_rel: dict[str, PlannedStageObject] = {}
    has_non_request_data_item = False

    def _add_obj(
        gcs_path_raw: str,
        *,
        rel_path_raw: str | None = None,
        category: str,
        item_cohort: str | None = None,
        counts_as_data: bool = True,
    ) -> None:
        nonlocal has_non_request_data_item
        try:
            g_path = _normalize_rel_gcs_path(gcs_path_raw)
            r_path = _normalize_rel_gcs_path(rel_path_raw if rel_path_raw is not None else g_path)
        except ValueError:
            errors.append("stage_items_gcs_missing")
            return
        eff_cohort = str(item_cohort or "").strip() or expected_cohort
        if eff_cohort != expected_cohort:
            errors.append("stage_items_cohort_mismatch")
        if not path_matches_cohort(g_path, expected_cohort) or not path_matches_cohort(r_path, expected_cohort):
            errors.append("stage_items_cohort_mismatch")
        if r_path not in planned_by_rel:
            planned_by_rel[r_path] = PlannedStageObject(
                gcs_path=g_path,
                rel_path=r_path,
                category=category,
                cohort_id=eff_cohort,
            )
        if counts_as_data:
            has_non_request_data_item = True

    def _check_manifest_cohorts(doc: Mapping[str, Any]) -> None:
        for cid_key in ("cohort_id", "source_cohort_id"):
            man_cid = str(doc.get(cid_key) or "").strip()
            if man_cid and man_cid != expected_cohort:
                errors.append("stage_items_cohort_mismatch")

    # 1. Request JSON itself (plus C2 canonical alias for full-fit if path is <cutoff>.<run_id>.request.json).
    _add_obj(req_rel_path, category="config", counts_as_data=False)
    if request.request_kind == "full_fit" and not req_rel_path.endswith("/full_fit_request.json"):
        _add_obj(
            req_rel_path,
            rel_path_raw=f"walk_forward/oof_cohorts/{expected_cohort}/full_fit_request.json",
            category="config",
            counts_as_data=False,
        )

    # 1b. Pre-scan explicit stage_items / stage_paths remappings (rel_path -> gcs_path)
    # so derived market-conditioner paths honor shadow remappings (e.g. shadow/<tag>/official_flow/*).
    explicit_gcs_by_rel: dict[str, str] = {}
    raw_explicit_entries = payload.get("stage_items")
    if raw_explicit_entries is None:
        raw_explicit_entries = payload.get("stage_paths")
    if isinstance(raw_explicit_entries, (list, tuple)):
        for entry in raw_explicit_entries:
            if isinstance(entry, Mapping):
                g_raw = str(entry.get("gcs_path") or entry.get("rel_path") or "").strip()
                r_raw = str(entry.get("rel_path") or g_raw).strip()
                if g_raw and r_raw:
                    try:
                        explicit_gcs_by_rel[_normalize_rel_gcs_path(r_raw)] = _normalize_rel_gcs_path(g_raw)
                    except ValueError:
                        pass

    required_market_blocks = _resolve_required_market_blocks(request)

    # 2. Prep prefixes from top-level request and per-window entries.
    prep_prefixes: list[str] = []
    for key in ("prep_gcs_prefix", "gcs_prefix"):
        val = str(payload.get(key) or "").strip().strip("/")
        if val and val not in prep_prefixes:
            prep_prefixes.append(val)
    for win in payload.get("windows") or ():
        if isinstance(win, Mapping):
            for key in ("source_prep_gcs_prefix", "prep_gcs_prefix"):
                val = str(win.get(key) or "").strip().strip("/")
                if val and val not in prep_prefixes:
                    prep_prefixes.append(val)

    explicit_prep_manifest_path = str(payload.get("prep_manifest_path") or "").strip().lstrip("/")
    prep_batch_count = max(0, int(payload.get("batch_count") or 0))
    manifest_seq_prefixes: list[str] = []

    for idx_prep, prep_prefix in enumerate(prep_prefixes):
        if not path_matches_cohort(prep_prefix, expected_cohort):
            errors.append("stage_items_cohort_mismatch")
        manifest_path = (
            explicit_prep_manifest_path
            if explicit_prep_manifest_path and idx_prep == 0
            else f"{prep_prefix}/prep/manifest.json"
        )
        if not gcs_store.exists(manifest_path):
            errors.append("stage_items_gcs_missing")
        else:
            _add_obj(manifest_path, category=_prep_category_for(manifest_path), counts_as_data=True)
            manifest_doc = gcs_store.read_json(manifest_path)
            if isinstance(manifest_doc, Mapping):
                _check_manifest_cohorts(manifest_doc)

                # 2a. Canonical output_checksums
                out_checksums = manifest_doc.get("output_checksums")
                if isinstance(out_checksums, Mapping):
                    for rel_key in sorted(out_checksums.keys()):
                        rk = str(rel_key)
                        _add_obj(rk, category=_prep_category_for(rk), counts_as_data=True)

                # 2b. F2: TimeXer feature source `source_checksums` (category="prep_source", never "prep")
                source_checksums = manifest_doc.get("source_checksums")
                if isinstance(source_checksums, Mapping):
                    for rel_key in sorted(source_checksums.keys()):
                        _add_obj(str(rel_key), category="prep_source", counts_as_data=True)

                # 2c. F2: `{source_gcs_prefix}/prep/immutable_receipt.json` + its `output_checksums`
                source_prefix = str(manifest_doc.get("source_gcs_prefix") or "").strip().strip("/")
                if source_prefix:
                    if not path_matches_cohort(source_prefix, expected_cohort):
                        errors.append("stage_items_cohort_mismatch")
                    receipt_path = f"{source_prefix}/prep/immutable_receipt.json"
                    _add_obj(receipt_path, category="prep_source", counts_as_data=True)
                    if gcs_store.exists(receipt_path):
                        receipt_doc = gcs_store.read_json(receipt_path)
                        if isinstance(receipt_doc, Mapping):
                            _check_manifest_cohorts(receipt_doc)
                            rec_outs = receipt_doc.get("output_checksums")
                            if isinstance(rec_outs, Mapping):
                                for rel_key in sorted(rec_outs.keys()):
                                    _add_obj(str(rel_key), category="prep_source", counts_as_data=True)
                            fn_path = str(receipt_doc.get("feature_names_path") or "").strip()
                            if fn_path:
                                _add_obj(fn_path, category="prep_source", counts_as_data=True)

                # 2d. F2: Prep manifest's own `sequence_gcs_prefix` (if different from request)
                man_seq_prefix = str(manifest_doc.get("sequence_gcs_prefix") or "").strip().strip("/")
                if man_seq_prefix and man_seq_prefix not in manifest_seq_prefixes:
                    manifest_seq_prefixes.append(man_seq_prefix)

                # 2e. F2: Every `*_capture` declaring `capture_manifest_path` + listed parquets (category="capture")
                for cap_key in sorted(manifest_doc.keys()):
                    if not isinstance(cap_key, str) or not cap_key.endswith("_capture"):
                        continue
                    cap_val = manifest_doc.get(cap_key)
                    if not isinstance(cap_val, Mapping):
                        continue
                    cap_manifest_raw = str(cap_val.get("capture_manifest_path") or "").strip()
                    if cap_manifest_raw:
                        _add_obj(cap_manifest_raw, category="capture", counts_as_data=True)
                        try:
                            cap_norm = _normalize_rel_gcs_path(cap_manifest_raw)
                        except ValueError:
                            cap_norm = ""
                        if cap_norm:
                            cap_root = cap_norm.rsplit("/", 1)[0] if "/" in cap_norm else ""
                            cap_doc: Mapping[str, Any] | None = None
                            if gcs_store.exists(cap_norm):
                                loaded_cap = gcs_store.read_json(cap_norm)
                                if isinstance(loaded_cap, Mapping):
                                    _check_manifest_cohorts(loaded_cap)
                                    cap_doc = loaded_cap
                            for pq_path in _extract_capture_parquet_entries(
                                cap_doc, cap_val, cap_root, gcs_store
                            ):
                                _add_obj(pq_path, category="capture", counts_as_data=True)
                    breadth_path = str(cap_val.get("breadth_manifest_path") or "").strip()
                    if breadth_path and gcs_store.exists(breadth_path):
                        _add_obj(breadth_path, category="capture", counts_as_data=True)

                # 2f. Card #1066 Item 2: Market-conditioner blocks (history, capture_extra, us_credit, official_flow)
                # derived strictly from request & roster so all 6 arms build cleanly without manual stage_items.
                if idx_prep == 0 and required_market_blocks:
                    _plan_market_conditioner_objects(
                        manifest_doc=manifest_doc,
                        required_blocks=required_market_blocks,
                        gcs_store=gcs_store,
                        add_obj=_add_obj,
                        check_manifest_cohorts=_check_manifest_cohorts,
                        explicit_gcs_by_rel=explicit_gcs_by_rel,
                        errors=errors,
                    )

        if idx_prep == 0:
            # Required prep metadata read by training & sequence runtimes (Card #1066 CR r1 Suggestion 1):
            # explicitly require both so preflight blocks BEFORE boot if either is missing from GCS.
            for required_prep_meta in ("feature_names.json", "symbol_market.json"):
                meta_path = f"{prep_prefix}/prep/{required_prep_meta}"
                _add_obj(meta_path, category=_prep_category_for(meta_path), counts_as_data=True)
        for obj_path in gcs_store.list_paths(f"{prep_prefix}/prep/"):
            if obj_path.endswith("/"):
                continue
            _add_obj(obj_path, category=_prep_category_for(obj_path), counts_as_data=True)
        if idx_prep == 0 and prep_batch_count > 0:
            for b_idx in range(prep_batch_count):
                b_path = f"{prep_prefix}/prep/batch_{b_idx}.npz"
                _add_obj(b_path, category=_prep_category_for(b_path), counts_as_data=True)

    # 3. Sequence prefixes from top-level request, per-window entries, and prep manifest (F2).
    seq_prefixes: list[str] = []
    if top_seq_prefix:
        seq_prefixes.append(top_seq_prefix)
    for win in payload.get("windows") or ():
        if isinstance(win, Mapping):
            for key in ("source_sequence_gcs_prefix", "sequence_gcs_prefix"):
                val = str(win.get(key) or "").strip().strip("/")
                if val and val not in seq_prefixes:
                    seq_prefixes.append(val)
    for man_seq_prefix in manifest_seq_prefixes:
        if man_seq_prefix not in seq_prefixes:
            seq_prefixes.append(man_seq_prefix)

    explicit_seq_manifest_path = str(payload.get("sequence_manifest_path") or "").strip().lstrip("/")
    seq_batch_count = max(0, int(payload.get("sequence_batch_count") or 0))

    for idx_seq, seq_prefix in enumerate(seq_prefixes):
        if not path_matches_cohort(seq_prefix, expected_cohort):
            errors.append("stage_items_cohort_mismatch")
        seq_manifest_path = (
            explicit_seq_manifest_path
            if explicit_seq_manifest_path and idx_seq == 0
            else f"{seq_prefix}/prep/sequence_manifest.json"
        )
        if not gcs_store.exists(seq_manifest_path):
            errors.append("stage_items_gcs_missing")
        else:
            _add_obj(seq_manifest_path, category=_seq_category_for(seq_manifest_path), counts_as_data=True)
            seq_doc = gcs_store.read_json(seq_manifest_path)
            if isinstance(seq_doc, Mapping):
                _check_manifest_cohorts(seq_doc)
                seq_outs = seq_doc.get("output_checksums")
                if isinstance(seq_outs, Mapping):
                    for rel_key in sorted(seq_outs.keys()):
                        rk = str(rel_key)
                        _add_obj(rk, category=_seq_category_for(rk), counts_as_data=True)
        for obj_path in gcs_store.list_paths(f"{seq_prefix}/prep/"):
            if obj_path.endswith("/"):
                continue
            _add_obj(obj_path, category=_seq_category_for(obj_path), counts_as_data=True)
        if seq_batch_count > 0:
            for b_idx in range(seq_batch_count):
                b_path = f"{seq_prefix}/prep/batch_{b_idx}.npz"
                _add_obj(b_path, category=_seq_category_for(b_path), counts_as_data=True)

    # 4. Optional explicit auxiliary paths in request payload.
    for opt_key, cat in (("feature_pool_path", "config"), ("resume_manifest_path", "resume")):
        opt_val = str(payload.get(opt_key) or "").strip()
        if opt_val:
            _add_obj(opt_val, category=cat, counts_as_data=True)

    # 5. Optional explicit stage_items / stage_paths list in request payload.
    explicit_entries = payload.get("stage_items")
    if explicit_entries is None:
        explicit_entries = payload.get("stage_paths")
    if isinstance(explicit_entries, (list, tuple)):
        for entry in explicit_entries:
            if isinstance(entry, str) and entry.strip():
                _add_obj(entry.strip(), category="input", counts_as_data=True)
            elif isinstance(entry, Mapping):
                g_raw = str(entry.get("gcs_path") or entry.get("rel_path") or "").strip()
                r_raw = str(entry.get("rel_path") or g_raw).strip()
                if g_raw:
                    _add_obj(
                        g_raw,
                        rel_path_raw=r_raw,
                        category=str(entry.get("category") or "input"),
                        item_cohort=str(entry.get("cohort_id") or "").strip() or None,
                        counts_as_data=True,
                    )

    planned = [planned_by_rel[k] for k in sorted(planned_by_rel.keys())]
    if not has_non_request_data_item or not planned:
        errors.append("stage_items_empty")

    for obj in planned:
        if not gcs_store.exists(obj.gcs_path):
            errors.append("stage_items_gcs_missing")

    return planned, list(dict.fromkeys(errors))


def map_poller_grant_to_c3_grant_dict(grant: AuthorizationGrant) -> dict[str, Any]:
    """Convert C7 ``AuthorizationGrant`` to C3 ``AuthGrant`` constructor kwargs (SPEC §9)."""
    if grant.action not in C3_GRANT_KIND_MAP:
        raise ValueError(f"unsupported_grant_action:{grant.action!r}")
    return {
        "grant_id": str(grant.grant_id),
        "run_key": str(grant.run_key),
        "request_sha256": str(grant.request_sha256),
        "authorized_by": str(grant.author_login),
        "authorized_at": str(grant.authorized_at),
        "grant_kind": C3_GRANT_KIND_MAP[grant.action],
    }


def normalize_boot_backend(raw: Any) -> str:
    """Validate and normalize poller boot_backend ('cli' or 'public_api'; default 'cli')."""
    val = str(raw or DEFAULT_BOOT_BACKEND).strip().lower()
    if val not in VALID_BOOT_BACKENDS:
        raise ValueError(f"invalid_boot_backend:{raw!r}:expected_one_of_{VALID_BOOT_BACKENDS}")
    return val


def normalize_gpu_type(raw: Any) -> str:
    """Validate and normalize poller target gpu_type ('A100' or 'L4'; default 'A100')."""
    val = str(raw or DEFAULT_GPU_TYPE).strip().upper()
    if val not in VALID_GPU_TYPES:
        raise ValueError(f"invalid_gpu_type:{raw!r}:expected_one_of_{VALID_GPU_TYPES}")
    return val


def map_c3_status_to_poller_state(c3_status: str) -> RunnerState:
    """Map C3 ``RunResult.status`` to C7 ``RunnerState`` (fail-closed on unknown)."""
    normalized = str(c3_status or "").strip().lower()
    if normalized == "completed":
        return "completed"
    if normalized in {"session_lost", "killed_max_wall"}:
        return "interrupted"
    if normalized in {"failed", "stopped_cu_cap", "l4_unavailable_6h", "gpu_unavailable"}:
        return "failed"
    return "failed"


def build_c3_session_name(request: ExternalRequest, grant: AuthorizationGrant) -> str:
    """Build a deterministic, CLI-safe Colab session name unique to this grant."""
    kind_slug = "oof" if request.request_kind == "oof" else "ff"
    cohort_clean = _SAFE_SESSION_TOKEN_RE.sub("-", request.cohort_id.lower()).strip("-")
    cohort_tail = cohort_clean[-18:].strip("-") or "cohort"
    grant_clean = _SAFE_SESSION_TOKEN_RE.sub("", grant.grant_id.lower())
    grant_tail = grant_clean[-10:] or "grant"
    return f"r33-{kind_slug}-{cohort_tail}-{grant_tail}"


def resolve_colab_bin(
    colab_bin: str = "colab",
    *,
    home_dir: Path | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
) -> str | None:
    """Resolve executable path for ``colab`` CLI, checking ``PATH`` and ``~/.local/bin/colab``."""
    raw = str(colab_bin or "").strip()
    if not raw:
        return None
    if "/" in raw or "\\" in raw or raw.startswith("~"):
        candidate = Path(raw).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
        return None
    found = which_fn(raw)
    if found:
        return found
    if raw == "colab":
        fallback = (home_dir or Path.home()) / ".local" / "bin" / "colab"
        if fallback.is_file() and os.access(fallback, os.X_OK):
            return str(fallback)
    return None


def atomic_write_json_0600(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically write JSON with 0600 permissions (temp file + fsync + os.replace)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(dict(payload), sort_keys=True, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=".r33_c3_adapter_",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _default_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def default_pid_start_time(pid: int) -> str | None:
    """Return normalized OS process start timestamp via ``ps -o lstart= -p <pid>``."""
    if pid <= 0:
        return None
    try:
        proc = subprocess.run(
            ["ps", "-o", "lstart=", "-p", str(int(pid))],
            capture_output=True,
            env={**os.environ, "LC_ALL": "C", "TZ": "UTC"},  # caller locale/TZ must not change identity
            text=True,
            check=False,
            timeout=5.0,
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    normalized = " ".join((proc.stdout or "").strip().split())
    return normalized or None


def _utc_now(now_fn: Callable[[], datetime] | None = None) -> datetime:
    return (now_fn() if now_fn is not None else datetime.now(timezone.utc)).astimezone(timezone.utc)


def _utc_now_iso(now_fn: Callable[[], datetime] | None = None) -> str:
    return _utc_now(now_fn).isoformat()


def _parse_iso_utc(raw: Any) -> datetime | None:
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _extract_request_models_hint(request: ExternalRequest) -> dict[str, Any]:
    """Extract non-secret model-list fields from ``ExternalRequest`` for C3 resume matching (S2)."""
    payload = request.payload if isinstance(request.payload, Mapping) else {}
    hint: dict[str, Any] = {}
    for key in ("expected_models", "required_models", "models", "challenger_slots", "challengers"):
        val = payload.get(key)
        if isinstance(val, (list, tuple)) and val:
            cleaned = [str(item).strip() for item in val if str(item or "").strip()]
            if cleaned:
                hint[key] = cleaned
    if "challengers" not in hint and "challenger_slots" not in hint:
        alt_challengers = payload.get("challenger_models")
        if isinstance(alt_challengers, (list, tuple)) and alt_challengers:
            cleaned = [str(item).strip() for item in alt_challengers if str(item or "").strip()]
            if cleaned:
                hint["challengers"] = cleaned
    if not hint and request.candidate_models:
        hint["expected_models"] = [str(m).strip() for m in request.candidate_models if str(m or "").strip()]
    return hint


@dataclass(frozen=True)
class C3AdapterConfig:
    """Non-secret configuration for launching C3 ``R33ColabRunner`` as a detached worker."""

    runs_root: Path
    repo_root: Path
    lock_receipt_path: Path | None = None
    lock_sha256: str = ""
    shim_sha256: str = ""
    producer_source_sha: str = ""
    stage_oof: str = "monthly_oof"
    stage_full_fit: str = "monthly_full_fit"
    keychain_service: str = DEFAULT_KEYCHAIN_SERVICE
    bucket_keychain_account: str = DEFAULT_BUCKET_NAME_ACCOUNT
    keychain_path: Path | None = None
    secrets_config_path: Path | None = None
    expected_user: str | None = None
    forbidden_users: tuple[str, ...] = ()
    enforce_isolation: bool = False
    state_path: Path | None = None
    config_path: Path | None = None
    python_bin: str = sys.executable
    gh_bin: str = "gh"
    board_repo: str = "AngusRepo/stockvision-board"
    colab_bin: str = "colab"
    worker_module: str = "scripts.r33_colab.poller.c3_worker"
    worker_stale_timeout_seconds: float = DEFAULT_WORKER_STALE_TIMEOUT_SECONDS
    worker_heartbeat_interval_seconds: float = DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS
    max_reconnect_attempts: int = DEFAULT_MAX_RECONNECT_ATTEMPTS
    terminate_grace_seconds: float = DEFAULT_TERMINATE_GRACE_SECONDS
    terminate_poll_interval_seconds: float = DEFAULT_TERMINATE_POLL_INTERVAL_SECONDS
    terminate_kill_verify_seconds: float = DEFAULT_TERMINATE_KILL_VERIFY_SECONDS
    boot_backend: str = DEFAULT_BOOT_BACKEND
    gpu_type: str = DEFAULT_GPU_TYPE
    boot_attempts_ledger: Path | None = None
    shared_boot_group: str | None = None
    public_api_max_runtime_s: int | None = None
    public_api_session_cu_cap: float | None = None
    gpu_wait_poll_interval_s: float = DEFAULT_GPU_WAIT_POLL_INTERVAL_S
    gpu_wait_max_attempts: int = DEFAULT_GPU_WAIT_MAX_ATTEMPTS
    extra_runner_config: dict[str, Any] = field(default_factory=dict)

    def validate_preflight(
        self,
        *,
        producer_source_sha: str | None = None,
        require_producer_source_sha: bool = True,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
    ) -> list[str]:
        """Return list of non-secret preflight configuration errors (empty means ready)."""
        errors: list[str] = []
        if str(self.boot_backend or "").strip().lower() not in VALID_BOOT_BACKENDS:
            errors.append(f"invalid_boot_backend:{self.boot_backend}")
        if str(self.gpu_type or "").strip().upper() not in VALID_GPU_TYPES:
            errors.append(f"invalid_gpu_type:{self.gpu_type}")
        if self.public_api_max_runtime_s is not None:
            try:
                max_rt = int(self.public_api_max_runtime_s)
                if max_rt <= 0 or max_rt > HARD_PUBLIC_API_MAX_RUNTIME_S:
                    errors.append(f"invalid_public_api_max_runtime_s:{self.public_api_max_runtime_s}")
            except (TypeError, ValueError):
                errors.append(f"invalid_public_api_max_runtime_s:{self.public_api_max_runtime_s}")
        if str(self.boot_backend or "").strip().lower() == "public_api":
            errors.extend(self._public_api_preflight_errors())
        if self.boot_attempts_ledger is not None:
            errors.extend(
                validate_shared_boot_ledger_permissions(
                    Path(self.boot_attempts_ledger),
                    expected_group=self.shared_boot_group,
                )
            )
        if self.lock_receipt_path is None:
            errors.append("lock_receipt_path_missing")
        elif not Path(self.lock_receipt_path).is_file():
            errors.append("lock_receipt_file_not_found")
        if not str(self.lock_sha256 or "").strip():
            errors.append("lock_sha256_missing")
        else:
            errors.extend(self._venv_lock_and_setup_preflight_errors())
        if not str(self.shim_sha256 or "").strip():
            errors.append("shim_sha256_missing")
        if require_producer_source_sha:
            eff_producer_sha = str(
                (producer_source_sha if producer_source_sha is not None else self.producer_source_sha)
                or self.producer_source_sha
                or ""
            ).strip()
            if not eff_producer_sha:
                errors.append("producer_source_sha_missing")
        if resolve_colab_bin(self.colab_bin, home_dir=home_dir, which_fn=which_fn) is None:
            errors.append("colab_bin_not_found")
        return errors


    def _venv_lock_and_setup_preflight_errors(self) -> list[str]:
        """Card #1040: Verify pinned lock file exists, matches `lock_sha256`, and venv setup command can be built."""
        errors: list[str] = []
        runner_mod = importlib.import_module("scripts.r33_colab.runner.runner")
        transport_mod = importlib.import_module("scripts.r33_colab.runner.transport")
        extra_cfg = self.extra_runner_config if isinstance(self.extra_runner_config, Mapping) else {}

        raw_lock_path = extra_cfg.get("venv_lock_path")
        lock_path = (
            Path(raw_lock_path)
            if raw_lock_path is not None and str(raw_lock_path).strip()
            else runner_mod.resolve_default_venv_lock_path(self.repo_root)
        )
        want_sha = str(self.lock_sha256 or "").strip().lower().removeprefix("sha256:")
        if not lock_path.is_file():
            errors.append("venv_lock_file_not_found")
        else:
            actual_sha = transport_mod.sha256_file(lock_path)
            if actual_sha != want_sha:
                errors.append("venv_lock_sha256_mismatch")

        if "venv_setup_command" in extra_cfg and extra_cfg["venv_setup_command"] is not None:
            setup_cmd = tuple(extra_cfg["venv_setup_command"])
            if not setup_cmd and not extra_cfg.get("venv_python_path"):
                errors.append("venv_setup_command_missing")
        else:
            remote_root = str(extra_cfg.get("remote_root") or "/content/r33_colab")
            try:
                cmd = runner_mod.build_default_venv_setup_command(
                    remote_root=remote_root,
                    lock_sha256=self.lock_sha256,
                )
                if not cmd:
                    errors.append("venv_setup_command_missing")
            except Exception:
                errors.append("venv_setup_command_invalid")
        return errors

    def _public_api_preflight_errors(self) -> list[str]:
        """Fail closed BEFORE TOTP on settings that would split the ledger or fail in the worker."""
        errors: list[str] = []
        if self.boot_attempts_ledger is None:
            errors.append("public_api_boot_attempts_ledger_required")
        runner_mod = importlib.import_module("scripts.r33_colab.runner.runner")
        eff_gpu = normalize_gpu_type(self.gpu_type)
        hard_cap = float(runner_mod.HARD_PUBLIC_API_SESSION_CU_CAP)
        cap = (
            float(self.public_api_session_cu_cap)
            if self.public_api_session_cu_cap is not None
            else float(runner_mod.DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU[eff_gpu])
        )
        if not 0.0 < cap <= hard_cap:
            errors.append(f"invalid_public_api_session_cu_cap:{cap}:hard_cap={hard_cap}")
        # Card #1040: Use actual target GPU CU/h burn rate (not fixed L4 rate) to verify session cap covers max runtime.
        runtime_h = float(self.public_api_max_runtime_s or runner_mod.DEFAULT_PUBLIC_API_MAX_RUNTIME_S) / 3600.0
        gpu_rate = float(runner_mod.resolve_gpu_cu_per_hour(eff_gpu))
        min_cu = runtime_h * gpu_rate
        if cap < min_cu:
            errors.append(
                f"public_api_session_cu_cap_below_runtime:cap={cap}:min_cu={round(min_cu, 2)}:gpu_type={eff_gpu}"
            )
        return errors


PopenFn = Callable[..., Any]
PidAliveFn = Callable[[int], bool]
PidStartTimeFn = Callable[[int], str | None]
CommandRunnerFn = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]


def _default_usage_runner(
    cmd: Sequence[str],
    timeout_s: float,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(cmd),
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_s,
    )


class DetachedC3RunnerAdapter:
    """Non-blocking ``RunnerClient`` that spawns C3 ``R33ColabRunner`` in a detached process."""

    def __init__(
        self,
        config: C3AdapterConfig,
        *,
        gcs_store: Any | None = None,
        bucket_names: Sequence[str] = (),
        popen_fn: PopenFn = subprocess.Popen,
        pid_alive_fn: PidAliveFn = _default_pid_alive,
        pid_start_time_fn: PidStartTimeFn | None = None,
        now_fn: Callable[[], datetime] | None = None,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
        command_runner: CommandRunnerFn = _default_usage_runner,
        kill_pid_fn: Callable[[int, int], None] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._config = config
        self._gcs_store = gcs_store
        self._bucket_names = tuple(b for b in bucket_names if b)
        self._popen = popen_fn
        self._pid_alive = pid_alive_fn
        if pid_start_time_fn is not None:
            self._pid_start_time: PidStartTimeFn = pid_start_time_fn
            self._has_pid_start_time = True
        elif pid_alive_fn is _default_pid_alive:
            self._pid_start_time = default_pid_start_time
            self._has_pid_start_time = True
        else:
            # Test harness injected synthetic pid_alive_fn without pid_start_time_fn:
            # do not query real host `ps` for synthetic PIDs.
            self._pid_start_time = lambda _pid: None
            self._has_pid_start_time = False
        self._now_fn = now_fn
        self._which_fn = which_fn
        self._home_dir = home_dir
        self._command_runner = command_runner
        if kill_pid_fn is not None:
            self._kill_pid: Callable[[int, int], None] = kill_pid_fn
        elif pid_alive_fn is _default_pid_alive:
            self._kill_pid = os.kill
        else:
            # Synthetic test without kill_pid_fn: never signal real host PIDs.
            self._kill_pid = lambda _pid, _sig: None
        self._sleep = sleep_fn

    def _resolved_colab_bin(self) -> str:
        resolved = resolve_colab_bin(
            self._config.colab_bin,
            home_dir=self._home_dir,
            which_fn=self._which_fn,
        )
        return resolved or self._config.colab_bin

    def preflight_errors(self, request: ExternalRequest | None = None) -> list[str]:
        """Validate C3 config, colab CLI, F1 runner lock, F2 stage list, and F3/F4 isolation BEFORE TOTP."""
        req_sha = ""
        if request is not None and isinstance(request.payload, Mapping):
            req_sha = str(request.payload.get("producer_source_sha") or "").strip()
        eff_producer_sha = str(self._config.producer_source_sha or req_sha).strip()
        errors = self._config.validate_preflight(
            producer_source_sha=eff_producer_sha,
            require_producer_source_sha=True,
            which_fn=self._which_fn,
            home_dir=self._home_dir,
        )
        # F1/S1: Probe C3's exclusive runner lock BEFORE verifying/consuming Wei's TOTP.
        try:
            if is_runner_lock_held(self._config.runs_root):
                errors.append("runner_busy")
        except RunnerLockProbeError:
            errors.append("runner_lock_probe_failed")
        # Card #924 CR r2 F4: Block BEFORE verifying/consuming Wei's TOTP if ANY run under
        # `runs_root` has an unresolved `unconfirmed_vm`, so the confirmation card stays open
        # instead of burning TOTP and letting poller permanently mark the monthly run `failed`.
        runs_root_path = Path(self._config.runs_root)
        if runs_root_path.is_dir():
            try:
                children = sorted(runs_root_path.iterdir())
            except OSError:
                children = []
            for child in children:
                if not child.is_dir() or child.name.startswith("."):
                    continue
                state_path = child / "session_state.json"
                if not state_path.is_file():
                    continue
                try:
                    raw_state = read_verified_private_json(
                        state_path,
                        expected_mode=None,
                        forbid_group_other_write=True,
                        label="c3_preflight_session_state",
                    )
                except PrivateFileIsolationError:
                    errors.append(f"unconfirmed_vm_state_isolation_error:{child.name}")
                    continue
                except Exception:
                    continue
                if isinstance(raw_state, Mapping) and raw_state.get("unconfirmed_vm"):
                    blocking_key = str(raw_state.get("run_key") or child.name).strip() or child.name
                    errors.append(f"unconfirmed_vm_present:{blocking_key}")
        if request is not None:
            _, stage_errs = plan_stage_objects_for_request(request, self._gcs_store)
            errors.extend(stage_errs)
        if (
            self._config.enforce_isolation
            or self._config.expected_user
            or self._config.forbidden_users
            or self._config.keychain_path is not None
        ):
            errors.extend(
                validate_runtime_user_isolation(
                    expected_user=self._config.expected_user,
                    forbidden_users=self._config.forbidden_users,
                    reject_admin_user=True,
                    keychain_path=self._config.keychain_path,
                    state_path=self._config.state_path,
                    runs_root=self._config.runs_root,
                    repo_root=self._config.repo_root,
                    config_path=self._config.config_path,
                    secrets_config_path=self._config.secrets_config_path,
                    check_executables=bool(self._config.enforce_isolation),
                    python_executable=self._config.python_bin,
                    gh_bin=self._config.gh_bin,
                    colab_bin=self._config.colab_bin,
                    home_dir=self._home_dir,
                    which_fn=self._which_fn,
                )
            )
        return list(dict.fromkeys(errors))

    def _session_dir(self, run_key: str, session_id: str) -> Path:
        return Path(self._config.runs_root) / run_key / "poller_sessions" / session_id

    def _status_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "status.json"

    def _receipt_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "receipt.json"

    def _job_spec_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "job_spec.json"

    def _reconnect_job_spec_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "reconnect_job_spec.json"

    def _worker_log_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "worker.log"

    def _read_c3_session_state(self, run_key: str) -> dict[str, Any] | None:
        state_path = Path(self._config.runs_root) / run_key / "session_state.json"
        try:
            data = read_verified_private_json(
                state_path,
                expected_mode=None,
                forbid_group_other_write=True,
                label="c3_session_state",
            )
        except FileNotFoundError:
            return None
        except PrivateFileIsolationError:
            raise
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _read_c3_run_json(self, run_key: str) -> dict[str, Any] | None:
        run_json_path = Path(self._config.runs_root) / run_key / "run.json"
        try:
            data = read_verified_private_json(
                run_json_path,
                expected_mode=None,
                forbid_group_other_write=True,
                label="c3_run_json",
            )
        except FileNotFoundError:
            return None
        except PrivateFileIsolationError:
            raise
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _read_c3_cumulative_cu(self, run_key: str) -> float | None:
        data = self._read_c3_session_state(run_key)
        if data is None:
            return None
        raw = data.get("cumulative_cu")
        if raw is None:
            return None
        try:
            return float(raw)
        except (TypeError, ValueError):
            return None

    def _parse_alerts(self, data: Mapping[str, Any]) -> tuple[RunnerAlert, ...]:
        from .poller import RunnerAlert

        raw_alerts = data.get("alerts")
        if not isinstance(raw_alerts, list):
            return ()
        parsed: list[RunnerAlert] = []
        for idx, item in enumerate(raw_alerts, start=1):
            if not isinstance(item, Mapping):
                continue
            try:
                seq = int(item.get("seq", idx))
            except (TypeError, ValueError):
                seq = idx
            code = redact_sensitive_text(
                str(item.get("code") or "runner_alert"),
                bucket_names=self._bucket_names,
            )
            message = redact_sensitive_text(
                str(item.get("message") or ""),
                bucket_names=self._bucket_names,
            )
            session_name = redact_sensitive_text(
                str(item.get("session_name") or ""),
                bucket_names=self._bucket_names,
            )
            created_at = str(item.get("created_at") or "")
            parsed.append(
                RunnerAlert(
                    seq=seq,
                    code=code,
                    message=message,
                    session_name=session_name,
                    created_at=created_at,
                )
            )
        parsed.sort(key=lambda a: a.seq)
        return tuple(parsed)

    def _is_worker_alive(self, data: Mapping[str, Any]) -> tuple[bool, str]:
        """Check whether the detached worker is genuinely alive (defends against PID reuse)."""
        pid_raw = data.get("pid")
        pid = int(pid_raw) if isinstance(pid_raw, int) and not isinstance(pid_raw, bool) else None
        if pid is None or pid <= 0:
            return False, "pid_missing"
        if not self._pid_alive(pid):
            return False, "pid_not_alive"

        recorded_start = str(data.get("pid_started_at") or "").strip()
        if recorded_start:
            current_start = self._pid_start_time(pid)
            if not current_start or current_start != recorded_start:
                return False, "pid_reused_or_start_time_mismatch"

        hb_raw = data.get("worker_heartbeat_at") or data.get("updated_at")
        hb_dt = _parse_iso_utc(hb_raw)
        if hb_dt is not None and self._config.worker_stale_timeout_seconds > 0:
            age_s = (_utc_now(self._now_fn) - hb_dt).total_seconds()
            if age_s > float(self._config.worker_stale_timeout_seconds):
                return False, "worker_heartbeat_stale"

        return True, "alive"

    def _is_same_process_alive(self, pid: int, recorded_start: str) -> bool:
        """Return True iff ``pid`` is alive AND still the same process (not a reused PID)."""
        if pid <= 0 or not self._pid_alive(pid):
            return False
        if recorded_start:
            current_start = self._pid_start_time(pid)
            if not current_start or current_start != recorded_start:
                return False
        return True

    def _wait_until_exited(self, pid: int, recorded_start: str, timeout_seconds: float) -> bool:
        """Poll until ``pid`` exits (or PID start time changes). Returns True if confirmed exited."""
        if not self._is_same_process_alive(pid, recorded_start):
            return True
        max_wait = max(0.0, float(timeout_seconds))
        step = max(0.01, float(self._config.terminate_poll_interval_seconds))
        elapsed = 0.0
        while elapsed < max_wait:
            sleep_chunk = min(step, max_wait - elapsed)
            self._sleep(sleep_chunk)
            elapsed += sleep_chunk
            if not self._is_same_process_alive(pid, recorded_start):
                return True
        return not self._is_same_process_alive(pid, recorded_start)

    def _terminate_stale_worker(self, data: Mapping[str, Any]) -> tuple[bool, str]:
        """Verify PID + start time, then SIGTERM -> wait -> SIGKILL -> verify exited (F1).

        Returns ``(confirmed_exited, reason)``. Callers MUST NOT spawn a reconnect worker
        or ask for resume when ``confirmed_exited`` is False.
        """
        pid_raw = data.get("pid")
        pid = int(pid_raw) if isinstance(pid_raw, int) and not isinstance(pid_raw, bool) else None
        if pid is None or pid <= 0:
            return True, "pid_missing"
        if not self._pid_alive(pid):
            return True, "already_exited"

        recorded_start = str(data.get("pid_started_at") or "").strip()
        if recorded_start:
            current_start = self._pid_start_time(pid)
            if not current_start or current_start != recorded_start:
                # Old worker already exited and OS reused the PID; do NOT signal unrelated process.
                return True, "pid_reused_do_not_kill"
        elif self._has_pid_start_time:
            # Start-time tracking is active on this host, but status lacks pid_started_at:
            # refuse to signal an unverified PID and refuse to spawn a parallel C3 monitor.
            return False, "pid_identity_unverified"

        try:
            self._kill_pid(pid, signal.SIGTERM)
        except ProcessLookupError:
            return True, "already_exited"
        except OSError:
            return False, "sigterm_failed"

        if self._wait_until_exited(pid, recorded_start, self._config.terminate_grace_seconds):
            return True, "terminated_sigterm"

        # Re-verify identity before escalating to SIGKILL.
        if recorded_start:
            current_start = self._pid_start_time(pid)
            if not current_start or current_start != recorded_start:
                return True, "pid_reused_before_sigkill"

        try:
            self._kill_pid(pid, signal.SIGKILL)
        except ProcessLookupError:
            return True, "exited_before_sigkill"
        except OSError:
            return False, "sigkill_failed"

        if self._wait_until_exited(pid, recorded_start, self._config.terminate_kill_verify_seconds):
            return True, "terminated_sigkill"

        return False, "old_worker_still_alive"

    def _read_gcs_object_bytes(self, gcs_path: str) -> bytes:
        if self._gcs_store is None:
            raise RuntimeError("stage_gcs_store_missing")
        read_bytes_fn = getattr(self._gcs_store, "read_bytes", None)
        if callable(read_bytes_fn):
            raw = read_bytes_fn(gcs_path)
            if raw is None:
                raise FileNotFoundError(f"stage_gcs_object_missing:{gcs_path}")
            return bytes(raw)
        doc = self._gcs_store.read_json(gcs_path)
        if doc is None:
            raise FileNotFoundError(f"stage_gcs_object_missing:{gcs_path}")
        return json.dumps(doc, sort_keys=True).encode("utf-8")

    def _load_verified_prepared_stage_items(
        self,
        *,
        request: ExternalRequest,
        inputs_root: Path,
    ) -> dict[str, tuple[Path, str, str, str]]:
        """Load SHA-verified prepared stage items from `<runs_root>/<run_key>/prepared_stage_items_manifest.json`."""
        prepared_manifest_path = Path(self._config.runs_root) / request.run_key / "prepared_stage_items_manifest.json"
        if not prepared_manifest_path.is_file():
            return {}
        try:
            doc = read_verified_private_json(
                prepared_manifest_path,
                expected_mode=0o600,
                label="prepared_stage_items_manifest",
            )
        except Exception:
            return {}
        if not isinstance(doc, Mapping):
            return {}
        if str(doc.get("cohort_id") or "").strip() != request.cohort_id:
            return {}
        if str(doc.get("run_key") or "").strip() != request.run_key:
            return {}
        if str(doc.get("request_kind") or "").strip() != request.request_kind:
            return {}
        if str(doc.get("request_sha256") or "").strip().lower() != request.request_sha256.lower():
            return {}
        if str(doc.get("request_path") or "").strip() != request.request_path:
            return {}

        rows = doc.get("items")
        if not isinstance(rows, list):
            return {}

        from .poller import compute_request_sha256

        verified: dict[str, tuple[Path, str, str, str]] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            rel_path = str(row.get("rel_path") or "").strip()
            gcs_path = str(row.get("gcs_path") or "").strip()
            expected_sha = str(row.get("sha256") or "").strip().lower()
            category = str(row.get("category") or "").strip()
            if not rel_path or not expected_sha:
                continue
            dest_path = (inputs_root / rel_path).resolve()
            if not dest_path.is_relative_to(inputs_root):
                continue
            if not dest_path.is_file():
                continue
            try:
                fd = open_verified_private_file_fd(
                    dest_path,
                    expected_mode=0o600,
                    label="prepared_stage_item_file",
                )
            except Exception:
                continue
            try:
                hasher = hashlib.sha256()
                is_request_item = (
                    rel_path == request.request_path
                    or rel_path.endswith("/oof_request.json")
                    or rel_path.endswith("/full_fit_request.json")
                )
                raw_chunks: list[bytes] = []
                with os.fdopen(fd, "rb") as handle:
                    while True:
                        chunk = handle.read(_STAGE_STREAM_CHUNK_BYTES)
                        if not chunk:
                            break
                        hasher.update(chunk)
                        if is_request_item:
                            raw_chunks.append(chunk)
                actual_sha = hasher.hexdigest()
                if actual_sha != expected_sha:
                    continue
                if is_request_item:
                    req_doc = json.loads(b"".join(raw_chunks).decode("utf-8"))
                    if not isinstance(req_doc, dict):
                        continue
                    if compute_request_sha256(req_doc).lower() != request.request_sha256.lower():
                        continue
                verified[rel_path] = (dest_path, actual_sha, gcs_path, category)
            except Exception:
                continue
        return verified

    def materialize_stage_manifest(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        max_download_attempts: int = 3,
        retry_backoff_s: float = 0.05,
    ) -> Path:
        """Public wrapper to materialize/verify stage inputs BEFORE consuming authorization grant.

        Card #1042 CR r2 必修 2 / SA Ruling #3:
        - Writes the pre-grant manifest under `<run_dir>/stage/` — NEVER creates
          `poller_sessions/<session_id>/` before grant consumption!
        - Retries transient GCS download failures (e.g. 503) up to `max_download_attempts` times.
        """
        runs_root = Path(self._config.runs_root)
        runs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        run_dir = runs_root / request.run_key
        run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        stage_dir = run_dir / "stage"
        stage_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        for priv_dir in (runs_root, run_dir, stage_dir):
            try:
                if priv_dir.stat().st_uid == os.geteuid():
                    os.chmod(priv_dir, 0o700)
            except OSError:
                pass
        pre_manifest_path = stage_dir / f"{session_id}.stage_items_manifest.json"
        return self._materialize_stage_manifest(
            session_id=session_id,
            request=request,
            manifest_path=pre_manifest_path,
            max_download_attempts=max_download_attempts,
            retry_backoff_s=retry_backoff_s,
        )

    def _materialize_stage_manifest(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        manifest_path: Path | None = None,
        max_download_attempts: int = 3,
        retry_backoff_s: float = 0.05,
    ) -> Path:
        """Reuse SHA-verified prepared files or stream-download planned GCS inputs, writing 0600 manifest (F2/S1)."""
        attempts_limit = max(1, int(max_download_attempts))
        backoff_base = max(0.0, float(retry_backoff_s))

        planned: list[Any] = []
        stage_errs: list[str] = []
        for attempt in range(1, attempts_limit + 1):
            try:
                planned, stage_errs = plan_stage_objects_for_request(request, self._gcs_store)
                break
            except (ValueError, FileNotFoundError):
                raise
            except Exception:
                if attempt >= attempts_limit:
                    raise
                if backoff_base > 0:
                    time.sleep(backoff_base * attempt)
        if stage_errs:
            raise RuntimeError(f"stage_preflight_failed:{','.join(stage_errs)}")

        inputs_root = (Path(self._config.runs_root) / request.run_key / "stage" / "inputs").resolve()
        inputs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.chmod(inputs_root, 0o700)
        except OSError:
            pass

        prepared_by_rel = self._load_verified_prepared_stage_items(
            request=request,
            inputs_root=inputs_root,
        )
        download_to_path_fn = getattr(self._gcs_store, "download_to_path", None)
        staged_by_gcs: dict[str, tuple[Path, str]] = {}
        manifest_items: list[dict[str, Any]] = []
        for obj in planned:
            dest_path = (inputs_root / obj.rel_path).resolve()
            if not dest_path.is_relative_to(inputs_root):
                raise ValueError(f"stage_path_traversal_rejected:{obj.rel_path}")
            dest_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

            prep_entry = prepared_by_rel.get(obj.rel_path)
            if (
                prep_entry is not None
                and prep_entry[0] == dest_path
                and (not prep_entry[2] or prep_entry[2] == obj.gcs_path)
                and (not prep_entry[3] or prep_entry[3] == obj.category)
            ):
                digest = prep_entry[1]
                staged_by_gcs.setdefault(obj.gcs_path, (dest_path, digest))
                manifest_items.append(
                    {
                        "rel_path": obj.rel_path,
                        "local_path": str(dest_path),
                        "sha256": digest,
                        "category": obj.category,
                        "cohort_id": request.cohort_id,
                    }
                )
                continue

            digest = ""
            for attempt in range(1, attempts_limit + 1):
                fd, tmp_name = tempfile.mkstemp(
                    prefix=".r33_stage_",
                    suffix=".tmp",
                    dir=str(dest_path.parent),
                )
                tmp_path = Path(tmp_name)
                fd_closed = False
                try:
                    os.fchmod(fd, 0o600)
                    if obj.gcs_path in staged_by_gcs:
                        src_path, digest = staged_by_gcs[obj.gcs_path]
                        src_fd = open_verified_private_file_fd(
                            src_path,
                            expected_mode=0o600,
                            label="stage_item_file",
                        )
                        fd_closed = True
                        with os.fdopen(fd, "wb") as dst_handle, os.fdopen(src_fd, "rb") as src_handle:
                            while True:
                                chunk = src_handle.read(_STAGE_STREAM_CHUNK_BYTES)
                                if not chunk:
                                    break
                                dst_handle.write(chunk)
                            dst_handle.flush()
                            os.fsync(dst_handle.fileno())
                    elif callable(download_to_path_fn):
                        os.close(fd)
                        fd_closed = True
                        ok = bool(download_to_path_fn(obj.gcs_path, tmp_path))
                        if not ok:
                            raise FileNotFoundError(f"stage_gcs_object_missing:{obj.gcs_path}")
                        os.chmod(tmp_path, 0o600)
                        hasher = hashlib.sha256()
                        with tmp_path.open("rb") as read_handle:
                            while True:
                                chunk = read_handle.read(_STAGE_STREAM_CHUNK_BYTES)
                                if not chunk:
                                    break
                                hasher.update(chunk)
                            os.fsync(read_handle.fileno())
                        digest = hasher.hexdigest()
                    else:
                        raw_bytes = self._read_gcs_object_bytes(obj.gcs_path)
                        digest = hashlib.sha256(raw_bytes).hexdigest()
                        fd_closed = True
                        with os.fdopen(fd, "wb") as handle:
                            handle.write(raw_bytes)
                            handle.flush()
                            os.fsync(handle.fileno())
                        del raw_bytes
                    os.replace(tmp_path, dest_path)
                    os.chmod(dest_path, 0o600)
                    break
                except (ValueError, FileNotFoundError):
                    if not fd_closed:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                    if tmp_path.exists():
                        tmp_path.unlink(missing_ok=True)
                    raise
                except Exception:
                    if not fd_closed:
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                    if tmp_path.exists():
                        tmp_path.unlink(missing_ok=True)
                    if attempt >= attempts_limit:
                        raise
                    if backoff_base > 0:
                        time.sleep(backoff_base * attempt)

            staged_by_gcs.setdefault(obj.gcs_path, (dest_path, digest))
            manifest_items.append(
                {
                    "rel_path": obj.rel_path,
                    "local_path": str(dest_path),
                    "sha256": digest,
                    "category": obj.category,
                    "cohort_id": request.cohort_id,
                }
            )

        target_manifest_path = (
            Path(manifest_path)
            if manifest_path is not None
            else (self._session_dir(request.run_key, session_id) / "stage_items_manifest.json")
        )
        atomic_write_json_0600(
            target_manifest_path,
            {
                "schema_version": STAGE_MANIFEST_SCHEMA_VERSION,
                "cohort_id": request.cohort_id,
                "run_key": request.run_key,
                "request_kind": request.request_kind,
                "request_path": request.request_path,
                "request_sha256": request.request_sha256,
                "generated_at": _utc_now_iso(self._now_fn),
                "items": manifest_items,
            },
        )
        return target_manifest_path

    def _spawn_worker_process(self, *, job_spec_path: Path, log_path: Path) -> Any:
        cmd = [
            self._config.python_bin,
            "-m",
            self._config.worker_module,
            "--job-spec",
            str(job_spec_path),
        ]
        log_fd = os.open(str(log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        os.fchmod(log_fd, 0o600)
        with os.fdopen(log_fd, "ab") as log_handle:
            return self._popen(
                cmd,
                cwd=str(self._config.repo_root),
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )

    def _resolve_card_issue_number(self, run_key: str) -> int | None:
        """Read non-secret confirmation card issue_number from poller state_path or extra_runner_config."""
        extra_num = self._config.extra_runner_config.get("public_api_watchdog_card_issue_number")
        if extra_num is not None:
            try:
                val = int(extra_num)
                if val > 0:
                    return val
            except (TypeError, ValueError):
                pass
        state_path = self._config.state_path
        if state_path is not None and Path(state_path).is_file():
            try:
                doc = json.loads(Path(state_path).read_text(encoding="utf-8"))
                runs = doc.get("runs") if isinstance(doc, Mapping) else None
                rec = runs.get(run_key) if isinstance(runs, Mapping) else None
                raw_issue = rec.get("issue_number") if isinstance(rec, Mapping) else None
                if raw_issue is not None:
                    val = int(raw_issue)
                    if val > 0:
                        return val
            except Exception:
                pass
        return None

    def _build_job_spec(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        grant: AuthorizationGrant,
        stage_manifest_path: Path,
    ) -> dict[str, Any]:
        stage = (
            self._config.stage_oof
            if request.request_kind == "oof"
            else self._config.stage_full_fit
        )
        producer_sha = (
            self._config.producer_source_sha
            or str(request.payload.get("producer_source_sha") or "").strip()
        )
        c3_grant = map_poller_grant_to_c3_grant_dict(grant)
        eff_backend = normalize_boot_backend(self._config.boot_backend)
        eff_gpu = normalize_gpu_type(self._config.gpu_type)
        return {
            "schema_version": ADAPTER_JOB_SPEC_SCHEMA_VERSION,
            "mode": "run",
            "boot_backend": eff_backend,
            "gpu_type": eff_gpu,
            "boot_attempts_ledger": (
                str(self._config.boot_attempts_ledger)
                if self._config.boot_attempts_ledger is not None
                else None
            ),
            "public_api_max_runtime_s": (
                int(self._config.public_api_max_runtime_s)
                if self._config.public_api_max_runtime_s is not None
                else None
            ),
            "public_api_session_cu_cap": (
                float(self._config.public_api_session_cu_cap)
                if self._config.public_api_session_cu_cap is not None
                else None
            ),
            "gpu_wait_poll_interval_s": float(self._config.gpu_wait_poll_interval_s),
            "gpu_wait_max_attempts": int(self._config.gpu_wait_max_attempts),
            "session_id": session_id,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": request.request_kind,
            "request_path": request.request_path,
            "request_sha256": request.request_sha256,
            "stage": stage,
            "producer_source_sha": producer_sha,
            "lock_sha256": self._config.lock_sha256,
            "shim_sha256": self._config.shim_sha256,
            "lock_receipt_path": (
                str(self._config.lock_receipt_path)
                if self._config.lock_receipt_path is not None
                else None
            ),
            "stage_items_manifest": str(stage_manifest_path),
            "repo_root": str(self._config.repo_root),
            "runs_root": str(self._config.runs_root),
            "keychain_service": self._config.keychain_service,
            "bucket_keychain_account": self._config.bucket_keychain_account,
            "keychain_path": (
                str(self._config.keychain_path)
                if self._config.keychain_path is not None
                else None
            ),
            "secrets_config_path": (
                str(self._config.secrets_config_path)
                if self._config.secrets_config_path is not None
                else None
            ),
            "board_repo": str(self._config.board_repo or "").strip() or None,
            "gh_bin": str(self._config.gh_bin or "gh").strip() or "gh",
            "card_issue_number": self._resolve_card_issue_number(request.run_key),
            "colab_bin": self._resolved_colab_bin(),
            "worker_heartbeat_interval_seconds": float(self._config.worker_heartbeat_interval_seconds),
            "c3_grant": c3_grant,
            "request_models_hint": _extract_request_models_hint(request),
            "extra_runner_config": dict(self._config.extra_runner_config),
            "status_path": str(self._status_path(request.run_key, session_id)),
            "receipt_path": str(self._receipt_path(request.run_key, session_id)),
            "created_at": _utc_now_iso(self._now_fn),
        }

    def _build_reconnect_job_spec(
        self,
        *,
        session_id: str,
        active_session_name: str,
        request: ExternalRequest,
        run_json: Mapping[str, Any],
        reconnect_attempts: int = 1,
        prior_reconnect_attempts: int | None = None,
    ) -> dict[str, Any]:
        """Build a grant-free reconnect job spec aligned with immutable C3 ``run.json`` (F2/S4)."""
        prior_spec = self._read_status_file(self._job_spec_path(request.run_key, session_id)) or {}
        stage = str(
            run_json.get("stage")
            or prior_spec.get("stage")
            or (self._config.stage_oof if request.request_kind == "oof" else self._config.stage_full_fit)
        )
        producer_sha = str(
            run_json.get("producer_source_sha")
            or prior_spec.get("producer_source_sha")
            or self._config.producer_source_sha
            or str(request.payload.get("producer_source_sha") or "").strip()
        )
        lock_sha = str(
            run_json.get("lock_sha256")
            or prior_spec.get("lock_sha256")
            or self._config.lock_sha256
        )
        shim_sha = str(
            run_json.get("shim_sha256")
            or prior_spec.get("shim_sha256")
            or self._config.shim_sha256
        )
        lock_receipt = prior_spec.get("lock_receipt_path") or (
            str(self._config.lock_receipt_path)
            if self._config.lock_receipt_path is not None
            else None
        )
        extra_cfg = dict(prior_spec.get("extra_runner_config") or self._config.extra_runner_config)
        models_hint = prior_spec.get("request_models_hint")
        if not isinstance(models_hint, dict) or not models_hint:
            models_hint = _extract_request_models_hint(request)
        eff_prior_attempts = (
            int(prior_reconnect_attempts)
            if prior_reconnect_attempts is not None
            else max(0, int(reconnect_attempts) - 1)
        )
        eff_backend = normalize_boot_backend(
            prior_spec.get("boot_backend") or self._config.boot_backend
        )
        eff_gpu = normalize_gpu_type(prior_spec.get("gpu_type") or self._config.gpu_type)
        eff_ledger = prior_spec.get("boot_attempts_ledger") or (
            str(self._config.boot_attempts_ledger)
            if self._config.boot_attempts_ledger is not None
            else None
        )
        eff_max_rt = (
            prior_spec.get("public_api_max_runtime_s")
            if prior_spec.get("public_api_max_runtime_s") is not None
            else self._config.public_api_max_runtime_s
        )
        eff_cu_cap = (
            prior_spec.get("public_api_session_cu_cap")
            if prior_spec.get("public_api_session_cu_cap") is not None
            else self._config.public_api_session_cu_cap
        )
        return {
            "schema_version": ADAPTER_JOB_SPEC_SCHEMA_VERSION,
            "mode": "reconnect",
            "boot_backend": eff_backend,
            "gpu_type": eff_gpu,
            "boot_attempts_ledger": eff_ledger,
            "public_api_max_runtime_s": int(eff_max_rt) if eff_max_rt is not None else None,
            "public_api_session_cu_cap": float(eff_cu_cap) if eff_cu_cap is not None else None,
            "gpu_wait_poll_interval_s": float(
                prior_spec.get("gpu_wait_poll_interval_s") or self._config.gpu_wait_poll_interval_s
            ),
            "gpu_wait_max_attempts": int(
                prior_spec.get("gpu_wait_max_attempts") or self._config.gpu_wait_max_attempts
            ),
            "session_id": session_id,
            "active_session_name": active_session_name,
            "reconnect_attempts": int(reconnect_attempts),
            "prior_reconnect_attempts": eff_prior_attempts,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": str(run_json.get("run_mode") or request.request_kind),
            "request_path": request.request_path,
            "request_sha256": str(run_json.get("request_sha256") or request.request_sha256),
            "stage": stage,
            "producer_source_sha": producer_sha,
            "lock_sha256": lock_sha,
            "shim_sha256": shim_sha,
            "code_tar_sha256": str(run_json["code_tar_sha256"]),
            "image_id": str(run_json.get("image_id") or "") or None,
            "lock_receipt_path": lock_receipt,
            "stage_items_manifest": prior_spec.get("stage_items_manifest"),
            "repo_root": str(self._config.repo_root),
            "runs_root": str(self._config.runs_root),
            "keychain_service": self._config.keychain_service,
            "bucket_keychain_account": self._config.bucket_keychain_account,
            "keychain_path": (
                str(self._config.keychain_path)
                if self._config.keychain_path is not None
                else prior_spec.get("keychain_path")
            ),
            "secrets_config_path": (
                str(self._config.secrets_config_path)
                if self._config.secrets_config_path is not None
                else prior_spec.get("secrets_config_path")
            ),
            "board_repo": (
                str(self._config.board_repo or "").strip()
                or prior_spec.get("board_repo")
                or None
            ),
            "gh_bin": (
                str(self._config.gh_bin or "").strip()
                or prior_spec.get("gh_bin")
                or "gh"
            ),
            "card_issue_number": (
                self._resolve_card_issue_number(request.run_key)
                if self._resolve_card_issue_number(request.run_key) is not None
                else prior_spec.get("card_issue_number")
            ),
            "colab_bin": self._resolved_colab_bin(),
            "worker_heartbeat_interval_seconds": float(self._config.worker_heartbeat_interval_seconds),
            "request_models_hint": models_hint,
            "extra_runner_config": extra_cfg,
            "status_path": str(self._status_path(request.run_key, session_id)),
            "receipt_path": str(self._receipt_path(request.run_key, session_id)),
            "created_at": _utc_now_iso(self._now_fn),
        }

    def prepare_session(
        self,
        request: ExternalRequest,
        grant: AuthorizationGrant,
        *,
        stage_manifest_path: Path | None = None,
    ) -> PreparedC3Session:
        """Write all fallible session files (job_spec, initial `starting` status with session_id, receipt) BEFORE spawn."""
        session_id = build_c3_session_name(request, grant)
        runs_root = Path(self._config.runs_root)
        runs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        run_dir = runs_root / request.run_key
        run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        session_dir = self._session_dir(request.run_key, session_id)
        session_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        for priv_dir in (runs_root, run_dir, session_dir):
            try:
                if priv_dir.stat().st_uid == os.geteuid():
                    os.chmod(priv_dir, 0o700)
            except OSError:
                pass

        if stage_manifest_path is not None:
            resolved_manifest = Path(stage_manifest_path)
            if not resolved_manifest.is_file():
                raise FileNotFoundError(f"prematerialized_stage_manifest_missing:{resolved_manifest}")
            verify_private_file_fstat(
                resolved_manifest,
                expected_mode=0o600,
                label="prematerialized_stage_manifest",
            )
            stage_manifest_path = resolved_manifest
        else:
            stage_manifest_path = self._materialize_stage_manifest(
                session_id=session_id,
                request=request,
            )

        job_spec_path = self._job_spec_path(request.run_key, session_id)
        status_path = self._status_path(request.run_key, session_id)
        receipt_path = self._receipt_path(request.run_key, session_id)
        log_path = self._worker_log_path(request.run_key, session_id)

        job_spec = self._build_job_spec(
            session_id=session_id,
            request=request,
            grant=grant,
            stage_manifest_path=stage_manifest_path,
        )
        atomic_write_json_0600(job_spec_path, job_spec)

        now_iso = _utc_now_iso(self._now_fn)
        initial_status: dict[str, Any] = {
            "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
            "boot_backend": job_spec["boot_backend"],
            "gpu_type": job_spec["gpu_type"],
            "max_runtime_s": job_spec.get("public_api_max_runtime_s"),
            "session_id": session_id,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": request.request_kind,
            "status": "starting",
            "c3_status": "starting",
            "possibly_started": True,
            "pid": None,
            "pid_started_at": None,
            "worker_heartbeat_at": now_iso,
            "reconnect_attempts": 0,
            "alerts": [],
            "cu_used": None,
            "detail": "spawning_detached_c3_worker",
            "updated_at": now_iso,
        }
        atomic_write_json_0600(status_path, initial_status)
        atomic_write_json_0600(
            receipt_path,
            {
                "schema_version": ADAPTER_RECEIPT_SCHEMA_VERSION,
                "boot_backend": job_spec["boot_backend"],
                "gpu_type": job_spec["gpu_type"],
                "max_runtime_s": job_spec.get("public_api_max_runtime_s"),
                "session_id": session_id,
                "run_key": request.run_key,
                "cohort_id": request.cohort_id,
                "request_kind": request.request_kind,
                "request_sha256": request.request_sha256,
                "status": "starting",
                "c3_status": "starting",
                "possibly_started": True,
                "updated_at": now_iso,
            },
        )
        return PreparedC3Session(
            session_id=session_id,
            run_key=request.run_key,
            session_dir=session_dir,
            job_spec_path=job_spec_path,
            status_path=status_path,
            receipt_path=receipt_path,
            log_path=log_path,
            initial_status=initial_status,
        )

    def spawn_prepared_session(
        self,
        prepared: PreparedC3Session,
        *,
        on_pid_obtained: Callable[[int | None, str | None], None] | None = None,
    ) -> RunnerSessionResult:
        """Spawn detached worker for a prepared session, recording PID immediately upon obtaining it."""
        from .poller import RunnerSessionResult

        try:
            proc = self._spawn_worker_process(
                job_spec_path=prepared.job_spec_path,
                log_path=prepared.log_path,
            )
        except (OSError, ValueError, ConfirmedWorkerNotStartedError) as exc:
            safe_err = redact_sensitive_text(str(exc), bucket_names=self._bucket_names)
            failed_status = dict(prepared.initial_status)
            failed_status["status"] = "failed"
            failed_status["c3_status"] = "spawn_failed"
            failed_status["possibly_started"] = False
            failed_status["detail"] = f"detached_worker_spawn_failed:{type(exc).__name__}:{safe_err}"
            failed_status["updated_at"] = _utc_now_iso(self._now_fn)
            try:
                atomic_write_json_0600(prepared.status_path, failed_status)
            except OSError:
                pass
            raise ConfirmedWorkerNotStartedError(failed_status["detail"]) from None
        except Exception as exc:
            if getattr(exc, "confirmed_not_started", False) is True:
                safe_err = redact_sensitive_text(str(exc), bucket_names=self._bucket_names)
                failed_status = dict(prepared.initial_status)
                failed_status["status"] = "failed"
                failed_status["c3_status"] = "spawn_failed"
                failed_status["possibly_started"] = False
                failed_status["detail"] = f"detached_worker_spawn_failed:{type(exc).__name__}:{safe_err}"
                failed_status["updated_at"] = _utc_now_iso(self._now_fn)
                try:
                    atomic_write_json_0600(prepared.status_path, failed_status)
                except OSError:
                    pass
                raise ConfirmedWorkerNotStartedError(failed_status["detail"]) from None
            # Uncertain spawn outcome: NEVER overwrite status.json to `failed`!
            raise

        # Record child PID IMMEDIATELY upon obtaining it, BEFORE any other file writes (SA Ruling #3).
        pid = getattr(proc, "pid", None)
        pid_int = int(pid) if pid is not None else None
        if callable(on_pid_obtained):
            on_pid_obtained(pid_int, None)
        pid_started_at = self._pid_start_time(pid_int) if pid_int is not None else None
        if callable(on_pid_obtained):
            on_pid_obtained(pid_int, pid_started_at)

        # Best-effort lightweight pidfile so supervise/status can find PID even if status.json write fails.
        if pid_int is not None and pid_int > 0:
            pidfile_path = prepared.status_path.with_name("worker.pid")
            try:
                atomic_write_json_0600(
                    pidfile_path,
                    {
                        "session_id": prepared.session_id,
                        "pid": pid_int,
                        "pid_started_at": pid_started_at,
                        "updated_at": _utc_now_iso(self._now_fn),
                    },
                )
            except OSError:
                pass

        started_iso = _utc_now_iso(self._now_fn)
        started_status = dict(prepared.initial_status)
        started_status["status"] = "running"
        started_status["c3_status"] = "running"
        started_status["possibly_started"] = True
        started_status["pid"] = pid_int
        started_status["pid_started_at"] = pid_started_at
        started_status["worker_heartbeat_at"] = started_iso
        started_status["detail"] = "detached_c3_worker_started"
        started_status["updated_at"] = started_iso
        atomic_write_json_0600(prepared.status_path, started_status)

        return RunnerSessionResult(
            session_id=prepared.session_id,
            status="running",
            detail="detached_c3_worker_started",
            cu_used=None,
        )

    def start_session(
        self,
        request: ExternalRequest,
        grant: AuthorizationGrant,
        *,
        stage_manifest_path: Path | None = None,
    ) -> RunnerSessionResult:
        prepared = self.prepare_session(
            request,
            grant,
            stage_manifest_path=stage_manifest_path,
        )
        return self.spawn_prepared_session(prepared)

    def _read_status_file(self, status_path: Path) -> dict[str, Any] | None:
        try:
            data = read_verified_private_json(
                status_path,
                expected_mode=0o600,
                label="adapter_status_file",
            )
        except FileNotFoundError:
            return None
        except PrivateFileIsolationError:
            raise
        except Exception:
            return None
        if not isinstance(data, dict):
            return None
        if data.get("pid") is None:
            pidfile_path = status_path.with_name("worker.pid")
            if pidfile_path.is_file():
                try:
                    pdoc = read_verified_private_json(
                        pidfile_path,
                        expected_mode=0o600,
                        label="adapter_worker_pidfile",
                    )
                    if isinstance(pdoc, Mapping):
                        wpid = pdoc.get("pid")
                        if isinstance(wpid, int) and not isinstance(wpid, bool) and wpid > 0:
                            data = dict(data)
                            data["pid"] = wpid
                            if pdoc.get("pid_started_at") and not data.get("pid_started_at"):
                                data["pid_started_at"] = pdoc.get("pid_started_at")
                except Exception:
                    pass
        return data

    def _try_spawn_reconnect_worker(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        current_status: Mapping[str, Any],
        alive_reason: str,
        cu_used: float | None,
        count_attempt: bool = True,
    ) -> RunnerStatus | None:
        """Spawn a detached C3 ``reconnect()`` worker if C3 state holds a live ``active_session`` (F2)."""
        from .poller import RunnerStatus

        c3_state = self._read_c3_session_state(request.run_key)
        active_session = c3_state.get("active_session") if isinstance(c3_state, dict) else None
        if not isinstance(active_session, Mapping):
            return None
        active_session_name = str(active_session.get("session_name") or "").strip()
        if not active_session_name:
            return None

        c3_run_json = self._read_c3_run_json(request.run_key)
        if not isinstance(c3_run_json, Mapping):
            return None
        code_tar_sha256 = str(c3_run_json.get("code_tar_sha256") or "").strip()
        if not code_tar_sha256:
            return None

        prev_attempts = int(current_status.get("reconnect_attempts") or 0)
        if count_attempt and prev_attempts >= int(self._config.max_reconnect_attempts):
            return None
        next_attempts = prev_attempts + 1 if count_attempt else prev_attempts

        session_dir = self._session_dir(request.run_key, session_id)
        session_dir.mkdir(parents=True, exist_ok=True)
        reconnect_spec_path = self._reconnect_job_spec_path(request.run_key, session_id)
        status_path = self._status_path(request.run_key, session_id)
        log_path = self._worker_log_path(request.run_key, session_id)

        reconnect_spec = self._build_reconnect_job_spec(
            session_id=session_id,
            active_session_name=active_session_name,
            request=request,
            run_json=c3_run_json,
            reconnect_attempts=next_attempts,
            prior_reconnect_attempts=prev_attempts,
        )
        atomic_write_json_0600(reconnect_spec_path, reconnect_spec)

        try:
            proc = self._spawn_worker_process(job_spec_path=reconnect_spec_path, log_path=log_path)
        except Exception:
            return None

        pid = getattr(proc, "pid", None)
        pid_int = int(pid) if pid is not None else None
        pid_started_at = self._pid_start_time(pid_int) if pid_int is not None else None
        now_iso = _utc_now_iso(self._now_fn)
        detail = f"reconnecting_detached_c3_worker:{alive_reason}"
        reconnecting_status = dict(current_status)
        reconnecting_status.update(
            {
                "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
                "session_id": session_id,
                "run_key": request.run_key,
                "cohort_id": request.cohort_id,
                "request_kind": request.request_kind,
                "status": "running",
                "c3_status": "reconnecting",
                "pid": pid_int,
                "pid_started_at": pid_started_at,
                "worker_heartbeat_at": now_iso,
                "reconnect_attempts": next_attempts,
                "alerts": list(current_status.get("alerts") or []),
                "cu_used": cu_used,
                "detail": detail,
                "updated_at": now_iso,
            }
        )
        atomic_write_json_0600(status_path, reconnecting_status)
        return RunnerStatus(
            session_id=session_id,
            status="running",
            detail=detail,
            cu_used=cu_used,
            alerts=self._parse_alerts(reconnecting_status),
        )

    def poll_session(
        self,
        session_id: str,
        request: ExternalRequest,
    ) -> RunnerStatus:
        from .poller import RunnerStatus

        status_path = self._status_path(request.run_key, session_id)
        data = self._read_status_file(status_path)
        if data is None:
            return RunnerStatus(
                session_id=session_id,
                status="interrupted",
                detail="detached_worker_status_missing",
                cu_used=self._read_c3_cumulative_cu(request.run_key),
            )

        state = str(data.get("status") or "").strip().lower()
        cu_used = data.get("cu_used")
        if cu_used is None:
            cu_used = self._read_c3_cumulative_cu(request.run_key)
        else:
            try:
                cu_used = float(cu_used)
            except (TypeError, ValueError):
                cu_used = None
        detail = redact_sensitive_text(
            str(data.get("detail") or ""),
            bucket_names=self._bucket_names,
        )
        alerts = self._parse_alerts(data)

        if state in {"completed", "interrupted", "failed"}:
            if state in {"completed", "failed"}:
                cleanup_run_stage_inputs(self._config.runs_root, request.run_key)
            return RunnerStatus(
                session_id=session_id,
                status=state,  # type: ignore[arg-type]
                detail=detail,
                cu_used=cu_used,
                alerts=alerts,
            )

        alive, alive_reason = self._is_worker_alive(data)
        if alive:
            return RunnerStatus(
                session_id=session_id,
                status="running",
                detail=detail or "detached_c3_worker_running",
                cu_used=cu_used,
                alerts=alerts,
            )

        # Re-read once in case worker wrote terminal status right before exiting.
        refreshed = self._read_status_file(status_path)
        if refreshed is not None:
            refreshed_state = str(refreshed.get("status") or "").strip().lower()
            if refreshed_state in {"completed", "interrupted", "failed"}:
                if refreshed_state in {"completed", "failed"}:
                    cleanup_run_stage_inputs(self._config.runs_root, request.run_key)
                ref_cu = refreshed.get("cu_used")
                try:
                    ref_cu_val = (
                        float(ref_cu)
                        if ref_cu is not None
                        else self._read_c3_cumulative_cu(request.run_key)
                    )
                except (TypeError, ValueError):
                    ref_cu_val = None
                return RunnerStatus(
                    session_id=session_id,
                    status=refreshed_state,  # type: ignore[arg-type]
                    detail=redact_sensitive_text(
                        str(refreshed.get("detail") or ""),
                        bucket_names=self._bucket_names,
                    ),
                    cu_used=ref_cu_val,
                    alerts=self._parse_alerts(refreshed),
                )
            data = refreshed
            alerts = self._parse_alerts(refreshed)
            refreshed_alive, refreshed_reason = self._is_worker_alive(refreshed)
            if refreshed_alive:
                return RunnerStatus(
                    session_id=session_id,
                    status="running",
                    detail=redact_sensitive_text(
                        str(refreshed.get("detail") or "detached_c3_worker_running"),
                        bucket_names=self._bucket_names,
                    ),
                    cu_used=cu_used,
                    alerts=alerts,
                )
            alive_reason = refreshed_reason

        # F1 (CR r4): When a reconnect worker deferred because C3's exclusive runner lock was
        # held (`c3_status == "runner_busy"`) and has already exited, do NOT count this as a
        # reconnect failure and do NOT mark `interrupted`. Keep `running` while the lock is held,
        # and retry reconnect once the lock is released without incrementing `reconnect_attempts`.
        if str(data.get("c3_status") or "").strip().lower() == "runner_busy":
            try:
                lock_held = is_runner_lock_held(self._config.runs_root)
            except RunnerLockProbeError:
                return RunnerStatus(
                    session_id=session_id,
                    status="running",
                    detail="runner_lock_probe_failed",
                    cu_used=cu_used,
                    alerts=alerts,
                )
            if lock_held:
                return RunnerStatus(
                    session_id=session_id,
                    status="running",
                    detail="runner_busy_waiting_for_lock",
                    cu_used=cu_used,
                    alerts=alerts,
                )
            reconnected_busy = self._try_spawn_reconnect_worker(
                session_id=session_id,
                request=request,
                current_status=data,
                alive_reason="runner_busy_retry",
                cu_used=cu_used,
                count_attempt=False,
            )
            if reconnected_busy is not None:
                return reconnected_busy

        # F1 (CR r3): When the old worker PID is still alive with a stale heartbeat (>15m),
        # NEVER spawn a second parallel C3 monitor (or ask Wei for resume) before terminating
        # the old worker and verifying it has exited.
        if alive_reason == "worker_heartbeat_stale":
            exited, term_reason = self._terminate_stale_worker(data)
            if not exited:
                term_detail = f"stale_worker_terminating:{term_reason}"
                terminating_status = dict(data)
                terminating_status["status"] = "running"
                terminating_status["c3_status"] = "stale_worker_terminating"
                terminating_status["detail"] = term_detail
                terminating_status["updated_at"] = _utc_now_iso(self._now_fn)
                try:
                    atomic_write_json_0600(status_path, terminating_status)
                except OSError:
                    pass
                return RunnerStatus(
                    session_id=session_id,
                    status="running",
                    detail=term_detail,
                    cu_used=cu_used,
                    alerts=alerts,
                )

        # F2: If C3 session_state.json still records a live active_session and run.json
        # exists, reconnect to the running VM instead of orphaning it and asking for resume.
        reconnected = self._try_spawn_reconnect_worker(
            session_id=session_id,
            request=request,
            current_status=data,
            alive_reason=alive_reason,
            cu_used=cu_used,
        )
        if reconnected is not None:
            return reconnected

        # No live active_session to reconnect -> fail-closed interrupted (D5).
        lost_detail = (
            f"detached_worker_dead:{alive_reason}"
            if alive_reason in {"pid_reused_or_start_time_mismatch", "worker_heartbeat_stale"}
            else "detached_worker_exited_without_terminal_status"
        )
        lost_status = dict(data)
        lost_status["status"] = "interrupted"
        lost_status["c3_status"] = "worker_exited_without_terminal_status"
        lost_status["detail"] = lost_detail
        lost_status["updated_at"] = _utc_now_iso(self._now_fn)
        try:
            atomic_write_json_0600(status_path, lost_status)
        except OSError:
            pass
        return RunnerStatus(
            session_id=session_id,
            status="interrupted",
            detail=lost_detail,
            cu_used=cu_used,
            alerts=alerts,
        )

    def stop_session(
        self,
        session_id: str,
        request: ExternalRequest,
    ) -> None:
        """Stop detached worker (if genuinely alive or stale-heartbeat) and remote Colab session (S6).

        Public API VMs must be verified gone; otherwise raises ``SessionStopUnverifiedError`` after
        recording ``abandoned_stop_unverified`` (never reports a possibly-billing VM as stopped).
        """
        status_path = self._status_path(request.run_key, session_id)
        data = self._read_status_file(status_path)
        if data is not None:
            pid_raw = data.get("pid")
            recorded_start = str(data.get("pid_started_at") or "").strip()
            if (
                isinstance(pid_raw, int)
                and not isinstance(pid_raw, bool)
                and pid_raw > 0
                and self._is_same_process_alive(pid_raw, recorded_start)
            ):
                self._terminate_stale_worker(data)

        c3_state = self._read_c3_session_state(request.run_key)
        target_session = session_id
        active_backend = normalize_boot_backend(self._config.boot_backend)
        active_runtime_id = ""
        active_sess: Any = None
        if isinstance(c3_state, dict):
            active_sess = c3_state.get("active_session") or c3_state.get("pending_session")
        if isinstance(active_sess, Mapping):
            active_name = str(active_sess.get("session_name") or "").strip()
            if active_name:
                target_session = active_name
            if active_sess.get("boot_backend"):
                try:
                    active_backend = normalize_boot_backend(active_sess.get("boot_backend"))
                except ValueError:
                    pass
            active_runtime_id = str(
                active_sess.get("runtime_id") or active_sess.get("endpoint") or ""
            ).strip()

        stop_error: str | None = None
        if active_backend == "public_api" and active_runtime_id:
            stop_error = self._delete_public_api_runtime_verified(
                active_runtime_id, card_id=str(request.run_key)
            )
        elif active_backend != "public_api":
            colab_bin = self._resolved_colab_bin()
            try:
                self._command_runner([colab_bin, "stop", "-s", target_session], 120.0)
            except Exception:
                pass

        if data is not None:
            stopped_status = dict(data)
            stopped_status["status"] = "failed"
            stopped_status["c3_status"] = (
                "abandoned_stopped" if stop_error is None else "abandoned_stop_unverified"
            )
            stopped_status["detail"] = (
                "session_stopped_due_to_external_abandon"
                if stop_error is None
                else f"vm_not_confirmed_deleted:{stop_error}"
            )
            stopped_status["updated_at"] = _utc_now_iso(self._now_fn)
            try:
                atomic_write_json_0600(status_path, stopped_status)
            except OSError:
                pass
        cleanup_run_stage_inputs(self._config.runs_root, request.run_key)
        if stop_error is not None:
            raise SessionStopUnverifiedError(f"vm_not_confirmed_deleted:{stop_error}")

    def _delete_public_api_runtime_verified(self, runtime_id: str, *, card_id: str) -> str | None:
        """DELETE + verify gone (GET 404 and absent from list). Returns None, or a redacted error."""
        quota_project = ""
        try:
            pub_mod = importlib.import_module("scripts.r33_colab.runner.public_api")
            ledger_mod = importlib.import_module("scripts.r33_colab.runner.boot_ledger")
            secrets_path = self._config.secrets_config_path
            secrets_cfg = load_poller_secrets_config(secrets_path) if secrets_path is not None else None
            # Never fall back to `gcloud` here: its default path is writable by the main account.
            quota_project = resolve_public_api_quota_project(secrets_cfg) or ""
            if not quota_project:
                return "public_api_quota_project_missing"
            client = pub_mod.ColabPublicApiClient(quota_project=quota_project)
            result = client.delete_runtime_verified(runtime_id)
            if result.get("verified") is not True:
                return redact_sensitive_text(
                    str(result.get("last_error") or "delete_not_verified"),
                    extra_secrets=(quota_project,),
                    bucket_names=self._bucket_names,
                )
        except Exception as exc:
            return redact_sensitive_text(
                f"{type(exc).__name__}:{exc}",
                extra_secrets=(quota_project,) if quota_project else (),
                bucket_names=self._bucket_names,
            )
        try:
            ledger_mod.record_machine_stopped(
                ledger_mod.resolve_boot_attempts_ledger_path(self._config.boot_attempts_ledger),
                attempt_id="poller-stop",
                runtime_id=runtime_id,
                card_id=card_id,
                accelerator=normalize_gpu_type(self._config.gpu_type),
                transport="public_api",
            )
        except Exception as exc:
            return f"vm_deleted_but_boot_ledger_not_updated:{type(exc).__name__}"
        return None


class ColabCliCuBalanceProvider:
    """Read-only CU balance provider using ``colab usage`` (0 CU; falls back to unknown)."""

    def __init__(
        self,
        *,
        colab_bin: str = "colab",
        timeout_seconds: float = 15.0,
        command_runner: CommandRunnerFn = _default_usage_runner,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
    ) -> None:
        self._colab_bin = colab_bin
        self._timeout_seconds = timeout_seconds
        self._command_runner = command_runner
        self._which_fn = which_fn
        self._home_dir = home_dir

    def get_cu_balance(self) -> CuBalanceSnapshot:
        from .poller import CuBalanceSnapshot

        resolved_bin = (
            resolve_colab_bin(
                self._colab_bin,
                home_dir=self._home_dir,
                which_fn=self._which_fn,
            )
            or self._colab_bin
        )
        try:
            proc = self._command_runner([resolved_bin, "usage"], self._timeout_seconds)
        except Exception:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        if proc.returncode != 0:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        combined = f"{proc.stdout or ''}\n{proc.stderr or ''}"
        match = _COLAB_USAGE_BALANCE_RE.search(combined)
        if not match:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        try:
            remaining = float(match.group(1))
        except ValueError:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        return CuBalanceSnapshot(remaining_cu=remaining, summary="colab usage")
