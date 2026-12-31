"""External producer (Colab) request, heartbeat, dispatch persistence, and D11 rollback helpers.

Shared by walk_forward, retrain_trigger, oof_continuation, oof_materialize_job_main,
and the D11 rollback CLI. Never imports modal_client or logs bucket names/secrets.

External Heartbeat Contract (C3 writer / C4 reader / C4b 36h post-auth cap):
- GCS path: ``walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json``
- Required fields written by C3 Mac runner:
  - ``schema_version``: ``EXTERNAL_HEARTBEAT_SCHEMA_VERSION`` (``"r33-external-heartbeat-v1"``)
  - ``cohort_id``: exact cohort_id string
  - ``producer``: ``"colab"``
  - ``updated_at``: ISO-8601 UTC timestamp (canonical key; ``heartbeat_at`` / ``timestamp`` are
    read-only backwards-compatibility fallbacks and must not be emitted by C3)
  - ``stage``: current runner stage string (e.g. ``"awaiting_auth"``, ``"staging"``, ``"oof_fold_w3"``, ``"full_fit"``)
- Optional fields:
  - ``authorized_at``: ISO-8601 UTC timestamp recorded once Wei authorizes ``go <run_key> <TOTP>``
    (consumed by C4b Worker continuation 36-hour post-authorization cap)
  - ``run_key``, ``session_id``, ``cu_used``, ``detail``
- Pre-authorization behavior: after ``oof_request.json`` is written and before Wei authorizes,
  ``external_heartbeat.json`` does not exist yet, so ``inspect_external_heartbeat`` reports
  ``present=False, stale=True, reason="external_heartbeat_missing"`` while remaining pending.
  C11 runbook documents this pre-authorization ``external_runner_stale=true`` summary as expected.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
from typing import Any, Callable, Literal

ProducerMode = Literal["modal", "colab"]
VALID_PRODUCER_MODES: tuple[str, ...] = ("modal", "colab")
EXTERNAL_HEARTBEAT_MAX_AGE_SECONDS = 30 * 60
EXTERNAL_HEARTBEAT_SCHEMA_VERSION = "r33-external-heartbeat-v1"
EXTERNAL_HEARTBEAT_CANONICAL_TIMESTAMP_KEY = "updated_at"
EXTERNAL_HEARTBEAT_COMPAT_TIMESTAMP_KEYS: tuple[str, ...] = (
    "updated_at",
    "heartbeat_at",
    "timestamp",
)
EXTERNAL_HEARTBEAT_REQUIRED_FIELDS: tuple[str, ...] = (
    "schema_version",
    "cohort_id",
    "producer",
    "updated_at",
    "stage",
)
EXTERNAL_HEARTBEAT_OPTIONAL_FIELDS: tuple[str, ...] = (
    "authorized_at",
    "run_key",
    "session_id",
    "cu_used",
    "detail",
    "gpu_type",
)

# Card #996 §1: Legacy L4-named heartbeat/terminal statuses remain readable after
# renaming to GPU-agnostic names (waiting_gpu_capacity / gpu_unavailable).
LEGACY_GPU_WAIT_STAGE_MAP: dict[str, str] = {
    "waiting_l4_capacity": "waiting_gpu_capacity",
    "l4_unavailable_6h": "gpu_unavailable",
}

# Fields present in both oof_request.json and persisted active8-oof-cohort-manifest-v5.
MANIFEST_COMPARABLE_REQUEST_FIELDS: tuple[str, ...] = (
    "cohort_id",
    "start_date",
    "end_date",
    "train_window_days",
    "test_window_days",
    "model_profile_schema_version",
    "models",
    "prep_gcs_prefix",
    "sequence_gcs_prefix",
    "sequence_batch_count",
    "windows",
)
# Spawn-only request fields not persisted in active8-oof-cohort-manifest-v5 (Modal FunctionCall
# input is not archived in GCS, so historical cohorts cannot be compared on these fields).
UNPERSISTED_MODAL_SPAWN_ONLY_FIELDS: tuple[str, ...] = (
    "market_env",
    "hmm_windows",
    "batch_count",
    "concurrent_windows",
    "knowledge_cutoff_date",
    "resume_manifest_path",
    "fs_max_rounds",
    "fs_force_refresh",
    "challenger_models",
    "challenger_models_disabled",
    "challenger_tail_cap_s",
    "challenger_tail_cap_fail_closed",
    "fold_by_fold",
    "research_arms",
    "research_arms_disabled",
    "research_arms_deadline_utc",
    "expected_rows_per_family",
    "expected_rows_per_fold",
)

# Card #1066 (Item 3): Colab single-GPU fold-by-fold per-fold tail-cap formula constants.
# Must stay in 1:1 parity with `ml-service/app/market_conditioner.py` (tested cross-module).
# Grounded in Card #726 real A100 w6 measurements:
#   - Tree market challengers (7 slots): max observed 590.4s (ExtraTrees_MKT18) -> 600s/slot.
#   - GPU market challenger (1 slot: TabM_MKT9): observed 98.5s on A100 -> 600s/slot (>6x margin).
#   - Market blocks build timeout: 1800s (modal_app.build_market_conditioner_block).
#   - Retry budget: 2 attempts inside tail_cap_s.
# Formula: max(3600, 1800 + 2 * (n_tree_market * 600 + n_gpu_market * 600))
# Full R33 30-model roster (7 tree + 1 GPU): 1800 + 2 * (7*600 + 1*600) = 11400.0s (190 min / fold).
COLAB_TREE_MARKET_CHALLENGER_MAX_S = 600.0
COLAB_GPU_MARKET_CHALLENGER_MAX_S = 600.0
COLAB_MARKET_BLOCKS_TIMEOUT_S = 1800.0
COLAB_CHALLENGER_ATTEMPTS = 2
COLAB_MIN_TAIL_CAP_S = 3600.0


def compute_colab_challenger_tail_cap_s_for_request(
    *,
    model_profile_schema_version: str | None,
    challenger_models: list[str] | tuple[str, ...] | None = None,
    challenger_models_disabled: bool = False,
) -> float:
    """Compute per-fold Colab `challenger_tail_cap_s` for post-Item-1 fold-by-fold OOF execution."""
    from services.alpha_model_roster import (
        R33_CHALLENGER_BASE,
        R33_CHALLENGER_SLOTS,
        R33_MARKET_CHALLENGER_MODELS,
    )
    from services.formal_feature_contract import R33_PROFILE

    if challenger_models_disabled or str(model_profile_schema_version or "").strip() != R33_PROFILE:
        return float(COLAB_MIN_TAIL_CAP_S)

    market_set = set(R33_MARKET_CHALLENGER_MODELS)
    if challenger_models:
        selected_aliases: list[str] = []
        for raw_name in challenger_models:
            name = str(raw_name or "").strip()
            if not name:
                continue
            alias = R33_CHALLENGER_SLOTS.get(name, name)
            if alias in market_set and alias not in selected_aliases:
                selected_aliases.append(alias)
    else:
        selected_aliases = list(R33_MARKET_CHALLENGER_MODELS)

    if not selected_aliases:
        return float(COLAB_MIN_TAIL_CAP_S)

    n_gpu = sum(1 for alias in selected_aliases if R33_CHALLENGER_BASE[alias][0] == "TabM")
    n_tree = len(selected_aliases) - n_gpu
    per_fold_serial_s = (
        n_tree * COLAB_TREE_MARKET_CHALLENGER_MAX_S
        + n_gpu * COLAB_GPU_MARKET_CHALLENGER_MAX_S
    )
    return float(
        max(
            COLAB_MIN_TAIL_CAP_S,
            COLAB_MARKET_BLOCKS_TIMEOUT_S + COLAB_CHALLENGER_ATTEMPTS * per_fold_serial_s,
        )
    )


def validate_producer_mode(value: Any, *, field_name: str = "producer") -> ProducerMode:
    """Fail-closed validation for producer selector parameters."""
    if not isinstance(value, str):
        raise ValueError(f"{field_name}_invalid:{value!r}")
    normalized = value.strip().lower()
    if normalized not in VALID_PRODUCER_MODES:
        raise ValueError(f"{field_name}_invalid:{value!r}")
    return normalized  # type: ignore[return-value]


def validate_external_producer_scope(
    *,
    oof_producer: str = "modal",
    full_fit_producer: str = "modal",
    model_profile_schema_version: str | None,
    cadence: str | None = None,
    require_monthly: bool = True,
) -> None:
    """Fail-closed scope guard (B3): non-Modal producer is allowed only for R33 monthly."""
    if oof_producer == "modal" and full_fit_producer == "modal":
        return
    from services.formal_feature_contract import R33_PROFILE

    if str(model_profile_schema_version or "").strip() != R33_PROFILE:
        raise ValueError(
            f"external_producer_requires_r33_profile:profile={model_profile_schema_version!r}"
        )
    if require_monthly and str(cadence or "").strip().lower() != "monthly":
        raise ValueError(
            f"external_producer_requires_monthly_cadence:cadence={cadence!r}"
        )


def validate_cohort_id(cohort_id: str) -> str:
    normalized = str(cohort_id or "").strip()
    if not normalized or any(token in normalized for token in ("/", "\\", "..")):
        raise ValueError("external_producer_cohort_id_invalid")
    return normalized


def oof_request_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/oof_request.json"


def oof_dispatch_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/dispatch.json"


def oof_manifest_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/manifest.json"


def external_heartbeat_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/external_heartbeat.json"


def oof_execution_receipt_path(cohort_id: str) -> str:
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/execution_receipt.json"


def _cohort_id_from_manifest_path(manifest_path: str | None) -> str | None:
    text = str(manifest_path or "").strip()
    prefix = "walk_forward/oof_cohorts/"
    if not text.startswith(prefix):
        return None
    rest = text[len(prefix) :]
    parts = rest.split("/", 1)
    cid = parts[0].strip() if parts else ""
    return cid or None


def is_colab_cohort_artifact(bucket: Any, cohort_id: str) -> bool:
    """Return True if GCS artifacts for ``cohort_id`` indicate a Colab-produced or Colab-requested cohort."""
    cid = validate_cohort_id(cohort_id)
    if bucket is None or not hasattr(bucket, "blob"):
        return False
    req_blob = bucket.blob(oof_request_path(cid))
    if req_blob.exists():
        return True
    dispatch = load_cohort_dispatch(bucket, cid)
    if isinstance(dispatch, dict):
        status = str(dispatch.get("status") or "").strip().lower()
        producer = str(dispatch.get("producer") or "").strip().lower()
        oof_prod = str(dispatch.get("oof_producer") or "").strip().lower()
        if (
            producer == "colab"
            or oof_prod == "colab"
            or status in {"external_requested", "external_abandoned"}
        ):
            return True
    receipt_blob = bucket.blob(oof_execution_receipt_path(cid))
    if receipt_blob.exists():
        try:
            receipt = json.loads(receipt_blob.download_as_text())
        except Exception:
            # Fail-closed: unreadable execution_receipt under a cohort directory is treated as Colab-tainted.
            return True
        if isinstance(receipt, dict):
            runtime = str(receipt.get("producer_runtime") or "").strip().lower()
            if runtime.startswith("colab") or receipt.get("gpu_type") in {"A100", "L4"}:
                return True
    return False


def allocate_modal_fallback_cohort_id(
    bucket: Any,
    abandoned_cohort_id: str,
    *,
    max_attempts: int = 99,
) -> str:
    """Allocate a brand-new cohort_id for Modal fallback after a Colab cohort is abandoned.

    Card #996 §4: Falling back from Colab to Modal MUST open a fresh cohort and MUST NOT
    reuse any Colab-completed folds. If an earlier Modal fallback tick already allocated
    a clean Modal cohort for ``abandoned_cohort_id`` (with ``fallback_from_abandoned_cohort_id``
    pointing to it and no Colab artifacts), return that same Modal fallback cohort_id so
    polling/continuation attaches cleanly without spawning duplicates.
    """
    base = validate_cohort_id(abandoned_cohort_id)
    for idx in range(1, max(1, int(max_attempts)) + 1):
        candidate = f"{base}-modal" if idx == 1 else f"{base}-modal-{idx}"
        if candidate == base:
            continue
        if bucket is None or not hasattr(bucket, "blob"):
            return candidate
        req_exists = bucket.blob(oof_request_path(candidate)).exists()
        dispatch_exists = bucket.blob(oof_dispatch_path(candidate)).exists()
        manifest_exists = bucket.blob(oof_manifest_path(candidate)).exists()
        receipt_exists = bucket.blob(oof_execution_receipt_path(candidate)).exists()
        if not req_exists and not dispatch_exists and not manifest_exists and not receipt_exists:
            return candidate
        if not req_exists and not receipt_exists and dispatch_exists:
            try:
                cand_dispatch = load_cohort_dispatch(bucket, candidate)
            except ValueError:
                cand_dispatch = None
            if isinstance(cand_dispatch, dict):
                cand_status = str(cand_dispatch.get("status") or "").strip().lower()
                cand_oof = str(cand_dispatch.get("oof_producer") or "").strip().lower()
                cand_prod = str(cand_dispatch.get("producer") or "").strip().lower()
                if (
                    cand_dispatch.get("fallback_from_abandoned_cohort_id") == base
                    and cand_oof == "modal"
                    and cand_prod != "colab"
                    and cand_status != "external_abandoned"
                ):
                    return candidate
    raise ValueError(f"modal_fallback_cohort_allocation_exhausted:{base}")


def validate_modal_resume_not_from_colab(
    bucket: Any,
    resume_manifest_path: str | None,
    *,
    resume_manifest: dict[str, Any] | None = None,
) -> None:
    """Fail-closed guard (Card #996 §4): Modal OOF runs MUST NOT resume folds from a Colab cohort."""
    if not resume_manifest_path and resume_manifest is None:
        return
    if isinstance(resume_manifest, dict):
        prod = str(resume_manifest.get("producer") or "").strip().lower()
        oof_prod = str(resume_manifest.get("oof_producer") or "").strip().lower()
        runtime = str(resume_manifest.get("producer_runtime") or "").strip().lower()
        if prod == "colab" or oof_prod == "colab" or runtime.startswith("colab"):
            raise ValueError("modal_fallback_cannot_reuse_colab_cohort_folds")
    candidate_ids: list[str] = []
    if isinstance(resume_manifest, dict) and str(resume_manifest.get("cohort_id") or "").strip():
        candidate_ids.append(str(resume_manifest["cohort_id"]).strip())
    path_cid = _cohort_id_from_manifest_path(resume_manifest_path)
    if path_cid and path_cid not in candidate_ids:
        candidate_ids.append(path_cid)
    for cid in candidate_ids:
        if is_colab_cohort_artifact(bucket, cid):
            raise ValueError(f"modal_fallback_cannot_reuse_colab_cohort_folds:{cid}")


def full_fit_request_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    """Per-run full-fit request path aligned with terminal & execution_receipt sidecars."""
    cutoff = _validate_iso_date(knowledge_cutoff_date)
    rid = str(run_id or "").strip()
    if not rid or any(token in rid for token in ("/", "\\", "..")):
        raise ValueError("external_producer_run_id_invalid")
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/{cutoff}.{rid}.request.json"


def full_fit_receipt_path(cohort_id: str, knowledge_cutoff_date: str) -> str:
    cutoff = _validate_iso_date(knowledge_cutoff_date)
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/{cutoff}.json"


def full_fit_terminal_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    cutoff = _validate_iso_date(knowledge_cutoff_date)
    rid = str(run_id or "").strip()
    if not rid or any(token in rid for token in ("/", "\\", "..")):
        raise ValueError("external_producer_run_id_invalid")
    return f"walk_forward/oof_cohorts/{validate_cohort_id(cohort_id)}/full_fit/{cutoff}.{rid}.terminal.json"


def load_cohort_dispatch(bucket: Any, cohort_id: str) -> dict[str, Any] | None:
    """Load walk_forward/oof_cohorts/<cohort_id>/dispatch.json if present; fail-closed on corrupt JSON."""
    if bucket is None or not hasattr(bucket, "blob") or not str(cohort_id or "").strip():
        return None
    path = oof_dispatch_path(cohort_id)
    try:
        blob = bucket.blob(path)
    except KeyError:
        return None
    if not blob.exists():
        return None
    try:
        data = json.loads(blob.download_as_text())
    except Exception as exc:
        raise ValueError(f"dispatch_receipt_corrupt:{path}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"dispatch_receipt_corrupt:{path}")
    return data


def read_dispatch_producers(
    dispatch: dict[str, Any] | None,
) -> tuple[ProducerMode | None, ProducerMode | None]:
    """Extract persisted (oof_producer, full_fit_producer) from dispatch.json.

    Returns (None, None) when dispatch is absent or external_abandoned (so D11 rollback
    may start a fresh Modal dispatch without conflicting with the abandoned Colab attempt).
    """
    if not isinstance(dispatch, dict):
        return None, None
    if str(dispatch.get("status") or "").strip() == "external_abandoned":
        return None, None

    raw_oof = dispatch.get("oof_producer")
    raw_prod = dispatch.get("producer")
    oof_candidates: set[ProducerMode] = set()
    if raw_oof is not None:
        oof_candidates.add(validate_producer_mode(raw_oof, field_name="dispatch.oof_producer"))
    if raw_prod is not None:
        oof_candidates.add(validate_producer_mode(raw_prod, field_name="dispatch.producer"))
    if len(oof_candidates) > 1:
        raise ValueError("dispatch_oof_producer_conflict")
    if oof_candidates:
        persisted_oof: ProducerMode | None = next(iter(oof_candidates))
    elif dispatch.get("function_call_id"):
        persisted_oof = "modal"
    else:
        persisted_oof = None

    raw_ff = dispatch.get("full_fit_producer")
    persisted_ff: ProducerMode | None = (
        validate_producer_mode(raw_ff, field_name="dispatch.full_fit_producer")
        if raw_ff is not None
        else None
    )
    return persisted_oof, persisted_ff


def resolve_persisted_producers(
    dispatch: dict[str, Any] | None,
    *,
    req_oof_producer: str,
    req_full_fit_producer: str,
    oof_producer_explicit: bool,
    full_fit_producer_explicit: bool,
) -> tuple[ProducerMode, ProducerMode, ProducerMode | None, ProducerMode | None]:
    """Reconcile request producer selectors with persisted dispatch.json (B1).

    - Omitted (default) fields adopt persisted dispatch.json values so continuations never
      silently drop back to Modal.
    - Explicitly passed fields that disagree with persisted dispatch.json fail closed
      (caller maps ValueError to HTTP 409).
    """
    req_oof = validate_producer_mode(req_oof_producer, field_name="oof_producer")
    req_ff = validate_producer_mode(req_full_fit_producer, field_name="full_fit_producer")
    persisted_oof, persisted_ff = read_dispatch_producers(dispatch)

    if persisted_oof is not None:
        if oof_producer_explicit and req_oof != persisted_oof:
            raise ValueError(
                f"oof_producer_dispatch_conflict:dispatch={persisted_oof}:request={req_oof}"
            )
        effective_oof: ProducerMode = persisted_oof
    else:
        effective_oof = req_oof

    if persisted_ff is not None:
        if full_fit_producer_explicit and req_ff != persisted_ff:
            raise ValueError(
                f"full_fit_producer_dispatch_conflict:dispatch={persisted_ff}:request={req_ff}"
            )
        effective_ff: ProducerMode = persisted_ff
    else:
        effective_ff = req_ff

    return effective_oof, effective_ff, persisted_oof, persisted_ff


def compare_oof_request_to_manifest(
    oof_request: dict[str, Any],
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """Compare oof_request.json against the persisted fields of an active8-oof-cohort-manifest-v5.

    Honest scope (M3): Modal FunctionCall inputs are not persisted in GCS, so only the
    fields actually recorded in ``manifest.json`` (windows, models/model_set, prefixes,
    cohort bounds, profile schema) can be verified against a historical cohort manifest.
    """
    mismatches: dict[str, dict[str, Any]] = {}
    scalar_pairs = (
        ("cohort_id", "cohort_id"),
        ("start_date", "start_date"),
        ("end_date", "end_date"),
        ("train_window_days", "train_window_days"),
        ("test_window_days", "test_window_days"),
        ("model_profile_schema_version", "model_profile_schema_version"),
        ("prep_gcs_prefix", "prep_gcs_prefix"),
        ("sequence_gcs_prefix", "sequence_gcs_prefix"),
        ("sequence_batch_count", "sequence_batch_count"),
    )
    for req_key, man_key in scalar_pairs:
        req_val = oof_request.get(req_key)
        man_val = manifest.get(man_key)
        if req_val != man_val:
            mismatches[req_key] = {"request": req_val, "manifest": man_val}

    req_models = list(oof_request.get("models") or [])
    man_models = list(manifest.get("model_set") or [])
    if req_models != man_models:
        mismatches["models"] = {"request": req_models, "manifest": man_models}

    def _window_sig(item: dict[str, Any]) -> dict[str, Any]:
        train_range = item.get("train_range")
        test_range = item.get("test_range")
        if train_range is None and ("train_start" in item or "train_end" in item):
            train_range = [item.get("train_start"), item.get("train_end")]
        if test_range is None and ("test_start" in item or "test_end" in item):
            test_range = [item.get("test_start"), item.get("test_end")]
        return {
            "window_id": item.get("window_id"),
            "train_range": list(train_range) if isinstance(train_range, (list, tuple)) else train_range,
            "test_range": list(test_range) if isinstance(test_range, (list, tuple)) else test_range,
        }

    req_windows = [_window_sig(w) for w in (oof_request.get("windows") or []) if isinstance(w, dict)]
    man_windows = [_window_sig(w) for w in (manifest.get("windows") or []) if isinstance(w, dict)]
    if req_windows != man_windows:
        mismatches["windows"] = {"request": req_windows, "manifest": man_windows}

    return {
        "matched": not mismatches,
        "compared_fields": list(MANIFEST_COMPARABLE_REQUEST_FIELDS),
        "unpersisted_modal_spawn_only_fields": list(UNPERSISTED_MODAL_SPAWN_ONLY_FIELDS),
        "mismatches": mismatches,
    }


def _validate_iso_date(value: str) -> str:
    normalized = str(value or "").strip()[:10]
    try:
        parsed = date.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"external_producer_date_invalid:{value!r}") from exc
    if parsed.isoformat() != normalized:
        raise ValueError(f"external_producer_date_invalid:{value!r}")
    return normalized


def canonical_request_json(payload: dict[str, Any]) -> str:
    """Canonical JSON encoding of a request payload excluding request_sha256."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    return json.dumps(unsigned, sort_keys=True, allow_nan=False)


def compute_request_sha256(payload: dict[str, Any]) -> str:
    """Deterministic SHA-256 over canonical_request_json(payload)."""
    return hashlib.sha256(canonical_request_json(payload).encode("utf-8")).hexdigest()


def build_external_request_document(payload: dict[str, Any]) -> tuple[dict[str, Any], str]:
    """Attach deterministic request_sha256 without mutating the caller's payload."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    request_sha256 = compute_request_sha256(unsigned)
    return {**unsigned, "request_sha256": request_sha256}, request_sha256


def write_once_external_request(
    bucket: Any,
    path: str,
    payload: dict[str, Any],
) -> tuple[dict[str, Any], str, bool]:
    """Write an immutable external request JSON once.

    Idempotent when an existing object has the exact same request_sha256 and
    recomputed canonical hash; fails closed with ValueError on mismatch or
    unreadable content.
    """
    from google.api_core.exceptions import PreconditionFailed

    document, request_sha256 = build_external_request_document(payload)
    serialized = json.dumps(document, sort_keys=True, allow_nan=False)
    blob = bucket.blob(path)
    created = False
    if not blob.exists():
        try:
            blob.upload_from_string(
                serialized,
                content_type="application/json",
                if_generation_match=0,
            )
            created = True
        except PreconditionFailed:
            created = False
    if not created:
        try:
            existing = json.loads(blob.download_as_text())
        except Exception as exc:
            raise ValueError(f"external_request_corrupt:{path}") from exc
        if not isinstance(existing, dict):
            raise ValueError(f"external_request_corrupt:{path}")
        existing_sha = str(existing.get("request_sha256") or "")
        try:
            recomputed_sha = compute_request_sha256(existing)
        except Exception as exc:
            raise ValueError(f"external_request_corrupt:{path}") from exc
        if existing_sha != request_sha256 or recomputed_sha != request_sha256:
            raise ValueError(
                f"external_request_conflict:{path}:expected={request_sha256}:actual={existing_sha or recomputed_sha}"
            )
        return existing, request_sha256, False
    return document, request_sha256, True


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def inspect_external_heartbeat(
    bucket: Any,
    cohort_id: str,
    *,
    max_age_seconds: int = EXTERNAL_HEARTBEAT_MAX_AGE_SECONDS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read Mac external runner heartbeat and detect missing/stale (>30 min) state.

    C3 writers MUST emit ``EXTERNAL_HEARTBEAT_REQUIRED_FIELDS`` using canonical timestamp
    key ``updated_at`` (``EXTERNAL_HEARTBEAT_CANONICAL_TIMESTAMP_KEY``) and
    ``schema_version == EXTERNAL_HEARTBEAT_SCHEMA_VERSION``. Legacy fallback keys
    ``heartbeat_at`` and ``timestamp`` are accepted on read for compatibility only.
    When present, ISO-8601 UTC ``authorized_at`` is surfaced for C4b's 36h post-auth cap.
    """
    path = external_heartbeat_path(cohort_id)
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    blob = bucket.blob(path)
    if not blob.exists():
        return {
            "present": False,
            "stale": True,
            "reason": "external_heartbeat_missing",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    try:
        payload = json.loads(blob.download_as_text())
    except Exception:
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_unreadable",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    if not isinstance(payload, dict):
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_unreadable",
            "heartbeat_path": path,
            "updated_at": None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
        }
    raw_ts = None
    for ts_key in EXTERNAL_HEARTBEAT_COMPAT_TIMESTAMP_KEYS:
        if payload.get(ts_key):
            raw_ts = payload.get(ts_key)
            break
    parsed_ts = _parse_iso_utc(raw_ts)
    parsed_authorized_at = _parse_iso_utc(payload.get("authorized_at"))
    if parsed_ts is None:
        return {
            "present": True,
            "stale": True,
            "reason": "external_heartbeat_timestamp_invalid",
            "heartbeat_path": path,
            "updated_at": raw_ts if isinstance(raw_ts, str) else None,
            "age_seconds": None,
            "max_age_seconds": max_age_seconds,
            **({"authorized_at": parsed_authorized_at.isoformat()} if parsed_authorized_at else {}),
        }
    age_seconds = max(0.0, (now_utc - parsed_ts).total_seconds())
    stale = age_seconds > float(max_age_seconds)
    raw_stage = payload.get("stage")
    normalized_stage = (
        LEGACY_GPU_WAIT_STAGE_MAP.get(str(raw_stage), str(raw_stage))
        if raw_stage
        else None
    )
    return {
        "present": True,
        "stale": stale,
        "reason": "external_heartbeat_stale" if stale else "external_heartbeat_fresh",
        "heartbeat_path": path,
        "updated_at": parsed_ts.isoformat(),
        "age_seconds": round(age_seconds, 1),
        "max_age_seconds": max_age_seconds,
        **({"stage": raw_stage} if raw_stage else {}),
        **({"normalized_stage": normalized_stage} if normalized_stage else {}),
        **({"gpu_type": payload.get("gpu_type")} if payload.get("gpu_type") else {}),
        **({"schema_version": payload.get("schema_version")} if payload.get("schema_version") else {}),
        **({"authorized_at": parsed_authorized_at.isoformat()} if parsed_authorized_at else {}),
    }


def _read_json_with_generation(
    blob: Any,
    *,
    missing_error: str,
    corrupt_error: str,
) -> tuple[dict[str, Any], int]:
    """Read a GCS JSON object together with its generation for CAS updates."""
    from google.api_core.exceptions import NotFound

    if hasattr(blob, "reload"):
        try:
            blob.reload()
        except NotFound as exc:
            raise ValueError(missing_error) from exc
    elif not blob.exists():
        raise ValueError(missing_error)

    generation = getattr(blob, "generation", None)
    if generation is None:
        raise ValueError(f"{corrupt_error}:generation_missing")
    gen = int(generation)
    try:
        data = json.loads(blob.download_as_text())
    except Exception as exc:
        raise ValueError(corrupt_error) from exc
    if not isinstance(data, dict):
        raise ValueError(corrupt_error)
    return data, gen


def abandon_external_oof_dispatch(
    bucket: Any,
    *,
    cohort_id: str,
    reason: str,
    apply: bool = False,
    allow_ready_manifest: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Mark an external OOF dispatch.json as external_abandoned (D11 rollback, GCS CAS).

    ``allow_ready_manifest`` covers a finished Colab OOF whose full-fit cannot run on the same GPU:
    the whole batch goes back to Modal in a new cohort. Refused once the cohort's bundle is sealed.
    """
    from google.api_core.exceptions import PreconditionFailed

    cid = validate_cohort_id(cohort_id)
    cleaned_reason = str(reason or "").strip()
    if not cleaned_reason:
        raise ValueError("external_abandon_reason_required")

    manifest_blob = bucket.blob(oof_manifest_path(cid))
    if manifest_blob.exists():
        try:
            manifest = json.loads(manifest_blob.download_as_text())
        except Exception as exc:
            raise ValueError("external_abandon_manifest_unreadable") from exc
        if isinstance(manifest, dict) and manifest.get("status") == "ready":
            if not allow_ready_manifest:
                raise ValueError("external_abandon_manifest_already_ready")
            if bucket.blob(f"r33/monthly_candidates/{cid}/bundle.json").exists():
                raise ValueError("external_abandon_bundle_already_sealed")

    dispatch_path = oof_dispatch_path(cid)
    dispatch_blob = bucket.blob(dispatch_path)
    dispatch, generation = _read_json_with_generation(
        dispatch_blob,
        missing_error="external_abandon_dispatch_missing",
        corrupt_error="external_abandon_dispatch_corrupt",
    )
    if str(dispatch.get("producer") or "").strip().lower() != "colab" or dispatch.get("function_call_id"):
        raise ValueError("external_abandon_not_external_producer")
    current_status = str(dispatch.get("status") or "").strip()
    if current_status != "external_requested" and not (
        allow_ready_manifest and current_status == "terminal_completed"
    ):
        raise ValueError(f"external_abandon_invalid_status:{current_status or 'missing'}")

    now_iso = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    updated = {
        **dispatch,
        "status": "external_abandoned",
        "previous_status": current_status,
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }
    if apply:
        try:
            dispatch_blob.upload_from_string(
                json.dumps(updated, sort_keys=True),
                content_type="application/json",
                if_generation_match=generation,
            )
        except PreconditionFailed as exc:
            raise ValueError("external_abandon_cas_conflict") from exc
    return {
        "status": "abandoned" if apply else "dry_run",
        "applied": bool(apply),
        "target": "oof",
        "cohort_id": cid,
        "path": dispatch_path,
        "cas_generation": generation,
        "previous_status": current_status,
        "next_status": "external_abandoned",
        "producer": "colab",
        "request_sha256": dispatch.get("request_sha256"),
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
    }


def abandon_external_full_fit_receipt(
    bucket: Any,
    *,
    cohort_id: str,
    cutoff: str,
    reason: str,
    expected_run_id: str | None = None,
    apply: bool = False,
    allow_invalid_terminal: bool = False,
    now: datetime | None = None,
    lock_release_fn: Callable[..., bool] | None = None,
) -> dict[str, Any]:
    """Mark an external full-fit receipt as external_abandoned (D11 rollback, GCS CAS + lock release + dispatch rollback)."""
    from google.api_core.exceptions import PreconditionFailed

    cid = validate_cohort_id(cohort_id)
    cutoff_date = _validate_iso_date(cutoff)
    cleaned_reason = str(reason or "").strip()
    if not cleaned_reason:
        raise ValueError("external_abandon_reason_required")

    receipt_path = full_fit_receipt_path(cid, cutoff_date)
    receipt_blob = bucket.blob(receipt_path)
    receipt, generation = _read_json_with_generation(
        receipt_blob,
        missing_error="external_abandon_receipt_missing",
        corrupt_error="external_abandon_receipt_corrupt",
    )
    if (
        str(receipt.get("cohort_id") or "") != cid
        or str(receipt.get("knowledge_cutoff_date") or "") != cutoff_date
    ):
        raise ValueError("external_abandon_receipt_identity_mismatch")

    run_id = str(receipt.get("run_id") or "").strip()
    if expected_run_id is not None and run_id != str(expected_run_id).strip():
        raise ValueError("external_abandon_run_id_mismatch")

    dispatch = receipt.get("dispatch") if isinstance(receipt.get("dispatch"), dict) else {}
    orchestrator_result = (
        dispatch.get("orchestrator_result")
        if isinstance(dispatch.get("orchestrator_result"), dict)
        else {}
    )
    if (
        str(orchestrator_result.get("producer") or "").strip().lower() != "colab"
        or orchestrator_result.get("function_call_id")
        or receipt.get("function_call_id")
    ):
        raise ValueError("external_abandon_not_external_producer")

    current_status = str(receipt.get("status") or "").strip()
    if current_status not in {"dispatched", "pending"} or receipt.get("retry_required") is False:
        raise ValueError(f"external_abandon_invalid_status:{current_status or 'missing'}")

    if receipt.get("terminal_payload_path"):
        raise ValueError("external_abandon_terminal_payload_already_present")

    abandoned_invalid_terminal_path: str | None = None
    abandoned_invalid_terminal_sha256: str | None = None
    if run_id:
        expected_terminal_path = full_fit_terminal_path(cid, cutoff_date, run_id)
        terminal_blob = bucket.blob(expected_terminal_path)
        if terminal_blob.exists():
            if not allow_invalid_terminal:
                raise ValueError("external_abandon_terminal_payload_already_present")
            if hasattr(terminal_blob, "download_as_bytes"):
                raw_terminal_bytes = terminal_blob.download_as_bytes()
            else:
                raw_terminal_bytes = terminal_blob.download_as_text().encode("utf-8")
            abandoned_invalid_terminal_path = expected_terminal_path
            abandoned_invalid_terminal_sha256 = hashlib.sha256(raw_terminal_bytes).hexdigest()

    lock_key = str(dispatch.get("lock_key") or f"retrain:{cutoff_date}").strip()
    now_iso = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()

    dispatch_path = oof_dispatch_path(cid)
    dispatch_blob = bucket.blob(dispatch_path)
    dispatch_doc: dict[str, Any] | None = None
    dispatch_generation: int | None = None
    try:
        dispatch_doc, dispatch_generation = _read_json_with_generation(
            dispatch_blob,
            missing_error="external_abandon_dispatch_missing",
            corrupt_error="external_abandon_dispatch_corrupt",
        )
    except ValueError as exc:
        if str(exc) != "external_abandon_dispatch_missing":
            raise

    planned_dispatch_update: dict[str, Any] | None = None
    updated_dispatch: dict[str, Any] | None = None
    if dispatch_doc is not None and dispatch_generation is not None:
        raw_prior_ff = dispatch_doc.get("full_fit_producer")
        prior_ff_producer: ProducerMode = (
            validate_producer_mode(raw_prior_ff, field_name="dispatch.full_fit_producer")
            if raw_prior_ff is not None
            else "colab"
        )
        rollback_record = {
            "from": prior_ff_producer,
            "abandoned_run_id": run_id or None,
            "abandoned_at": now_iso,
            "reason": cleaned_reason,
        }
        planned_dispatch_update = {
            "path": dispatch_path,
            "cas_generation": dispatch_generation,
            "previous_full_fit_producer": prior_ff_producer,
            "next_full_fit_producer": "modal",
            "full_fit_producer_rollback": rollback_record,
        }
        updated_dispatch = {
            **dispatch_doc,
            "full_fit_producer": "modal",
            "full_fit_producer_rollback": rollback_record,
        }

    updated = {
        **receipt,
        "status": "external_abandoned",
        "previous_status": current_status,
        "retry_required": False,
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
        **(
            {
                "abandoned_invalid_terminal_path": abandoned_invalid_terminal_path,
                "abandoned_invalid_terminal_sha256": abandoned_invalid_terminal_sha256,
            }
            if abandoned_invalid_terminal_sha256
            else {}
        ),
    }
    lock_release_info: dict[str, Any]
    dispatch_update: dict[str, Any]
    if apply:
        try:
            receipt_blob.upload_from_string(
                json.dumps(updated, sort_keys=True),
                content_type="application/json",
                if_generation_match=generation,
            )
        except PreconditionFailed as exc:
            raise ValueError("external_abandon_cas_conflict") from exc
        if lock_key and run_id:
            try:
                if lock_release_fn is None:
                    from services import retrain_lock as _retrain_lock

                    released = bool(
                        _retrain_lock.release(
                            lock_key,
                            expected_metadata={"run_id": run_id},
                        )
                    )
                else:
                    released = bool(
                        lock_release_fn(
                            lock_key,
                            expected_metadata={"run_id": run_id},
                        )
                    )
                lock_release_info = {
                    "attempted": True,
                    "released": released,
                    "lock_key": lock_key,
                    "expected_metadata": {"run_id": run_id},
                }
            except Exception as exc:
                lock_release_info = {
                    "attempted": True,
                    "released": False,
                    "lock_key": lock_key,
                    "expected_metadata": {"run_id": run_id},
                    "error": f"{type(exc).__name__}:{exc}",
                }
        else:
            lock_release_info = {
                "attempted": False,
                "released": False,
                "lock_key": lock_key or None,
                "expected_metadata": {"run_id": run_id} if run_id else None,
                "reason": "lock_key_or_run_id_missing",
            }
        if updated_dispatch is not None and dispatch_generation is not None and planned_dispatch_update is not None:
            try:
                dispatch_blob.upload_from_string(
                    json.dumps(updated_dispatch, sort_keys=True),
                    content_type="application/json",
                    if_generation_match=dispatch_generation,
                )
            except PreconditionFailed as exc:
                raise ValueError("external_abandon_dispatch_cas_conflict") from exc
            dispatch_update = {
                "updated": True,
                **planned_dispatch_update,
            }
        else:
            dispatch_update = {
                "updated": False,
                "reason": "dispatch_missing",
                "path": dispatch_path,
            }
    else:
        lock_release_info = {
            "attempted": False,
            "released": False,
            "lock_key": lock_key or None,
            "expected_metadata": {"run_id": run_id} if run_id else None,
            "reason": "dry_run",
        }
        if planned_dispatch_update is not None:
            dispatch_update = {
                "updated": False,
                "reason": "dry_run",
                **planned_dispatch_update,
            }
        else:
            dispatch_update = {
                "updated": False,
                "reason": "dispatch_missing",
                "path": dispatch_path,
            }

    return {
        "status": "abandoned" if apply else "dry_run",
        "applied": bool(apply),
        "target": "full-fit",
        "cohort_id": cid,
        "knowledge_cutoff_date": cutoff_date,
        "run_id": run_id or None,
        "lock_key": lock_key or None,
        "lock_release": lock_release_info,
        "path": receipt_path,
        "cas_generation": generation,
        "dispatch_cas_generation": dispatch_generation,
        "planned_dispatch_update": planned_dispatch_update,
        "dispatch_update": dispatch_update,
        "previous_status": current_status,
        "next_status": "external_abandoned",
        "producer": "colab",
        "request_sha256": orchestrator_result.get("request_sha256"),
        "abandoned_at": now_iso,
        "abandoned_reason": cleaned_reason,
        **(
            {
                "abandoned_invalid_terminal_path": abandoned_invalid_terminal_path,
                "abandoned_invalid_terminal_sha256": abandoned_invalid_terminal_sha256,
            }
            if abandoned_invalid_terminal_sha256
            else {}
        ),
    }
