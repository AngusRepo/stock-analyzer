"""N13: the release (full-fit) and serving path of the servable market-conditioner challengers.

A challenger that passes the monthly per-model gate is a roster member like a family: the release
train full-fits it (modal_app TREE_RELEASE_FUNCTION / TABM_RELEASE_FUNCTION) on the base family's
payload plus its arm, the registry and serving name it by its alias (alpha_model_roster
R33_CHALLENGER_MODELS), and serving builds its arm row from the day's sealed prep row with the
same functions the trainer used (market_conditioner.build_blocks + apply_block), the blocks coming
from the serving prep's own sealed captures. The fold OOF path stays in app.market_conditioner.
"""
from __future__ import annotations

import hashlib
import json
import math
import threading

import numpy as np

from .formal_feature_contract import FEATURES131
from . import market_conditioner as mc
from .market_conditioner import (
    RELEASE_MODE,
    _declared,
    apply_block,
    arm_columns,
    arm_feature_names,
    build_blocks,
    conditioner_for_arm,
    oof_alias,
)

ARTIFACT_SCHEMA = "market-conditioner-artifact-v1"
TREE_RELEASE_FUNCTION = "train_tree_market_challenger_release"
TABM_RELEASE_FUNCTION = "train_tabm_market_challenger_release"
RELEASE_FUNCTIONS = {"LightGBM": TREE_RELEASE_FUNCTION, "ExtraTrees": TREE_RELEASE_FUNCTION,
                     "TabM": TABM_RELEASE_FUNCTION}
# Wei 2026-12-20 AQ2 & #747 PR-2b: MASTER and its P/O variants condition on the full prep
# [signal_date_min, signal_date_max] (master_training.py extracts the market gate before row_mask,
# matching TabM). N13 precheck evaluates all four directly over the full prep range instead of
# proxying ExtraTrees_MKT16/MKT16O's shorter [start, through] range.
MASTER_PRECHECK_ALIASES: tuple[str, ...] = (
    "MASTER",
    "MASTER_RESID3",
    "MASTER_MKT16O",
    "MASTER_RESID3_MKT16O",
)
_MASTER_PRECHECK_ARMS: dict[str, str] = {
    "MASTER": "mkt16",
    "MASTER_RESID3": "mkt16",
    "MASTER_MKT16O": "mkt16o",
    "MASTER_RESID3_MKT16O": "mkt16o",
}
MKT16_EARLY_REPORT_SCHEMA = "r33-mkt16-coverage-early-report-v1"
# The captures a sealed prep binds and the block builders read (canonical_adjusted_prep manifest,
# oof_forward_prep_v2 immutable receipt).
CAPTURE_KEYS = ("price_capture", "institutional_capture", "global_capture")


def _precheck_family_and_arm(alias: str) -> tuple[str, str]:
    """(base family, arm) for N13 block precheck (includes MASTER / MASTER_RESID3 P & O full-prep)."""
    if alias in _MASTER_PRECHECK_ARMS:
        return "MASTER", _MASTER_PRECHECK_ARMS[alias]
    return challenger_base(alias)


def challenger_base(alias: str) -> tuple[str, str]:
    """(base family, arm) of a servable challenger; raises for any other name."""
    from .alpha_model_roster import R33_CHALLENGER_BASE, R33_MARKET_CHALLENGER_MODELS
    if alias not in R33_MARKET_CHALLENGER_MODELS:  # a data variant (variant_challengers) has no arm
        raise ValueError(f"market_challenger_not_servable:{alias}")
    family, arm = R33_CHALLENGER_BASE[alias]
    if oof_alias(family, arm) != alias or family not in RELEASE_FUNCTIONS:
        raise ValueError(f"market_challenger_alias_invalid:{alias}")
    return family, arm


def release_identity(alias: str, conditioner: dict) -> dict:
    """The trainer's market_conditioner argument for a full-fit (no fold, no OOF)."""
    family, arm = challenger_base(alias)
    if not isinstance(conditioner, dict) or conditioner.get("arm") != arm:
        raise ValueError("market_conditioner_payload_arm_mismatch")
    return {"model": family, "alias": alias, "arm": arm, "conditioner": conditioner, "release": True}


def artifact_conditioner_metadata(identity: dict) -> dict:
    """What serving needs to rebuild the arm row: alias, base, arm, the arm's feature names, and the
    training receipt (block checksums of the full-fit capture, added/dropped columns)."""
    receipt = identity.get("receipt") or {}
    names = arm_feature_names(identity["arm"])
    if receipt.get("arm") != identity["arm"] or receipt.get("feature_names_sha256") != _names_sha(names):
        raise ValueError("market_conditioner_artifact_receipt_invalid")
    return {"schema_version": ARTIFACT_SCHEMA, "alias": identity["alias"], "base_model": identity["model"],
            "arm": identity["arm"], "release_mode": RELEASE_MODE, "feature_names": names, "receipt": receipt}


def _names_sha(names) -> str:
    return hashlib.sha256(json.dumps(list(names), separators=(",", ":")).encode()).hexdigest()


def tree_release_request(tree_payload: dict, alias: str, model_payload: dict) -> dict:
    """UniversalTrainRequest fields: the release tree group's payload narrowed to the base family,
    with the challenger profile's payload (arm, alias, RELEASE_MODE) on top."""
    family, _arm = challenger_base(alias)
    request = {**tree_payload, **model_payload}
    request.update(models_filter=[family], tree_models=[family], skip_feature_pool=True,
                   feature_release_mode=RELEASE_MODE, register_challengers=False, tree_model_split=False,
                   skip_weekly_backup=True, training_run_suffix=alias.lower())
    for key in ("train_start", "train_end", "test_start", "test_end", "window_id"):
        request.pop(key, None)
    return request


def release_challengers(models) -> list[str]:
    """The servable market challengers of a verified release contract's roster, in its (slot) order."""
    from .alpha_model_roster import R33_MARKET_CHALLENGER_MODELS
    return [str(name) for name in (models or ()) if str(name) in R33_MARKET_CHALLENGER_MODELS]


def release_prep_manifest(bucket, dataset_snapshot: dict | None) -> dict:
    """The full-fit prep manifest the release contract binds (dataset_snapshot manifest_path and
    manifest_checksum, retrain_trigger._verify_prebuilt_canonical_prep): its captures build the
    full-fit market blocks, the same captures the cohort's OOF folds built theirs from."""
    snapshot = dataset_snapshot if isinstance(dataset_snapshot, dict) else {}
    path, expected = str(snapshot.get("manifest_path") or ""), str(snapshot.get("manifest_checksum") or "")
    if not path or len(expected) != 64:
        raise ValueError("market_challenger_release_prep_binding_missing")
    manifest = json.loads(bucket.blob(path).download_as_text().lstrip("\ufeff"))
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    actual = hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()
    if manifest.get("manifest_checksum") != actual or actual != expected:
        raise ValueError("market_challenger_release_prep_checksum_mismatch")
    if any(not isinstance(manifest.get(key), dict) for key in CAPTURE_KEYS):
        raise ValueError("market_challenger_release_prep_capture_missing")
    return manifest


def release_children(aliases, *, blocks: dict, tree_payload: dict, artifact_payload, model_payload) -> dict:
    """alias -> {"function", "payload"} for each challenger full-fit, or {"error"} when its arm's
    block is unavailable. A tree challenger runs the release tree group's payload narrowed to its
    base family; TabM runs its lifecycle payload (artifact_payload); both carry the alias, its arm
    conditioner and the challenger profile's payload (model_payload)."""
    children = {}
    for alias in aliases:
        family, arm = challenger_base(alias)
        conditioner, reason = conditioner_for_arm(arm, blocks)
        if reason:
            children[alias] = {"error": reason}
            continue
        if family == "TabM":
            payload = {**artifact_payload(alias)}
        else:
            payload = tree_release_request(tree_payload, alias, model_payload(alias))
        payload.update(oof_model_alias=alias, market_conditioner=conditioner)
        children[alias] = {"function": RELEASE_FUNCTIONS[family], "payload": payload}
    return children


def release_result(alias: str, result: dict) -> dict:
    """The one artifact registration a challenger full-fit returns, keyed by its alias."""
    result = result if isinstance(result, dict) else {}
    if result.get("error"):
        return {"model": alias, "error": str(result["error"])[:2000]}
    # A release child already returns this shape; the orchestrator re-checks it on collection.
    registration = result.get("registration") if result.get("model") == alias else None
    registration = registration or (result.get("artifact_registrations") or {}).get(alias)
    if registration is None and result.get("model") == alias and result.get("artifact_path"):
        registration = {"status": "registered", "version": result.get("version"),
                        "gcs_path": result.get("artifact_path"), "metadata_path": result.get("metadata_path"),
                        "checksum": result.get("checksum"), "metadata": result.get("metadata"),
                        "oos_ic": result.get("oos_ic"), "model_cpcv": result.get("model_cpcv")}
    metadata = (registration or {}).get("metadata") or {}
    if (not isinstance(registration, dict) or metadata.get("model_name") != alias
            or (metadata.get("market_conditioner") or {}).get("alias") != alias):
        return {"model": alias, "error": "market_challenger_release_artifact_missing"}
    return {"model": alias, "registration": registration}


def _alias_of(slot: str) -> str:
    return mc.LIFECYCLE_SLOTS[slot]["payload_config"]["oof_model_alias"]


def _slot_of(alias: str) -> str:
    """The walk-forward slot (challenger_metrics key) whose fold OOF is this alias's (a market or a data-variant
    challenger: alpha_model_roster.R33_CHALLENGER_SLOTS)."""
    from .alpha_model_roster import R33_CHALLENGER_SLOTS
    slots = [slot for slot, name in R33_CHALLENGER_SLOTS.items() if name == alias]
    if len(slots) != 1:
        raise ValueError(f"market_challenger_slot_not_unique:{alias}:{len(slots)}")
    return slots[0]


def challenger_promotion_fold_metrics(alias: str, windows: list[dict], date_cluster_ics) -> tuple[list[dict], list[str]]:
    """Outer-OOF fold rows for one servable challenger, shaped like a family's promotion folds.

    The IC is the challenger's own OOF artifact (same-date canonical rank IC). A challenger fold
    trains its base family's fold rows with the arm's columns joined on, so its coverage is the
    base family's fold coverage scaled by the challenger's share of the base's scored test rows;
    a window whose challenger or base fold is not ready is a gap (the evidence then fails). A data variant
    (LightGBM_NOETF) drops rows, so its coverage is scaled the same way."""
    from .alpha_model_roster import R33_CHALLENGER_BASE
    family, _arm = R33_CHALLENGER_BASE[alias]
    slot = _slot_of(alias)
    folds: list[dict] = []
    gaps: list[str] = []
    for window in windows:
        fold_id = f"w{window['window_id']}"
        row = (window.get("challenger_metrics") or {}).get(slot) or {}
        base = (window.get("model_metrics") or {}).get(family) or {}
        if row.get("status") != "ready" or not str(row.get("oof_artifact") or "").strip():
            gaps.append(f"{fold_id}:challenger_fold_not_ready")
            continue
        if base.get("status") != "ready" or not str(base.get("oof_artifact") or "").strip() or base.get("coverage") is None:
            gaps.append(f"{fold_id}:base_fold_not_ready")
            continue
        try:  # a challenger's unreadable artifact fails its own evidence, never the family aggregate
            ics = list(date_cluster_ics(str(row["oof_artifact"])))
            base_rows = sum(int(item.get("test_rows") or 0) for item in date_cluster_ics(str(base["oof_artifact"])))
        except Exception as exc:  # noqa: BLE001
            gaps.append(f"{fold_id}:oof_artifact_unreadable:{type(exc).__name__}")
            continue
        rows = sum(int(item.get("test_rows") or 0) for item in ics)
        if not ics or base_rows <= 0:
            gaps.append(f"{fold_id}:date_market_ic_missing")
            continue
        folds.append({
            "fold_id": fold_id,
            "oos_ic": sum(float(item["rank_ic"]) for item in ics) / len(ics),
            "reported_oos_ic": row.get("oos_ic"),
            "test_rows": rows,
            "coverage": float(base["coverage"]) * min(1.0, rows / base_rows),
            "coverage_gate_semantics": base.get("coverage_gate_semantics"),
            "coverage_mode": base.get("coverage_mode"),
            "coverage_source": "base_family_fold_scaled_by_scored_test_rows",
            "date_cluster_ics": ics,
            "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
        })
    return folds, gaps


def challenger_promotion_evidence(windows: list[dict], date_cluster_ics, build_evidence) -> dict[str, dict]:
    """Per servable challenger scheduled in any window: the same outer-purged walk-forward rank-IC
    evidence a family gets (build_model_cpcv_evidence, stage promotion), with gap folds failing it."""
    from .alpha_model_roster import R33_CHALLENGER_BASE, R33_CHALLENGER_MODELS, R33_CHALLENGER_SLOTS
    from .model_validation_policy import model_family_for
    # The walk-forward writes challenger_metrics under the lifecycle slot name (lgbm_mkt9, lgbm_noetf ...).
    scheduled = {R33_CHALLENGER_SLOTS[name] for window in windows for name in (window.get("challenger_metrics") or {})
                 if name in R33_CHALLENGER_SLOTS}
    evidence_by_alias: dict[str, dict] = {}
    for alias in (name for name in R33_CHALLENGER_MODELS if name in scheduled):
        folds, gaps = challenger_promotion_fold_metrics(alias, windows, date_cluster_ics)
        family = R33_CHALLENGER_BASE[alias][0]
        # The base family's validation policy (an alias name resolves to no family of its own).
        evidence = build_evidence(model=alias, family=model_family_for(family), fold_metrics=folds,
                                  stage="promotion", method="outer_purged_walk_forward_rank_ic")
        evidence["challenger_base"] = family
        if gaps:
            evidence.update(decision="FAIL", passed=False, serving_disposition="FAIL",
                            failed_gates=sorted({*(evidence.get("failed_gates") or []), "oof_fold_artifact_contract"}),
                            artifact_contract_gap_folds=gaps)
        evidence_by_alias[alias] = evidence
    return evidence_by_alias


# --- serving -------------------------------------------------------------------------------------

_BLOCKS_LOCK = threading.Lock()
_BLOCKS_CACHE: dict[str, dict] = {}
_STOCK_BLOCKS_LOCK = threading.Lock()
_STOCK_BLOCKS_CACHE: dict[str, dict] = {}


def serving_capture(views: dict) -> tuple[str, dict]:
    """(receipt checksum, captures) of the day's base serving prep (r33_prep_rows.load_views)."""
    base = (views or {}).get(None)
    if not isinstance(base, dict):
        raise ValueError("market_conditioner_serving_view_missing")
    capture = base.get("market_capture")
    if not isinstance(capture, dict) or any(not isinstance(capture.get(key), dict) for key in CAPTURE_KEYS):
        raise ValueError("market_conditioner_serving_capture_missing")
    return str(base["receipt_checksum"]), capture


def serving_blocks(views: dict, *, bucket_factory) -> dict:
    """The market blocks of the serving prep's sealed captures, built once per prep receipt."""
    key, capture = serving_capture(views)
    with _BLOCKS_LOCK:
        if key not in _BLOCKS_CACHE:
            _BLOCKS_CACHE.clear()  # one serving day per container at a time
            _BLOCKS_CACHE[key] = build_blocks(bucket_factory(), capture)
        return _BLOCKS_CACHE[key]


def serving_stock_block(views: dict, *, bucket_factory) -> dict:
    """The crash-state stock block of the serving prep's sealed price capture, built once per prep receipt."""
    key, capture = serving_capture(views)
    price_capture = capture.get("price_capture")
    if not isinstance(price_capture, dict):
        raise ValueError("crash_state_serving_price_capture_missing")
    with _STOCK_BLOCKS_LOCK:
        if key not in _STOCK_BLOCKS_CACHE:
            _STOCK_BLOCKS_CACHE.clear()  # one serving day per container at a time
            bucket = bucket_factory()
            from .crash_state_block import build
            _STOCK_BLOCKS_CACHE[key] = build(
                lambda path: bucket.blob(path).download_as_bytes(),
                price_capture,
            )
        return _STOCK_BLOCKS_CACHE[key]


def arm_blocks(arm: str) -> tuple[str, ...]:
    """The market blocks an arm's added columns read (none for mkt0, which only drops columns)."""
    add, _drop = arm_columns(arm)
    declared = _declared()
    return tuple(sorted({declared[name]["block"] for name in add}))


def serving_conditioner(alias: str, blocks: dict) -> dict:
    _family, arm = challenger_base(alias)
    conditioner, reason = conditioner_for_arm(arm, blocks)
    if reason:
        raise ValueError(reason)
    return conditioner


def nullable_columns(arm: str) -> frozenset[str]:
    """Added columns whose contract null_fill is null: NaN there is a training value (the trainer's
    own NaN handling), so the serving finite guard must not reject it."""
    add, _drop = arm_columns(arm)
    declared = _declared()
    return frozenset(name for name in add if "null_fill" in declared[name] and declared[name]["null_fill"] is None)


def serving_row(x_row: np.ndarray, feature_names: list[str], signal_date: str, conditioner: dict,
                meta: dict | None) -> np.ndarray:
    """The arm row for one stock: the same apply_block the trainer ran, on the sealed prep row.

    The trainer's base matrix is the prep's FEATURES131 (universal_training, tabm_training); the
    serving prep row may carry more columns (formal137), so the FEATURES131 columns are taken by
    name, every one required. The artifact's feature names must equal the arm's exactly; no column
    is ever median-filled."""
    meta = meta or {}
    declared = meta.get("market_conditioner") or {}
    arm = conditioner.get("arm")
    if declared.get("schema_version") != ARTIFACT_SCHEMA or declared.get("arm") != arm:
        raise ValueError("market_conditioner_serving_artifact_arm_mismatch")
    row = np.asarray(x_row, dtype=np.float64).reshape(-1)
    index = {str(name): position for position, name in enumerate(feature_names)}
    if len(index) != len(row):
        raise ValueError("market_conditioner_serving_row_names_mismatch")
    missing = [name for name in FEATURES131 if name not in index]
    if missing:
        raise ValueError(f"market_conditioner_serving_base_columns_missing:count={len(missing)}:"
                         f"fields={','.join(missing[:8])}")
    base = row[[index[name] for name in FEATURES131]].reshape(1, -1)
    out, names, receipt = apply_block(base, [signal_date], list(FEATURES131), conditioner)
    if (names != list(meta.get("feature_names") or []) or names != list(declared.get("feature_names") or [])
            or receipt["feature_names_sha256"] != (declared.get("receipt") or {}).get("feature_names_sha256")):
        raise ValueError("market_conditioner_serving_feature_names_mismatch")
    nullable = nullable_columns(arm)
    bad = [name for name, value in zip(names, out.reshape(-1).tolist())
           if not math.isfinite(value) and name not in nullable]
    if bad:
        raise ValueError(f"r33_feature_input_non_finite:count={len(bad)}:fields={','.join(bad[:8])}")
    return out


# ---- pre-seal block precheck (Wei 2026-11-29: whole release blocks; precheck before select_roster) ----
# v2 (11/29): the receipt echoes the bucket the function read (`gcs_bucket`), so the controller can tell a
# misconfigured but existing bucket ("No such object" everywhere) from a real absence and not seal it.
PRECHECK_SCHEMA = "market-challenger-block-precheck-v2"
# Data codes only: a transient or unexpected failure raises PrecheckUnavailable and has no code.
PRECHECK_REASON_CODES = (
    "market_challenger_precheck_not_servable",        # not one of the nine aliases
    "market_challenger_precheck_prep_unreadable",     # the release prep is unbound, mismatched or absent (data)
    "market_challenger_precheck_training_range_missing",  # prep signal_date_min/max/dates or `through` absent
    "market_challenger_precheck_sessions_unreadable",  # the session calendar is absent or fails its checksum (data)
    "market_challenger_precheck_block_unavailable",   # the arm's block cannot be built from the capture (data)
    "market_challenger_precheck_block_checksum_mismatch",
    "market_challenger_precheck_dates_uncovered",     # the block misses a training date (start/end/count)
)


def _precheck_reason(code: str, detail: str = "") -> str:
    if code not in PRECHECK_REASON_CODES:
        raise ValueError(f"market_challenger_precheck_reason_unknown:{code}")
    return f"{code}:{detail}"[:500] if detail else code


def capture_sessions(bucket, prep_manifest: dict) -> list[str]:
    """The prep's training sessions: price_session_dates of the checksum-verified close.parquet, the
    calendar verify_training_calendar proves equal to the official TWSE/TPEX sessions and the prep is
    built on (a close date with under 100 priced symbols is not a session)."""
    from services.training_session_calendar import price_session_dates
    price = prep_manifest.get("price_capture") or {}
    root = str(price.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    if not root:
        raise ValueError("market_conditioner_price_manifest_missing")
    raw = bucket.blob(root + "/close.parquet").download_as_bytes()
    expected = (price.get("checksums") or {}).get("close")
    if not expected or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("market_conditioner_capture_checksum_mismatch:close")
    return [str(day)[:10] for day in price_session_dates(raw)]


def _block_dates_reason(block, *, start: str, through: str, expected_dates: int, sessions: list[str]) -> str | None:
    """The full-fit trains on prep dates in [start, through]; apply_block raises on any it lacks.
    Every capture session in that range must carry a row. Returns code:detail, or None."""
    if not isinstance(block, dict) or block.get("schema_version") != mc.BLOCK_SCHEMA or not isinstance(block.get("values"), dict):
        return "market_challenger_precheck_block_checksum_mismatch:schema"
    try:
        if mc._block_sha(block["columns"], block["values"]) != block.get("block_sha256"):
            return "market_challenger_precheck_block_checksum_mismatch:sha256"
    except Exception:  # noqa: BLE001 - an unhashable block is not the block its seal names
        return "market_challenger_precheck_block_checksum_mismatch:unhashable"
    days = sorted(str(day)[:10] for day, row in block["values"].items()
                  if row is not None and start <= str(day)[:10] <= through)
    if not days or days[0] != start:
        return f"market_challenger_precheck_dates_uncovered:start={start}"
    if days[-1] != through:
        return f"market_challenger_precheck_dates_uncovered:end={through}"
    if len(days) < expected_dates:
        return f"market_challenger_precheck_dates_uncovered:count={len(days)}/{expected_dates}"
    held = set(days)
    missing = [day for day in sessions if start <= day <= through and day not in held]
    if missing:
        return f"market_challenger_precheck_dates_uncovered:session={missing[0]}:missing={len(missing)}"
    return None


def precheck_from_blocks(blocks, prep_manifest: dict, *, through: str, sessions, aliases=None) -> dict[str, str | None]:
    """alias -> None (its arm's blocks exist, verify and cover the full-fit dates) or a reason code.

    Facts only, never OOF performance: what the release orchestrator will meet with the same prep
    (release_children -> conditioner_for_arm -> apply_block). `through` is the full-fit's last signal
    date (a session in the prep). Coverage: the block holds the prep's first date, the last date the
    family conditions and every session between them (`sessions`, capture_sessions; None = unreadable,
    which fails), and, when that last date is the prep's last, at least the prep's `dates` count. A tree
    conditions [start, through] (universal_training masks before apply_block); TabM conditions the
    whole prep, to signal_date_max (tabm_training applies the block before full_fit_scope's row mask).
    Missing data is a failure, never a pass."""
    from .alpha_model_roster import R33_MARKET_CHALLENGER_MODELS
    aliases = list(R33_MARKET_CHALLENGER_MODELS if aliases is None else aliases)
    prep = prep_manifest if isinstance(prep_manifest, dict) else {}
    start = str(prep.get("signal_date_min") or "")[:10]
    end = str(prep.get("signal_date_max") or "")[:10]
    through = str(through or "")[:10]
    try:
        prep_dates = int(prep.get("dates"))
    except (TypeError, ValueError):
        prep_dates = 0
    range_ok = len(start) == 10 and len(end) == 10 and len(through) == 10 and start <= through <= end and prep_dates > 0
    results: dict[str, str | None] = {}
    for alias in aliases:
        try:
            family, arm = _precheck_family_and_arm(alias)
        except ValueError:
            results[alias] = _precheck_reason("market_challenger_precheck_not_servable")
            continue
        needed = arm_blocks(arm)
        if not needed:  # mkt0 only drops columns: it needs the prep alone, which was read and verified
            results[alias] = None
            continue
        _conditioner, reason = conditioner_for_arm(arm, blocks)
        if reason:
            results[alias] = _precheck_reason("market_challenger_precheck_block_unavailable", reason)
            continue
        if not range_ok:
            results[alias] = _precheck_reason("market_challenger_precheck_training_range_missing")
            continue
        if not isinstance(sessions, (list, tuple)) or not sessions:
            detail = sessions if isinstance(sessions, str) else ""
            results[alias] = _precheck_reason("market_challenger_precheck_sessions_unreadable", detail)
            continue
        last = end if family in ("TabM", "MASTER") else through
        expected = prep_dates if last == end else 0
        results[alias] = None
        for name in needed:
            bad = _block_dates_reason(blocks[name], start=start, through=last, expected_dates=expected,
                                      sessions=[str(day)[:10] for day in sessions])
            if bad:
                code, _, detail = bad.partition(":")
                results[alias] = _precheck_reason(code, f"{name}:{detail}")
                break
    return results


def build_mkt16_coverage_early_report(blocks, prep_manifest: dict, *, sessions) -> dict:
    """Wei 2026-12-20 AQ2: pre-trigger mkt16 full-prep coverage report for MASTER / MASTER_RESID3.

    Evaluates every mkt16 block across [signal_date_min, signal_date_max] (the exact range MASTER
    extracts in master_training.py) so operators see upfront before the January trigger whether
    MASTER will fail closed at full-fit.
    """
    prep = prep_manifest if isinstance(prep_manifest, dict) else {}
    start = str(prep.get("signal_date_min") or "")[:10]
    end = str(prep.get("signal_date_max") or "")[:10]
    try:
        prep_dates = int(prep.get("dates"))
    except (TypeError, ValueError):
        prep_dates = 0
    # Through=end checks the exact [signal_date_min, signal_date_max] window used by MASTER.
    precheck = precheck_from_blocks(blocks, prep, through=end, sessions=sessions, aliases=list(MASTER_PRECHECK_ALIASES))
    session_list = [str(day)[:10] for day in sessions] if isinstance(sessions, (list, tuple)) else []
    block_details: dict[str, dict] = {}
    early_blocks = sorted(set(arm_blocks("mkt16")) | set(arm_blocks("mkt16o")))
    for name in early_blocks:
        blk = (blocks or {}).get(name) if isinstance(blocks, dict) else None
        reason = None
        covered = 0
        missing_sample: list[str] = []
        missing_count = 0
        if not isinstance(blk, dict) or blk.get("error"):
            reason = str((blk or {}).get("error") or "block_missing")
        else:
            vals = blk.get("values") if isinstance(blk.get("values"), dict) else {}
            days = sorted(str(d)[:10] for d, row in vals.items() if row is not None and start <= str(d)[:10] <= end)
            covered = len(days)
            if session_list and start and end:
                held = set(days)
                missing = [d for d in session_list if start <= d <= end and d not in held]
                missing_count = len(missing)
                missing_sample = missing[:5]
            reason = _block_dates_reason(blk, start=start, through=end, expected_dates=prep_dates, sessions=session_list) if (start and end and prep_dates > 0 and session_list) else "range_or_sessions_missing"
        block_details[name] = {
            "ok": reason is None,
            "reason": reason,
            "covered_dates": covered,
            "missing_sessions_count": missing_count,
            "missing_sessions_sample": missing_sample,
        }
    master_reason = precheck.get("MASTER")
    master_resid3_reason = precheck.get("MASTER_RESID3")
    master_mkt16o_reason = precheck.get("MASTER_MKT16O")
    master_resid3_mkt16o_reason = precheck.get("MASTER_RESID3_MKT16O")
    return {
        "schema_version": MKT16_EARLY_REPORT_SCHEMA,
        "prep_manifest_checksum": str(prep.get("manifest_checksum") or "") or None,
        "signal_date_min": start or None,
        "signal_date_max": end or None,
        "expected_dates": prep_dates,
        "master_would_fail_closed": master_reason is not None,
        "master_reason": master_reason,
        "master_resid3_reason": master_resid3_reason,
        "master_o_would_fail_closed": master_mkt16o_reason is not None,
        "master_mkt16o_reason": master_mkt16o_reason,
        "master_resid3_mkt16o_reason": master_resid3_mkt16o_reason,
        "blocks": block_details,
    }


class PrecheckUnavailable(RuntimeError):
    """The precheck could not establish the facts (transport or an unexpected error): no receipt.
    The lifecycle then stops unsealed and reruns the precheck (Wei 2026-11-29: a failed call stops
    and reruns), so a transient fault never seals a challenger out of the month."""


# A data fault is a fact read off the release prep, the same on every rerun: the content checks the
# release's block readers raise as plain ValueError (market_conditioner; the controller's capture
# readers it calls: training_global_capture, training_session_calendar, training_us_capture,
# daily_history_capture; none catches an I/O error) and an object GCS says is absent. GCS reads are
# strongly consistent, so "No such object" at a checksum-bound path is a definite absence, not a delay;
# any other 404 (a missing bucket, an empty body) is not proven absence and raises. Transport,
# permission, timeout and anything unexpected raise.
_DATA_ERROR_PREFIXES = ("market_conditioner_", "market_challenger_release_prep_", "training_calendar_",
                        "training_global_", "training_breadth_", "training_us_", "daily_history_")


def _object_not_found(exc: BaseException) -> bool:
    try:
        from google.api_core import exceptions as gexc
    except ImportError:  # no GCS client: nothing can be a GCS absence
        return False
    return isinstance(exc, gexc.NotFound) and "no such object" in str(exc).lower()


def _bucket_name(bucket) -> str | None:
    name = getattr(bucket, "name", None)
    return name if isinstance(name, str) and name else None


def _data_fault(exc: BaseException, bucket_name: str | None = None) -> str | None:
    """`<Type>:<message>` when exc is a data fault, else None (the caller raises). The bucket's name
    (in a GCS "No such object: <bucket>/<path>") is redacted: details reach logs and dashboards."""
    if type(exc) is ValueError and str(exc).startswith(_DATA_ERROR_PREFIXES):
        fault = f"ValueError:{exc}"
    elif _object_not_found(exc):
        fault = f"NotFound:{exc}"
    else:
        return None
    return (fault.replace(bucket_name, "<bucket>") if bucket_name else fault)[:300]


# The prep fields each builder (and the capture readers it calls) indexes with [] and no check of its
# own: absent, they are a data fault of the prep, not a KeyError for the lifecycle to rerun.
_BLOCK_PREP_FIELDS = {
    "history": (("price_capture", "capture_manifest_path"), ("price_capture", "capture_manifest_sha256"),
                ("price_capture", "capture_id")),
    "capture_extra": (("price_capture", "capture_manifest_path"), ("price_capture", "checksums", "close"),
                      ("institutional_capture", "capture_manifest_path"),
                      ("institutional_capture", "checksums", "foreign_net")),
    "us_credit": (("price_capture", "capture_manifest_path"), ("price_capture", "capture_manifest_sha256"),
                  ("price_capture", "capture_id"), ("global_capture", "breadth_manifest_sha256")),
}


def _missing_prep_field(prep: dict, name: str) -> str | None:
    for path in _BLOCK_PREP_FIELDS.get(name, ()):
        value = prep
        for key in path:
            value = value.get(key) if isinstance(value, dict) else None
        if not isinstance(value, str) or not value:
            return ".".join(path)
    return None


def _precheck_blocks(bucket, prep: dict, aliases, builders) -> dict:
    """The blocks the requested arms need, built by the release's own builders; a data fault is that
    block's error (the same shape build_blocks records), any other exception raises."""
    needed = set()
    for alias in aliases:
        try:
            needed.update(arm_blocks(_precheck_family_and_arm(alias)[1]))
        except ValueError:
            continue  # not servable: its own reason code
    blocks = {}
    if needed:  # same parallel prefetch as build_blocks (12/06: sequential reads hit the 900 s timeout)
        bucket = mc.prefetched_reader(bucket, prep)
    for name in sorted(needed):
        field = _missing_prep_field(prep, name)
        if field:
            blocks[name] = {"error": f"ValueError:market_conditioner_prep_field_missing:{field}"}
            continue
        try:
            blocks[name] = builders[name](bucket, prep)
        except Exception as exc:  # noqa: BLE001
            fault = _data_fault(exc, _bucket_name(bucket))
            if fault is None:
                raise PrecheckUnavailable(f"market_challenger_precheck_block_read_failed:{name}:{type(exc).__name__}") from exc
            blocks[name] = {"error": fault}
    return blocks


def market_challenger_block_precheck(bucket, dataset_snapshot: dict | None, *, through: str, aliases=None,
                                     block_builders=None, sessions_fn=None) -> dict:
    """The receipt the lifecycle reads before select_roster: {schema_version, gcs_bucket, prep_manifest_checksum,
    through, results: {alias: reason | None}}. `gcs_bucket` is the name of the bucket actually read, echoed
    for the controller to compare with its own (a mismatch is a call failure there, never sealed).

    A data fault (an unbound, mismatched or absent prep; an unbuildable or uncovered block; a bad
    session calendar) is a reason code: the same prep fails the same way on every rerun. Anything
    else - GCS transport, permission, a timeout, a bug - raises PrecheckUnavailable (or the error
    itself) and no receipt exists, so the lifecycle stops unsealed and reruns (Wei 2026-11-29)."""
    from .alpha_model_roster import R33_MARKET_CHALLENGER_MODELS
    aliases = list(R33_MARKET_CHALLENGER_MODELS if aliases is None else aliases)
    bucket_name = _bucket_name(bucket)
    receipt = {"schema_version": PRECHECK_SCHEMA, "gcs_bucket": bucket_name, "through": str(through or "")[:10],
               "prep_manifest_checksum": str((dataset_snapshot or {}).get("manifest_checksum") or "") or None}
    try:
        prep = release_prep_manifest(bucket, dataset_snapshot)
    except Exception as exc:  # noqa: BLE001
        fault = _data_fault(exc, bucket_name)
        if fault is None:
            raise PrecheckUnavailable(f"market_challenger_precheck_prep_read_failed:{type(exc).__name__}") from exc
        return {**receipt, "results": {alias: _precheck_reason("market_challenger_precheck_prep_unreadable", fault)
                                       for alias in aliases}}
    blocks = _precheck_blocks(bucket, prep, aliases, block_builders or mc.BLOCK_BUILDERS)
    try:
        sessions = (sessions_fn or capture_sessions)(bucket, prep)
    except Exception as exc:  # noqa: BLE001
        fault = _data_fault(exc, bucket_name)
        if fault is None:
            raise PrecheckUnavailable(f"market_challenger_precheck_sessions_read_failed:{type(exc).__name__}") from exc
        sessions = fault  # fails only the arms that need a block
    return {**receipt, "results": precheck_from_blocks(blocks, prep, through=through, sessions=sessions,
                                                       aliases=aliases)}


def master_mkt16_coverage_early_report(bucket, dataset_snapshot: dict | None, *, block_builders=None,
                                       sessions_fn=None) -> dict:
    """Read-only GCS entrypoint for the Wei 2026-12-20 AQ2 pre-trigger MASTER mkt16 coverage report."""
    prep = release_prep_manifest(bucket, dataset_snapshot)
    blocks = _precheck_blocks(bucket, prep, MASTER_PRECHECK_ALIASES, block_builders or mc.BLOCK_BUILDERS)
    try:
        sessions = (sessions_fn or capture_sessions)(bucket, prep)
    except Exception as exc:  # noqa: BLE001
        fault = _data_fault(exc, _bucket_name(bucket))
        if fault is None:
            raise PrecheckUnavailable(f"market_challenger_precheck_sessions_read_failed:{type(exc).__name__}") from exc
        sessions = fault
    return build_mkt16_coverage_early_report(blocks, prep, sessions=sessions)
