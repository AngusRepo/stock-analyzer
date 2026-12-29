"""R33 roster monthly candidate lifecycle, run inside the durable OOF Cloud Run job.

prep (job) -> fold OOF (Modal; the families + the allow-listed challengers) -> D1 fold
index -> roster selection (every candidate that passes the absolute per-model gate is in S;
services.r33_roster_selection, write-once receipt + D1 evidence row) -> OOF checks on S -> full-fit of
S -> calibration -> sealed candidate bundle. A fail-closed selection or a failed check never
dispatches full-fit. Full-fit trains
through the latest mature signal date, not the fold-aligned manifest end. Full-fit also
needs the capture's PIT vintage receipt, re-verified on every run, and carries it (C28-02).

Candidate-only: no P3 stacker/ensemble, no TabPack L4 refresh, no monthly L4 closure,
and never a write to model_champion_pointers or active8_ensemble_pointer_v1. The roster's
registry rows wait for Wei with promotion_decision=r33_candidate_pending_wei.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
import math
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

OWNER = "r33_monthly_candidate"
PROMOTION_DECISION = "r33_candidate_pending_wei"
REGISTRY_STATUS = "r33_candidates_registered"
CHECKS_SCHEMA = "r33-monthly-oof-checks-receipt-v1"
SELECTION_RECEIPT_SCHEMA = "r33-monthly-roster-selection-receipt-v1"
BUNDLE_SCHEMA = "r33-monthly-candidate-bundle-v1"
BUNDLE_PREFIX = "r33/monthly_candidates"
INCUMBENT_HEALTH_ALERT_FN = None  # tests: callable(context, message) -> bool; prod calls discord_alert.alert_error
INCUMBENT_HEALTH_MAX_SECONDS = 300.0  # F3: 5-minute wall-clock budget so incumbent healthcheck never delays full-fit into Job timeout
INCUMBENT_HEALTH_MONOTONIC_FN = None  # tests: injectable monotonic clock for deterministic F3 timeout verification
GATE_COST_OWNER = "trading:config.fees(buy_cost+sell_cost)"
# The calibration's round trip (Wei 12/1): commission net of the broker discount, which is billed
# in full and refunded at month end, so it is the economic cost, not what a fill is charged.
# Only fit_calibration's crossfit_above_cost diagnostic and the bundle's calibration_contract use
# it; the OOF gate, serving and the L4 allocator keep the full fees (gate_round_trip_cost).
CALIBRATION_COST_OWNER = ("trading:config.fees(2*commission*discount_factor+tax);"
                          "discount_factor=services.strategy_ab.FEE_TERMS")
OOF_COLUMNS = ("prediction_date", "symbol", "market_segment", "model_name", "raw_score",
               "target_return", "label_known_date", "fold_id")
CROSS_ENV_BLOCKED_REASON = "r33_cross_env_full_fit_blocked"
MIXED_GPU_BLOCKED_REASON = "r33_mixed_gpu_full_fit_blocked"
OOF_EXECUTION_RECEIPT_FILENAME = "execution_receipt.json"
EXECUTION_RECEIPT_REQUIRED_FIELDS = ("producer_runtime", "lock_sha256")
# Table model keys MUST be alpha_model_roster canonical names (e.g. "LightGBM",
# "ExtraTrees_MKT9", "LightGBM_NOETF"), never lowercase slot aliases (e.g. "et_mkt9", "lgbm_noetf").
COLAB_EQUIVALENCE_TABLE_PATH = Path(__file__).with_name("r33_colab_equivalence_v1.json")
EQUIVALENCE_METADATA_KEYS = frozenset({"evidence"})
EQUIVALENCE_VALID_GRADES = frozenset({"E", "N", "R", "D"})
EQUIVALENCE_ALLOWED_GRADES = frozenset({"E", "N"})
EQUIVALENCE_RANK_SIMILAR_GRADE = "R"
EQUIVALENCE_VALID_GPU_TYPES = frozenset({"A100", "L4"})
EQUIVALENCE_LEGACY_DEFAULT_GPU_TYPE = "L4"
_EQUIVALENCE_TREE_BASE_FAMILIES = frozenset({"LightGBM", "ExtraTrees", "XGBoost"})


def gate_round_trip_cost() -> dict:
    """The round trip serving charges (buy commission + sell commission and tax), read through
    the serving loader of trading:config. A degraded contract or missing fees fails closed."""
    from services.trading_config_loader import load_merged_trading_config_with_contract
    result = load_merged_trading_config_with_contract()
    if result.contract.degraded:
        raise ValueError("r33_gate_cost_contract_degraded:" + str(result.contract.source))
    cost = validated_round_trip_cost(result.config.get("fees"))
    fees = result.config["fees"]
    return {"round_trip_cost": cost, "owner": GATE_COST_OWNER, "source": result.contract.source,
            "commission": fees["commission"], "tax": fees["tax"]}


def calibration_round_trip_cost() -> dict:
    """Buy and sell commission at the broker discount (the fraction kept after the month-end
    refund; a 2.5 discount is 0.25) plus the sell tax. The discount's single owner is the Paper
    rebate terms (strategy_ab.FEE_TERMS); commission and tax come from trading:config.fees as for
    the gate. No fallback to the full commission: a missing or invalid factor fails closed."""
    from services.strategy_ab import FEE_TERMS
    from services.trading_config_loader import load_merged_trading_config_with_contract
    try:
        factor = FEE_TERMS["discount_factor"]
    except (KeyError, TypeError) as exc:
        raise ValueError("r33_calibration_cost_discount_missing") from exc
    if not (isinstance(factor, (int, float)) and not isinstance(factor, bool) and math.isfinite(factor)
            and 0 < factor <= 1):
        raise ValueError("r33_calibration_cost_discount_invalid")
    result = load_merged_trading_config_with_contract()
    if result.contract.degraded:
        raise ValueError("r33_gate_cost_contract_degraded:" + str(result.contract.source))
    fees = result.config.get("fees")
    validated_round_trip_cost(fees)
    cost = float(2 * fees["commission"] * factor + fees["tax"])
    if not 0 < cost < 1:
        raise ValueError("r33_round_trip_cost_invalid")
    return {"round_trip_cost": cost, "owner": CALIBRATION_COST_OWNER, "source": result.contract.source,
            "commission": fees["commission"], "tax": fees["tax"], "discount_factor": factor}


def validated_round_trip_cost(fees) -> float:
    """buy commission + (sell commission + tax) from trading:config.fees, each rate a finite
    non-negative number (the domain the Worker's paper fills accept) and the sum in (0, 1)."""
    try:
        commission, tax = fees["commission"], fees["tax"]
    except (KeyError, TypeError) as exc:
        raise ValueError("r33_gate_cost_fees_missing") from exc
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v >= 0
               for v in (commission, tax)):
        raise ValueError("r33_gate_cost_fees_invalid")
    cost = float(commission + (commission + tax))
    if not 0 < cost < 1:
        raise ValueError("r33_round_trip_cost_invalid")
    return cost


def _canonical(value: Any) -> str:
    def default(item):
        if hasattr(item, "item"):
            return item.item()
        if isinstance(item, (set, frozenset)):
            return sorted(item)
        raise TypeError(type(item).__name__)
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=default, allow_nan=False)


def _read(blob) -> tuple[dict, str]:
    raw = blob.download_as_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def _write_once(blob, payload: dict) -> tuple[dict, str]:
    """Immutable GCS object; a concurrent writer's bytes win and are returned."""
    from google.api_core.exceptions import PreconditionFailed
    try:
        blob.upload_from_string(_canonical(payload), content_type="application/json", if_generation_match=0)
    except PreconditionFailed:
        pass
    return _read(blob)


def _select_sources(rows: list[dict], release_models) -> dict[str, dict]:
    from routers.walk_forward import _select_oof_full_fit_source_rows
    return _select_oof_full_fit_source_rows(rows, list(release_models))


# The registration gate's performance verdicts (model_artifact_registry.evaluate_offline_gate). Wei 11/29:
# the selection exam is the only performance gate, so they do not fail a model of the sealed S.
PERFORMANCE_FAILED_GATES = frozenset({"model_cpcv_failed", "oos_ic_below_policy_floor"})


def _json(value):
    if isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value) if value else None
    except (TypeError, ValueError):
        return None


def _selected_row(row: dict, stamp: dict) -> dict:
    """A full-fit row of S under its sealed selection: the stamp the registry verifies against the
    receipt, and the registration gate re-read with only its structural failures (the Modal verdict
    is kept under modal_offline_gate). A structural failure keeps the row failed."""
    from services.r33_roster_selection import STAMP_KEY
    offline = _json(row.get("offline_evidence_json"))
    offline = dict(offline) if isinstance(offline, dict) else {}
    failed = _json(row.get("offline_gate_failed_gates"))
    if not isinstance(failed, list):
        # An unreadable failure list is kept as registered: stamped, never re-read.
        offline.setdefault("modal_offline_gate", {key: row.get(key) for key in (
            "state", "offline_gate_status", "offline_gate_decision", "offline_gate_failed_gates")})
        offline[STAMP_KEY] = stamp
        return {**row, "offline_evidence_json": json.dumps(offline, sort_keys=True)}
    failed = [str(code) for code in failed]
    # The Modal verdict as first registered: a re-registration (the dispatch re-reads D1 each poll)
    # sees this row already re-read and must not overwrite it.
    offline.setdefault("modal_offline_gate", {key: row.get(key) for key in (
        "state", "offline_gate_status", "offline_gate_decision")} | {"failed_gates": failed})
    offline[STAMP_KEY] = stamp
    out = {**row, "offline_evidence_json": json.dumps(offline, sort_keys=True)}
    structural = [code for code in failed if code not in PERFORMANCE_FAILED_GATES]
    from services.model_artifact_registry import _cpcv_structural_failures
    registration = offline.get("registration") if isinstance(offline.get("registration"), dict) else {}
    # model_cpcv is what the registration gate read for model_cpcv_failed (the outer-OOF evidence when the
    # cohort has one); without it the FAIL cannot be explained, so it stays.
    cpcv = registration.get("model_cpcv")
    if "model_cpcv_failed" in failed and (not isinstance(cpcv, dict) or _cpcv_structural_failures(cpcv)):
        # The CPCV FAIL carries a structural cause (rows, coverage, folds, artifact contract): kept.
        structural.append("model_cpcv_failed")
    state = str(row.get("state") or "")
    # offline_failed is re-read only when it lists its failures and every one is a performance verdict.
    if not structural and ((state == "offline_failed" and failed) or state == "offline_passed_weak"):
        out.update(state="offline_passed", offline_gate_status="passed", offline_gate_decision="PASS",
                   offline_gate_failed_gates="[]")
    elif not structural:
        out.update(offline_gate_failed_gates="[]")
    return out


# N13 challenger block precheck (Wei 11/29): one challenger whose full-fit fails blocks the whole S
# (fail-closed, write-once), so an alias whose market block cannot be full-fit from the release prep is
# refused before the selection is sealed. Read-only Modal function (cpu 2, 4 GiB, timeout 1800 s).
BLOCK_PRECHECK_FUNCTION = "precheck_market_conditioner_release"
BLOCK_PRECHECK_SCHEMA = "market-challenger-block-precheck-v2"
# The bucket N13 actually read (echo). A wrong bucket that exists reads as "No such object", a data
# code that would seal every market alias out of the month, so a mismatch is a failed call, not data.
BLOCK_PRECHECK_BUCKET_FIELD = "gcs_bucket"
BLOCK_PRECHECK_TIMEOUT_S = 1860.0  # the function's 1800 s plus lookup and transport
BLOCK_PRECHECK_CALL = None  # tests: async callable(payload) -> receipt; production calls Modal


def release_prep_snapshot(manifest: dict) -> dict:
    """The full-fit prep the release contract binds: the prefix and checksum dispatch_oof_full_fit_training
    passes as prebuilt_prep_gcs_prefix / prebuilt_prep_manifest_checksum (the trigger reads
    <prefix>/prep/manifest.json and verifies that checksum)."""
    prefix = str(manifest.get("prep_gcs_prefix") or "").strip().rstrip("/")
    prep = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), dict) else {}
    return {"manifest_path": f"{prefix}/prep/manifest.json" if prefix else "",
            "manifest_checksum": str(prep.get("manifest_checksum") or "")}


async def _modal_block_precheck(payload: dict) -> dict:
    from services.modal_client import _modal_remote_call
    return await _modal_remote_call(BLOCK_PRECHECK_FUNCTION, payload, source="r33_block_precheck")


BLOCK_PRECHECK_CODE_PREFIX = "market_challenger_precheck_"  # N13 PRECHECK_REASON_CODES, "<code>:<detail>"
BLOCK_PRECHECK_UNAVAILABLE = "r33_block_precheck_unavailable"


def _block_precheck_problem(receipt, *, snapshot: dict, through: str, aliases, bucket_name: str) -> str | None:
    """Why `receipt` is not an answer to this request, or None. Every case here is the call's failure,
    not a fact about the prep: prep_manifest_checksum, through and gcs_bucket are N13's echoes (the
    prep's own identity is checked inside the precheck and comes back per alias as a data code)."""
    if not isinstance(receipt, dict):
        return "not_an_object"
    if receipt.get("schema_version") != BLOCK_PRECHECK_SCHEMA:
        return "schema_version"
    if str(receipt.get("prep_manifest_checksum") or "") != snapshot["manifest_checksum"]:
        return "prep_manifest_checksum_echo"
    if str(receipt.get("through") or "")[:10] != through:
        return "through_echo"
    if not bucket_name or receipt.get(BLOCK_PRECHECK_BUCKET_FIELD) != bucket_name:
        return "bucket_echo"
    results = receipt.get("results")
    if not isinstance(results, dict):
        return "results"
    for alias in aliases:
        if alias not in results:
            return f"alias_missing:{alias}"
        value = results[alias]
        if value is not None and (not isinstance(value, str) or not value.startswith(BLOCK_PRECHECK_CODE_PREFIX)):
            return f"result_type:{alias}"
    return None


MASTER_PRECHECK_ALIASES: tuple[str, ...] = (
    "MASTER",
    "MASTER_RESID3",
    "MASTER_MKT16O",
    "MASTER_RESID3_MKT16O",
)
MKT16_COVERAGE_EARLY_REPORT_SCHEMA = "r33-mkt16-coverage-early-report-v1"


def _transform_step_set(transform: str) -> frozenset[str]:
    """Split a '+'-joined variant transform spec into exact step tokens (never substring match)."""
    return frozenset(step.strip() for step in str(transform or "").split("+") if step.strip())


def _effective_block_precheck_refusals(results: dict[str, str | None]) -> dict[str, str]:
    """Build {alias: refusal_reason} for select_roster from N13 market block precheck results.

    - Wei 2026-11-29 rule: base families (including MASTER) are NEVER refused by block precheck
      (a missing mkt16 block fails closed at release full-fit rather than silently dropping MASTER).
    - Wei 2026-12-20 AQ2 & #747 PR-2b: MASTER_RESID3, MASTER_MKT16O, and MASTER_RESID3_MKT16O are
      checked directly by N13 over the full prep range [signal_date_min, signal_date_max].
    - Data variants whose transform declares exact step `market_block:mkt16` inherit
      `ExtraTrees_MKT16`'s refusal; variants declaring exact step `market_block:mkt16o` inherit
      `ExtraTrees_MKT16O`'s refusal (exact token match: `mkt16o` NEVER matches `mkt16`).
    """
    from services.active8_release_model_profiles import VARIANT_DATA_TRANSFORMS
    from services.alpha_model_roster import R33_MODELS, R33_VARIANT_CHALLENGER_BASE

    base_families = frozenset(R33_MODELS)
    refusals = {
        alias: reason
        for alias, reason in (results or {}).items()
        if reason is not None and alias not in base_families
    }
    for proxy_alias, required_step in (
        ("ExtraTrees_MKT16", "market_block:mkt16"),
        ("ExtraTrees_MKT16O", "market_block:mkt16o"),
    ):
        arm_failure = refusals.get(proxy_alias)
        if arm_failure is not None:
            for alias, (_family, variant) in R33_VARIANT_CHALLENGER_BASE.items():
                steps = _transform_step_set(VARIANT_DATA_TRANSFORMS.get(variant, ""))
                if required_step in steps:
                    refusals.setdefault(alias, arm_failure)
    return refusals


def _build_master_mkt16_early_report(manifest: dict, *, through: str, results: dict[str, str | None]) -> dict:
    """Summarize MASTER / MASTER_RESID3 (P & O) full-prep coverage status from an N13 precheck receipt."""
    prep = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), dict) else {}
    snapshot = release_prep_snapshot(manifest)
    master_reason = results.get("MASTER")
    master_resid3_reason = results.get("MASTER_RESID3")
    master_mkt16o_reason = results.get("MASTER_MKT16O")
    master_resid3_mkt16o_reason = results.get("MASTER_RESID3_MKT16O")
    return {
        "schema_version": MKT16_COVERAGE_EARLY_REPORT_SCHEMA,
        "prep_manifest_checksum": snapshot["manifest_checksum"] or None,
        "signal_date_min": str(prep.get("signal_date_min") or "")[:10] or None,
        "signal_date_max": str(prep.get("signal_date_max") or "")[:10] or None,
        "through": through,
        "master_would_fail_closed": master_reason is not None,
        "master_reason": master_reason,
        "master_resid3_reason": master_resid3_reason,
        "master_o_would_fail_closed": master_mkt16o_reason is not None,
        "master_mkt16o_reason": master_mkt16o_reason,
        "master_resid3_mkt16o_reason": master_resid3_mkt16o_reason,
    }


async def master_mkt16_coverage_early_report(manifest: dict, *, through: str, bucket_name: str) -> dict:
    """Wei 2026-12-20 AQ2: read-only pre-trigger check reporting whether MASTER's full-prep mkt16
    range [signal_date_min, signal_date_max] is covered before January monthly trigger."""
    aliases = list(MASTER_PRECHECK_ALIASES)
    snapshot = release_prep_snapshot(manifest)
    record = {"schema_version": MKT16_COVERAGE_EARLY_REPORT_SCHEMA, "through": through,
              "prep_manifest_checksum": snapshot["manifest_checksum"] or None}

    def unavailable(detail: str) -> dict:
        return {**record, "status": "unavailable", "reason": BLOCK_PRECHECK_UNAVAILABLE,
                "detail": detail, "master_would_fail_closed": True}
    try:
        receipt = await asyncio.wait_for((BLOCK_PRECHECK_CALL or _modal_block_precheck)(
            {"dataset_snapshot": snapshot, "through": through, "aliases": aliases}), timeout=BLOCK_PRECHECK_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001
        return unavailable(f"call_failed:{type(exc).__name__}")
    problem = _block_precheck_problem(receipt, snapshot=snapshot, through=through, aliases=aliases,
                                      bucket_name=bucket_name)
    if problem:
        return unavailable(f"receipt_invalid:{problem}")
    results = {alias: receipt["results"][alias] for alias in aliases}
    return {"status": "ok", "reason": None, **_build_master_mkt16_early_report(manifest, through=through, results=results)}


async def challenger_block_precheck(manifest: dict, *, through: str, bucket_name: str) -> dict:
    """The block precheck of this run's market challenger aliases plus MASTER / MASTER_RESID3 full-prep
    mkt16 coverage (Wei 2026-12-20 AQ2).

    status ok: N13 answered for this request; results{alias: None | "<market_challenger_precheck_*>:<detail>"}
    are facts about the release prep (a refused challenger is out; MASTER base family is never dropped
    by precheck per Wei 11/29 and is surfaced in `master_mkt16_early_report`).
    status unavailable (Wei 11/29): the call failed, timed out, or returned no valid answer
    (reason r33_block_precheck_unavailable, detail says which). Nothing may be sealed on it: the lifecycle
    fails before the selection and the next run prechecks again."""
    from services.alpha_model_roster import R33_MARKET_CHALLENGER_MODELS
    aliases = [*R33_MARKET_CHALLENGER_MODELS, *MASTER_PRECHECK_ALIASES]
    snapshot = release_prep_snapshot(manifest)
    record = {"schema_version": BLOCK_PRECHECK_SCHEMA, "through": through,
              "prep_manifest_checksum": snapshot["manifest_checksum"] or None}

    def unavailable(detail: str) -> dict:
        return {**record, "status": "unavailable", "reason": BLOCK_PRECHECK_UNAVAILABLE, "detail": detail}
    try:
        receipt = await asyncio.wait_for((BLOCK_PRECHECK_CALL or _modal_block_precheck)(
            {"dataset_snapshot": snapshot, "through": through, "aliases": aliases}), timeout=BLOCK_PRECHECK_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 - a failed or timed-out call is never an answer
        return unavailable(f"call_failed:{type(exc).__name__}")
    problem = _block_precheck_problem(receipt, snapshot=snapshot, through=through, aliases=aliases,
                                      bucket_name=bucket_name)
    if problem:
        return unavailable(f"receipt_invalid:{problem}")
    try:
        digest = hashlib.sha256(_canonical(receipt).encode("utf-8")).hexdigest()
    except (TypeError, ValueError):  # NaN or keys that do not sort: not a sealable answer
        return unavailable("receipt_invalid:not_canonical")
    results = {alias: receipt["results"][alias] for alias in aliases}
    return {
        **record,
        "status": "ok",
        "reason": None,
        "receipt_sha256": digest,
        "results": results,
        "master_mkt16_early_report": _build_master_mkt16_early_report(manifest, through=through, results=results),
    }


def register_candidates(rows: list[dict], *, release_models, expected_run_id: str, upsert=None,
                        selection_stamp: dict | None = None,
                        deployment_epochs: dict[str, dict] | None = None,
                        bucket=None) -> dict:
    """Mark every roster model's full-fit row as a candidate awaiting Wei; no pointer is written.
    selection_stamp (r33_roster_selection.selection_stamp): the sealed S these rows were trained for."""
    if upsert is None:
        from services.model_artifact_registry import upsert_artifact_record as upsert
    from services.r33_full_fit_epochs import applicable_aliases
    sources = _select_sources(rows, release_models)
    errors = [
        name for name in release_models
        if name not in sources
        or str(sources[name].get("training_run_id") or "") != expected_run_id
        or str(sources[name].get("state") or "") in {"registration_failed", "rejected"}
        or not sources[name].get("artifact_path") or not sources[name].get("checksum")
    ]
    if errors:
        raise RuntimeError("r33_candidate_sources_invalid:" + ",".join(errors))
    epoch_targets = applicable_aliases(release_models)
    if deployment_epochs is not None or epoch_targets:
        for name in epoch_targets:
            row = sources[name]
            offline_raw = row.get("offline_evidence_json")
            offline = json.loads(offline_raw) if isinstance(offline_raw, str) and offline_raw.strip() else (
                offline_raw if isinstance(offline_raw, dict) else {}
            )
            reg = offline.get("registration") if isinstance(offline.get("registration"), dict) else {}
            contract_stage = reg.get("release_training_contract") if isinstance(reg.get("release_training_contract"), dict) else {}
            expected_map = deployment_epochs if deployment_epochs is not None else contract_stage.get("deployment_epochs")
            if expected_map is None:
                continue
            expected_entry = expected_map.get(name) if isinstance(expected_map, dict) else None
            if not isinstance(expected_entry, dict) or not isinstance(expected_entry.get("epochs"), int) or isinstance(expected_entry.get("epochs"), bool):
                raise RuntimeError(f"r33_candidate_deployment_epochs_missing:{name}")
            meta = reg.get("metadata") if isinstance(reg.get("metadata"), dict) else None
            if bucket is not None and row.get("metadata_path"):
                from services.model_artifact_registry import _json_safe as _registry_json_safe
                blob = bucket.blob(str(row["metadata_path"]))
                if not blob.exists():
                    raise RuntimeError(f"r33_candidate_metadata_missing:{name}")
                disk_meta = json.loads(blob.download_as_text())
                if meta is not None and _registry_json_safe(meta) != _registry_json_safe(disk_meta):
                    raise RuntimeError(f"r33_candidate_metadata_mismatch:{name}")
                meta = disk_meta
            if not isinstance(meta, dict):
                raise RuntimeError(f"r33_candidate_deployment_epochs_metadata_missing:{name}")
            dep_fit = meta.get("deployment_fit") if isinstance(meta.get("deployment_fit"), dict) else {}
            dep_ep = dep_fit.get("epochs")
            if not isinstance(dep_ep, int) or isinstance(dep_ep, bool) or dep_ep != expected_entry["epochs"]:
                raise RuntimeError(
                    f"r33_candidate_deployment_epochs_mismatch:{name}:"
                    f"expected={expected_entry['epochs']}:actual={dep_ep}"
                )
            fit_rep = meta.get("fit_report") if isinstance(meta.get("fit_report"), dict) else {}
            if "fold_values" in expected_entry and fit_rep.get("fold_early_stop_epochs") != expected_entry["fold_values"]:
                raise RuntimeError(f"r33_candidate_fold_epochs_mismatch:{name}")
    artifacts = {}
    for name in release_models:
        row = {**sources[name], "promotion_decision": PROMOTION_DECISION, "approval_state": "required"}
        if selection_stamp is not None:
            row = _selected_row(row, selection_stamp)
        upsert(row)
        artifacts[name] = {key: row.get(key) for key in (
            "artifact_id", "version", "artifact_path", "metadata_path", "checksum", "state")}
    return {"status": REGISTRY_STATUS, "promotion_decision": PROMOTION_DECISION,
            "training_run_id": expected_run_id, "artifacts": artifacts, "ensemble_candidate": None}


def candidate_registry_complete(registry: dict | None, release_models) -> bool:
    registry = registry if isinstance(registry, dict) else {}
    artifacts = registry.get("artifacts") if isinstance(registry.get("artifacts"), dict) else {}
    return (registry.get("status") == REGISTRY_STATUS
            and registry.get("promotion_decision") == PROMOTION_DECISION
            and set(artifacts) == set(release_models)
            and all(item.get("artifact_id") and item.get("checksum") for item in artifacts.values()))


SEALED_CHECKS = ("leakage", "inversion", "tail_guard")


def _scope_values(node, key: str) -> list:
    """Every value stored under key anywhere in an artifact's metadata."""
    found, stack = [], [node]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            if key in item:
                found.append(item[key])
            stack.extend(v for v in item.values() if isinstance(v, (dict, list)))
        elif isinstance(item, list):
            stack.extend(v for v in item if isinstance(v, (dict, list)))
    return found


def artifacts_missing_pit_binding(bucket, registry: dict, *, receipt_sha256: str, contract_version) -> list[str]:
    """Models whose full-fit metadata does not record this run's PIT receipt and contract version.

    The prep echoes the contract it applied; trainers do not. A trainer that dropped the
    fields (e.g. an older Modal image) would leave an artifact trained on lagged features
    that serving, seeing no version, would feed unlagged ones (C28-02 C2/C6).
    """
    missing = []
    for name, item in sorted((registry.get("artifacts") or {}).items()):
        path = str((item or {}).get("metadata_path") or "")
        try:
            blob = bucket.blob(path)
            meta = json.loads(blob.download_as_text()) if path and blob.exists() else None
        except (ValueError, TypeError):
            meta = None
        flags = _scope_values(meta, "point_in_time_vintage_certified")
        if (not isinstance(meta, dict) or not flags or any(flag is not True for flag in flags)
                or set(_scope_values(meta, "pit_certification_sha256")) != {receipt_sha256}
                or set(_scope_values(meta, "pit_contract_version")) != {contract_version}):
            missing.append(name)
    return missing


def _artifact_train_label_known_max(metadata: dict) -> str | None:
    split = metadata.get("split_metadata") if isinstance(metadata.get("split_metadata"), dict) else {}
    # Every R33 family writes an explicit attestation (trainer report key per family).
    # A model without one (e.g. a pre-R33 NF artifact with only train_end) stays unattested.
    for key in ("train_label_known_max", "training_label_known_max"):
        if split.get(key):
            return str(split[key])[:10]
    return None


# Full-fit trainer shapes. Cross-sectional (universal_training / tabm_training / GNN; challengers train on
# their base family's trainer): deployment_fit.label_known_date_max + deployment_fit.input_scope.
# TimeXer (timexer_job): deployment_fit.training_label_known_max + top-level input_scope.
# neuralforecast (PatchTST / iTransformer, complete_nf_window_scope): top-level input_scope, whose
# actual_label_known_at_max is the aligned panel's last label (the trainer value).
def _full_fit_attestation(metadata: dict, fit: dict, model_name: str) -> tuple[dict | None, object]:
    """(input scope, trainer label maximum) where this model's trainer writes them."""
    from services.alpha_model_roster import NEURALFORECAST_MODELS
    if model_name == "TimeXer":
        return metadata.get("input_scope"), fit.get("training_label_known_max")
    if model_name in NEURALFORECAST_MODELS:
        scope = metadata.get("input_scope")
        return scope, scope.get("actual_label_known_at_max") if isinstance(scope, dict) else None
    return fit.get("input_scope"), fit.get("label_known_date_max")


def full_fit_label_known_max(metadata: dict, *, model_name: str, knowledge_cutoff_date: str,
                             pit_certification_sha256: str) -> str:
    """The latest label a deployment (full-fit) artifact trained on, or ValueError.

    Full-fit metadata has no split_metadata (that is the fold artifacts' attestation, read by
    _artifact_train_label_known_max for the leakage check). Each trainer shape is read where it
    writes (_full_fit_attestation): the trainer's own label maximum and the controller-derived
    input scope (full_fit_scope.bounds: label_known_at_max is the scope ceiling, plus the PIT flags).
    The trainer value may sit below the ceiling (the last scoped dates can lack mature labels) but
    never above it; both present must be on or before the cutoff, and the trainer value is
    returned. The scope must be PIT-certified: that flag only comes from the controller's receipt,
    and the bundle pins the artifact checksums but not the metadata file read here (so it must also
    name model_name and the bundle's own PIT receipt, as artifacts_missing_pit_binding does at
    sealing).
    """
    from datetime import date

    def iso(value):
        try:
            return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
        except ValueError:
            return False
    if not iso(knowledge_cutoff_date):
        raise ValueError("full_fit_knowledge_cutoff_not_a_date")
    fit = metadata.get("deployment_fit") if isinstance(metadata, dict) else None
    if not isinstance(fit, dict) or fit.get("performed") is not True:
        raise ValueError("full_fit_not_performed")
    if metadata.get("model_name") != model_name:
        raise ValueError("full_fit_metadata_model_mismatch")
    scope, trainer = _full_fit_attestation(metadata, fit, model_name)
    if not isinstance(scope, dict) or scope.get("point_in_time_vintage_certified") is not True:
        raise ValueError("full_fit_scope_not_pit_certified")
    if (not isinstance(pit_certification_sha256, str) or not pit_certification_sha256
            or scope.get("pit_certification_sha256") != pit_certification_sha256):
        raise ValueError("full_fit_scope_pit_receipt_mismatch")
    ceiling = scope.get("label_known_at_max")
    present = [v for v in (trainer, ceiling) if v is not None]
    if not present:
        raise ValueError("full_fit_label_known_max_missing")
    if not all(iso(v) for v in present):
        raise ValueError("full_fit_label_known_max_not_a_date")
    if any(v > knowledge_cutoff_date for v in present):
        raise ValueError("full_fit_label_known_max_after_cutoff")
    if trainer is not None and ceiling is not None and trainer > ceiling:
        raise ValueError(f"full_fit_label_known_max_exceeds_scope:{trainer}>{ceiling}")
    return trainer if trainer is not None else ceiling


def fold_receipts(manifest: dict, bucket) -> list[dict]:
    """One receipt per fold whose every model attests the latest label it trained on.

    A fold with any unattested model is left out, so the leakage check fails it.
    """
    from services.oof_npz_safe import load_oof_npz, resolve_oof_legacy_mode

    use_legacy = resolve_oof_legacy_mode(manifest, context="r33_monthly_lifecycle.fold_receipts")
    receipts = []
    for window in manifest.get("windows") or []:
        per_model = {}
        for name in manifest["model_set"]:
            metric = (window.get("model_metrics") or {}).get(name) or {}
            raw = bucket.blob(str(metric.get("oof_artifact") or "")).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != str(metric.get("artifact_checksum") or ""):
                raise ValueError(f"r33_fold_artifact_checksum_mismatch:w{window['window_id']}:{name}")
            metadata = json.loads(str(load_oof_npz(raw, legacy=use_legacy)["metadata"].item()))
            per_model[name] = _artifact_train_label_known_max(metadata)
        if all(per_model.values()):
            receipts.append({"fold_id": f"w{window['window_id']}",
                             "test_start": str((window.get("test_range") or [None])[0])[:10],
                             "train_label_known_max": max(per_model.values()), "per_model": per_model})
    return receipts


def roster_fold_receipts(attestations: dict[str, dict], roster, folds) -> list[dict]:
    """fold_receipts for the roster S from per-model attestations (families and challengers): one
    receipt per fold whose every S model attests; a fold with an unattested S model is left out, so
    the leakage check fails it. For S == model_set this equals fold_receipts(manifest, bucket)."""
    receipts = []
    for fold in folds:
        per_model = {}
        for name in roster:
            item = (attestations.get(name) or {}).get(fold) or {}
            per_model[name] = item.get("train_label_known_max") if item.get("status", "ready") == "ready" else None
        starts = {str((attestations.get(name) or {}).get(fold, {}).get("test_start") or "") for name in roster}
        if all(per_model.values()) and len(starts) == 1:
            receipts.append({"fold_id": fold, "test_start": starts.pop(),
                             "train_label_known_max": max(per_model.values()), "per_model": per_model})
    return receipts


SELECTION_TABLE = "r33_roster_selection_v1"


def publish_selection_evidence(*, execute, query, receipt: dict, receipt_path: str, receipt_checksum: str) -> dict:
    """Idempotent D1 row for /v1/models/roster (Grafana): the receipt is the write-once owner; the row is
    inserted once and read back, and a row for the same cohort with another checksum fails."""
    from services.r33_roster_selection import evidence
    body = evidence(receipt)
    # Only the primary-key conflict is ignored (a replay); a CHECK violation raises instead of vanishing.
    execute(f"INSERT INTO {SELECTION_TABLE} (cohort_id, manifest_checksum, knowledge_cutoff_date, "
            "schema_version, status, selected_json, evidence_json, receipt_path, receipt_checksum) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(cohort_id) DO NOTHING",
            [receipt["cohort_id"], receipt["manifest_checksum"], receipt["knowledge_cutoff_date"],
             body["schema_version"], body["status"], _canonical(body["selected"]), _canonical(body),
             receipt_path, receipt_checksum])
    rows = query(f"SELECT receipt_checksum, manifest_checksum, status, selected_json FROM {SELECTION_TABLE} "
                 "WHERE cohort_id = ?", [receipt["cohort_id"]])
    row = rows[0] if rows else {}
    if (row.get("receipt_checksum") != receipt_checksum or row.get("manifest_checksum") != receipt["manifest_checksum"]
            or row.get("status") != body["status"] or row.get("selected_json") != _canonical(body["selected"])):
        raise ValueError("r33_roster_selection_evidence_row_mismatch")
    return {"table": SELECTION_TABLE, "cohort_id": receipt["cohort_id"], "receipt_checksum": receipt_checksum}


def load_raw_open_close(bucket, sequence_gcs_prefix: str, *, start: str):
    """Raw (unadjusted) open/close from the cohort's sealed single price capture."""
    import polars as pl
    from services.training_source_preflight import _sealed_manifest
    sequence = _sealed_manifest(bucket, sequence_gcs_prefix, "sequence_manifest.json", compact=True)
    daily = [r for r in sequence.get("lane_reports", []) if r.get("lane") == "daily_price"]
    if len(daily) != 1 or not isinstance(daily[0].get("source_uri"), dict):
        raise ValueError("r33_price_capture_single_source_required")
    price_root = str(daily[0]["source_uri"].get("close") or "").split("/", 3)[3].rsplit("/", 1)[0]
    raw_manifest = bucket.blob(price_root + "/manifest.json").download_as_bytes()
    checksums = json.loads(raw_manifest).get("checksums") or {}
    frames = []
    for field in ("open", "close"):
        raw = bucket.blob(f"{price_root}/{field}.parquet").download_as_bytes()
        if hashlib.sha256(raw).hexdigest() != checksums.get(field):
            raise ValueError(f"r33_price_capture_checksum_mismatch:{field}")
        wide = (pl.read_parquet(io.BytesIO(raw)).with_columns(pl.col("date").cast(pl.String).str.slice(0, 10))
                .filter(pl.col("date") >= start))
        frames.append(wide.unpivot(index="date", variable_name="symbol", value_name=field)
                      .with_columns(pl.col(field).cast(pl.Float64, strict=False)))
    prices = (frames[0].join(frames[1], on=["date", "symbol"], how="inner")
              .filter(pl.col("open").is_finite() & pl.col("close").is_finite() & (pl.col("close") > 0)))
    return prices, {"price_capture_manifest": price_root + "/manifest.json",
                    "manifest_sha256": hashlib.sha256(raw_manifest).hexdigest(), "rows": prices.height}


def oof_frame(predictions: list[dict], limit_up):
    """Long OOF rows (date, symbol, model) with the entry-limit-up flag."""
    import polars as pl
    frame = pl.DataFrame({column: [row[column] for row in predictions] for column in OOF_COLUMNS})
    flags = limit_up.unique().with_columns(pl.lit(True).alias("entry_limit_up"))
    return (frame.join(flags, on=["prediction_date", "symbol"], how="left")
            .with_columns(pl.col("entry_limit_up").fill_null(False)))


def _coverage(index: dict, manifest: dict) -> dict:
    return {"date_count": index["prediction_dates"], "min_date": index["min_date"],
            "max_date": index["max_date"], "base_max_date": index["max_date"],
            "manifest_declared_end_date": manifest.get("end_date"),
            "declared_end_matches_physical": index["max_date"] == manifest.get("end_date")}


def oof_execution_receipt_path(cohort_id: str) -> str:
    """Canonical GCS path for a cohort's OOF execution receipt (shared contract with C5/C4)."""
    cid = str(cohort_id or "").strip()
    if not cid:
        raise ValueError("cohort_id is required")
    return f"walk_forward/oof_cohorts/{cid}/{OOF_EXECUTION_RECEIPT_FILENAME}"


def full_fit_execution_receipt_path(cohort_id: str, knowledge_cutoff_date: str, run_id: str) -> str:
    """Canonical GCS path for a full-fit execution receipt (shared contract with C4)."""
    cid = str(cohort_id or "").strip()
    cutoff = str(knowledge_cutoff_date or "").strip()
    rid = str(run_id or "").strip()
    if not cid or not cutoff or not rid:
        raise ValueError("cohort_id, knowledge_cutoff_date, and run_id are required")
    return f"walk_forward/oof_cohorts/{cid}/full_fit/{cutoff}.{rid}.{OOF_EXECUTION_RECEIPT_FILENAME}"


def _cohort_sidecar_path(manifest_path: str, filename: str) -> str:
    text = str(manifest_path or "").strip()
    prefix = text.rsplit("/", 1)[0] if "/" in text else ""
    return f"{prefix}/{filename}" if prefix else filename


def _normalize_producer(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        return ""
    token = value.strip().lower()
    if not token:
        return ""
    if token == "colab" or token.startswith(("colab_", "colab-", "colab:")):
        return "colab"
    if token == "modal" or token.startswith(("modal_", "modal-", "modal:")):
        return "modal"
    return token


def _extract_named_producer(mapping: dict, *, keys: tuple[str, ...], error_prefix: str,
                            required: bool) -> tuple[str | None, str | None]:
    found: dict[str, str] = {}
    for key in keys:
        if key in mapping and mapping[key] is not None:
            normalized = _normalize_producer(mapping[key])
            if not normalized:
                return None, f"{error_prefix}_{key}_invalid"
            found[key] = normalized
    if not found:
        return (None, f"{error_prefix}_producer_missing") if required else (None, None)
    unique = set(found.values())
    if len(unique) > 1:
        return None, f"{error_prefix}_producer_conflict"
    return next(iter(unique)), None


def _extract_receipt_lock_sha256(receipt: dict | None) -> tuple[str | None, str | None]:
    if not isinstance(receipt, dict):
        return None, "execution_receipt_missing"
    found: dict[str, str] = {}
    for key in ("lock_sha256", "lock_sha"):
        if key in receipt and receipt[key] is not None:
            raw = receipt[key]
            if not isinstance(raw, str) or not raw.strip() or raw.strip() != raw:
                return None, f"execution_receipt_{key}_invalid"
            found[key] = raw
    if not found:
        return None, "lock_sha256_missing"
    unique = set(found.values())
    if len(unique) > 1:
        return None, "lock_sha256_conflict"
    return next(iter(unique)), None


def _is_tree_roster_model(model_name: str) -> bool:
    """Return True if `model_name` is a CPU tree model or tree-based challenger in `alpha_model_roster`."""
    if model_name in _EQUIVALENCE_TREE_BASE_FAMILIES:
        return True
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_VARIANT_CHALLENGER_BASE

    base_spec = R33_CHALLENGER_BASE.get(model_name) or R33_VARIANT_CHALLENGER_BASE.get(model_name)
    if isinstance(base_spec, (tuple, list)) and base_spec:
        return str(base_spec[0]).strip() in _EQUIVALENCE_TREE_BASE_FAMILIES
    return False


def _extract_receipt_gpu_type(
    receipt: dict | None,
    *,
    default_if_missing: str | None = EQUIVALENCE_LEGACY_DEFAULT_GPU_TYPE,
) -> tuple[str | None, str | None]:
    """Extract strict `gpu_type` (`'A100'` or `'L4'`) from an execution receipt.

    Legacy OOF receipts without `gpu_type` default to `'L4'` when `default_if_missing='L4'`.
    Pre-seal A100 verification passes `default_if_missing=None` so missing `gpu_type` fails closed.
    """
    if not isinstance(receipt, dict):
        return None, "execution_receipt_missing"
    runtime = str(receipt.get("producer_runtime") or "").strip().lower()
    runtime_gpu = {"colab-a100": "A100", "colab-l4": "L4"}.get(runtime)
    if "gpu_type" not in receipt or receipt["gpu_type"] is None:
        if runtime_gpu == "A100":
            return None, "execution_receipt_gpu_type_missing"
        if default_if_missing is not None:
            return default_if_missing, None
        return None, "execution_receipt_gpu_type_missing"
    raw = receipt["gpu_type"]
    if not isinstance(raw, str) or raw not in EQUIVALENCE_VALID_GPU_TYPES:
        return None, "execution_receipt_gpu_type_invalid"
    if runtime_gpu is not None and runtime_gpu != raw:
        return None, "execution_receipt_gpu_type_runtime_conflict"
    return raw, None


def equivalence_table_key(lock_sha256: str, gpu_type: str) -> str:
    """Return canonical equivalence table lookup key for `(lock_sha256, gpu_type)` (Card #996 §4).

    - L4 uses `<lock_sha256>` (preserving existing L4 row untouched).
    - A100 uses `<lock_sha256>|A100` (separate row; never falls back to L4).
    """
    if gpu_type == "A100":
        return f"{lock_sha256}|A100"
    if gpu_type == "L4":
        return lock_sha256
    raise ValueError(f"invalid_equivalence_gpu_type:{gpu_type!r}")


def load_colab_equivalence_table(path: Path | str | None = None) -> tuple[dict[str, dict[str, str]] | None, str | None]:
    """Load and strictly validate r33_colab_equivalence_v1.json.

    Schema:
      {
        "<lock_sha256>": { "<canonical_model_name>": "E"|"N"|"D", "evidence": "<audit path>" },
        "<lock_sha256>|A100": { "<canonical_model_name>": "E"|"N"|"R"|"D", "evidence": "<audit path>" }
      }
    Model keys MUST be alpha_model_roster canonical names (e.g., "LightGBM", "ExtraTrees_MKT9",
    "LightGBM_NOETF"), never lowercase slot aliases.
    Fail-closed on unreadable, non-JSON, non-object, invalid metadata, or invalid grade values.
    """
    target = Path(path) if path is not None else COLAB_EQUIVALENCE_TABLE_PATH
    try:
        raw = target.read_text(encoding="utf-8")
    except OSError:
        return None, "equivalence_table_unreadable"
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None, "equivalence_table_invalid_json"
    if not isinstance(parsed, dict):
        return None, "equivalence_table_not_an_object"
    for lock_key, entry in parsed.items():
        if not isinstance(lock_key, str) or not lock_key.strip() or lock_key.strip() != lock_key:
            return None, "equivalence_table_lock_key_invalid"
        if "|" in lock_key:
            parts = lock_key.split("|")
            if len(parts) != 2 or not parts[0].strip() or parts[0].strip() != parts[0] or parts[1] not in EQUIVALENCE_VALID_GPU_TYPES:
                return None, "equivalence_table_lock_key_invalid"
        if not isinstance(entry, dict):
            return None, f"equivalence_table_entry_invalid:{lock_key}"
        for key, val in entry.items():
            if key in EQUIVALENCE_METADATA_KEYS:
                if not isinstance(val, str) or not val.strip():
                    return None, f"equivalence_table_evidence_invalid:{lock_key}"
                continue
            if not isinstance(key, str) or not key.strip():
                return None, f"equivalence_table_model_key_invalid:{lock_key}"
            if not isinstance(val, str) or val not in EQUIVALENCE_VALID_GRADES:
                return None, f"equivalence_table_grade_invalid:{lock_key}:{key}"
    return parsed, None


def _read_cohort_producer_artifacts(bucket, manifest_path: str) -> dict[str, Any]:
    """Read optional cohort execution_receipt.json and dispatch.json producer metadata."""
    receipt_path = _cohort_sidecar_path(manifest_path, OOF_EXECUTION_RECEIPT_FILENAME)
    dispatch_path = _cohort_sidecar_path(manifest_path, "dispatch.json")
    out: dict[str, Any] = {
        "execution_receipt_path": receipt_path,
        "execution_receipt": None,
        "execution_receipt_sha256": None,
        "execution_receipt_error": None,
        "dispatch_producer": None,
        "dispatch_full_fit_gpu_type": None,
        "dispatch_full_fit_lock_sha256": None,
        "dispatch_error": None,
    }
    receipt_blob = bucket.blob(receipt_path)
    if receipt_blob.exists():
        try:
            receipt, receipt_sha = _read(receipt_blob)
        except (ValueError, TypeError, UnicodeDecodeError):
            out["execution_receipt_error"] = "execution_receipt_invalid_json"
        else:
            if not isinstance(receipt, dict):
                out["execution_receipt_error"] = "execution_receipt_not_an_object"
            else:
                out["execution_receipt"] = receipt
                out["execution_receipt_sha256"] = receipt_sha
    dispatch_blob = bucket.blob(dispatch_path)
    if dispatch_blob.exists():
        try:
            dispatch, _ = _read(dispatch_blob)
        except (ValueError, TypeError, UnicodeDecodeError):
            out["dispatch_error"] = "dispatch_receipt_invalid_json"
        else:
            if not isinstance(dispatch, dict):
                out["dispatch_error"] = "dispatch_receipt_not_an_object"
            else:
                producer, err = _extract_named_producer(
                    dispatch, keys=("producer", "producer_runtime"), error_prefix="dispatch", required=False)
                if err:
                    out["dispatch_error"] = err
                else:
                    out["dispatch_producer"] = producer
                if "full_fit_gpu_type" in dispatch and dispatch["full_fit_gpu_type"] is not None:
                    out["dispatch_full_fit_gpu_type"] = dispatch["full_fit_gpu_type"]
                if "full_fit_lock_sha256" in dispatch and dispatch["full_fit_lock_sha256"] is not None:
                    out["dispatch_full_fit_lock_sha256"] = dispatch["full_fit_lock_sha256"]
    return out


def verify_full_fit_execution_receipt_before_seal(
    *,
    bucket,
    cohort_id: str,
    knowledge_cutoff_date: str,
    run_id: str,
    expected_gpu_type: str = "A100",
    expected_lock_sha256: str | None = None,
) -> dict[str, Any]:
    """Re-verify full-fit execution receipt's actual GPU type & lock before sealing bundle.json (Card #996 §4)."""
    receipt_path = full_fit_execution_receipt_path(cohort_id, knowledge_cutoff_date, run_id)
    blob = bucket.blob(receipt_path)
    if not blob.exists():
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": "full_fit_execution_receipt_missing",
            "receipt_path": receipt_path,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": None,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": None,
        }
    try:
        receipt, receipt_sha = _read(blob)
    except (ValueError, TypeError, UnicodeDecodeError):
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": "full_fit_execution_receipt_invalid_json",
            "receipt_path": receipt_path,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": None,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": None,
        }
    if not isinstance(receipt, dict):
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": "full_fit_execution_receipt_not_an_object",
            "receipt_path": receipt_path,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": None,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": None,
        }

    ff_prod, ff_prod_err = _extract_named_producer(
        receipt,
        keys=("producer_runtime", "producer", "runtime"),
        error_prefix="full_fit_execution_receipt",
        required=True,
    )
    if ff_prod_err or ff_prod != "colab":
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": ff_prod_err or f"full_fit_execution_receipt_producer_not_colab:{ff_prod}",
            "receipt_path": receipt_path,
            "receipt_sha256": receipt_sha,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": receipt.get("gpu_type"),
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": receipt.get("lock_sha256"),
        }

    actual_gpu, gpu_err = _extract_receipt_gpu_type(
        receipt, default_if_missing=None if expected_gpu_type == "A100" else EQUIVALENCE_LEGACY_DEFAULT_GPU_TYPE
    )
    if gpu_err or actual_gpu != expected_gpu_type:
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": gpu_err or f"full_fit_actual_gpu_type_mismatch:expected={expected_gpu_type}:actual={actual_gpu}",
            "receipt_path": receipt_path,
            "receipt_sha256": receipt_sha,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": actual_gpu,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": receipt.get("lock_sha256"),
        }

    actual_lock, lock_err = _extract_receipt_lock_sha256(receipt)
    if lock_err:
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": f"full_fit_{lock_err}",
            "receipt_path": receipt_path,
            "receipt_sha256": receipt_sha,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": actual_gpu,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": actual_lock,
        }
    if expected_lock_sha256 is not None and actual_lock != expected_lock_sha256:
        return {
            "allowed": False,
            "reason": MIXED_GPU_BLOCKED_REASON,
            "detail": "full_fit_lock_sha256_mismatch",
            "receipt_path": receipt_path,
            "receipt_sha256": receipt_sha,
            "expected_gpu_type": expected_gpu_type,
            "actual_gpu_type": actual_gpu,
            "expected_lock_sha256": expected_lock_sha256,
            "actual_lock_sha256": actual_lock,
        }

    return {
        "allowed": True,
        "reason": None,
        "detail": None,
        "receipt_path": receipt_path,
        "receipt_sha256": receipt_sha,
        "expected_gpu_type": expected_gpu_type,
        "actual_gpu_type": actual_gpu,
        "expected_lock_sha256": expected_lock_sha256,
        "actual_lock_sha256": actual_lock,
    }


def evaluate_cross_env_full_fit_guard(
    *,
    roster,
    execution_receipt: dict[str, Any] | None = None,
    execution_receipt_path: str | None = None,
    execution_receipt_sha256: str | None = None,
    execution_receipt_error: str | None = None,
    dispatch_producer: str | None = None,
    dispatch_error: str | None = None,
    manifest: dict[str, Any] | None = None,
    oof_producer: str | None = None,
    full_fit_producer: str | None = None,
    full_fit_gpu_type: str | None = None,
    full_fit_lock_sha256: str | None = None,
    equivalence_table_path: Path | str | None = None,
) -> dict[str, Any]:
    """Fail-closed Colab / cross-env / same-GPU equivalence guard before dispatching full-fit (board#700 / Wei D6 / Card #996 §4).

    Triggered whenever:
    - cohort execution_receipt (or dispatch/manifest/arg) indicates Colab / non-Modal OOF producer, OR
    - full_fit_producer differs from oof_producer (cross-env mismatch in either direction).

    Card #996 §4 A100 & Grade R rules:
    - Legacy receipts without `gpu_type` default to `'L4'` and look up `<lock_sha256>`.
    - A100 receipts look up `<lock_sha256>|A100` (never falls back to L4 row).
    - Grade `R` is allowed ONLY when ALL hold:
      1. OOF is Colab with `gpu_type="A100"`.
      2. Full-fit is Colab with `full_fit_gpu_type="A100"`.
      3. `full_fit_lock_sha256` equals OOF `lock_sha256`.
      4. Model is NOT a tree model.
    - Full-fit on Modal with any Grade `R` model, or mixed Colab GPUs (e.g. L4 OOF + A100 full-fit),
      or mismatched locks -> blocked with `r33_mixed_gpu_full_fit_blocked`.
    - Legacy Modal cohorts (no execution_receipt and both producers Modal) pass through untouched.
    """
    def _blocked(detail: str, *, reason: str = CROSS_ENV_BLOCKED_REASON, oof_prod=None, ff_prod=None,
                 lock_sha256=None, oof_gpu=None, ff_gpu=None, ff_lock=None, table_key=None,
                 blocked_models=None, grades=None, evidence=None, triggers=None) -> dict[str, Any]:
        return {
            "triggered": True,
            "allowed": False,
            "reason": reason,
            "detail": detail,
            "triggers": list(triggers or ()),
            "oof_producer": oof_prod,
            "full_fit_producer": ff_prod,
            "oof_gpu_type": oof_gpu,
            "full_fit_gpu_type": ff_gpu,
            "lock_sha256": lock_sha256,
            "full_fit_lock_sha256": ff_lock,
            "table_key": table_key,
            "execution_receipt_path": execution_receipt_path,
            "execution_receipt_sha256": execution_receipt_sha256,
            "blocked_models": dict(blocked_models or {}),
            "grades": dict(grades or {}),
            "evidence": evidence,
            "has_rank_similar_models": any(g == EQUIVALENCE_RANK_SIMILAR_GRADE for g in (grades or {}).values()),
            "requires_full_fit_a100_seal_check": False,
        }

    if execution_receipt_error:
        return _blocked(execution_receipt_error, triggers=["execution_receipt_error"])
    if dispatch_error:
        return _blocked(dispatch_error, triggers=["dispatch_error"])

    if full_fit_producer is None:
        ff_prod = "modal"
    else:
        ff_prod = _normalize_producer(full_fit_producer)
        if not ff_prod:
            return _blocked("full_fit_producer_invalid", ff_prod=full_fit_producer, triggers=["producer_invalid"])

    oof_signals: dict[str, str] = {}
    if execution_receipt is not None:
        if not isinstance(execution_receipt, dict):
            return _blocked("execution_receipt_not_an_object", ff_prod=ff_prod, triggers=["execution_receipt_error"])
        receipt_prod, receipt_err = _extract_named_producer(
            execution_receipt, keys=("producer_runtime", "producer", "runtime"),
            error_prefix="execution_receipt", required=True)
        if receipt_err:
            return _blocked(receipt_err, ff_prod=ff_prod, triggers=["execution_receipt_error"])
        oof_signals["execution_receipt"] = receipt_prod
    if dispatch_producer is not None:
        dp = _normalize_producer(dispatch_producer)
        if not dp:
            return _blocked("dispatch_producer_invalid", ff_prod=ff_prod, triggers=["dispatch_error"])
        oof_signals["dispatch"] = dp
    if isinstance(manifest, dict):
        manifest_prod, manifest_err = _extract_named_producer(
            manifest, keys=("producer", "producer_runtime"), error_prefix="manifest", required=False)
        if manifest_err:
            return _blocked(manifest_err, ff_prod=ff_prod, triggers=["manifest_error"])
        if manifest_prod is not None:
            oof_signals["manifest"] = manifest_prod
    if oof_producer is not None:
        ap = _normalize_producer(oof_producer)
        if not ap:
            return _blocked("oof_producer_invalid", ff_prod=ff_prod, triggers=["producer_invalid"])
        oof_signals["oof_producer_arg"] = ap

    if len(set(oof_signals.values())) > 1:
        return _blocked("oof_producer_conflict", oof_prod=oof_signals, ff_prod=ff_prod,
                        triggers=["oof_producer_conflict"])
    eff_oof_prod = next(iter(oof_signals.values())) if oof_signals else "modal"

    triggers: list[str] = []
    if eff_oof_prod == "colab":
        triggers.append("oof_producer_colab")
    elif eff_oof_prod != "modal":
        triggers.append(f"oof_producer_non_modal:{eff_oof_prod}")
    if ff_prod != eff_oof_prod:
        triggers.append(f"cross_env_producer_mismatch:{eff_oof_prod}->{ff_prod}")
    elif ff_prod != "modal" and not triggers:
        triggers.append(f"full_fit_producer_non_modal:{ff_prod}")

    if not triggers:
        return {
            "triggered": False,
            "allowed": True,
            "reason": None,
            "detail": None,
            "triggers": [],
            "oof_producer": eff_oof_prod,
            "full_fit_producer": ff_prod,
            "oof_gpu_type": None,
            "full_fit_gpu_type": None,
            "lock_sha256": None,
            "full_fit_lock_sha256": None,
            "table_key": None,
            "execution_receipt_path": execution_receipt_path if execution_receipt is not None else None,
            "execution_receipt_sha256": execution_receipt_sha256,
            "blocked_models": {},
            "grades": {},
            "evidence": None,
            "has_rank_similar_models": False,
            "requires_full_fit_a100_seal_check": False,
        }

    lock_sha256, lock_err = _extract_receipt_lock_sha256(execution_receipt)
    if lock_err:
        return _blocked(lock_err, oof_prod=eff_oof_prod, ff_prod=ff_prod, triggers=triggers)

    oof_gpu, oof_gpu_err = _extract_receipt_gpu_type(
        execution_receipt, default_if_missing=EQUIVALENCE_LEGACY_DEFAULT_GPU_TYPE
    )
    if oof_gpu_err or oof_gpu is None:
        return _blocked(
            oof_gpu_err or "execution_receipt_gpu_type_invalid",
            oof_prod=eff_oof_prod, ff_prod=ff_prod, lock_sha256=lock_sha256, triggers=triggers,
        )

    ff_gpu: str | None = None
    if full_fit_gpu_type is not None:
        if not isinstance(full_fit_gpu_type, str) or full_fit_gpu_type not in EQUIVALENCE_VALID_GPU_TYPES:
            return _blocked(
                "full_fit_gpu_type_invalid",
                reason=MIXED_GPU_BLOCKED_REASON,
                oof_prod=eff_oof_prod, ff_prod=ff_prod, lock_sha256=lock_sha256,
                oof_gpu=oof_gpu, ff_gpu=full_fit_gpu_type, triggers=triggers,
            )
        ff_gpu = full_fit_gpu_type

    ff_lock: str | None = None
    if full_fit_lock_sha256 is not None:
        if (
            not isinstance(full_fit_lock_sha256, str)
            or not full_fit_lock_sha256.strip()
            or full_fit_lock_sha256.strip() != full_fit_lock_sha256
        ):
            return _blocked(
                "full_fit_lock_sha256_invalid",
                reason=MIXED_GPU_BLOCKED_REASON,
                oof_prod=eff_oof_prod, ff_prod=ff_prod, lock_sha256=lock_sha256,
                oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=full_fit_lock_sha256, triggers=triggers,
            )
        ff_lock = full_fit_lock_sha256

    # Card #996 §4 / Test 3: Block mixed GPU types across Colab OOF & Colab full-fit (e.g. L4 OOF + A100 full-fit)
    # and block explicit lock_sha256 mismatch between OOF and full-fit.
    if eff_oof_prod == "colab" and ff_prod == "colab" and ff_gpu is not None and ff_gpu != oof_gpu:
        return _blocked(
            f"mixed_gpu_type:{oof_gpu}->{ff_gpu}",
            reason=MIXED_GPU_BLOCKED_REASON,
            oof_prod=eff_oof_prod, ff_prod=ff_prod, lock_sha256=lock_sha256,
            oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock, triggers=triggers,
        )
    if ff_lock is not None and ff_lock != lock_sha256:
        return _blocked(
            "full_fit_lock_sha256_mismatch",
            reason=MIXED_GPU_BLOCKED_REASON,
            oof_prod=eff_oof_prod, ff_prod=ff_prod, lock_sha256=lock_sha256,
            oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock, triggers=triggers,
        )

    table, table_err = load_colab_equivalence_table(equivalence_table_path)
    if table_err or table is None:
        return _blocked(table_err or "equivalence_table_unreadable", oof_prod=eff_oof_prod, ff_prod=ff_prod,
                        lock_sha256=lock_sha256, oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock, triggers=triggers)

    table_key = equivalence_table_key(lock_sha256, oof_gpu)
    entry = table.get(table_key)
    if entry is None:
        return _blocked("lock_sha256_not_in_table", oof_prod=eff_oof_prod, ff_prod=ff_prod,
                        lock_sha256=lock_sha256, oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock,
                        table_key=table_key, triggers=triggers)

    evidence = entry.get("evidence")
    roster_items = list(roster or ())
    if not roster_items:
        return _blocked("empty_roster", oof_prod=eff_oof_prod, ff_prod=ff_prod,
                        lock_sha256=lock_sha256, oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock,
                        table_key=table_key, evidence=evidence, triggers=triggers)

    blocked_models: dict[str, str] = {}
    grades: dict[str, str] = {}
    mixed_gpu_r_violation = False
    r_block_detail: str | None = None
    for model in roster_items:
        if not isinstance(model, str) or not model or model in EQUIVALENCE_METADATA_KEYS:
            blocked_models[str(model)] = "invalid_model_name"
            continue
        grade = entry.get(model)
        if grade is None:
            blocked_models[model] = "missing_from_table"
            continue
        grades[model] = grade
        if grade in EQUIVALENCE_ALLOWED_GRADES:
            continue
        if grade == EQUIVALENCE_RANK_SIMILAR_GRADE:
            if _is_tree_roster_model(model):
                blocked_models[model] = "tree_model_grade_R_disallowed"
                continue
            r_fail: str | None = None
            if eff_oof_prod != "colab" or oof_gpu != "A100":
                r_fail = "grade_R_requires_colab_a100_oof"
            elif ff_prod != "colab":
                r_fail = "grade_R_blocked_for_modal_full_fit"
            elif ff_gpu != "A100":
                r_fail = "grade_R_requires_colab_a100_full_fit"
            elif ff_lock is None or ff_lock != lock_sha256:
                r_fail = "grade_R_requires_matching_full_fit_lock_sha256"
            if r_fail is not None:
                mixed_gpu_r_violation = True
                if r_block_detail is None:
                    r_block_detail = r_fail
                blocked_models[model] = r_fail
            continue
        blocked_models[model] = f"grade_{grade}"

    if blocked_models:
        eff_reason = MIXED_GPU_BLOCKED_REASON if mixed_gpu_r_violation else CROSS_ENV_BLOCKED_REASON
        eff_detail = r_block_detail if (mixed_gpu_r_violation and r_block_detail) else "models_not_equivalent"
        return _blocked(eff_detail, reason=eff_reason, oof_prod=eff_oof_prod, ff_prod=ff_prod,
                        lock_sha256=lock_sha256, oof_gpu=oof_gpu, ff_gpu=ff_gpu, ff_lock=ff_lock,
                        table_key=table_key, blocked_models=blocked_models, grades=grades,
                        evidence=evidence, triggers=triggers)

    has_r = any(g == EQUIVALENCE_RANK_SIMILAR_GRADE for g in grades.values())
    # Modal full-fit has no Colab receipt; only E/N models get this far on that path.
    requires_a100_seal = bool(ff_prod == "colab" and (oof_gpu == "A100" or ff_gpu == "A100" or has_r))
    return {
        "triggered": True,
        "allowed": True,
        "reason": None,
        "detail": None,
        "triggers": triggers,
        "oof_producer": eff_oof_prod,
        "full_fit_producer": ff_prod,
        "oof_gpu_type": oof_gpu,
        "full_fit_gpu_type": ff_gpu,
        "lock_sha256": lock_sha256,
        "full_fit_lock_sha256": ff_lock,
        "table_key": table_key,
        "execution_receipt_path": execution_receipt_path,
        "execution_receipt_sha256": execution_receipt_sha256,
        "blocked_models": {},
        "grades": grades,
        "evidence": evidence,
        "has_rank_similar_models": has_r,
        "requires_full_fit_a100_seal_check": requires_a100_seal,
    }


def _send_incumbent_health_alert(context: str, message: str) -> bool:
    """Report-only alert on `new_blocked_incumbent_failing`; never blocks monthly lifecycle.

    Keeps the Discord webhook call when configured, and always emits a loud WARNING when
    delivery fails or no webhook is configured (Card #968 F2: prod has no DISCORD_WEBHOOK_URL).
    """
    try:
        from services.discord_alert import alert_error
        sent = bool(alert_error(context, message))
    except Exception:  # noqa: BLE001 - alert failure must never block monthly lifecycle
        logger.warning(
            "[r33_incumbent_health] ALERT NOT DELIVERED (discord exception, context=%s): %s",
            context,
            message,
            exc_info=True,
        )
        return False
    if not sent:
        logger.warning(
            "[r33_incumbent_health] ALERT NOT DELIVERED via Discord (webhook unset or rejected, context=%s): %s",
            context,
            message,
        )
    return sent


def declared_fold_dates(manifest: dict, prices=None) -> dict[str, list[str]]:
    """Declared test session dates per fold from cohort manifest windows + sealed price capture.

    - If a window carries an explicit non-empty `test_dates` list, those ISO dates are used directly.
    - Otherwise, each window's `test_range = [test_start, test_end]` is intersected with the sealed
      price capture's trading calendar (`prices["date"]`).
    """
    from services.r33_roster_selection import _iso

    cal_dates: list[str] = []
    if prices is not None and hasattr(prices, "columns") and "date" in prices.columns and prices.height > 0:
        cal_dates = sorted({str(d)[:10] for d in prices["date"].to_list() if str(d or "").strip()})

    out: dict[str, list[str]] = {}
    for window in manifest.get("windows") or []:
        fold_id = f"w{window['window_id']}"
        explicit = window.get("test_dates")
        if isinstance(explicit, (list, tuple)) and explicit:
            out[fold_id] = sorted({str(d)[:10] for d in explicit if str(d or "").strip()})
            continue
        test_range = window.get("test_range") or []
        if len(test_range) == 2:
            t_start, t_end = str(test_range[0])[:10], str(test_range[1])[:10]
            if _iso(t_start) and _iso(t_end):
                out[fold_id] = [d for d in cal_dates if t_start <= d <= t_end]
                continue
        out[fold_id] = []
    return out


def _materialize_incumbent_health(
    *,
    bucket,
    prefix: str,
    cohort_id: str,
    manifest: dict,
    as_of: str,
    selection: dict,
    selection_path: str,
    selection_checksum: str,
    inputs_fn,
    gate_cost_hint: dict | None = None,
) -> dict:
    """Produce write-once `incumbent_health.json` after roster selection (Card #968 Part B).

    Report-only: any compute, timeout (F3 300s budget), alert, or GCS write failure produces
    `status="unavailable"` (never treated as healthy) and never blocks the monthly lifecycle.
    Transient failures (GCS read/write errors, compute exceptions, or timeouts) are surfaced in
    the return summary / Job callback WITHOUT permanently sealing `unavailable` on GCS so a
    subsequent rerun can recompute cleanly (CR Suggestion #2).
    """
    from services import r33_roster_selection

    serving = selection.get("serving_at_selection")
    serving_models = serving.get("model_order") if isinstance(serving, dict) else None
    receipt_comp_failures = r33_roster_selection.incumbent_completeness_failures_from_selection(
        selection, serving_models
    )
    health_blob = bucket.blob(prefix + "/incumbent_health.json")
    try:
        if health_blob.exists():
            health, health_checksum = _read(health_blob)
            comp_failures = list(health.get("completeness_failures") or receipt_comp_failures)
            if comp_failures:
                logger.warning(
                    "[r33_incumbent_health] incumbent completeness failed cohort=%s (cached): %s",
                    cohort_id,
                    [(c.get("model_name"), c.get("reason")) for c in comp_failures],
                )
            return {
                "path": health_blob.name,
                "checksum": health_checksum,
                "status": health.get("status"),
                "incumbent_healthy": health.get("incumbent_healthy"),
                "reason": health.get("reason"),
                "completeness_failures": comp_failures,
                "alert_triggered": bool(health.get("alert_triggered")),
                "alert_sent": bool(health.get("alert_sent")),
                "report_only": True,
            }
    except Exception as exc:  # noqa: BLE001 - unreadable existing report must not block monthly lifecycle
        logger.warning("[r33_incumbent_health] failed reading existing report cohort=%s: %s", cohort_id, exc)
        return {
            "path": health_blob.name,
            "checksum": None,
            "persisted": False,
            "status": "unavailable",
            "incumbent_healthy": None,
            "reason": f"read_failed:{type(exc).__name__}:{str(exc)[:200]}",
            "completeness_failures": receipt_comp_failures,
            "alert_triggered": False,
            "alert_sent": False,
            "report_only": True,
        }

    if not isinstance(serving_models, list) or not serving_models:
        health = r33_roster_selection.unavailable_incumbent_health(
            reason="serving_roster_missing",
            cohort_id=cohort_id,
            manifest_checksum=manifest.get("manifest_checksum"),
            knowledge_cutoff_date=as_of,
            selection_receipt_path=selection_path,
            selection_receipt_checksum=selection_checksum,
            selection_status=selection.get("status"),
            new_models=selection.get("selected"),
            completeness_failures=receipt_comp_failures,
        )
    else:
        try:
            cost_receipt = (
                gate_cost_hint
                or ((selection.get("inputs") or {}).get("gate_cost") if isinstance(selection.get("inputs"), dict) else None)
                or gate_round_trip_cost()
            )
            round_trip_cost = float(cost_receipt["round_trip_cost"])
            data = inputs_fn()
            health = r33_roster_selection.build_incumbent_health(
                oof=data["oof"],
                pool_by_date=data["pool"],
                selection=selection,
                round_trip_cost=round_trip_cost,
                incumbent_models=serving_models,
                cohort_id=cohort_id,
                manifest_checksum=manifest.get("manifest_checksum"),
                knowledge_cutoff_date=as_of,
                selection_receipt_path=selection_path,
                selection_receipt_checksum=selection_checksum,
                max_seconds=INCUMBENT_HEALTH_MAX_SECONDS,
                monotonic_fn=INCUMBENT_HEALTH_MONOTONIC_FN,
                expected_fold_dates=data.get("expected_fold_dates"),
            )
            comp_failures = list(health.get("completeness_failures") or ())
            if comp_failures:
                logger.warning(
                    "[r33_incumbent_health] incumbent completeness failed cohort=%s: %s",
                    cohort_id,
                    [(c.get("model_name"), c.get("reason")) for c in comp_failures],
                )
            if health.get("status") == "new_blocked_incumbent_failing":
                alert_fn = INCUMBENT_HEALTH_ALERT_FN or _send_incumbent_health_alert
                msg = (
                    f"cohort={cohort_id} status={health['status']} "
                    f"selection_reasons={selection.get('reasons')} "
                    f"incumbent_models={health.get('incumbent_models')} "
                    f"incumbent_failed_checks={health.get('incumbent_failed_checks')}"
                )
                logger.warning("[r33_incumbent_health] %s", msg)
                try:
                    sent = bool(alert_fn("r33-incumbent-health", msg))
                except Exception:  # noqa: BLE001 - alert failure must never block monthly lifecycle
                    logger.warning("[r33_incumbent_health] alert callback raised for cohort=%s", cohort_id, exc_info=True)
                    sent = False
                health["alert_triggered"] = True
                health["alert_sent"] = sent
        except r33_roster_selection.IncumbentHealthTimeoutError as exc:
            logger.warning(
                "[r33_incumbent_health] cohort=%s timed out (elapsed=%.2fs > max=%.2fs); "
                "marking unavailable without sealing so full-fit proceeds",
                cohort_id,
                exc.elapsed_seconds,
                exc.max_seconds,
            )
            health = r33_roster_selection.unavailable_incumbent_health(
                reason=r33_roster_selection.INCUMBENT_HEALTH_TIMEOUT_REASON,
                cohort_id=cohort_id,
                manifest_checksum=manifest.get("manifest_checksum"),
                knowledge_cutoff_date=as_of,
                selection_receipt_path=selection_path,
                selection_receipt_checksum=selection_checksum,
                selection_status=selection.get("status"),
                incumbent_models=serving_models,
                new_models=selection.get("selected"),
                elapsed_seconds=exc.elapsed_seconds,
                completeness_failures=receipt_comp_failures,
            )
            return {
                "path": health_blob.name,
                "checksum": None,
                "persisted": False,
                "status": health.get("status"),
                "incumbent_healthy": None,
                "reason": health.get("reason"),
                "elapsed_seconds": health.get("elapsed_seconds"),
                "completeness_failures": list(health.get("completeness_failures") or ()),
                "alert_triggered": False,
                "alert_sent": False,
                "report_only": True,
            }
        except Exception as exc:  # noqa: BLE001 - report-only: never block monthly lifecycle
            logger.warning(
                "[r33_incumbent_health] cohort=%s healthcheck failed (%s: %s); "
                "marking unavailable without sealing so rerun can recompute",
                cohort_id,
                type(exc).__name__,
                str(exc)[:300],
            )
            health = r33_roster_selection.unavailable_incumbent_health(
                reason=f"{type(exc).__name__}:{str(exc)[:300]}",
                cohort_id=cohort_id,
                manifest_checksum=manifest.get("manifest_checksum"),
                knowledge_cutoff_date=as_of,
                selection_receipt_path=selection_path,
                selection_receipt_checksum=selection_checksum,
                selection_status=selection.get("status"),
                incumbent_models=serving_models,
                new_models=selection.get("selected"),
                completeness_failures=receipt_comp_failures,
            )
            return {
                "path": health_blob.name,
                "checksum": None,
                "persisted": False,
                "status": health.get("status"),
                "incumbent_healthy": None,
                "reason": health.get("reason"),
                "completeness_failures": list(health.get("completeness_failures") or ()),
                "alert_triggered": False,
                "alert_sent": False,
                "report_only": True,
            }

    try:
        health, health_checksum = _write_once(health_blob, health)
    except Exception as exc:  # noqa: BLE001 - report-only: GCS write error must never block monthly lifecycle
        logger.warning("[r33_incumbent_health] GCS write failed for cohort=%s: %s", cohort_id, exc)
        return {
            "path": health_blob.name,
            "checksum": None,
            "persisted": False,
            "status": "unavailable",
            "incumbent_healthy": None,
            "reason": f"write_failed:{type(exc).__name__}:{str(exc)[:200]}",
            "completeness_failures": list(health.get("completeness_failures") or receipt_comp_failures),
            "alert_triggered": bool(health.get("alert_triggered")),
            "alert_sent": bool(health.get("alert_sent")),
            "report_only": True,
        }
    return {
        "path": health_blob.name,
        "checksum": health_checksum,
        "persisted": True,
        "status": health.get("status"),
        "incumbent_healthy": health.get("incumbent_healthy"),
        "reason": health.get("reason"),
        "completeness_failures": list(health.get("completeness_failures") or ()),
        "alert_triggered": bool(health.get("alert_triggered")),
        "alert_sent": bool(health.get("alert_sent")),
        "report_only": True,
    }


async def run_r33_monthly_lifecycle(*, manifest_path: str, cohort_id: str, as_of: str, cadence: str,
                                    calendar: dict | None, dry_run: bool, poll_only: bool, bucket, client,
                                    ops_query=None, learning_client=None,
                                    oof_producer: str | None = None,
                                    full_fit_producer: str | None = None,
                                    full_fit_gpu_type: str | None = None,
                                    full_fit_lock_sha256: str | None = None,
                                    equivalence_table_path: Path | str | None = None) -> dict:
    base = {"materialization_owner": OWNER, "cadence": cadence, "cohort_id": cohort_id,
            "knowledge_cutoff_date": as_of, "calendar": calendar or {}, "promoted": False,
            "promotion_allowed": False, "serving_pointer_changed": False}
    if cadence != "monthly":
        return {**base, "status": "skipped", "reason": "r33_cohort_monthly_owner_only",
                "training_dispatched": False}
    from services.active8_oof_cohort_materializer import load_oof_prediction_rows, load_verified_oof_manifest
    from services.alpha_model_roster import R33_CHALLENGER_MODELS, is_r33_training_model_set
    from services.l4_oof_index_receipt import reuse_index, seal_index
    from services.l4_oof_lifecycle import persist_base_index
    from services.training_source_preflight import require_oof_training_sources
    from routers.walk_forward import R33_OOF_TEST_SESSIONS, dispatch_oof_full_fit_training
    from services import r33_calibration_job, r33_oof_checks, r33_roster_selection
    from services.pit_certification import verify_bound_receipt

    loaded: dict[str, Any] = {}
    state: dict[str, Any] = {}

    def predictions() -> list[dict]:
        if "predictions" not in loaded:
            loaded["predictions"] = load_oof_prediction_rows(state["manifest"], bucket=bucket)
        return loaded["predictions"]

    def inputs() -> dict:
        # Loaded at most once per job and only when a step still needs the OOF rows.
        if "oof" not in loaded:
            manifest = state["manifest"]
            dates = sorted({row["prediction_date"] for row in predictions()})
            window_starts = [
                str((w.get("test_range") or [None])[0])[:10]
                for w in (manifest.get("windows") or [])
                if (w.get("test_range") or [None])[0]
            ]
            window_ends = [
                str((w.get("test_range") or [None, None])[1])[:10]
                for w in (manifest.get("windows") or [])
                if len(w.get("test_range") or ()) >= 2 and (w.get("test_range") or [None, None])[1]
            ]
            start_candidates = [d for d in [*window_starts, *dates[:1]] if r33_roster_selection._iso(d)]
            end_candidates = [d for d in [*window_ends, *dates[-1:]] if r33_roster_selection._iso(d)]
            price_start = min(start_candidates) if start_candidates else dates[0]
            pool_start = price_start
            pool_end = max(end_candidates) if end_candidates else dates[-1]
            prices, price_receipt = load_raw_open_close(bucket, manifest["sequence_gcs_prefix"], start=price_start)
            if ops_query is None:
                from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
                query = client_proxy_for_domain(D1DataDomain.OPS).query
            else:
                query = ops_query
            pool, pool_receipt = r33_calibration_job.load_l2_pool(query, start=pool_start, end=pool_end)
            family = oof_frame(predictions(), r33_oof_checks.entry_limit_up_rows(prices))
            # Every candidate's OOF: the families' and the challengers' (GCS-only, checksum-verified).
            oof, challenger_attest, challenger_rows = r33_roster_selection.candidate_oof(
                manifest, bucket=bucket, family=family)
            attestations = {**r33_roster_selection.family_attestations(manifest, bucket), **challenger_attest}
            expected_fold_dates = declared_fold_dates(manifest, prices)
            loaded.update(challenger_rows=challenger_rows, pool=pool, pool_receipt=pool_receipt,
                          price_receipt=price_receipt, attestations=attestations, oof=oof,
                          expected_fold_dates=expected_fold_dates)
        return loaded

    def _phase1_prepare_and_read_selection() -> dict | None:
        manifest, _ = load_verified_oof_manifest(manifest_path, bucket=bucket, require_formal_lineage=True)
        # A cohort trained under an earlier training roster (7-family / core4) or with
        # R33_FAMILY_DISABLED over any proper subset of R33_MODELS (Card #865 / TY-11) stays valid;
        # empty, out-of-order, duplicate, unknown, retired, or challenger entries fail closed.
        if (manifest["cohort_id"] != cohort_id or not is_r33_training_model_set(manifest.get("model_set"))
                or int(manifest.get("test_window_days") or 0) != R33_OOF_TEST_SESSIONS):
            raise ValueError("r33_manifest_contract_invalid")
        require_oof_training_sources(bucket, manifest)
        state["manifest"] = manifest

        index = None if dry_run else reuse_index(manifest, bucket, client)
        if index is None:
            index = persist_base_index(manifest=manifest, predictions=predictions(),
                                       client=client, dry_run=dry_run)
            if not dry_run:
                seal_index(manifest, index, bucket, client)
        base.update(persistence=index, physical_prediction_coverage=_coverage(index, manifest))
        if dry_run:
            return {**base, "status": "dry_run"}
        # Read before any sealed step, so a missing discount factor stops the run before the full-fit.
        state["calibration_cost"] = calibration_round_trip_cost()

        prefix = f"{BUNDLE_PREFIX}/{cohort_id}"
        state["prefix"] = prefix
        selection_blob = bucket.blob(prefix + "/roster_selection.json")
        state["selection_blob"] = selection_blob
        lc = learning_client
        if lc is None:
            from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
            lc = client_proxy_for_domain(D1DataDomain.LEARNING)
        state["learning_query"] = lc.query
        state["learning_execute"] = lc.execute
        if selection_blob.exists():
            state["selection"], state["selection_checksum"] = _read(selection_blob)
        else:
            # The block precheck answers for the full-fit's last signal date; without it nothing can run,
            # so the run stops before anything is sealed.
            through = str((calendar or {}).get("mature_max_date") or "")[:10]
            if len(through) != 10:
                return {**base, "status": "failed", "reason": "r33_mature_max_date_missing",
                        "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_mature_max_date_missing"},
                        "training_dispatched": False}
            state["need_precheck_through"] = through
        return None

    early = await asyncio.to_thread(_phase1_prepare_and_read_selection)
    if early is not None:
        return early

    precheck: dict[str, Any] | None = None
    if "need_precheck_through" in state:
        precheck = await challenger_block_precheck(
            state["manifest"],
            through=state["need_precheck_through"],
            bucket_name=str(getattr(bucket, "name", "") or ""),
        )
        if precheck["status"] != "ok":
            # Not an answer about the prep (Wei 11/29): nothing is sealed or dispatched, the job ends in
            # error (r33_monthly_candidate_failed:r33_block_precheck_unavailable), and the rerun prechecks again.
            return {**base, "status": "failed", "reason": BLOCK_PRECHECK_UNAVAILABLE, "block_precheck": precheck,
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": BLOCK_PRECHECK_UNAVAILABLE},
                    "training_dispatched": False}

    def _phase2_select_and_check_oof() -> dict | None:
        manifest = state["manifest"]
        prefix = state["prefix"]
        selection_blob = state["selection_blob"]
        learning_query = state["learning_query"]
        learning_execute = state["learning_execute"]

        if precheck is not None:
            gate_cost = gate_round_trip_cost()
            state["gate_cost"] = gate_cost
            data = inputs()
            serving = r33_roster_selection.serving_snapshot(learning_query)
            all_candidates = (*manifest["model_set"], *R33_CHALLENGER_MODELS)
            excluded = r33_roster_selection.parse_selection_excluded()
            if excluded:
                import polars as pl
                finite_oof = data["oof"].filter(pl.col("raw_score").cast(pl.Float64).is_finite())
                present_in_oof = set(finite_oof["model_name"].cast(pl.String).unique().to_list())
                trained_in_cohort = (
                    (set(manifest["model_set"]) | (present_in_oof & set(R33_CHALLENGER_MODELS)))
                    & present_in_oof
                )
                planned_trained = set(r33_roster_selection.planned_r33_training_models())
                r33_roster_selection.validate_selection_excluded(
                    excluded,
                    serving_models=serving.get("model_order") if isinstance(serving, dict) else None,
                    trained_models=trained_in_cohort & planned_trained,
                    candidates=all_candidates,
                )
            excluded_set = set(excluded)
            effective_candidates = tuple(m for m in all_candidates if m not in excluded_set)
            try:
                receipt = r33_roster_selection.select_roster(
                    oof=data["oof"], pool_by_date=data["pool"], attestations=data["attestations"],
                    # The cohort's own families (its model_set) and the allow-listed challengers,
                    # minus any comparator-only incumbents excluded via R33_SELECTION_EXCLUDED.
                    candidates=effective_candidates, round_trip_cost=gate_cost["round_trip_cost"],
                    seed=r33_roster_selection.selection_seed(manifest["manifest_checksum"]),
                    serving=serving,
                    block_precheck=_effective_block_precheck_refusals(precheck["results"]),
                    selection_excluded=excluded,
                    expected_fold_dates=data.get("expected_fold_dates"))
            except r33_roster_selection.CohortDatesIncompleteError as exc:
                logger.error("[r33_monthly_lifecycle] cohort=%s %s", cohort_id, exc)
                return {**base, "status": "failed", "reason": exc.reason,
                        "missing_declared_dates": exc.missing_by_fold,
                        "empty_declared_folds": exc.empty_folds,
                        "missing_declared_dates_detail": str(exc),
                        "full_fit_dispatch": {"status": "not_dispatched", "reason": exc.reason},
                        "training_dispatched": False}
            receipt.update(block_precheck_receipt=precheck, receipt_schema_version=SELECTION_RECEIPT_SCHEMA, cohort_id=cohort_id,
                           manifest_checksum=manifest["manifest_checksum"], knowledge_cutoff_date=as_of,
                           inputs=r33_roster_selection.receipt_inputs(
                               manifest=manifest, oof=data["oof"], attestations=data["attestations"],
                               pool_receipt=data["pool_receipt"], gate_cost=gate_cost,
                               challenger_rows_read=data["challenger_rows"][0], challenger_rows_dropped=data["challenger_rows"][1]))
            from routers.walk_forward import OOF_PROMOTION_MIN_FOLDS, _oof_training_min_folds
            from services import r33_full_fit_epochs
            from services.formal_feature_contract import R33_PROFILE
            gaps = r33_roster_selection.release_evidence_gaps(manifest=manifest, models=receipt["selected"],
                                                              min_folds=OOF_PROMOTION_MIN_FOLDS)
            if gaps:
                # S cannot be full-fit without this evidence: nothing is sealed, so the cohort can be rebuilt.
                return {**base, "status": "failed", "reason": "r33_release_evidence_missing", "release_evidence_gaps": gaps,
                        # What would have been sealed (its sha256 equals the receipt checksum a seal would record).
                        "unsealed_selection": {"selected": receipt["selected"], "receipt_sha256": hashlib.sha256(
                            _canonical(receipt).encode("utf-8")).hexdigest(), "inputs": receipt["inputs"]},
                        "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_release_evidence_missing"},
                        "training_dispatched": False}
            if receipt.get("status") == "selected" and receipt.get("selected"):
                epoch_min_folds = max(
                    int(OOF_PROMOTION_MIN_FOLDS),
                    int(_oof_training_min_folds(str(manifest.get("model_profile_schema_version") or R33_PROFILE))),
                )
                try:
                    pre_seal_epochs = r33_full_fit_epochs.resolve_fold_early_stop_epochs(
                        manifest=manifest,
                        models=receipt["selected"],
                        read_json=r33_full_fit_epochs.bucket_json_reader(bucket),
                        min_folds=epoch_min_folds,
                    )
                except r33_full_fit_epochs.FullFitEpochsError as exc:
                    return {**base, "status": "failed", "reason": "r33_full_fit_epochs_missing",
                            "full_fit_epochs_gaps": exc.gaps,
                            "unsealed_selection": {"selected": receipt["selected"], "receipt_sha256": hashlib.sha256(
                                _canonical(receipt).encode("utf-8")).hexdigest(), "inputs": receipt["inputs"]},
                            "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_full_fit_epochs_missing"},
                            "training_dispatched": False}
                if pre_seal_epochs:
                    receipt["deployment_epochs"] = pre_seal_epochs
            state["selection"], state["selection_checksum"] = _write_once(selection_blob, receipt)

        selection = state["selection"]
        selection_checksum = state["selection_checksum"]
        if (selection.get("manifest_checksum") != manifest["manifest_checksum"]
                # A receipt sealed before the stepwise (v1, the 2026-12 cohort) is read as sealed; new ones are v2.
                or selection.get("schema_version") not in r33_roster_selection.SCHEMAS):
            raise ValueError("r33_roster_selection_receipt_mismatch")
        selection_summary = {"path": selection_blob.name, "checksum": selection_checksum, "status": selection["status"],
                             "selected": selection["selected"], "reasons": selection["reasons"]}
        selection_summary["evidence"] = publish_selection_evidence(
            execute=learning_execute, query=learning_query, receipt=selection,
            receipt_path=selection_blob.name, receipt_checksum=selection_checksum)
        base.update(r33_roster_selection=selection_summary)
        # Part B (Card #968): produce incumbent_health.json regardless of whether selection passed or failed closed.
        # Report-only: never blocks monthly lifecycle or changes selection/cutover verdict.
        base["incumbent_health"] = _materialize_incumbent_health(
            bucket=bucket,
            prefix=prefix,
            cohort_id=cohort_id,
            manifest=manifest,
            as_of=as_of,
            selection=selection,
            selection_path=selection_blob.name,
            selection_checksum=selection_checksum,
            inputs_fn=inputs,
            gate_cost_hint=state.get("gate_cost"),
        )
        if selection["status"] != "selected":
            # Fail-closed: no full-fit, no calibration, no cutover; serving stays on the published object.
            return {**base, "status": "failed", "reason": "r33_roster_selection_fail_closed",
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_roster_selection_fail_closed"},
                    "training_dispatched": False}
        # The roster the checks, full-fit dispatch, registration and calibration below run on: the sealed S.
        roster = tuple(selection["selected"])
        from routers.walk_forward import OOF_PROMOTION_MIN_FOLDS as _EPOCH_MIN_FOLDS, _oof_training_min_folds as _epoch_train_min
        from services import r33_full_fit_epochs as _ff_epochs
        from services.formal_feature_contract import R33_PROFILE as _EPOCH_R33_PROFILE
        if _ff_epochs.applicable_aliases(roster):
            reentry_min_folds = max(
                int(_EPOCH_MIN_FOLDS),
                int(_epoch_train_min(str(manifest.get("model_profile_schema_version") or _EPOCH_R33_PROFILE))),
            )
            recomputed_epochs = _ff_epochs.resolve_fold_early_stop_epochs(
                manifest=manifest,
                models=roster,
                read_json=_ff_epochs.bucket_json_reader(bucket),
                min_folds=reentry_min_folds,
            )
            if selection.get("deployment_epochs") != recomputed_epochs:
                raise ValueError("r33_full_fit_epochs_reentry_mismatch")
            deployment_epochs = recomputed_epochs
        else:
            if selection.get("deployment_epochs") is not None:
                raise ValueError("r33_full_fit_epochs_reentry_mismatch")
            deployment_epochs = {}

        checks_blob = bucket.blob(prefix + "/oof_checks.json")
        # The receipt must sit next to this capture and cover every prep the cohort trained on:
        # the full-fit prep and each window's source prep (a recovered pre-contract window fails).
        try:
            pit = verify_bound_receipt(bucket, sequence_gcs_prefix=manifest["sequence_gcs_prefix"],
                                       prep_gcs_prefixes=[manifest.get("prep_gcs_prefix"),
                                                          *[w.get("source_prep_gcs_prefix") for w in manifest.get("windows") or []]])
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            # An unreadable stored receipt fails the gate; GCS transport errors still propagate (retry).
            # The message names which input failed (contract file, capture root, sequence manifest).
            pit = {"certified": False, "attached": None,
                   "reasons": [f"receipt_unreadable:{type(exc).__name__}:{str(exc)[:200]}"]}
        if checks_blob.exists():
            report, checks_checksum = _read(checks_blob)
        else:
            gate_cost = gate_round_trip_cost()
            data = inputs()
            receipts = roster_fold_receipts(data["attestations"], roster, [f"w{w['window_id']}" for w in manifest["windows"]])
            report = {"schema_version": CHECKS_SCHEMA, "cohort_id": cohort_id,
                      "manifest_checksum": manifest["manifest_checksum"], "knowledge_cutoff_date": as_of,
                      "fold_receipts": receipts, "pool": data["pool_receipt"], "prices": data["price_receipt"],
                      "gate_cost": gate_cost,
                      "result": r33_oof_checks.run_checks(
                          oof=data["oof"], models=roster, fold_receipts=receipts, pool_by_date=data["pool"], new_fold_from=None,
                          round_trip_cost=gate_cost["round_trip_cost"],
                          pit_certification=pit["attached"], pit_binding_reasons=pit.get("binding_reasons") or ())}
            if roster != tuple(manifest["model_set"]):
                # Recorded only for a subset roster, so a whole-candidate report keeps its bytes.
                report["roster"] = list(roster)
            report, checks_checksum = _write_once(checks_blob, report)
        if report.get("manifest_checksum") != manifest["manifest_checksum"]:
            raise ValueError("r33_oof_checks_manifest_mismatch")
        # Write-once checks judged another roster's hard tail-guard set; they cannot admit this one.
        if tuple(report.get("roster") or manifest["model_set"]) != roster:
            raise ValueError("r33_oof_checks_roster_mismatch")
        # A receipt sealed before the cost lines gated carries no C1 or C2; it must not admit full-fit.
        if (report.get("result") or {}).get("schema_version") != r33_oof_checks.SCHEMA or "gate_cost" not in report:
            raise ValueError("r33_oof_checks_schema_stale")
        # The sealed OOF checks are write-once; their pit_vintage entry is the result at seal time.
        # The PIT gate is re-verified on every run, so a receipt uploaded or regenerated later
        # is judged freshly while leakage/inversion/tail-guard can never be re-rolled.
        sealed = report["result"].get("checks") or {}
        sealed_pass = all((sealed.get(k) or {}).get("passed") is True for k in SEALED_CHECKS)
        # status is the gate this run applied (sealed non-PIT checks + this run's PIT verification);
        # sealed_status is the file's own status, whose pit_vintage may predate the current receipt.
        checks = {"path": checks_blob.name, "checksum": checks_checksum,
                  "status": "pass" if sealed_pass and pit["certified"] else "fail",
                  "sealed_status": report["result"].get("status"), "pit_certified": pit["certified"],
                  "pit_certification_sha256": pit.get("receipt_sha256")}
        if not sealed_pass:
            return {**base, "status": "failed", "reason": "r33_oof_checks_failed", "r33_oof_checks": checks,
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_oof_checks_failed"},
                    "training_dispatched": False}
        pit_certification = pit["attached"]
        if not pit["certified"]:
            return {**base, "status": "failed", "reason": "r33_pit_certification_unbound", "r33_oof_checks": checks,
                    "pit_certification": {k: pit.get(k) for k in ("certified", "reasons", "receipt_sha256")},
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_pit_certification_unbound"},
                    "training_dispatched": False}

        # Wei: the full-fit learns through the latest mature signal, not the fold-aligned end.
        # No fallback: a missing mature watermark must not silently train through end_date.
        signal_date_max = str((calendar or {}).get("mature_max_date") or "")[:10]
        sealed_through = str((selection.get("block_precheck_receipt") or {}).get("through") or "")[:10]
        if len(signal_date_max) == 10 and len(sealed_through) == 10:
            # The full-fit trains through the date the sealed block precheck verified, not a later
            # watermark a rerun sees: a challenger block checked through X says nothing about (X, Y].
            if signal_date_max < sealed_through:
                return {**base, "status": "failed", "reason": "r33_mature_max_date_behind_selection",
                        "r33_oof_checks": checks, "training_dispatched": False,
                        "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_mature_max_date_behind_selection"}}
            signal_date_max = sealed_through
        if len(signal_date_max) != 10:
            return {**base, "status": "failed", "reason": "r33_mature_max_date_missing", "r33_oof_checks": checks,
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": "r33_mature_max_date_missing"},
                    "training_dispatched": False}

        producer_artifacts = _read_cohort_producer_artifacts(bucket, manifest_path)
        eff_full_fit_gpu = (
            full_fit_gpu_type
            if full_fit_gpu_type is not None
            else producer_artifacts.get("dispatch_full_fit_gpu_type")
        )
        eff_full_fit_lock = (
            full_fit_lock_sha256
            if full_fit_lock_sha256 is not None
            else producer_artifacts.get("dispatch_full_fit_lock_sha256")
        )
        if eff_full_fit_lock is None and eff_full_fit_gpu == "A100":
            # Bind the full-fit to the OOF lock; the actual lock is re-checked before sealing.
            eff_full_fit_lock, _ = _extract_receipt_lock_sha256(producer_artifacts["execution_receipt"])
        guard = evaluate_cross_env_full_fit_guard(
            roster=roster,
            execution_receipt=producer_artifacts["execution_receipt"],
            execution_receipt_path=producer_artifacts["execution_receipt_path"],
            execution_receipt_sha256=producer_artifacts["execution_receipt_sha256"],
            execution_receipt_error=producer_artifacts["execution_receipt_error"],
            dispatch_producer=producer_artifacts["dispatch_producer"],
            dispatch_error=producer_artifacts["dispatch_error"],
            manifest=manifest,
            oof_producer=oof_producer,
            full_fit_producer=full_fit_producer,
            full_fit_gpu_type=eff_full_fit_gpu,
            full_fit_lock_sha256=eff_full_fit_lock,
            equivalence_table_path=equivalence_table_path,
        )
        if not guard["allowed"]:
            block_reason = str(guard.get("reason") or CROSS_ENV_BLOCKED_REASON)
            return {**base, "status": "failed", "reason": block_reason, "r33_oof_checks": checks,
                    "cross_env_guard": guard,
                    "full_fit_dispatch": {"status": "not_dispatched", "reason": block_reason},
                    "training_dispatched": False}
        if guard["triggered"]:
            base["cross_env_guard"] = guard

        state.update(
            roster=roster,
            deployment_epochs=deployment_epochs,
            pit=pit,
            pit_certification=pit_certification,
            checks=checks,
            checks_checksum=checks_checksum,
            signal_date_max=signal_date_max,
            full_fit_producer=guard["full_fit_producer"],
            cross_env_guard=guard,
            selection_stamp=r33_roster_selection.selection_stamp(
                cohort_id=cohort_id, manifest_checksum=manifest["manifest_checksum"], receipt_checksum=selection_checksum),
        )
        return None

    early = await asyncio.to_thread(_phase2_select_and_check_oof)
    if early is not None:
        return early

    dispatch_kwargs: dict[str, Any] = {
        "manifest": state["manifest"],
        "knowledge_cutoff_date": as_of,
        "bucket": bucket,
        "lifecycle_cadence": cadence,
        "allow_new_dispatch": not poll_only,
        "signal_date_max": state["signal_date_max"],
        "candidate_only": True,
        "pit_certification": state["pit_certification"],
        "release_models": state["roster"],
        "selection_stamp": state["selection_stamp"],
    }
    if state.get("deployment_epochs"):
        dispatch_kwargs["deployment_epochs"] = state["deployment_epochs"]
    # Single source of truth: guard["full_fit_producer"] (stored in state["full_fit_producer"]).
    # Legacy modal cohorts keep the pre-C4 dispatch kwargs untouched; non-modal full-fit producers
    # are forwarded unconditionally so an incompatible downstream fails closed with TypeError.
    if state["full_fit_producer"] != "modal":
        dispatch_kwargs["full_fit_producer"] = state["full_fit_producer"]
    full_fit = await dispatch_oof_full_fit_training(**dispatch_kwargs)

    def _phase3_finalize_bundle() -> dict:
        manifest = state["manifest"]
        prefix = state["prefix"]
        roster = state["roster"]
        pit = state["pit"]
        pit_certification = state["pit_certification"]
        checks = state["checks"]
        checks_checksum = state["checks_checksum"]
        signal_date_max = state["signal_date_max"]
        calibration_cost = state["calibration_cost"]

        summary = {**full_fit, "signal_date_max": signal_date_max}  # continuation_limit reads modal_poll/dispatch.
        if full_fit.get("retry_required"):
            return {**base, "status": "pending", "dependency_retry_required": True, "r33_oof_checks": checks,
                    "reason": full_fit.get("reason") or "r33_full_fit_pending", "full_fit_dispatch": summary}
        registry = full_fit.get("release_registry")
        if full_fit.get("status") != "completed" or not candidate_registry_complete(registry, roster):
            return {**base, "status": "failed", "reason": full_fit.get("reason") or "r33_full_fit_incomplete",
                    "r33_oof_checks": checks, "full_fit_dispatch": summary}
        unbound = artifacts_missing_pit_binding(bucket, registry, receipt_sha256=pit["receipt_sha256"],
                                                contract_version=pit_certification["receipt"].get("contract_version"))
        if unbound:
            return {**base, "status": "failed", "reason": "r33_full_fit_pit_metadata_missing", "r33_oof_checks": checks,
                    "full_fit_dispatch": {**summary, "pit_metadata_missing": unbound}}

        # Card #996 §4: Before sealing bundle.json for an A100 / Grade-R run, re-verify full-fit's
        # actual executed GPU type == "A100" and matching lock_sha256 from full-fit execution_receipt.json.
        guard = state.get("cross_env_guard") or {}
        if guard.get("requires_full_fit_a100_seal_check"):
            ff_cutoff = str(full_fit.get("knowledge_cutoff_date") or as_of)[:10]
            ff_run_id = str(registry.get("training_run_id") or full_fit.get("run_id") or "").strip()
            seal_check = verify_full_fit_execution_receipt_before_seal(
                bucket=bucket,
                cohort_id=cohort_id,
                knowledge_cutoff_date=ff_cutoff,
                run_id=ff_run_id,
                expected_gpu_type="A100",
                expected_lock_sha256=guard.get("lock_sha256"),
            )
            if not seal_check["allowed"]:
                return {
                    **base,
                    "status": "failed",
                    "reason": MIXED_GPU_BLOCKED_REASON,
                    "r33_oof_checks": checks,
                    "full_fit_dispatch": summary,
                    "full_fit_gpu_verification": seal_check,
                }
            base["full_fit_gpu_verification"] = seal_check
        elif guard.get("full_fit_producer") == "colab" and guard.get("oof_gpu_type") == "L4":
            ff_cutoff = str(full_fit.get("knowledge_cutoff_date") or as_of)[:10]
            ff_run_id = str(registry.get("training_run_id") or full_fit.get("run_id") or "").strip()
            ff_blob = bucket.blob(full_fit_execution_receipt_path(cohort_id, ff_cutoff, ff_run_id)) if ff_run_id else None
            if ff_blob is not None and ff_blob.exists():
                ff_receipt, _ = _read(ff_blob)
                ff_actual_gpu, ff_gpu_err = _extract_receipt_gpu_type(ff_receipt)
                if ff_gpu_err or ff_actual_gpu != "L4":
                    return {
                        **base,
                        "status": "failed",
                        "reason": MIXED_GPU_BLOCKED_REASON,
                        "r33_oof_checks": checks,
                        "full_fit_dispatch": summary,
                        "full_fit_gpu_verification": {
                            "allowed": False,
                            "reason": MIXED_GPU_BLOCKED_REASON,
                            "detail": ff_gpu_err or f"full_fit_actual_gpu_type_mismatch:expected=L4:actual={ff_actual_gpu}",
                        },
                    }

        bundle_blob = bucket.blob(prefix + "/bundle.json")
        if bundle_blob.exists():
            bundle, bundle_checksum = _read(bundle_blob)
        else:
            data = inputs()
            # A15: the isotonic minimum block weight is a declared contract parameter. Its single
            # owner is r33_calibration_job.MIN_BLOCK_DAYS (the OOF checks' crossfit reads the same).
            min_block_days = float(r33_calibration_job.MIN_BLOCK_DAYS)
            calibration = r33_calibration_job.fit_calibration(
                oof=data["oof"], pool_by_date=data["pool"], round_trip_cost=calibration_cost["round_trip_cost"],
                min_block_weight=min_block_days, models=roster,
                inputs={"cohort_id": cohort_id, "manifest_checksum": manifest["manifest_checksum"],
                        "oof_checks_checksum": checks_checksum, "pool": data["pool_receipt"],
                        "prices": data["price_receipt"]})
            bundle, bundle_checksum = _write_once(bundle_blob, {
                "schema_version": BUNDLE_SCHEMA, "status": "sealed", "cohort_id": cohort_id,
                "manifest_path": manifest_path, "manifest_checksum": manifest["manifest_checksum"],
                "knowledge_cutoff_date": as_of, "full_fit_signal_date_max": signal_date_max,
                "mature_max_date": signal_date_max,
                "training_run_id": registry["training_run_id"], "promotion_decision": PROMOTION_DECISION,
                "artifacts": registry["artifacts"], "calibration": calibration, "oof_checks": checks,
                "calibration_contract": {"min_block_days": min_block_days,
                                         "owner": "services.r33_calibration_job.MIN_BLOCK_DAYS",
                                         "round_trip_cost": calibration_cost["round_trip_cost"],
                                         "round_trip_cost_receipt": calibration_cost},
                "serving_pointer_changed": False})
        if (bundle.get("schema_version") != BUNDLE_SCHEMA or bundle.get("manifest_checksum") != manifest["manifest_checksum"]
                or bundle.get("artifacts") != registry["artifacts"]
                or bundle.get("full_fit_signal_date_max") != signal_date_max):
            raise ValueError("r33_candidate_bundle_readback_mismatch")
        return {**base, "status": "materialized", "r33_oof_checks": checks, "full_fit_dispatch": summary,
                "r33_candidate_bundle": {"status": "sealed", "path": bundle_blob.name, "checksum": bundle_checksum,
                                         "artifact_ids": [item["artifact_id"] for item in bundle["artifacts"].values()]}}

    return await asyncio.to_thread(_phase3_finalize_bundle)


# ── Card #954 (P1 learning Batch 4): PG-native SQL (additive; D1 unchanged) ──

R33_SELECTION_EVIDENCE_INSERT_PG_SQL = f"""
INSERT INTO learning.{SELECTION_TABLE} (
  cohort_id, manifest_checksum, knowledge_cutoff_date,
  schema_version, status, selected_json, evidence_json, receipt_path, receipt_checksum
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (cohort_id) DO NOTHING
""".strip()

R33_SELECTION_EVIDENCE_READBACK_PG_SQL = f"""
SELECT receipt_checksum, manifest_checksum, status, selected_json
  FROM learning.{SELECTION_TABLE}
 WHERE cohort_id = $1
""".strip()
