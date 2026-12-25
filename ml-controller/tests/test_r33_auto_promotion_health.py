"""Unit and mutation tests for R33 auto-promotion health checks H0 / H1 / H2 (board#840, SPEC §5 P2-H).

Uses real repo producers for fixtures (r33_switch.prepare, r33_crossfit_serving.table_bytes,
model_serving_resolver.build_pool_from_champion_pointers, r33_rank_pool.build_rank_pool,
r33_serving_inputs.coverage_log / write_coverage_log, l4_distribution_runtime.run).
Zero D1 / GCS / KV / network I/O.
"""
from __future__ import annotations

import ast
from copy import deepcopy
import json
import logging
from pathlib import Path

import pytest

from services import r33_auto_promotion_health as health
from services import r33_rank_pool as rank_pool
from services import r33_switch
from services.evidence_contracts import LABEL_SCHEMA_VERSION
from services.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
from services.l4_distribution_runtime import run as run_l4_allocator
from services.model_serving_resolver import build_pool_from_champion_pointers
from services.paired_nav_journal import digest
from services.r33_calibration_job import POOL_SOURCE
from services.r33_crossfit_serving import table_bytes
from services.r33_serving_inputs import (
    COVERAGE_LOG_CRON,
    COVERAGE_SCHEMA,
    coverage_log,
    feature_gap_row,
    write_coverage_log,
)
from test_r33_l4_equal7 import DAY, IDENTITY, MODELS, POOL, _ensemble, _prediction, fixture as l4_fixture
from test_r33_switch import _inputs as switch_inputs


# ---------------------------------------------------------------------------
# Fixture builders backed by real repo producers
# ---------------------------------------------------------------------------

def _packet() -> dict:
    return r33_switch.prepare(**switch_inputs())


def _all_steps(state: str) -> dict[str, str]:
    return {step: state for step in r33_switch.STEPS}


def _publisher_dry_run_ok() -> dict:
    return {
        "status": "dry_run",
        "decision": "promote_active8_ensemble_atomic_bundle",
        "can_promote": True,
        "training_run_id": "run-r33",
        "release_models": list(MODELS),
    }


def _resolver_pool(packet: dict) -> dict:
    """Build a real resolver output via model_serving_resolver.build_pool_from_champion_pointers."""
    ensemble = packet["ensemble"]
    base = ensemble["base_artifacts"]
    pointers = []
    artifacts = []
    for model_name in ensemble["model_order"]:
        item = base[model_name]
        pointers.append({
            "model_name": model_name,
            "champion_version": item["version"],
            "champion_artifact_id": item["artifact_id"],
        })
        ext = "pt" if model_name in ("TabM", "GNN") else "joblib"
        metadata: dict = {
            "target_semantic_version": LABEL_SCHEMA_VERSION,
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_names": list(FEATURES131),
            "feature_count": len(FEATURES131),
            "model_training_config_attestation": {"model_profile_schema_version": R33_PROFILE},
        }
        if model_name == "GNN":
            metadata["graph_context"] = {"semantic_version": "gnn-same-date-feature-cosine-sector-v2"}
        artifacts.append({
            "artifact_id": item["artifact_id"],
            "model_name": model_name,
            "version": item["version"],
            "state": "production",
            "candidate_type": "oof_full_fit_release",
            "offline_gate_decision": "PASS",
            "live_gate_status": "active",
            "artifact_path": f"universal/{model_name.lower()}/{item['version']}.{ext}",
            "metadata_path": f"universal/{model_name.lower()}/metadata_{item['version']}.json",
            "checksum": item["checksum"],
            "metadata": metadata,
        })
    return build_pool_from_champion_pointers(
        pointers=pointers,
        artifacts=artifacts,
        required_models=tuple(ensemble["model_order"]),
        sidecar_models=(),
    )


def _coverage_system_log_row(
    *,
    signal_date: str = DAY,
    missing_model: str | None = None,
    missing_models: tuple[str, ...] = (),
    uninformative_model: str | None = None,
    stale: dict[str, str] | None = None,
    row_errors: dict[str, str] | None = None,
    model_errors: dict[str, list[str]] | None = None,
    created_at: str | None = None,
) -> dict:
    """Produce a real ops system_logs row via r33_rank_pool + r33_serving_inputs.write_coverage_log."""
    predictions = {}
    for i, s in enumerate(POOL):
        pred = _prediction(0.1 * i)
        pred["model_score_lineage"]["run_date"] = signal_date
        predictions[s] = pred
    to_drop = set(missing_models)
    if missing_model is not None:
        to_drop.add(missing_model)
    for m in to_drop:
        for pred in predictions.values():
            pred["model_score_lineage"]["raw_scores"].pop(m, None)
    if uninformative_model is not None:
        for pred in predictions.values():
            pred["model_score_lineage"]["raw_scores"][uninformative_model] = 0.5
    receipt = {
        "source": POOL_SOURCE,
        "signal_date": signal_date,
        "screener_run_id": f"run-{signal_date}",
        "membership_sha256": "p" * 64,
    }
    snapshot = rank_pool.build_rank_pool(
        signal_date=signal_date,
        pool=(POOL, receipt),
        predictions=predictions,
        holdings=[],
        ensemble=_ensemble(),
        l3_identity=IDENTITY,
        stale=stale,
    )
    captured: list[list] = []
    write_coverage_log(
        lambda _sql, params: captured.append(params),
        snapshot,
        row_errors=dict(row_errors or {}),
        model_errors=model_errors,
        logger=logging.getLogger("test_r33_auto_promotion_health"),
    )
    assert len(captured) == 1
    level, cron_name, message, meta_json = captured[0]
    assert cron_name == COVERAGE_LOG_CRON
    return {
        "level": level,
        "cron_name": cron_name,
        "message": message,
        "meta": meta_json,
        "created_at": created_at if created_at is not None else f"{signal_date}T13:30:00Z",
    }


def _feature_gap_coverage_row(
    error: str | None,
    *,
    feature_models: tuple[str, ...] = ("ExtraTrees", "LightGBM", "TabM"),
    signal_date: str = DAY,
    stale: dict[str, str] | None = None,
    created_at: str | None = None,
) -> dict:
    """Produce a real coverage row using ``r33_serving_inputs.feature_gap_row`` + ``write_coverage_log``.

    Reproduces the exact production path when Modal feature rows fail or are absent while
    non-feature models (e.g. GNN) still score every pool symbol.
    """
    stale_syms = set(stale or {})
    row_errors: dict[str, str] = {}
    model_errors: dict[str, list[str]] = {}
    for sym in POOL:
        if sym in stale_syms:
            continue
        payload = {"stock_id": 1, "symbol": sym, "prices": [{"date": signal_date, "close": 100.0}]}
        gap_row = feature_gap_row(payload, error, feature_models, feature_schema="formal137")
        if error:
            row_errors[sym] = error
        model_errors[sym] = list(gap_row["model_errors"])
    return _coverage_system_log_row(
        signal_date=signal_date,
        missing_models=feature_models,
        stale=stale,
        row_errors=row_errors,
        model_errors=model_errors,
        created_at=created_at,
    )


def _plan_head(*, signal_date: str = DAY, l3_id: dict | None = None) -> dict:
    """Produce a real L4 plan head via l4_distribution_runtime.run."""
    recs, policy, history = l4_fixture()
    rows = run_l4_allocator(deepcopy(recs), deepcopy(policy), return_history=history)
    plan = deepcopy(rows[0]["_l4_portfolio_plan"])
    plan["signal_date"] = signal_date
    if l3_id is not None:
        plan["l3_identity"] = deepcopy(l3_id)
    return plan


def _assert_health_result_schema(result: dict, expected_status: str) -> None:
    assert set(result) == {"status", "reasons", "evidence"}
    assert result["status"] == expected_status
    assert result["status"] in health.VALID_STATUSES
    assert isinstance(result["reasons"], list)
    assert all(isinstance(r, str) and r for r in result["reasons"])
    assert isinstance(result["evidence"], dict)
    # Must be strictly JSON-serializable without NaN/Inf.
    json.dumps(result, sort_keys=True, allow_nan=False)


# ---------------------------------------------------------------------------
# Purity & module contract tests
# ---------------------------------------------------------------------------

def test_health_module_has_no_io_or_persistence_imports():
    path = Path(__file__).resolve().parent.parent / "services" / "r33_auto_promotion_health.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    banned_roots = {
        "os", "pathlib", "subprocess", "urllib", "requests", "httpx", "aiohttp",
        "google", "sqlite3", "psycopg", "psycopg2",
    }
    banned_services = {
        "services.d1_domain_client",
        "services.kv_client",
        "services.gcs_client",
        "services.worker_config_client",
        "services.model_artifact_registry",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in banned_roots
                assert alias.name not in banned_services
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in banned_roots
            assert node.module not in banned_services
        elif isinstance(node, ast.Attribute):
            assert node.attr not in {"now", "utcnow", "today"}


# ---------------------------------------------------------------------------
# H0 (pre-write) tests
# ---------------------------------------------------------------------------

def test_h0_pass_with_real_serving_table_bytes():
    packet = _packet()
    raw_table = table_bytes(packet["serving_table"])
    result = health.h0(
        prepare_ok=True,
        publisher_dry_run=_publisher_dry_run_ok(),
        rebuilt_table_bytes=raw_table,
        sealed_table_bytes=bytes(raw_table),
        step_states=_all_steps("pending"),
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []
    assert result["evidence"]["serving_table"]["bytes_match"] is True


@pytest.mark.parametrize("bad_prepare", [False, 1, "true", None])
def test_h0_fail_prepare_not_ok(bad_prepare):
    raw_table = table_bytes(_packet()["serving_table"])
    result = health.h0(
        prepare_ok=bad_prepare,
        publisher_dry_run=_publisher_dry_run_ok(),
        rebuilt_table_bytes=raw_table,
        sealed_table_bytes=raw_table,
        step_states=_all_steps("pending"),
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "prepare_not_ok" in result["reasons"]


@pytest.mark.parametrize(
    ("bad_publisher", "expected_reason"),
    [
        (None, "publisher_dry_run_missing"),
        ({"status": "blocked", "can_promote": False, "decision": "active8_bundle_incomplete"}, "publisher_dry_run_cannot_promote"),
        ({"status": "dry_run", "can_promote": False}, "publisher_dry_run_cannot_promote"),
        ({"status": "ok", "can_promote": True}, "publisher_dry_run_status_invalid"),
        ({"status": "dry_run", "can_promote": 1}, "publisher_dry_run_cannot_promote"),
    ],
)
def test_h0_fail_publisher_dry_run(bad_publisher, expected_reason):
    raw_table = table_bytes(_packet()["serving_table"])
    result = health.h0(
        prepare_ok=True,
        publisher_dry_run=bad_publisher,
        rebuilt_table_bytes=raw_table,
        sealed_table_bytes=raw_table,
        step_states=_all_steps("pending"),
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert expected_reason in result["reasons"]


def test_h0_fail_serving_table_single_byte_mutation_and_missing():
    raw_table = table_bytes(_packet()["serving_table"])
    mutated = bytearray(raw_table)
    mutated[-1] ^= 0x01
    res_mismatch = health.h0(
        prepare_ok=True,
        publisher_dry_run=_publisher_dry_run_ok(),
        rebuilt_table_bytes=bytes(mutated),
        sealed_table_bytes=raw_table,
        step_states=_all_steps("pending"),
    )
    _assert_health_result_schema(res_mismatch, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_mismatch["reasons"] == ["serving_table_bytes_mismatch"]
    assert res_mismatch["evidence"]["serving_table"]["rebuilt_sha256"] != res_mismatch["evidence"]["serving_table"]["sealed_sha256"]

    for rebuilt, sealed in [(b"", raw_table), (raw_table, None), ("not-bytes", raw_table)]:
        res_missing = health.h0(
            prepare_ok=True,
            publisher_dry_run=_publisher_dry_run_ok(),
            rebuilt_table_bytes=rebuilt,  # type: ignore[arg-type]
            sealed_table_bytes=sealed,  # type: ignore[arg-type]
            step_states=_all_steps("pending"),
        )
        _assert_health_result_schema(res_missing, health.STATUS_FAIL_ATTRIBUTABLE)
        assert "serving_table_bytes_missing" in res_missing["reasons"]


def test_h0_fail_step_states_not_all_pending_or_invalid():
    raw_table = table_bytes(_packet()["serving_table"])
    partial = {**_all_steps("pending"), "kv-config": "done"}
    res_partial = health.h0(
        prepare_ok=True,
        publisher_dry_run=_publisher_dry_run_ok(),
        rebuilt_table_bytes=raw_table,
        sealed_table_bytes=raw_table,
        step_states=partial,
    )
    _assert_health_result_schema(res_partial, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_partial["reasons"] == ["step_states_not_all_pending"]
    assert res_partial["evidence"]["mismatched_steps"] == {"kv-config": "done"}

    incomplete = {k: "pending" for k in r33_switch.STEPS[:-1]}
    res_invalid = health.h0(
        prepare_ok=True,
        publisher_dry_run=_publisher_dry_run_ok(),
        rebuilt_table_bytes=raw_table,
        sealed_table_bytes=raw_table,
        step_states=incomplete,
    )
    _assert_health_result_schema(res_invalid, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_invalid["reasons"] == ["step_states_invalid"]
    assert res_invalid["evidence"]["missing_steps"] == ["promotion"]


# ---------------------------------------------------------------------------
# H1 (post-write) tests
# ---------------------------------------------------------------------------

def test_h1_pass_with_real_packet_and_resolver_pool():
    packet = _packet()
    resolver_pool = _resolver_pool(packet)
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])
    snapshot_packet = deepcopy(packet)
    snapshot_resolver = deepcopy(resolver_pool)

    result = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=resolver_pool,
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []
    assert result["evidence"]["active_approval"]["match"] is True
    assert result["evidence"]["worker_merged_digest"]["match"] is True
    # Pure function: zero input mutation.
    assert packet == snapshot_packet
    assert resolver_pool == snapshot_resolver


def test_h1_pass_also_accepts_flat_per_model_resolver_checks():
    packet = _packet()
    flat_resolver = _resolver_pool(packet)["models"]
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])

    result = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=flat_resolver,
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []


def test_h1_fail_step_states_not_all_done():
    packet = _packet()
    result = health.h1(
        step_states={**_all_steps("done"), "promotion": "pending"},
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=digest(packet["approval"]["configuration"]["trading_config"]),
        resolver_checks=_resolver_pool(packet),
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["step_states_not_all_done"]


def test_h1_fail_active_approval_mismatch_and_missing():
    packet = _packet()
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])
    resolver = _resolver_pool(packet)

    tampered_approval = deepcopy(packet["approval"])
    tampered_approval["source_reference"] = "TAMPERED"
    res_mismatch = health.h1(
        step_states=_all_steps("done"),
        active_approval=tampered_approval,
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=resolver,
    )
    _assert_health_result_schema(res_mismatch, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_mismatch["reasons"] == ["active_approval_mismatch"]

    res_missing = health.h1(
        step_states=_all_steps("done"),
        active_approval=None,
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=resolver,
    )
    _assert_health_result_schema(res_missing, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_missing["reasons"] == ["active_approval_missing"]


def test_h1_fail_worker_merged_digest_mismatch_and_invalid():
    packet = _packet()
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])
    wrong_digest = ("0" if merged_digest[0] != "0" else "1") + merged_digest[1:]
    resolver = _resolver_pool(packet)

    res_mismatch = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=wrong_digest,
        resolver_checks=resolver,
    )
    _assert_health_result_schema(res_mismatch, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_mismatch["reasons"] == ["worker_merged_digest_mismatch"]

    res_invalid = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest="not-a-sha256",
        resolver_checks=resolver,
    )
    _assert_health_result_schema(res_invalid, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_invalid["reasons"] == ["worker_merged_digest_invalid"]


def test_h1_fail_resolver_mutations():
    packet = _packet()
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])
    base_resolver = _resolver_pool(packet)

    # Missing model from resolver
    missing = deepcopy(base_resolver)
    del missing["models"]["GNN"]
    res_missing = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=missing,
    )
    _assert_health_result_schema(res_missing, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "resolver_models_missing" in res_missing["reasons"]

    # Checksum mismatch on one model
    bad_cs = deepcopy(base_resolver)
    bad_cs["models"]["TabM"]["checksum"] = "sha256:" + "f" * 64
    res_cs = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=bad_cs,
    )
    _assert_health_result_schema(res_cs, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_cs["reasons"] == ["resolver_checksum_mismatch"]
    assert "TabM" in res_cs["evidence"]["resolver"]["checksum_mismatches"]

    # Serving ineligible / blocked model
    blocked = deepcopy(base_resolver)
    blocked["models"]["LightGBM"]["serving_eligible"] = False
    blocked["models"]["LightGBM"]["serving_block_reason"] = "artifact_state_archived"
    blocked["models"]["LightGBM"]["status"] = "degraded"
    res_blocked = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=blocked,
    )
    _assert_health_result_schema(res_blocked, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_blocked["reasons"] == ["resolver_model_not_serving_eligible"]

    # Artifact ID mismatch
    bad_id = deepcopy(base_resolver)
    bad_id["models"]["ExtraTrees"]["serving_artifact_id"] = "ExtraTrees:old"
    res_id = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=bad_id,
    )
    _assert_health_result_schema(res_id, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_id["reasons"] == ["resolver_artifact_id_mismatch"]

    # Extra unexpected model in resolver
    extra = deepcopy(base_resolver)
    extra["models"]["XGBoost"] = deepcopy(base_resolver["models"]["LightGBM"])
    res_extra = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=extra,
    )
    _assert_health_result_schema(res_extra, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_extra["reasons"] == ["resolver_unexpected_models"]


# ---------------------------------------------------------------------------
# H2 (post-pipeline) tests: all 5 conditions pass/fail + inconclusive + wait
# ---------------------------------------------------------------------------

def test_h2_pass_with_real_coverage_log_and_l4_plan_head():
    """Real write_coverage_log output has JSON sort_keys=True; H2 must accept it."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    # Verify fixture meta actually has sorted keys (different order from MODELS).
    meta = json.loads(cov_row["meta"])
    assert meta["schema_version"] == COVERAGE_SCHEMA
    assert list(meta["by_model"].keys()) == sorted(MODELS)
    assert list(meta["by_model"].keys()) != list(MODELS)

    plan = _plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=1,
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []
    assert result["evidence"]["coverage"]["signal_date"] == DAY
    assert result["evidence"]["plan_head"]["l3_identity_match"] is True


def test_h2_pass_also_accepts_plan_head_d1_row_and_preparsed_coverage_meta():
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    parsed_meta = json.loads(cov_row["meta"])
    plan = _plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    plan_d1_row = {
        "plan_id": plan["plan_id"],
        "signal_date": DAY,
        "payload_json": json.dumps(plan, sort_keys=True),
    }
    result = health.h2(
        coverage_rows=[parsed_meta],
        plan_head=plan_d1_row,
        packet=packet,
        is_trading_day=True,
        pipeline_status="success",
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []


def test_h2_fail_condition1_and_2_models_fully_missing_and_day_aborted():
    """Real coverage_log with ExtraTrees missing all rows sets models_fully_missing & day_aborted=True."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY, missing_model="ExtraTrees")
    # In real production, pipeline aborts before writing a new plan head, leaving yesterday's plan head.
    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "r33_model_missing_for_day:ExtraTrees", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "models_fully_missing" in result["reasons"]
    assert "day_aborted" in result["reasons"]
    assert result["evidence"]["coverage"]["models_fully_missing"] == ["ExtraTrees"]
    assert result["evidence"]["coverage"]["day_aborted"] is True


def test_h2_fail_condition2_day_aborted_alone():
    """Mutating day_aborted=True even when models_fully_missing=[] must still fail_attributable."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    meta["day_aborted"] = True
    cov_row["meta"] = json.dumps(meta, sort_keys=True)

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"])),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["day_aborted"]


def test_h2_fail_condition3_by_model_keys_mismatch():
    """Missing or extra model key in by_model fails attributable."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    del meta["by_model"]["GNN"]
    cov_row["meta"] = json.dumps(meta, sort_keys=True)

    res_missing = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"])),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_missing, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_missing["reasons"] == ["by_model_keys_mismatch"]
    assert res_missing["evidence"]["coverage"]["missing_in_by_model"] == ["GNN"]

    meta["by_model"]["GNN"] = {"missing": 0, "total": len(POOL)}
    meta["by_model"]["UnexpectedModel"] = {"missing": 0, "total": len(POOL)}
    cov_row["meta"] = json.dumps(meta, sort_keys=True)
    res_extra = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"])),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_extra, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_extra["reasons"] == ["by_model_keys_mismatch"]
    assert res_extra["evidence"]["coverage"]["unexpected_in_by_model"] == ["UnexpectedModel"]


def test_h2_fail_condition4_uninformative_model_in_roster():
    """Constant raw scores for TabM produce a real uninformative_models=['TabM'] in coverage_log."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY, uninformative_model="TabM")
    meta = json.loads(cov_row["meta"])
    assert "TabM" in meta["uninformative_models"]

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"])),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["uninformative_models_in_roster"]
    assert result["evidence"]["coverage"]["uninformative_in_roster"] == ["TabM"]


def test_h2_fail_condition5_plan_head_l3_identity_mismatch():
    """Post-cutover L4 plan head carrying the old/wrong l3_identity fails attributable."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    wrong_identity = {**r33_switch.l3_identity(packet["ensemble"]), "payload_checksum": "0" * 64}
    plan = _plan_head(signal_date=DAY, l3_id=wrong_identity)

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["plan_head_l3_identity_mismatch"]
    assert result["evidence"]["plan_head"]["l3_identity_match"] is False


def test_h2_inconclusive_on_unrelated_pipeline_failure_wei_rule_6():
    """Wei 12/05 #6: pipeline failure unrelated to the new bundle -> inconclusive (never rollback)."""
    packet = _packet()
    # Only yesterday's pre-cutover rows exist; today's pipeline died in TWSE market_data fetch.
    old_cov = _coverage_system_log_row(signal_date="2026-11-09")
    old_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])

    result = health.h2(
        coverage_rows=[old_cov],
        plan_head=old_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "stage": "market_data", "error": "twse_api_503", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=1,
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["pipeline_failed_unrelated"]
    assert result["evidence"]["coverage_scan"]["pre_cutover_rows"] == 1
    assert result["evidence"]["coverage_scan"]["post_cutover_rows"] == 0
    assert result["evidence"]["wait_budget"]["wait_budget_exceeded"] is False


def test_h2_inconclusive_on_all_stale_upstream_bars_outage():
    """All-stale upstream bars: both pre-coverage abort (r33_rank_pool_no_scored_rows) and
    0-scored stale coverage rows must classify as inconclusive, never fail_attributable."""
    packet = _packet()
    old_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])

    # 1. Real r33_rank_pool behavior when all bars are stale: aborts with r33_rank_pool_no_scored_rows.
    res_pre_cov = health.h2(
        coverage_rows=[],
        plan_head=old_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "ValueError: r33_rank_pool_no_scored_rows", "run_date": DAY},
    )
    _assert_health_result_schema(res_pre_cov, health.STATUS_INCONCLUSIVE)
    assert res_pre_cov["reasons"] == ["pipeline_failed_unrelated"]

    # 2. Coverage row where every pool row was unscored due to upstream bar staleness (no model errors).
    cov_row = _coverage_system_log_row(signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    meta["pool_scored_rows"] = 0
    meta["by_model"] = {m: {"missing": len(POOL), "total": len(POOL)} for m in MODELS}
    meta["models_with_gaps"] = sorted(MODELS)
    meta["models_fully_missing"] = sorted(MODELS)
    meta["day_aborted"] = True
    meta["unscored_by_reason"] = {"stale": len(POOL)}
    meta["model_errors_by_model"] = {}
    cov_row["meta"] = json.dumps(meta, sort_keys=True)

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=old_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "stale_market_bars", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["evidence"]["coverage"]["pure_upstream_outage"] is True
    assert "upstream_data_outage:all_pool_rows_stale_upstream_bars" in result["reasons"]


def test_h2_fail_attributable_on_pipeline_failure_before_coverage_when_bundle_blamed():
    """If pipeline fails before coverage due to an explicit R33 bundle/grant error -> fail_attributable."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "stage": "model_serving_resolver",
            "error": "active8_nav_serving_snapshot_mismatch",
            "run_date": DAY,
        },
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["pipeline_failed_attributable"]


def test_h2_wait_on_non_trading_day():
    """Non-trading day (weekend / TWSE holiday) returns wait immediately without touching coverage."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=None,
        packet=packet,
        is_trading_day=False,
        pipeline_status=None,
        max_wait_trading_days=3,
        waited_trading_days=3,
    )
    _assert_health_result_schema(result, health.STATUS_WAIT)
    assert result["reasons"] == ["non_trading_day"]


def test_h2_wait_and_max_wait_trading_days_budget_never_triggers_rollback():
    """Within wait budget -> wait; at/over policy max_wait_trading_days -> inconclusive (never fail_attributable)."""
    packet = _packet()
    within = health.h2(
        coverage_rows=[],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "running", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=2,
    )
    _assert_health_result_schema(within, health.STATUS_WAIT)
    assert within["reasons"] == ["pipeline_not_completed"]
    assert within["evidence"]["wait_budget"]["remaining_wait_trading_days"] == 1
    assert within["evidence"]["wait_budget"]["wait_budget_exceeded"] is False

    exhausted = health.h2(
        coverage_rows=[],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "running", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=3,
    )
    _assert_health_result_schema(exhausted, health.STATUS_INCONCLUSIVE)
    assert "max_wait_trading_days_exceeded" in exhausted["reasons"]
    assert exhausted["evidence"]["wait_budget"]["wait_budget_exceeded"] is True


def test_h2_next_trading_day_reevaluation_after_inconclusive_passes():
    """After an inconclusive day (2026-11-10), the next trading day (2026-11-11) cleanly verifies."""
    packet = _packet()
    next_day = "2026-11-11"
    cov_row = _coverage_system_log_row(signal_date=next_day)
    plan = _plan_head(signal_date=next_day, l3_id=r33_switch.l3_identity(packet["ensemble"]))

    result = health.h2(
        coverage_rows=[_coverage_system_log_row(signal_date="2026-11-09"), cov_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": next_day},
        max_wait_trading_days=3,
        waited_trading_days=2,
    )
    _assert_health_result_schema(result, health.STATUS_PASS)
    assert result["reasons"] == []
    assert result["evidence"]["coverage"]["signal_date"] == next_day


def test_h2_invalid_wait_budget_parameters_fail_closed():
    packet = _packet()
    with pytest.raises(ValueError, match="h2_max_wait_trading_days_invalid"):
        health.h2(
            coverage_rows=[],
            plan_head=None,
            packet=packet,
            is_trading_day=True,
            pipeline_status=None,
            max_wait_trading_days=0,
        )
    with pytest.raises(ValueError, match="h2_max_wait_trading_days_required"):
        health.h2(
            coverage_rows=[],
            plan_head=None,
            packet=packet,
            is_trading_day=True,
            pipeline_status=None,
            waited_trading_days=1,
        )
    with pytest.raises(ValueError, match="h2_waited_trading_days_invalid"):
        health.h2(
            coverage_rows=[],
            plan_head=None,
            packet=packet,
            is_trading_day=True,
            pipeline_status=None,
            max_wait_trading_days=3,
            waited_trading_days=-1,
        )


def test_h2_ignores_non_coverage_cron_rows_and_handles_missing_ops_log_inconclusively():
    """If ops system_logs write silently failed (write_coverage_log catch), H2 is inconclusive (not rollback)."""
    packet = _packet()
    unrelated_row = {"cron_name": "other-cron", "meta": "{}", "created_at": f"{DAY}T13:00:00Z"}
    plan = _plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    result = health.h2(
        coverage_rows=[unrelated_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["coverage_row_missing"]
    assert result["evidence"]["coverage_scan"]["ignored_other_cron_rows"] == 1


def test_h1_resolver_order_version_and_checksum_prefix_normalization():
    packet = _packet()
    merged_digest = digest(packet["approval"]["configuration"]["trading_config"])
    base_resolver = _resolver_pool(packet)

    # Checksum without sha256: prefix normalizes to match sha256:<hex>.
    bare_cs = deepcopy(base_resolver)
    bare_cs["models"]["LightGBM"]["checksum"] = bare_cs["models"]["LightGBM"]["checksum"].removeprefix("sha256:")
    res_ok = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=bare_cs,
    )
    _assert_health_result_schema(res_ok, health.STATUS_PASS)

    # Resolver model_order mismatch fails closed (even with same set of models).
    bad_order = deepcopy(base_resolver)
    bad_order["model_order"] = list(reversed(bad_order["model_order"]))
    res_order = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=bad_order,
    )
    _assert_health_result_schema(res_order, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_order["reasons"] == ["resolver_model_order_mismatch"]

    # Resolver version mismatch fails closed.
    bad_ver = deepcopy(base_resolver)
    bad_ver["models"]["GNN"]["version"] = "GNN-v999"
    res_ver = health.h1(
        step_states=_all_steps("done"),
        active_approval=deepcopy(packet["approval"]),
        packet=packet,
        worker_merged_digest=merged_digest,
        resolver_checks=bad_ver,
    )
    _assert_health_result_schema(res_ver, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_ver["reasons"] == ["resolver_version_mismatch"]


def test_h2_additional_edge_cases_plan_missing_uninformative_outside_and_malformed():
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)

    # Uninformative model outside model_order does NOT violate uninformative ∩ model_order == ∅.
    meta = json.loads(cov_row["meta"])
    meta["uninformative_models"] = ["NonRosterSidecar"]
    cov_outside = {**cov_row, "meta": json.dumps(meta, sort_keys=True)}
    plan = _plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    res_outside = health.h2(
        coverage_rows=[cov_outside],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_outside, health.STATUS_PASS)

    # F2 (Wei #6): Pipeline succeeded & coverage present, but plan_head missing / stale / malformed
    # -> inconclusive (never fail_attributable), honoring wait budget.
    res_no_plan = health.h2(
        coverage_rows=[cov_row],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=1,
    )
    _assert_health_result_schema(res_no_plan, health.STATUS_INCONCLUSIVE)
    assert res_no_plan["reasons"] == ["plan_head_missing"]
    assert res_no_plan["evidence"]["wait_budget"]["wait_budget_exceeded"] is False

    res_no_plan_budget_exhausted = health.h2(
        coverage_rows=[cov_row],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=3,
    )
    _assert_health_result_schema(res_no_plan_budget_exhausted, health.STATUS_INCONCLUSIVE)
    assert res_no_plan_budget_exhausted["reasons"] == ["plan_head_missing", "max_wait_trading_days_exceeded"]

    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=r33_switch.l3_identity(packet["ensemble"]))
    res_stale_plan = health.h2(
        coverage_rows=[cov_row],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_stale_plan, health.STATUS_INCONCLUSIVE)
    assert res_stale_plan["reasons"] == ["plan_head_stale"]

    for bad_plan in (
        {"plan_id": "p1", "signal_date": DAY, "payload_json": "{not-json"},
        {"plan_id": "p1", "signal_date": DAY},
        {"plan_id": "p1", "signal_date": DAY, "l3_identity": None},
    ):
        res_bad_plan = health.h2(
            coverage_rows=[cov_row],
            plan_head=bad_plan,
            packet=packet,
            is_trading_day=True,
            pipeline_status={"status": "success", "run_date": DAY},
        )
        _assert_health_result_schema(res_bad_plan, health.STATUS_INCONCLUSIVE)
        assert res_bad_plan["reasons"] == ["plan_head_malformed"]

    # Malformed coverage JSON & non-bool is_trading_day fail closed as inconclusive.
    bad_json_row = {"cron_name": COVERAGE_LOG_CRON, "meta": "{not-json", "created_at": f"{DAY}T13:30:00Z"}
    res_bad_json = health.h2(
        coverage_rows=[bad_json_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_bad_json, health.STATUS_INCONCLUSIVE)
    assert res_bad_json["reasons"] == ["coverage_row_malformed"]

    res_bad_bool = health.h2(
        coverage_rows=[cov_row],
        plan_head=plan,
        packet=packet,
        is_trading_day="true",  # type: ignore[arg-type]
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_bad_bool, health.STATUS_INCONCLUSIVE)
    assert res_bad_bool["reasons"] == ["invalid_is_trading_day"]

    # Unrelated failure + wait budget exhausted stays inconclusive (never rollback) and flags budget.
    res_budget_fail = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "stage": "screener", "error": "d1_timeout", "run_date": DAY},
        max_wait_trading_days=3,
        waited_trading_days=3,
    )
    _assert_health_result_schema(res_budget_fail, health.STATUS_INCONCLUSIVE)
    assert res_budget_fail["reasons"] == ["pipeline_failed_unrelated", "max_wait_trading_days_exceeded"]
    assert res_budget_fail["evidence"]["wait_budget"]["wait_budget_exceeded"] is True



# ---------------------------------------------------------------------------
# CR r1 F1: Modal timeout / feature_gap_row platform outages -> inconclusive
# ---------------------------------------------------------------------------

def test_h2_f1_modal_function_timeout_feature_gap_row_is_inconclusive():
    """Exact CR r1 F1 repro: Modal feature batch timeout leaves feature models fully missing while
    GNN scores normally. Real feature_gap_row + write_coverage_log -> inconclusive (never rollback)."""
    packet = _packet()
    cov_row = _feature_gap_coverage_row("modal_function_timeout", signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    assert meta["models_fully_missing"] == ["ExtraTrees", "LightGBM", "TabM"]
    assert meta["day_aborted"] is True
    assert meta["pool_scored_rows"] == len(POOL)
    assert meta["row_errors_by_reason"] == {"modal_function_timeout": len(POOL)}
    assert meta["model_errors_by_model"] == {
        m: {"modal_function_timeout": len(POOL)} for m in ("ExtraTrees", "LightGBM", "TabM")
    }

    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "error": "RuntimeError: r33_model_missing_for_day:ExtraTrees,LightGBM,TabM",
            "run_date": DAY,
        },
        max_wait_trading_days=3,
        waited_trading_days=1,
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["platform_model_outage:modal_function_timeout"]
    assert result["evidence"]["coverage"]["platform_outage"]["is_platform_outage"] is True
    assert result["evidence"]["coverage"]["platform_outage"]["platform_reasons"] == ["modal_function_timeout"]


@pytest.mark.parametrize("reason_code", sorted(health.PLATFORM_MODEL_GAP_REASON_CODES))
def test_h2_f1_every_platform_model_gap_reason_code_is_inconclusive(reason_code):
    """Every listed platform reason code in PLATFORM_MODEL_GAP_REASON_CODES must stay inconclusive."""
    packet = _packet()
    if reason_code == "feature_row_absent":
        cov_row = _feature_gap_coverage_row(None, signal_date=DAY)
    elif reason_code == "predict_batch_v2 chunk error":
        cov_row = _feature_gap_coverage_row("predict_batch_v2 chunk error: TimeoutError: modal", signal_date=DAY)
    else:
        cov_row = _feature_gap_coverage_row(f"{reason_code}: transient infra failure", signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    assert meta["models_fully_missing"] == ["ExtraTrees", "LightGBM", "TabM"]
    assert meta["day_aborted"] is True

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "error": "RuntimeError: r33_model_missing_for_day:ExtraTrees,LightGBM,TabM",
            "run_date": DAY,
        },
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["evidence"]["coverage"]["platform_outage"]["is_platform_outage"] is True
    assert any(r.startswith("platform_model_outage:") for r in result["reasons"])


@pytest.mark.parametrize(
    ("raw_error", "expected_code"),
    [
        ("RuntimeError: feature_context_failed:ValueError:r33_prep_row_missing:v1", "feature_context_failed.r33_prep_row_missing"),
        ("RuntimeError: feature_context_failed:ValueError:r33_prep_view_failed:v2:boom", "feature_context_failed.r33_prep_view_failed"),
        ("modal_function_timeout:TimeoutError:modal_gpu_timeout", "modal_function_timeout.modal_gpu_timeout"),
        ("modal_timeout:TimeoutError:modal_worker_timeout", "modal_timeout.modal_worker_timeout"),
    ],
)
def test_h2_f1_platform_reason_prefixes_via_real_feature_gap_row_are_inconclusive(raw_error, expected_code):
    """Wrapped platform codes matching PLATFORM_MODEL_GAP_REASON_PREFIXES stay inconclusive."""
    packet = _packet()
    cov_row = _feature_gap_coverage_row(raw_error, signal_date=DAY)
    meta = json.loads(cov_row["meta"])
    assert meta["row_errors_by_reason"] == {expected_code: len(POOL)}

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "r33_model_missing_for_day:ExtraTrees,LightGBM,TabM", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == [f"platform_model_outage:{expected_code}"]


@pytest.mark.parametrize("bundle_code", sorted(health.BUNDLE_MODEL_GAP_REASON_CODES))
def test_h2_f1_every_bundle_model_gap_reason_code_fails_attributable(bundle_code):
    """Every listed bundle defect reason in BUNDLE_MODEL_GAP_REASON_CODES must remain fail_attributable."""
    packet = _packet()
    model_errors = {sym: [f"{m}: {bundle_code}" for m in ("ExtraTrees", "LightGBM", "TabM")] for sym in POOL}
    cov_row = _coverage_system_log_row(
        signal_date=DAY,
        missing_models=("ExtraTrees", "LightGBM", "TabM"),
        model_errors=model_errors,
    )
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "r33_model_missing_for_day:ExtraTrees,LightGBM,TabM", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "models_fully_missing" in result["reasons"]
    assert "day_aborted" in result["reasons"]
    assert result["evidence"]["coverage"]["platform_outage"]["is_platform_outage"] is False


def test_h2_f1_unknown_mixed_wrapped_and_partial_reasons_fail_attributable():
    """Mutation tests for F1 fail-closed boundaries:
      1. Unknown / unlisted model gap reason -> fail_attributable.
      2. Mixed platform + bundle reasons across models -> fail_attributable.
      3. Mixed platform + bundle reasons on one model -> fail_attributable.
      4. predict_batch_v2 chunk error wrapping a bundle checksum defect -> fail_attributable.
      5. Partial platform explanation (only 1 of N missing rows explained) -> fail_attributable.
      6. Missing model unexplained while sibling missing models have modal_function_timeout -> fail_attributable.
    """
    packet = _packet()
    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])

    # 1. Unknown / unlisted reason
    cov_unknown = _feature_gap_coverage_row("unclassified_weird_model_bug:detail", signal_date=DAY)
    res_unknown = health.h2(
        coverage_rows=[cov_unknown],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_unknown, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "models_fully_missing" in res_unknown["reasons"]

    # 2. Mixed across models: ExtraTrees + LightGBM timed out, TabM had non-finite score
    mixed_across = {
        sym: [
            "ExtraTrees: modal_function_timeout",
            "LightGBM: modal_function_timeout",
            "active8_base_score_non_finite:TabM",
        ]
        for sym in POOL
    }
    cov_mixed_across = _coverage_system_log_row(
        signal_date=DAY,
        missing_models=("ExtraTrees", "LightGBM", "TabM"),
        model_errors=mixed_across,
    )
    res_mixed_across = health.h2(
        coverage_rows=[cov_mixed_across],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_mixed_across, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "TabM" in res_mixed_across["evidence"]["coverage"]["platform_outage"]["non_platform_by_model"]

    # 3. Mixed on same model (ExtraTrees has both timeout and non-finite)
    mixed_same = {
        sym: ["ExtraTrees: modal_function_timeout"] if i > 0 else ["active8_base_score_non_finite:ExtraTrees"]
        for i, sym in enumerate(POOL)
    }
    cov_mixed_same = _coverage_system_log_row(
        signal_date=DAY,
        missing_models=("ExtraTrees",),
        model_errors=mixed_same,
    )
    res_mixed_same = health.h2(
        coverage_rows=[cov_mixed_same],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_mixed_same, health.STATUS_FAIL_ATTRIBUTABLE)

    # 4. predict_batch_v2 chunk error wrapping a bundle checksum defect
    cov_wrapped_bundle = _feature_gap_coverage_row(
        "predict_batch_v2 chunk error: ValueError: artifact_checksum_mismatch",
        signal_date=DAY,
    )
    res_wrapped = health.h2(
        coverage_rows=[cov_wrapped_bundle],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_wrapped, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "artifact_checksum_mismatch" in res_wrapped["evidence"]["coverage"]["platform_outage"]["bundle_sample_hits"]

    # 5. Partial explanation: only 1 of len(POOL) missing rows has a platform timeout error
    cov_partial = _coverage_system_log_row(
        signal_date=DAY,
        missing_models=("ExtraTrees",),
        model_errors={POOL[0]: ["ExtraTrees: modal_function_timeout"]},
    )
    res_partial = health.h2(
        coverage_rows=[cov_partial],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_partial, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "ExtraTrees" in res_partial["evidence"]["coverage"]["platform_outage"]["underexplained_models"]

    # 6. Unexplained GNN missing alongside timed-out feature models
    cov_gnn_unexplained = _coverage_system_log_row(
        signal_date=DAY,
        missing_models=("ExtraTrees", "GNN"),
        model_errors={sym: ["ExtraTrees: modal_function_timeout"] for sym in POOL},
    )
    res_gnn_unexplained = health.h2(
        coverage_rows=[cov_gnn_unexplained],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_gnn_unexplained, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_gnn_unexplained["evidence"]["coverage"]["platform_outage"]["unexplained_models"] == ["GNN"]


def test_h2_f1_stale_bars_combined_with_platform_model_errors_stays_inconclusive():
    """Non-empty model_errors_by_model with pure platform reasons must NOT force attributable,
    both when combined with partial stale bars and during a 0-scored all-stale outage."""
    packet = _packet()
    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"])

    # Partial stale bars + remaining rows hit modal_function_timeout
    partial_stale = {POOL[0]: "last_bar=2026-11-09", POOL[1]: "no_bars"}
    cov_combo = _feature_gap_coverage_row("modal_function_timeout", signal_date=DAY, stale=partial_stale)
    res_combo = health.h2(
        coverage_rows=[cov_combo],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(res_combo, health.STATUS_INCONCLUSIVE)
    assert res_combo["reasons"] == ["platform_model_outage:modal_function_timeout"]

    # All pool rows stale (0 scored) + non-empty platform model_errors_by_model (e.g. held symbol)
    cov_all_stale = _coverage_system_log_row(signal_date=DAY)
    meta = json.loads(cov_all_stale["meta"])
    meta["pool_scored_rows"] = 0
    meta["by_model"] = {m: {"missing": len(POOL), "total": len(POOL)} for m in MODELS}
    meta["models_with_gaps"] = sorted(MODELS)
    meta["models_fully_missing"] = sorted(MODELS)
    meta["day_aborted"] = True
    meta["unscored_by_reason"] = {"stale": len(POOL)}
    meta["model_errors_by_model"] = {"ExtraTrees": {"modal_function_timeout": 1}}
    cov_all_stale["meta"] = json.dumps(meta, sort_keys=True)

    res_all_stale = health.h2(
        coverage_rows=[cov_all_stale],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "stale_market_bars", "run_date": DAY},
    )
    _assert_health_result_schema(res_all_stale, health.STATUS_INCONCLUSIVE)
    assert res_all_stale["evidence"]["coverage"]["pure_upstream_outage"] is True


# ---------------------------------------------------------------------------
# CR r1 F3: Exact repo error codes + transient/infra exclusion before matching
# ---------------------------------------------------------------------------

def test_h2_f3_attributable_error_codes_have_no_prefix_tokens():
    """Guardrail: ATTRIBUTABLE_ERROR_CODES must contain complete codes, never loose prefixes."""
    assert health.ATTRIBUTABLE_ERROR_CODES
    assert all(not code.endswith("_") for code in health.ATTRIBUTABLE_ERROR_CODES)
    for banned_prefix in ("r33_serving_", "r33_ensemble_", "r33_bundle_", "r33_cutover_", "serving_calibration"):
        assert banned_prefix not in health.ATTRIBUTABLE_ERROR_CODES


@pytest.mark.parametrize(
    ("stage", "error_text"),
    [
        # Exact CR r1 F3 counterexamples
        ("r33_serving", "requests timeout in services/r33_serving_inputs.py"),
        ("artifact_load", "artifact_load_failed: 503 Service Unavailable"),
        # Additional transient / infra / filename / upstream non-attributable cases
        ("model_serving_resolver", "GCS ReadTimeout while fetching metadata"),
        ("artifact_load", "HTTP 502 Bad Gateway from storage.googleapis.com"),
        ("r33_serving", "ConnectionResetError: [Errno 104] Connection reset by peer"),
        ("r33_serving", "429 Too Many Requests from upstream API"),
        ("r33_rank_pool", "ValueError: r33_rank_pool_no_scored_rows"),
        ("r33_rank_pool", "ValueError: r33_rank_pool_empty"),
        ("r33_rank_pool", "ValueError: r33_rank_pool_screener_run_mismatch"),
        ("r33_serving", "Exception in services/r33_ensemble.py: unexpected state"),
        ("r33_serving", "KeyError: 'serving_calibration'"),
        ("r33_serving", "RuntimeError: active8_nav_serving_snapshot_mismatch after 504 Gateway Timeout"),
    ],
)
def test_h2_f3_transient_filename_and_upstream_errors_are_inconclusive(stage, error_text):
    """Timeout/5xx/connection glitches, file paths, and upstream pool failures stay inconclusive."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "stage": stage, "error": error_text, "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["pipeline_failed_unrelated"]
    assert result["evidence"]["attribution"]["attributable"] is False


@pytest.mark.parametrize(
    "error_code",
    [
        "r33_ensemble_payload_checksum",
        "r33_rank_pool_l3_identity_mismatch",
        "r33_serving_calibration_not_crossfit",
        "active8_paper_r33_identity_mismatch",
        "active8_nav_serving_snapshot_mismatch",
        "active8_nav_serving_base_identity_mismatch",
        "active8_nav_serving_structure_invalid",
        "artifact_integrity_checksum_invalid",
        "missing_registry_artifact",
        "l4_forward_r33_identity_mismatch",
        "active8_base_score_non_finite",
    ],
)
def test_h2_f3_exact_repo_attributable_codes_fail_attributable(error_code):
    """Real repo-raised immutable bundle defect codes without transient markers trigger fail_attributable."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": f"RuntimeError: {error_code}:detail", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert result["reasons"] == ["pipeline_failed_attributable"]
    assert result["evidence"]["attribution"] == {
        "attributable": True,
        "basis": f"error_code:{error_code}",
    }


# ---------------------------------------------------------------------------
# CR r2 F1 & S2: Post-cutover config/approval/source/pointer drift & platform exceptions
# ---------------------------------------------------------------------------

def test_h2_r2_f1_attributable_codes_exclude_mutable_drift_and_are_disjoint():
    """Guardrail (CR r2 F1): ATTRIBUTABLE_ERROR_CODES must never contain post-cutover mutable
    drift tokens (changed/revoked/unverified/pointer_changed) and must be disjoint from
    NON_ATTRIBUTABLE_ERROR_CODES."""
    assert health.NON_ATTRIBUTABLE_CONFIG_DRIFT_CODES
    assert health.ATTRIBUTABLE_ERROR_CODES.isdisjoint(health.NON_ATTRIBUTABLE_CONFIG_DRIFT_CODES)
    assert health.ATTRIBUTABLE_ERROR_CODES.isdisjoint(health.NON_ATTRIBUTABLE_UPSTREAM_CODES)
    assert health.ATTRIBUTABLE_ERROR_CODES.isdisjoint(health.NON_ATTRIBUTABLE_ERROR_CODES)
    for forbidden_fragment in ("changed", "revoked", "unverified", "pointer_changed"):
        offending = [code for code in health.ATTRIBUTABLE_ERROR_CODES if forbidden_fragment in code]
        assert offending == [], f"Mutable drift codes found in ATTRIBUTABLE_ERROR_CODES: {offending}"


@pytest.mark.parametrize("drift_code", sorted(health.NON_ATTRIBUTABLE_CONFIG_DRIFT_CODES))
def test_h2_r2_f1_every_post_cutover_config_approval_or_pointer_drift_code_is_inconclusive(drift_code):
    """CR r2 F1 (Wei 12/05 #6): Every post-cutover config edit (e.g. Optuna trading:config push),
    approval revocation, controller source redeploy, or concurrent pointer mutation must return
    inconclusive (never fail_attributable / rollback)."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "stage": "model_serving_resolver",
            "error": f"RuntimeError: {drift_code}",
            "run_date": DAY,
        },
        max_wait_trading_days=3,
        waited_trading_days=1,
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["pipeline_failed_unrelated"]
    assert result["evidence"]["attribution"] == {
        "attributable": False,
        "basis": f"config_drift_code:{drift_code}",
    }


def test_h2_r2_f1_config_drift_code_with_coverage_and_failed_pipeline_is_inconclusive():
    """Even when coverage exists but a downstream stage fails with post-cutover config drift,
    H2 must stay inconclusive rather than blaming the promoted roster."""
    packet = _packet()
    cov_row = _coverage_system_log_row(signal_date=DAY)
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "error": "RuntimeError: active8_nav_current_configuration_changed_or_unverified",
            "run_date": DAY,
        },
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["pipeline_failed_unrelated"]
    assert result["evidence"]["attribution"] == {
        "attributable": False,
        "basis": "config_drift_code:active8_nav_current_configuration_changed_or_unverified",
    }


@pytest.mark.parametrize(
    ("raw_error", "expected_code"),
    [
        ("HTTPStatusError: Server error '520 ' for url 'https://api.example/predict'", "httpstatuserror"),
        ("InternalError: modal backend internal failure", "internalerror"),
        ("ExecutionError: modal container exited unexpectedly", "executionerror"),
        ("OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB", "outofmemoryerror"),
        ("torch.cuda.OutOfMemoryError: CUDA out of memory", "torch.cuda.outofmemoryerror"),
        ("ServiceError: modal service temporarily unavailable", "serviceerror"),
    ],
)
def test_h2_r2_s2_platform_exceptions_via_real_feature_gap_row_are_inconclusive(raw_error, expected_code):
    """CR r2 S2: HTTPStatusError (e.g. 520), InternalError, ExecutionError, OutOfMemoryError,
    and ServiceError in coverage feature_gap_row stay inconclusive (never rollback)."""
    packet = _packet()
    cov_row = _feature_gap_coverage_row(raw_error, signal_date=DAY)
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={
            "status": "error",
            "error": "RuntimeError: r33_model_missing_for_day:ExtraTrees,LightGBM,TabM",
            "run_date": DAY,
        },
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == [f"platform_model_outage:{expected_code}"]
    assert result["evidence"]["coverage"]["platform_outage"]["is_platform_outage"] is True


def test_h2_r2_s2_execution_error_wrapping_bundle_checksum_defect_still_fails_attributable():
    """Negative guard for S2: ExecutionError wrapping a real bundle checksum defect in row_errors
    must STILL fail closed as fail_attributable."""
    packet = _packet()
    cov_row = _feature_gap_coverage_row(
        "ExecutionError: ValueError: artifact_checksum_mismatch",
        signal_date=DAY,
    )
    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "artifact_checksum_mismatch" in result["evidence"]["coverage"]["platform_outage"]["bundle_sample_hits"]


@pytest.mark.parametrize(
    "error_text",
    [
        "HTTPStatusError: Server error '520 ' for url 'https://api.example/predict'",
        "HTTP 520 Origin Error while loading market data",
        "InternalError: modal gRPC internal error",
        "OutOfMemoryError: CUDA out of memory",
        "ServiceError: modal control plane unavailable",
    ],
)
def test_h2_r2_s2_transient_platform_exceptions_without_coverage_are_inconclusive(error_text):
    """CR r2 S2: Platform exceptions without coverage classify as transient_infra_error -> inconclusive."""
    packet = _packet()
    result = health.h2(
        coverage_rows=[],
        plan_head=_plan_head(signal_date="2026-11-09", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": error_text, "run_date": DAY},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["pipeline_failed_unrelated"]
    assert result["evidence"]["attribution"] == {
        "attributable": False,
        "basis": "transient_infra_error",
    }


# ---------------------------------------------------------------------------
# CR r1 S2 & SPEC §14-6(b): effective_signal_date required + first-night cutover_completed_at
# ---------------------------------------------------------------------------

def test_h2_s2_missing_effective_signal_date_returns_inconclusive():
    """CR r1 S2: packet without valid effective_signal_date fails closed as inconclusive."""
    packet = _packet()
    del packet["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"]
    cov_row = _coverage_system_log_row(signal_date="2026-11-09")
    plan = _plan_head(signal_date="2026-11-09", l3_id=r33_switch.l3_identity(packet["ensemble"]))

    result = health.h2(
        coverage_rows=[cov_row],
        plan_head=plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": "2026-11-09"},
    )
    _assert_health_result_schema(result, health.STATUS_INCONCLUSIVE)
    assert result["reasons"] == ["invalid_packet"]
    assert "packet_effective_signal_date_invalid" in result["evidence"]["packet_errors"]


def test_h2_first_night_inclusion_via_cutover_completed_at_spec_14_6b():
    """SPEC §14-6(b) / Wei 12/22 AQ: H2 evaluates the first evening pipeline result after
    ``cutover_completed_at`` even when its ``signal_date`` < ``effective_signal_date``."""
    packet = _packet()
    # Packet effective_signal_date is DAY ("2026-11-10"); cutover completes on D="2026-11-09" at 20:30 TW (12:30 UTC).
    first_night = "2026-11-09"
    cutover_utc = "2026-11-09T12:30:00Z"
    cutover_tw = "2026-11-09T20:30:00+08:00"

    # 1. Pre-cutover row on same day (10:00 UTC <= 12:30 UTC) is ignored -> wait.
    pre_cov = _coverage_system_log_row(signal_date=first_night, created_at="2026-11-09 10:00:00")
    res_pre = health.h2(
        coverage_rows=[pre_cov],
        plan_head=_plan_head(signal_date="2026-11-08", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "active8_nav_serving_snapshot_mismatch", "run_date": first_night, "completed_at": "2026-11-09 10:05:00"},
        cutover_completed_at=cutover_utc,
    )
    _assert_health_result_schema(res_pre, health.STATUS_WAIT)
    assert res_pre["reasons"] == ["pipeline_not_completed"]
    assert res_pre["evidence"]["coverage_scan"]["pre_cutover_rows"] == 1
    assert res_pre["evidence"]["coverage_scan"]["post_cutover_rows"] == 0

    # 2. First-night healthy run AFTER cutover (SQLite datetime('now') UTC format 14:10:00 > 12:30:00) -> PASS.
    first_cov = _coverage_system_log_row(signal_date=first_night, created_at="2026-11-09 14:10:00")
    first_plan = _plan_head(signal_date=first_night, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    first_plan_d1 = {
        "plan_id": first_plan["plan_id"],
        "signal_date": first_night,
        "created_at": "2026-11-09 14:15:00",
        "payload_json": json.dumps(first_plan, sort_keys=True),
    }
    res_first_pass = health.h2(
        coverage_rows=[pre_cov, first_cov],
        plan_head=first_plan_d1,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": first_night, "completed_at": "2026-11-09 14:20:00"},
        cutover_completed_at=cutover_tw,
    )
    _assert_health_result_schema(res_first_pass, health.STATUS_PASS)
    assert res_first_pass["evidence"]["coverage"]["signal_date"] == first_night
    assert res_first_pass["evidence"]["coverage_scan"]["filter_mode"] == "cutover_completed_at"

    # 3. First-night bundle-attributable failure AFTER cutover -> immediate fail_attributable!
    first_cov_bad = _coverage_system_log_row(
        signal_date=first_night,
        missing_model="ExtraTrees",
        created_at="2026-11-09 14:10:00",
    )
    res_first_fail = health.h2(
        coverage_rows=[pre_cov, first_cov_bad],
        plan_head=_plan_head(signal_date="2026-11-08", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "r33_model_missing_for_day:ExtraTrees", "run_date": first_night, "completed_at": "2026-11-09 14:12:00"},
        cutover_completed_at=cutover_utc,
    )
    _assert_health_result_schema(res_first_fail, health.STATUS_FAIL_ATTRIBUTABLE)
    assert "models_fully_missing" in res_first_fail["reasons"]
    assert res_first_fail["evidence"]["coverage"]["signal_date"] == first_night

    # 4. First-night Modal timeout -> inconclusive, then next night (DAY) healthy -> PASS.
    first_cov_timeout = _feature_gap_coverage_row(
        "modal_function_timeout",
        signal_date=first_night,
        created_at="2026-11-09 14:10:00",
    )
    res_first_inc = health.h2(
        coverage_rows=[first_cov_timeout],
        plan_head=_plan_head(signal_date="2026-11-08", l3_id=packet["baseline_pointer"]),
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "error", "error": "r33_model_missing_for_day:ExtraTrees,LightGBM,TabM", "run_date": first_night, "completed_at": "2026-11-09 14:12:00"},
        cutover_completed_at=cutover_utc,
    )
    _assert_health_result_schema(res_first_inc, health.STATUS_INCONCLUSIVE)

    second_cov = _coverage_system_log_row(signal_date=DAY, created_at=f"{DAY} 14:10:00")
    second_plan = _plan_head(signal_date=DAY, l3_id=r33_switch.l3_identity(packet["ensemble"]))
    res_second_pass = health.h2(
        coverage_rows=[first_cov_timeout, second_cov],
        plan_head=second_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY, "completed_at": f"{DAY} 14:20:00"},
        cutover_completed_at=cutover_utc,
    )
    _assert_health_result_schema(res_second_pass, health.STATUS_PASS)
    assert res_second_pass["evidence"]["coverage"]["signal_date"] == DAY

    # 5. Malformed cutover_completed_at fails closed as inconclusive.
    res_bad_ts = health.h2(
        coverage_rows=[first_cov],
        plan_head=first_plan_d1,
        packet=packet,
        is_trading_day=True,
        pipeline_status="success",
        cutover_completed_at="2026-11-09",  # date-only without time
    )
    _assert_health_result_schema(res_bad_ts, health.STATUS_INCONCLUSIVE)
    assert res_bad_ts["reasons"] == ["invalid_cutover_completed_at"]
