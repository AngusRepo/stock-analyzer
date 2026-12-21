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
from services.r33_serving_inputs import COVERAGE_LOG_CRON, COVERAGE_SCHEMA, coverage_log, write_coverage_log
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
    uninformative_model: str | None = None,
    stale: dict[str, str] | None = None,
    row_errors: dict[str, str] | None = None,
) -> dict:
    """Produce a real ops system_logs row via r33_rank_pool + r33_serving_inputs.write_coverage_log."""
    predictions = {}
    for i, s in enumerate(POOL):
        pred = _prediction(0.1 * i)
        pred["model_score_lineage"]["run_date"] = signal_date
        predictions[s] = pred
    if missing_model is not None:
        for pred in predictions.values():
            del pred["model_score_lineage"]["raw_scores"][missing_model]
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
        "created_at": f"{signal_date}T13:30:00Z",
    }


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

    # Pipeline succeeded & coverage present, but plan_head missing or stale -> fail_attributable.
    res_no_plan = health.h2(
        coverage_rows=[cov_row],
        plan_head=None,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_no_plan, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_no_plan["reasons"] == ["plan_head_missing"]

    stale_plan = _plan_head(signal_date="2026-11-09", l3_id=r33_switch.l3_identity(packet["ensemble"]))
    res_stale_plan = health.h2(
        coverage_rows=[cov_row],
        plan_head=stale_plan,
        packet=packet,
        is_trading_day=True,
        pipeline_status={"status": "success", "run_date": DAY},
    )
    _assert_health_result_schema(res_stale_plan, health.STATUS_FAIL_ATTRIBUTABLE)
    assert res_stale_plan["reasons"] == ["plan_head_stale"]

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

