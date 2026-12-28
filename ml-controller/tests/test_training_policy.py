from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
ML_SERVICE_ROOT = ROOT.parent / "ml-service"
if str(ML_SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_SERVICE_ROOT))

from services.formal_feature_contract import R33_PROFILE, semantic_for_profile  # noqa: E402
from services.training_policy import (  # noqa: E402
    DEFAULT_PRICE_LOOKBACK_SESSIONS,
    PRICE_LOOKBACK_SESSIONS_MAX,
    PRICE_LOOKBACK_SESSIONS_MIN,
    R33_FEATURE_WARMUP_SESSIONS,
    TrainingLookback,
    TrainingPolicy,
    load_trading_config_for_lookback,
    resolve_training_lookback,
)


def test_training_policy_regime_logic_removed_and_env_ignored(monkeypatch):
    # Legacy VIX/bias regime helpers and UNIVERSAL_* env vars must no longer exist or affect lookback.
    assert not hasattr(TrainingPolicy, "from_env")
    assert not hasattr(TrainingPolicy, "resolve_regime")
    assert not hasattr(TrainingPolicy, "resolve_history")

    for name, val in [
        ("UNIVERSAL_BEAR_VIX_THRESHOLD", "10"),
        ("UNIVERSAL_BEAR_TWII_BIAS_THRESHOLD", "0.5"),
        ("UNIVERSAL_BULL_VIX_THRESHOLD", "40"),
        ("UNIVERSAL_BULL_TWII_BIAS_THRESHOLD", "-0.5"),
        ("UNIVERSAL_BEAR_LOOKBACK_DAYS", "252"),
        ("UNIVERSAL_SIDEWAYS_LOOKBACK_DAYS", "500"),
        ("UNIVERSAL_BULL_LOOKBACK_DAYS", "900"),
    ]:
        monkeypatch.setenv(name, val)

    for profile in (R33_PROFILE, "active8-release-model-profiles-v3"):
        res = resolve_training_lookback({}, profile)
        assert res == TrainingLookback(sessions=1280, source="default", profile=profile)
        policy = TrainingPolicy.from_lookback(res)
        assert policy.to_dict() == {"price_lookback_sessions": 1280, "source": "default"}


@pytest.mark.parametrize("sessions", [PRICE_LOOKBACK_SESSIONS_MIN, 1000, DEFAULT_PRICE_LOOKBACK_SESSIONS, PRICE_LOOKBACK_SESSIONS_MAX])
def test_resolve_training_lookback_accepts_valid_kv_range(sessions, caplog):
    with caplog.at_level(logging.WARNING):
        res = resolve_training_lookback({"mlTraining": {"priceLookbackSessions": sessions}}, R33_PROFILE)
    assert res == TrainingLookback(sessions=sessions, source="trading:config", profile=R33_PROFILE)
    assert TrainingPolicy.from_lookback(res).to_dict() == {
        "price_lookback_sessions": sessions,
        "source": "trading:config",
    }
    assert not caplog.records


@pytest.mark.parametrize(
    "cfg",
    [
        None,
        {},
        {"mlTraining": None},
        {"mlTraining": "bad"},
        {"mlTraining": [1000]},
        {"mlTraining": {}},
        {"mlTraining": {"priceLookbackSessions": None}},
        {"mlTraining": {"priceLookbackSessions": 251}},
        {"mlTraining": {"priceLookbackSessions": 1601}},
        {"mlTraining": {"priceLookbackSessions": 99999}},
        {"mlTraining": {"priceLookbackSessions": -5}},
        {"mlTraining": {"priceLookbackSessions": "1000"}},
        {"mlTraining": {"priceLookbackSessions": "abc"}},
        {"mlTraining": {"priceLookbackSessions": 1000.0}},
        {"mlTraining": {"priceLookbackSessions": True}},
        {"mlTraining": {"priceLookbackSessions": False}},
    ],
)
def test_resolve_training_lookback_degrades_to_default_with_warning(cfg, caplog):
    with caplog.at_level(logging.WARNING):
        res = resolve_training_lookback(cfg, R33_PROFILE)
    assert res == TrainingLookback(sessions=1280, source="default", profile=R33_PROFILE)
    assert any(rec.levelno == logging.WARNING for rec in caplog.records)


def test_load_trading_config_for_lookback_degrades_on_upstream_error(monkeypatch, caplog):
    from services import trading_config_loader

    def boom():
        raise trading_config_loader.TradingConfigUnavailable("worker 503")

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", boom)
    with caplog.at_level(logging.WARNING):
        cfg = load_trading_config_for_lookback()
    assert cfg == {}
    assert resolve_training_lookback(cfg, R33_PROFILE).sessions == 1280
    assert any("degrading lookback to default=1280" in rec.getMessage() for rec in caplog.records)


def test_r33_required_sessions_and_readiness_single_config_read(monkeypatch):
    from services import active8_prep_lifecycle, capture_inventory, pit_certification, r33_readiness, trading_config_loader
    from routers import retrain_trigger, walk_forward

    # KV=1000 -> R33 required sessions = 1000 + 252 = 1252.
    assert active8_prep_lifecycle._r33_required_price_sessions({"mlTraining": {"priceLookbackSessions": 1000}}) == 1252
    assert active8_prep_lifecycle._r33_required_price_sessions({}) == 1532

    load_calls = []

    def fake_load():
        load_calls.append(1)
        return SimpleNamespace(
            config={"mlTraining": {"priceLookbackSessions": 1000}},
            contract=SimpleNamespace(degraded=False, to_dict=lambda: {}),
        )

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", fake_load)

    captured = {}

    async def fake_ensure(**kwargs):
        captured["ensure_cfg"] = kwargs.get("trading_config")
        req = active8_prep_lifecycle._r33_required_price_sessions(trading_config=kwargs.get("trading_config"))
        return {
            "status": "dry_run",
            "business_date": "2026-10-23",
            "snapshot_id": "snap-1",
            "source_gcs_prefix": "universal/prep/src-r33",
            "output_gcs_prefix": "universal/prep/adj-r33",
            "sequence_gcs_prefix": "universal/sequence_long/r33",
            "r33_sequence_selection": {
                "required_price_sessions": req,
                "selected_sequence_gcs_prefix": "universal/sequence_long/r33",
                "selected_capture_id": "cap-1",
                "candidates": [{"sequence_gcs_prefix": "universal/sequence_long/r33", "price_sessions": req}],
            },
        }

    def fake_verified(bucket, prefix, run_date, **kwargs):
        captured["expected_lookback"] = kwargs.get("expected_price_lookback_sessions")
        return None

    monkeypatch.setattr(active8_prep_lifecycle, "ensure_active8_daily_prep", fake_ensure)
    monkeypatch.setattr(retrain_trigger, "_verified_prep_only_receipt", fake_verified)
    monkeypatch.setattr(walk_forward, "_latest_canonical_prep_prefix", lambda *a, **k: "universal/prep/adj-r33")
    monkeypatch.setattr(capture_inventory, "inspect_capture_inventory", lambda *a, **k: {"status": "inventory_ready", "issues": []})
    monkeypatch.setattr(pit_certification, "verify_bound_receipt", lambda *a, **k: {
        "certified": True, "reasons": [], "receipt_sha256": "r" * 64, "binding_reasons": [], "attached": {"receipt_sha256": "r" * 64},
    })

    import pandas as pd
    sessions = [d.date().isoformat() for d in pd.bdate_range("2026-01-02", "2026-10-23")]

    class FakeBucket:
        name = "stockvision-models"
        def blob(self, name):
            return SimpleNamespace(exists=lambda: False)

    report = asyncio.run(
        r33_readiness.run_r33_readiness(
            end_date="2026-10-23",
            bucket=FakeBucket(),
            market_query=lambda sql, params=None: [{"trading_date": d, "price_rows": 2000} for d in sessions],
            ops_query=lambda sql, params=None: [
                {"date": d, "run_id": f"r-{d}", "symbol": s, "decision": "selected", "created_at": f"{d}T09:00"}
                for d in sessions for s in ("2330", "2317")
            ],
        )
    )
    assert len(load_calls) == 1
    assert captured["ensure_cfg"] == {"mlTraining": {"priceLookbackSessions": 1000}}
    assert captured["expected_lookback"] == 1000
    seq_check = next(c for c in report["checks"] if c["name"] == "sequence_selection")
    assert seq_check["status"] == "pass"
    assert seq_check["required_price_sessions"] == 1252


def _make_receipt_bucket(prefix: str, run_date: str, *, source_sha: str, profile: str, price_lookback_sessions):
    from routers import retrain_trigger as rt

    class FakeBlob:
        def __init__(self, store, path):
            self._store = store
            self._path = path

        def exists(self):
            return self._path in self._store

        def download_as_bytes(self):
            return self._store[self._path]

        def download_as_text(self):
            return self._store[self._path].decode("utf-8")

    class FakeBucket:
        def __init__(self):
            self.data: dict[str, bytes] = {}

        def blob(self, path):
            return FakeBlob(self.data, path)

    bucket = FakeBucket()
    names_path = f"{prefix}/prep/feature_names.json"
    batch_path = f"{prefix}/prep/batch_0.npz"
    bucket.data[names_path] = b'["f1"]'
    bucket.data[batch_path] = b"batch-0"
    checksums = {p: hashlib.sha256(b).hexdigest() for p, b in bucket.data.items()}
    receipt = {
        "schema_version": rt.ACTIVE8_PREP_RECEIPT_SCHEMA_VERSION,
        "status": "ready",
        "business_date": run_date,
        "output_gcs_prefix": prefix,
        "batch_count": 1,
        "feature_names_path": names_path,
        "output_checksums": checksums,
        "feature_semantic_version": semantic_for_profile(profile),
        "feature_imputation_semantic": rt.ACTIVE8_FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "producer_source_sha": source_sha,
        "global_capture": {"id": "g1"},
        "long_source_capture": {"id": "l1"},
        "auxiliary_capture": {"schema_version": "aux-v1"},
        "market_cap_capture": {"id": "m1"},
        "price_capture": {"sequence_manifest_checksum": "s" * 64},
    }
    if price_lookback_sessions is not _OMIT:
        receipt["price_lookback_sessions"] = price_lookback_sessions
    receipt["receipt_checksum"] = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode("utf-8")).hexdigest()
    bucket.data[f"{prefix}/prep/immutable_receipt.json"] = json.dumps(receipt).encode("utf-8")
    return bucket


_OMIT = object()


def test_prep_receipt_lookback_binding_and_legacy_compatibility(monkeypatch):
    from routers import retrain_trigger as rt
    from services import trading_config_loader, training_source_preflight

    sha = "a" * 40
    prefix = "universal/oof_forward_prep_v2/test-r33"
    run_date = "2026-12-22"
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", sha)

    # 1. Sealed at 1280 -> KV changed to 1000 -> rejected with prep_only_lookback_mismatch (not idempotent_ready).
    bucket_1280 = _make_receipt_bucket(prefix, run_date, source_sha=sha, profile=R33_PROFILE, price_lookback_sessions=1280)
    assert rt._verified_prep_only_receipt(
        bucket_1280, prefix, run_date,
        expected_feature_semantic=semantic_for_profile(R33_PROFILE),
        expected_price_lookback_sessions=1280,
    )["price_lookback_sessions"] == 1280

    with pytest.raises(ValueError, match="prep_only_lookback_mismatch"):
        rt._verified_prep_only_receipt(
            bucket_1280, prefix, run_date,
            expected_feature_semantic=semantic_for_profile(R33_PROFILE),
            expected_price_lookback_sessions=1000,
        )

    # End-to-end through trigger_universal_retrain early receipt check:
    import google.cloud.storage as gcs_storage
    monkeypatch.setattr(gcs_storage, "Client", lambda: SimpleNamespace(bucket=lambda _name: bucket_1280))
    monkeypatch.setattr(
        training_source_preflight,
        "_sealed_manifest",
        lambda *a, **kw: {"manifest_checksum": "s" * 64},
    )
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"mlTraining": {"priceLookbackSessions": 1000}},
            contract=SimpleNamespace(degraded=False, to_dict=lambda: {}),
        ),
    )
    req = rt.UniversalRetrainTriggerRequest(
        run_date=run_date,
        prep_only=True,
        prep_output_gcs_prefix=prefix,
        sequence_gcs_prefix="universal/seq/test",
        model_profile_schema_version=R33_PROFILE,
    )
    resp_mismatch = asyncio.run(rt.trigger_universal_retrain(req, request=None))
    assert resp_mismatch["status"] == "rejected"
    assert resp_mismatch["error"] == "prep_only_lookback_mismatch"

    # 2. Legacy receipt WITHOUT price_lookback_sessions -> treated as 1280 -> idempotent_ready under 1280.
    bucket_legacy = _make_receipt_bucket(prefix, run_date, source_sha=sha, profile=R33_PROFILE, price_lookback_sessions=_OMIT)
    monkeypatch.setattr(gcs_storage, "Client", lambda: SimpleNamespace(bucket=lambda _name: bucket_legacy))
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={},
            contract=SimpleNamespace(degraded=False, to_dict=lambda: {}),
        ),
    )
    resp_legacy_ok = asyncio.run(rt.trigger_universal_retrain(req, request=None))
    assert resp_legacy_ok["status"] == "idempotent_ready"

    # Legacy receipt WITHOUT price_lookback_sessions -> rejected under KV=1000.
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"mlTraining": {"priceLookbackSessions": 1000}},
            contract=SimpleNamespace(degraded=False, to_dict=lambda: {}),
        ),
    )
    resp_legacy_mismatch = asyncio.run(rt.trigger_universal_retrain(req, request=None))
    assert resp_legacy_mismatch["status"] == "rejected"
    assert resp_legacy_mismatch["error"] == "prep_only_lookback_mismatch"

    # 3. Malformed price_lookback_sessions in receipt -> rejected with prep_only_lookback_mismatch.
    bucket_bad = _make_receipt_bucket(prefix, run_date, source_sha=sha, profile=R33_PROFILE, price_lookback_sessions="1280")
    with pytest.raises(ValueError, match="prep_only_lookback_mismatch"):
        rt._verified_prep_only_receipt(
            bucket_bad, prefix, run_date,
            expected_feature_semantic=semantic_for_profile(R33_PROFILE),
            expected_price_lookback_sessions=1280,
        )


def test_training_policy_payload_is_not_in_checksum_or_attestation(monkeypatch):
    """SPEC §4-5 proof: mutating payload['training_policy'] leaves contract checksum and attestation unchanged."""
    from app.training_policy import (
        _contract_payload_checksum,
        build_model_training_config_attestation,
        validate_release_training_dataset_binding,
    )
    from services.active8_release_model_profiles import model_profiles
    from services.active8_release_training_contract import build_release_training_contract
    from services.r33_full_fit_epochs import applicable_aliases, median_full_fit_epochs
    from services.alpha_model_roster import R33_MODELS

    sha = "b" * 40
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", sha)
    dataset_snapshot = {
        "snapshot_id": "snap-20261222",
        "business_date": "2026-12-22",
        "schema_version": "active8-oof-full-fit-prep-lineage-v2",
        "producer_source_sha": sha,
        "manifest_checksum": "1" * 64,
        "source_manifest_checksum": "2" * 64,
        "source_cohort_id": "cohort-20261222",
        "feature_pool": {"artifact_checksum": "3" * 64},
        "sequence": {"manifest_checksum": "4" * 64},
        "feature_semantic_version": semantic_for_profile(R33_PROFILE),
    }
    fold_epochs = [3, 4, 4, 5, 6, 7, 9]
    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot=dataset_snapshot,
        producer_source_sha=sha,
        model_profile_schema_version=R33_PROFILE,
        deployment_epochs={
            alias: {
                "fold_values": list(fold_epochs),
                "window_ids": list(range(7)),
                "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
                "epochs": median_full_fit_epochs(fold_epochs),
            }
            for alias in applicable_aliases(list(R33_MODELS))
        },
    )
    effective_config = deepcopy(model_profiles(schema_version=R33_PROFILE)["LightGBM"]["required_effective_config"])

    variants = [
        {
            "bear_vix_threshold": 25.0,
            "bear_twii_bias_threshold": -0.05,
            "bull_vix_threshold": 18.0,
            "bull_twii_bias_threshold": 0.02,
            "bear_lookback_days": 252,
            "sideways_lookback_days": 500,
            "bull_lookback_days": 900,
        },
        {"price_lookback_sessions": 1280, "source": "default"},
        {"price_lookback_sessions": 1000, "source": "trading:config"},
        None,
    ]
    baseline_attestation = None
    baseline_contract_checksum = _contract_payload_checksum(
        {k: v for k, v in contract.items() if k != "contract_checksum"}
    )
    baseline_snapshot_checksum = _contract_payload_checksum(dataset_snapshot)

    for variant in variants:
        payload = {
            "candidate_type": "oof_full_fit_release",
            "dataset_snapshot": deepcopy(dataset_snapshot),
            "release_training_contract": deepcopy(contract),
        }
        if variant is not None:
            payload["training_policy"] = variant
        validated = validate_release_training_dataset_binding(
            payload["release_training_contract"], payload["dataset_snapshot"]
        )
        assert validated["contract_checksum"] == baseline_contract_checksum
        assert _contract_payload_checksum(payload["dataset_snapshot"]) == baseline_snapshot_checksum
        attestation = build_model_training_config_attestation("LightGBM", payload, deepcopy(effective_config))
        assert attestation is not None
        if baseline_attestation is None:
            baseline_attestation = attestation
        else:
            assert attestation == baseline_attestation
            assert attestation["attestation_checksum"] == baseline_attestation["attestation_checksum"]


def test_retrain_trigger_uses_kv_lookback_and_logs_source(monkeypatch, caplog):
    """SPEC §4-3 + CR r1 S1: prep_only loads lookback config ONCE and reuses it across receipt check & build."""
    from routers import retrain_trigger as rt

    sha = "c" * 40
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", sha)

    captured_lookbacks: list[int] = []
    receipt_expected_lookbacks: list[int] = []

    def fake_verified_receipt(*args, **kwargs):
        receipt_expected_lookbacks.append(kwargs.get("expected_price_lookback_sessions"))
        return None

    monkeypatch.setattr(rt, "_verified_prep_only_receipt", fake_verified_receipt)
    monkeypatch.setattr(rt, "_training_stock_rows", lambda req: [{"id": 1, "symbol": "2330"}])
    monkeypatch.setattr(rt, "_upsert_retrain_status", lambda *a, **kw: None)
    monkeypatch.setattr(
        rt.retrain_lock,
        "acquire",
        lambda *a, **kw: SimpleNamespace(acquired=True, backend="fake", reason="ok", existing_instance=None, elapsed_since_acquire=0),
    )
    monkeypatch.setattr(rt.retrain_lock, "release", lambda *a, **kw: None)

    import google.cloud.storage as gcs_storage
    from services import capture_inventory
    monkeypatch.setattr(gcs_storage, "Client", lambda: SimpleNamespace(bucket=lambda _name: SimpleNamespace()))
    monkeypatch.setattr(capture_inventory, "inspect_capture_inventory", lambda *a, **kw: {"status": "inventory_ready", "issues": []})

    def fake_snapshot_load(*, prices_lookback, **kwargs):
        captured_lookbacks.append(prices_lookback)
        return None  # triggers exact_dataset_snapshot_missing right after lookback resolution

    monkeypatch.setattr(rt, "_load_training_maps_from_snapshot", fake_snapshot_load)

    for tc, expected_sessions, expected_lookback, expected_source in [
        ({"mlTraining": {"priceLookbackSessions": 1000}}, 1000, 1000 + R33_FEATURE_WARMUP_SESSIONS, "trading:config"),
        ({}, 1280, 1280 + R33_FEATURE_WARMUP_SESSIONS, "default"),
    ]:
        captured_lookbacks.clear()
        receipt_expected_lookbacks.clear()
        caplog.clear()
        load_calls = 0

        def fake_load_tc(_tc=tc):
            nonlocal load_calls
            load_calls += 1
            return _tc

        monkeypatch.setattr(rt, "load_trading_config_for_lookback", fake_load_tc)
        # Deliberately return a conflicting _tc from load_market_env to prove prep_only reuses the
        # single lookback resolved during receipt verification and cannot diverge mid-run (CR r1 S1).
        conflicting_tc = {"mlTraining": {"priceLookbackSessions": 1600}}
        monkeypatch.setattr(
            rt,
            "load_market_env",
            lambda run_date, _tc=conflicting_tc: (SimpleNamespace(us_vix=40.0, twii_bias=-0.12), {}, {}, {}, _tc),
        )
        req = rt.UniversalRetrainTriggerRequest(
            run_date="2026-12-22",
            prep_only=True,
            prep_output_gcs_prefix="universal/oof_forward_prep_v2/kv-test",
            sequence_gcs_prefix="universal/seq/kv-test",
            model_profile_schema_version=R33_PROFILE,
        )
        with caplog.at_level(logging.INFO, logger=rt.logger.name):
            resp = asyncio.run(rt.trigger_universal_retrain(req, request=None))
        assert resp["status"] == "rejected"
        assert resp["error"] == "exact_dataset_snapshot_missing"
        assert load_calls == 1
        assert receipt_expected_lookbacks == [expected_sessions]
        assert captured_lookbacks == [expected_lookback]
        lookback_logs = [rec.getMessage() for rec in caplog.records if "prices_lookback=" in rec.getMessage()]
        assert len(lookback_logs) == 1
        assert f"prices_lookback={expected_lookback} source={expected_source}" in lookback_logs[0]
        assert "VIX=" not in lookback_logs[0]
        assert "bias=" not in lookback_logs[0]


def test_python_and_typescript_lookback_constants_stay_in_sync():
    """CR r1 S2: Python training_policy.py constants must match Worker TS tradingConfig.ts."""
    import re
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[2]
    ts_src = (repo_root / "worker" / "src" / "lib" / "tradingConfig.ts").read_text(encoding="utf-8")

    default_match = re.search(
        r"ML_TRAINING_CONFIG_DEFAULTS[\s\S]*?priceLookbackSessions:\s*(\d+)",
        ts_src,
    )
    bounds_match = re.search(
        r"ML_TRAINING_PRICE_LOOKBACK_BOUNDS\s*=\s*Object\.freeze\(\[\s*(\d+)\s*,\s*(\d+)\s*\]",
        ts_src,
    )
    assert default_match is not None, "ML_TRAINING_CONFIG_DEFAULTS.priceLookbackSessions not found in tradingConfig.ts"
    assert bounds_match is not None, "ML_TRAINING_PRICE_LOOKBACK_BOUNDS not found in tradingConfig.ts"
    assert int(default_match.group(1)) == DEFAULT_PRICE_LOOKBACK_SESSIONS
    assert (int(bounds_match.group(1)), int(bounds_match.group(2))) == (
        PRICE_LOOKBACK_SESSIONS_MIN,
        PRICE_LOOKBACK_SESSIONS_MAX,
    )
