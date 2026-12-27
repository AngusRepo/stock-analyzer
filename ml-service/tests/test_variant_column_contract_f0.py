"""Card #890 / SPEC §4 F0: variant column-count contract & real fold/full-fit artifact save verification.

Pins:
1. `variant_challengers.expected_feature_names(alias)` derived strictly from contracts (never the run receipt),
   matching controller `active8_release_model_profiles.VARIANT_FEATURE_COUNTS` (NOETF 131, NOTECH 54,
   CHIPFUND 37, H20 145) and reusable by downstream O-arm variants (#887).
2. `build_model_feature_policy_metadata(..., variant_alias=...)` exact match + fail-closed mutations
   (+1 extra column, -1 missing column, reordered columns, cross-family mismatch).
3. Real `modal_app.train_wf_tree_variant_challenger` fold runs reaching artifact save for all 4 LightGBM
   variants (`LightGBM_NOETF`, `LightGBM_NOTECH`, `LightGBM_CHIPFUND`, `LightGBM_H20`), plus live
   end-to-end mutation tests (+1/-1/reordered) confirming artifact save fails closed.
4. Real `modal_app.train_tree_variant_challenger_release` full-fit runs with a real controller
   `release_training_contract` for all 4 LightGBM variants, verifying artifact save, attestation
   validation, and wrong-feature-count attestation rejection.
5. Real fold runs reaching artifact save for `ModernNCA`, `MASTER`, `MASTER_RESID3`,
   `ExtraTrees_MKT16O`, and `ExtraTrees_MKT18O` (exercising real `market_conditioner.build_blocks`
   without pre-injected blocks for ModernNCA/MASTER/MASTER_RESID3).
6. Bit-for-bit parity of `LightGBM` and `LightGBM_NOETF` outputs.
"""
from __future__ import annotations

import copy
import hashlib
import io
import json
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import market_conditioner as mc
from app import training_policy as tp
from app import variant_challengers as variants
from app.alpha_model_roster import R33_VARIANT_CHALLENGER_BASE
from app.canonical_adjusted_prep import _sequence_manifest_checksum
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131, R33_PROFILE
from app.sequence_training import CANONICAL_ROUNDTRIP_COST_BPS
from services.active8_release_model_profiles import (
    VARIANT_FEATURE_COUNTS,
    challenger_profiles,
    market_challenger_metadata_blocker,
    master_metadata_blocker,
    modernnca_metadata_blocker,
    release_model_payload,
)
from services.active8_release_training_contract import (
    build_model_training_config_attestation as ctl_build_attestation,
    build_release_training_contract,
    validate_model_training_config_attestation,
)
from tests.test_market_conditioner import _raw, credit_block
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_official_flow import _official_fixture
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class _Blob:
    def __init__(self, store: dict[str, bytes], name: str):
        self._store = store
        self._name = name

    def exists(self) -> bool:
        return self._name in self._store

    def download_as_bytes(self) -> bytes:
        if self._name not in self._store:
            raise FileNotFoundError(self._name)
        return self._store[self._name]

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")

    def upload_from_string(self, data, content_type=None, **kwargs) -> None:
        self._store[self._name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

    def upload_from_file(self, file_obj, content_type=None, **kwargs) -> None:
        self._store[self._name] = file_obj.read()


class _MemBucket:
    def __init__(self):
        self.values: dict[str, bytes] = {}

    def blob(self, name: str) -> _Blob:
        return _Blob(self.values, name)


def _sealed_synthetic_prep(
    days: list[str],
    *,
    prefix: str = "universal",
    n_syms: int = 30,
    etf_count: int = 3,
    seed: int = 13,
) -> tuple[_MemBucket, bytes, dict, list[str], list[str]]:
    """Build a complete in-memory sealed prep + sequence archive covering `days`."""
    rng = np.random.default_rng(seed)
    n_days = len(days)
    # Include 3 ETFs ("00xx") and ordinary 4-digit shares so exclude_etf and H20 both run cleanly.
    syms = [f"00{50 + i}" for i in range(etf_count)] + [f"{2300 + i}" for i in range(n_syms - etf_count)]
    # Provide 25 trailing sessions in sequence records so label_horizon:20 keeps all training/test days.
    last_dt = np.datetime64(days[-1])
    extra_days = [str(np.busday_offset(last_dt, k, roll="forward")) for k in range(1, 26)]
    full_cal = list(days) + extra_days

    row_dates = np.repeat(np.asarray(days), n_syms)
    row_syms = np.tile(np.asarray(syms), n_days)
    n = len(row_dates)
    X = rng.normal(0.0, 1.0, size=(n, len(FEATURES131))).astype(np.float32)
    us_idx = FEATURES131.index("us_sentiment_score")
    adv_idx = FEATURES131.index("advance_ratio")
    for di, d in enumerate(days):
        m = row_dates == d
        X[m, us_idx] = 0.1 + 0.005 * di
        X[m, adv_idx] = 0.5 + 0.002 * (di % 10)

    # Strong synthetic signal on non-technical & chipfund columns so LightGBM splits cleanly.
    w_idx = [FEATURES131.index("l1_eps"), FEATURES131.index("l1_roe"), FEATURES131.index("margin_balance")]
    target_returns = (0.04 * X[:, w_idx[0]] + 0.03 * X[:, w_idx[1]] - 0.02 * X[:, w_idx[2]]
                      + rng.normal(0.0, 0.01, size=n)).astype(np.float64)
    y_rank = np.clip(0.5 + target_returns, 0.0, 1.0).astype(np.float64)
    markets = np.full(n, "TWSE", dtype="<U8")
    sectors = np.full(n, "tech", dtype="<U8")
    lkd = np.repeat(np.asarray(full_cal[5 : n_days + 5]), n_syms)

    # Build sealed sequence_records for label_horizon:20 (same calendar + open/close bars).
    seq_records = []
    for s in syms:
        base_price = 50.0 + float(rng.uniform(0, 50))
        rets = rng.normal(0.0005, 0.015, size=len(full_cal))
        closes = base_price * np.exp(np.cumsum(rets))
        opens = closes * (1.0 + rng.normal(0.0, 0.002, size=len(full_cal)))
        seq_records.append({
            "symbol": s,
            "dates": list(full_cal),
            "open": opens.astype(float).tolist(),
            "close": closes.astype(float).tolist(),
        })

    seq_prefix = f"{prefix}/seq"
    seq_buf = io.BytesIO()
    np.savez(seq_buf, sequence_records=np.asarray(seq_records, dtype=object))
    seq_batch_bytes = seq_buf.getvalue()
    seq_batch_path = f"{seq_prefix}/prep/batch_0.npz"
    seq_manifest = {
        "schema_version": "sequence-prep-manifest-v1",
        "status": "ready",
        "batch_count": 1,
        "output_checksums": {seq_batch_path: _sha(seq_batch_bytes)},
    }
    seq_manifest["manifest_checksum"] = _sequence_manifest_checksum(seq_manifest)
    seq_manifest_bytes = json.dumps(seq_manifest, sort_keys=True).encode("utf-8")

    # Build prep batch & manifest (including formal non-string object arrays `series_close` & `sequence_records`).
    series_close_obj = np.empty(len(seq_records), dtype=object)
    for idx, rec in enumerate(seq_records):
        series_close_obj[idx] = list(rec["close"])
    seq_records_obj = np.empty(len(seq_records), dtype=object)
    for idx, rec in enumerate(seq_records):
        seq_records_obj[idx] = dict(rec)
    prep_buf = io.BytesIO()
    np.savez(
        prep_buf,
        X=X,
        y=y_rank,
        target_returns=target_returns,
        dates=row_dates,
        sectors=sectors,
        symbols=row_syms,
        markets=markets,
        label_known_dates=lkd,
        missingness_rates=np.zeros(len(FEATURES131), dtype=np.float64),
        series_close=series_close_obj,
        sequence_records=seq_records_obj,
    )
    prep_batch_bytes = prep_buf.getvalue()
    fn_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    prep_batch_path = f"{prefix}/prep/batch_0.npz"
    fn_path = f"{prefix}/prep/feature_names.json"

    prep_manifest = {
        "status": "ready",
        "batch_count": 1,
        "batch_rows": [n],
        "roundtrip_cost_bps": float(CANONICAL_ROUNDTRIP_COST_BPS),
        "sequence_gcs_prefix": seq_prefix,
        "sequence_manifest_checksum": seq_manifest["manifest_checksum"],
        "output_checksums": {
            fn_path: _sha(fn_bytes),
            prep_batch_path: _sha(prep_batch_bytes),
        },
    }
    prep_manifest["manifest_checksum"] = _sha(json.dumps(prep_manifest, sort_keys=True).encode("utf-8"))
    prep_manifest_bytes = json.dumps(prep_manifest, sort_keys=True).encode("utf-8")

    bucket = _MemBucket()
    bucket.values[fn_path] = fn_bytes
    bucket.values[prep_batch_path] = prep_batch_bytes
    bucket.values[f"{prefix}/prep/manifest.json"] = prep_manifest_bytes
    bucket.values[seq_batch_path] = seq_batch_bytes
    bucket.values[f"{seq_prefix}/prep/sequence_manifest.json"] = seq_manifest_bytes
    return bucket, prep_batch_bytes, prep_manifest, syms, full_cal


# ── 1. Contract derivation, controller parity & unit mutation tests ───────────────────────────────


def test_expected_feature_names_contract_derivation_and_controller_parity(monkeypatch):
    expected_counts = {
        "LightGBM_NOETF": ("noetf", 131),
        "LightGBM_NOTECH": ("notech", 54),
        "LightGBM_CHIPFUND": ("chipfund", 37),
        "LightGBM_H20": ("h20", 145),
        "LightGBM_NOTECH_MKT16O": ("notech_mkt16o", 54),
        "LightGBM_CHIPFUND_MKT16O": ("chipfund_mkt16o", 37),
        "LightGBM_H20_MKT16O": ("h20_mkt16o", 145),
        "LightGBM_NOETF_CRASH": ("noetf_crash", 132),
    }
    derived_counts: dict[str, int] = {}
    for alias, (variant_key, count) in expected_counts.items():
        cols = variants.expected_feature_names(alias)
        assert len(cols) == count
        assert len(set(cols)) == count
        derived_counts[variant_key] = len(cols)

    # Pin controller VARIANT_FEATURE_COUNTS strictly to ml-service expected_feature_names
    all_tabular_derived = {
        variant: len(variants.expected_feature_names(alias))
        for alias, (family, variant) in R33_VARIANT_CHALLENGER_BASE.items()
        if family in ("LightGBM", "ExtraTrees")
    }
    assert VARIANT_FEATURE_COUNTS == all_tabular_derived == derived_counts

    # Controller challenger_profiles must override required_effective_config.feature_count
    profiles = challenger_profiles(schema_version=R33_PROFILE)
    for alias, (variant_key, count) in expected_counts.items():
        assert profiles[alias]["required_effective_config"]["feature_count"] == count == VARIANT_FEATURE_COUNTS[variant_key]
        assert profiles[alias]["required_effective_config"]["feature_release_mode"] == "approved_full131_v1"
    assert "feature_count" not in profiles["MASTER_RESID3"]["required_effective_config"]

    # Fail closed on unknown alias, non-tabular MASTER_RESID3, and unknown step
    with pytest.raises(ValueError, match="variant_challenger_unknown"):
        variants.expected_feature_names("LightGBM_NONEXISTENT")
    with pytest.raises(ValueError, match="variant_challenger_non_tabular_family"):
        variants.expected_feature_names("MASTER_RESID3")

    monkeypatch.setitem(variants.VARIANT_TRANSFORMS, "notech", "market_block:mkt16+bogus_step")
    with pytest.raises(ValueError, match="variant_challenger_expected_feature_names_step_unknown:bogus_step"):
        variants.expected_feature_names("LightGBM_NOTECH")


def test_build_model_feature_policy_metadata_variant_and_cross_family_guards():
    base_meta = tp.build_model_feature_policy_metadata(
        "LightGBM", list(FEATURES131), feature_release_mode="approved_full131_v1"
    )
    noetf_meta = tp.build_model_feature_policy_metadata(
        "LightGBM", list(FEATURES131), feature_release_mode="approved_full131_v1", variant_alias="LightGBM_NOETF"
    )
    assert base_meta == noetf_meta

    for alias, expected_count in (
        ("LightGBM_NOETF", 131),
        ("LightGBM_NOTECH", 54),
        ("LightGBM_CHIPFUND", 37),
        ("LightGBM_H20", 145),
    ):
        cols = variants.expected_feature_names(alias)
        meta = tp.build_model_feature_policy_metadata(
            "LightGBM", cols, feature_release_mode="approved_full131_v1", variant_alias=alias
        )
        assert meta["feature_count"] == expected_count

    with pytest.raises(ValueError, match="variant_challenger_base_model_mismatch"):
        tp.build_model_feature_policy_metadata(
            "ExtraTrees",
            variants.expected_feature_names("LightGBM_NOTECH"),
            feature_release_mode="approved_full131_v1",
            variant_alias="LightGBM_NOTECH",
        )


@pytest.mark.parametrize(
    "variant_alias",
    [None, "LightGBM_NOETF", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20"],
)
@pytest.mark.parametrize("mutation", ["extra_col", "missing_col", "reordered_cols"])
def test_feature_policy_metadata_mutations_fail_closed(variant_alias, mutation):
    """Mutation tests: +1 extra column, -1 missing column, and reordered columns MUST fail."""
    cols = list(FEATURES131) if variant_alias is None else variants.expected_feature_names(variant_alias)
    if mutation == "extra_col":
        mutated = [*cols, "injected_extra_feature"]
    elif mutation == "missing_col":
        mutated = cols[:-1]
    else:
        mutated = list(cols)
        mutated[0], mutated[1] = mutated[1], mutated[0]
    with pytest.raises(ValueError, match="approved_full131_feature_inventory_mismatch"):
        tp.build_model_feature_policy_metadata(
            "LightGBM",
            mutated,
            feature_release_mode="approved_full131_v1",
            variant_alias=variant_alias,
        )


# ── 2. Real fold function to artifact save for all 4 LightGBM variants ────────────────────────────


@pytest.mark.parametrize(
    "slot,alias,expected_count",
    [
        ("lgbm_noetf", "LightGBM_NOETF", 131),
        ("lgbm_notech", "LightGBM_NOTECH", 54),
        ("lgbm_chipfund", "LightGBM_CHIPFUND", 37),
        ("lgbm_h20", "LightGBM_H20", 145),
    ],
)
def test_real_fold_saves_artifacts_for_all_four_lightgbm_variants(
    monkeypatch, small_market, slot, alias, expected_count
):
    import modal_app
    from app import universal_training as ut

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-90:]]
    bucket, batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days)

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    window = {"window_id": 1, "train_start": days[0], "train_end": days[55], "test_start": days[65], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )
    payload = {
        **fold,
        **release_model_payload("LightGBM", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS[slot]["payload_config"],
        "oof_challenger": True,
    }
    result = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" not in result, result
    assert result["model"] == alias
    assert result["oof_artifact"]["path"] == f"universal/oof/c/w1/{alias.lower()}.npz"
    assert f"universal/oof/c/w1/{alias.lower()}.npz" in bucket.values

    # Verify frozen model artifact (.txt) and metadata JSON were ACTUALLY saved
    version = result["version"]
    model_path = f"universal/frozen_models/{alias.lower()}/{version}.txt"
    meta_path = f"universal/frozen_models/{alias.lower()}/metadata_{version}.json"
    assert model_path in bucket.values, sorted(bucket.values)
    assert meta_path in bucket.values, sorted(bucket.values)
    saved_meta = json.loads(bucket.values[meta_path].decode("utf-8"))
    assert saved_meta["model_name"] == alias
    assert saved_meta["feature_count"] == expected_count
    assert saved_meta["feature_names"] == variants.expected_feature_names(alias)
    assert saved_meta["variant_challenger"]["alias"] == alias


@pytest.mark.parametrize("mutation", ["extra_col", "missing_col", "reordered_cols"])
def test_real_fold_mutation_fails_artifact_save_on_column_drift(monkeypatch, small_market, mutation):
    """End-to-end mutation through real fold trainer: +1/-1/reordered columns MUST fail artifact save."""
    import modal_app
    from app import universal_training as ut

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-90:]]
    bucket, batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days)

    orig_apply = variants.apply_transform

    def _mutated_apply(ident, arrays, *, ctx=None):
        out_arrays, receipt = orig_apply(ident, arrays, ctx=ctx)
        X = out_arrays["X"]
        names = list(out_arrays["feature_names"])
        if mutation == "extra_col":
            X = np.column_stack([X, np.zeros((len(X), 1), dtype=X.dtype)])
            names = [*names, "bogus_extra_col"]
        elif mutation == "missing_col":
            X = X[:, :-1]
            names = names[:-1]
        else:
            X = X[:, [1, 0, *range(2, X.shape[1])]]
            names = [names[1], names[0], *names[2:]]
        out_arrays = {**out_arrays, "X": X, "feature_names": names}
        receipt = {**receipt, "feature_count": len(names), "feature_names": names}
        return out_arrays, receipt

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(variants, "apply_transform", _mutated_apply)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    window = {"window_id": 1, "train_start": days[0], "train_end": days[55], "test_start": days[65], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )
    payload = {
        **fold,
        **release_model_payload("LightGBM", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["lgbm_chipfund"]["payload_config"],
        "oof_challenger": True,
    }
    result = _raw(modal_app.train_wf_tree_variant_challenger)(payload)
    assert "error" in result
    assert "universal_model_artifact_save_failed:LightGBM" in result["error"]
    assert not any(k.startswith("universal/frozen_models/lightgbm_chipfund/") for k in bucket.values)


# ── 3. Real full-fit with release contract & attestation for all 4 LightGBM variants ─────────────


@pytest.mark.parametrize(
    "alias,variant_key,expected_count",
    [
        ("LightGBM_NOETF", "noetf", 131),
        ("LightGBM_NOTECH", "notech", 54),
        ("LightGBM_CHIPFUND", "chipfund", 37),
        ("LightGBM_H20", "h20", 145),
    ],
)
def test_real_full_fit_with_release_contract_and_attestation_for_all_four_lightgbm_variants(
    monkeypatch, small_market, alias, variant_key, expected_count
):
    import modal_app
    from app import universal_training as ut

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-90:]]
    bucket, batch_bytes, prep_manifest, _syms, full_cal = _sealed_synthetic_prep(days)

    source_sha = "f" * 40
    run_date = full_cal[-1]
    signal_date_max = days[-1]
    snapshot = {
        "schema_version": "active8-oof-full-fit-prep-lineage-v2",
        "business_date": run_date,
        "snapshot_id": f"snap-890:{run_date}",
        "gcs_prefix": "universal",
        "producer_source_sha": source_sha,
        "manifest_checksum": prep_manifest["manifest_checksum"],
        "source_manifest_checksum": "a" * 64,
        "source_cohort_id": "cohort-890",
        "total_rows": prep_manifest["batch_rows"][0],
        "target_semantic_version": ut.SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": ut.FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "feature_pool": {
            "schema_version": "active8-oof-full-fit-feature-consensus-v1",
            "path": "universal/feature_pool.json",
            "artifact_checksum": "b" * 64,
        },
        "sequence": {
            "manifest_checksum": prep_manifest["sequence_manifest_checksum"],
        },
    }
    contract = build_release_training_contract(
        run_date=run_date,
        dataset_snapshot=snapshot,
        producer_source_sha=source_sha,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "LightGBM_NOETF", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20"],
    )

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", source_sha)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    tree_payload = {
        "batch_count": 1,
        "gcs_prefix": "universal",
        "output_model_version": "v-rel-890",
        "disable_stale_prep_guard": True,
        "enable_model_cpcv": False,
        "generation_mode": "oof_full_fit_release",
        "candidate_type": "oof_full_fit_release",
        "dataset_snapshot": snapshot,
        "release_training_contract": contract,
        "run_date": run_date,
        "signal_date_max": signal_date_max,
        "label_known_at_max": run_date,
    }
    children = variants.release_children(
        [alias],
        tree_payload=tree_payload,
        model_payload=lambda a: release_model_payload(a, schema_version=R33_PROFILE),
    )
    assert children[alias]["function"] == variants.RELEASE_FUNCTION
    result = _raw(modal_app.train_tree_variant_challenger_release)(children[alias]["payload"])
    assert "error" not in result, result
    reg = result["registration"]
    meta = reg["metadata"]
    assert meta["model_name"] == alias
    assert meta["feature_count"] == expected_count == VARIANT_FEATURE_COUNTS[variant_key]
    assert meta["feature_names"] == variants.expected_feature_names(alias)
    assert f"universal/{alias.lower()}/v-rel-890.txt" in bucket.values
    assert f"universal/{alias.lower()}/metadata_v-rel-890.json" in bucket.values
    assert market_challenger_metadata_blocker(alias, meta) is None

    att = meta["model_training_config_attestation"]
    assert att is not None
    assert validate_model_training_config_attestation(att, expected_model_name=alias) is att
    assert att["effective_config"]["feature_count"] == expected_count

    # Attestation mutation: wrong feature_count (e.g. +1 or -1) MUST fail closed
    for bad_count in (expected_count + 1, expected_count - 1):
        bad_cfg = {**att["effective_config"], "feature_count": bad_count}
        with pytest.raises(ValueError, match="release_model_profile_value_mismatch"):
            ctl_build_attestation(contract=contract, model_name=alias, effective_config=bad_cfg)


# ── 4. Real fold runs to artifact save for ModernNCA, MASTER, MASTER_RESID3, ET_MKT16O/18O ───────


def test_real_fold_saves_artifacts_for_modernnca_master_master_resid3(monkeypatch, small_market):
    """Run real Modal fold functions (save=True, real build_blocks path) for ModernNCA, MASTER, MASTER_RESID3."""
    import modal_app
    from app import master_training as mtr
    from app import model_store
    from app import modernnca_family as nca_fam

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-90:]]
    bucket, _batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=30, etf_count=0, seed=29)

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)

    # Keep neural folds fast on CPU while running the exact real fold + artifact save code path.
    orig_nca_cfg = copy.deepcopy(nca_fam.DEFAULT_CONFIG)
    monkeypatch.setattr(
        nca_fam,
        "DEFAULT_CONFIG",
        {**orig_nca_cfg, "d_embed": 16, "d_hidden": 32, "batch_size": 64, "train_bank_size": 32,
         "eval_bank_size": 64, "steps_per_epoch_min": 1, "steps_per_epoch_max": 2},
    )
    orig_master_cfg = copy.deepcopy(mtr.fam.DEFAULT_CONFIG)
    monkeypatch.setattr(
        mtr.fam,
        "DEFAULT_CONFIG",
        {**orig_master_cfg, "d_model": 16, "nhead": 4},
    )

    window = {"window_id": 1, "train_start": days[0], "train_end": days[64], "test_start": days[72], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )

    # 1. ModernNCA real fold -> .pt + metadata + OOF .npz saved
    nca_payload = {
        **fold,
        **release_model_payload("ModernNCA", schema_version=R33_PROFILE),
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    nca_res = _raw(modal_app.train_modernnca_universal)(nca_payload)
    assert "error" not in nca_res, nca_res
    assert nca_res["artifact_path"] in bucket.values
    assert nca_res["metadata_path"] in bucket.values
    assert nca_res["oof_artifact"]["path"] in bucket.values
    assert modernnca_metadata_blocker(nca_res["metadata"]) is None

    # 2. MASTER real fold -> .pt + metadata + OOF .npz saved (exercises real build_blocks, not pre-injected!)
    master_payload = {
        **fold,
        **release_model_payload("MASTER", schema_version=R33_PROFILE),
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    master_res = _raw(modal_app.train_master_universal)(master_payload)
    assert "error" not in master_res, master_res
    assert master_res["artifact_path"] in bucket.values
    assert master_res["metadata_path"] in bucket.values
    assert master_res["oof_artifact"]["path"] in bucket.values
    assert master_metadata_blocker(master_res["metadata"], expected_model_name="MASTER") is None

    # 3. MASTER_RESID3 real fold -> .pt + metadata + OOF .npz saved (exercises real build_blocks!)
    resid3_payload = {
        **fold,
        **release_model_payload("MASTER", schema_version=R33_PROFILE),
        **variants.LIFECYCLE_SLOTS["master_resid3"]["payload_config"],
        "oof_challenger": True,
        "device": "cpu",
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
    }
    resid3_res = _raw(modal_app.train_master_universal)(resid3_payload)
    assert "error" not in resid3_res, resid3_res
    assert resid3_res["model"] == "MASTER_RESID3"
    assert resid3_res["artifact_path"] in bucket.values
    assert resid3_res["metadata_path"] in bucket.values
    assert resid3_res["oof_artifact"]["path"] in bucket.values
    assert market_challenger_metadata_blocker("MASTER_RESID3", resid3_res["metadata"]) is None


@pytest.mark.parametrize(
    "slot,alias,arm,expected_count",
    [
        ("et_mkt16o", "ExtraTrees_MKT16O", "mkt16o", 145),
        ("et_mkt18o", "ExtraTrees_MKT18O", "mkt18o", 147),
    ],
)
def test_real_fold_saves_artifacts_for_extratrees_mkt16o_and_mkt18o(
    monkeypatch, small_market, slot, alias, arm, expected_count
):
    """Run real Modal fold function (save=True) for ExtraTrees_MKT16O and ExtraTrees_MKT18O."""
    import modal_app
    from app import universal_training as ut

    all_days = sessions(150)
    base_blocks, cut = _blocks(all_days)
    cut_strs = [str(d)[:10] for d in cut]
    off_bucket, off_prep, _am_sha, _net_sha = _official_fixture(cut_strs)
    official_block = mc.build_official_flow_block(off_bucket, off_prep)
    full_blocks = {
        **base_blocks,
        "official_flow": official_block,
        "us_credit": credit_block(cut_strs),
    }
    conditioner, reason = mc.conditioner_for_arm(arm, full_blocks)
    assert reason is None and conditioner is not None

    days = cut_strs[-90:]
    bucket, batch_bytes, _manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=24, etf_count=0, seed=41)

    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", batch_bytes)])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    window = {"window_id": 1, "train_start": days[0], "train_end": days[55], "test_start": days[65], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )
    payload = {
        **fold,
        **release_model_payload("ExtraTrees", schema_version=R33_PROFILE),
        **mc.LIFECYCLE_SLOTS[slot]["payload_config"],
        "market_conditioner": conditioner,
        "oof_challenger": True,
    }
    result = _raw(modal_app.train_wf_tree_market_challenger)(payload)
    assert "error" not in result, result
    assert result["model"] == alias
    assert result["oof_artifact"]["path"] == f"universal/oof/c/w1/{alias.lower()}.npz"
    assert f"universal/oof/c/w1/{alias.lower()}.npz" in bucket.values

    # Market challenger fold saves frozen model under ExtraTrees with version = f"{base}-{alias.lower()}"
    version = result["version"]
    model_path = f"universal/frozen_models/extratrees/{version}.npz"
    meta_path = f"universal/frozen_models/extratrees/metadata_{version}.json"
    assert model_path in bucket.values, sorted(bucket.values)
    assert meta_path in bucket.values, sorted(bucket.values)
    saved_meta = json.loads(bucket.values[meta_path].decode("utf-8"))
    assert saved_meta["feature_count"] == expected_count
    assert saved_meta["feature_names"] == mc.arm_feature_names(arm)


# ── 5. Bit-for-bit parity for LightGBM and LightGBM_NOETF ────────────────────────────────────────


def test_lightgbm_and_lightgbm_noetf_fold_bit_exact_parity(monkeypatch):
    """Pin LightGBM (base) and LightGBM_NOETF fold OOF scores & metadata to pre-F0 bit-exact output."""
    import modal_app
    from app import universal_training as ut
    from app.wf_tree_fold import wf_tree_fold_payload, wf_tree_request_fields
    from tests.test_research_data_arms import Bucket, DAYS, _panel

    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})

    # Pre-F0 baseline SHA256 captured directly on 7cab1c822 before F0 edits
    base_meta = tp.build_model_feature_policy_metadata(
        "LightGBM", list(FEATURES131), feature_release_mode="approved_full131_v1"
    )
    noetf_meta = tp.build_model_feature_policy_metadata(
        "LightGBM", list(FEATURES131), feature_release_mode="approved_full131_v1", variant_alias="LightGBM_NOETF"
    )
    assert base_meta == noetf_meta
    assert _sha(json.dumps(base_meta, sort_keys=True).encode()) == (
        "15e2efd628bdc43d15eb356f351e1d91c14c60ca52b6796edebbd0ae3dd391ea"
    )

    def _run(slot: str | None):
        bucket, raw = Bucket(), io.BytesIO()
        np.savez(raw, **_panel(), missingness_rates=np.zeros(131))
        bucket.values["universal/prep/feature_names.json"] = json.dumps(list(FEATURES131)).encode()
        monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
        monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", raw.getvalue())])
        monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
        window = {"window_id": 1, "train_start": DAYS[0], "train_end": DAYS[39], "test_start": DAYS[45], "test_end": DAYS[59]}
        fold = modal_app._wf_fold_train_payload(
            {"prep_gcs_prefix": "universal"},
            window,
            cohort_id="c",
            batch_count=1,
            full137=True,
            feature_semantic=FEATURE131_SEMANTIC,
            generation_mode="purged_oof",
        )
        if slot is None:
            p = wf_tree_fold_payload(
                {**fold, **release_model_payload("LightGBM", schema_version=R33_PROFILE)},
                models=["LightGBM"],
                outer_test_evidence=True,
            )
            ut.train_universal_from_gcs(ut.UniversalTrainRequest(**wf_tree_request_fields(p)))
            npz = np.load(io.BytesIO(bucket.values["universal/oof/c/w1/lightgbm.npz"]), allow_pickle=True)
        else:
            p = {
                **fold,
                **release_model_payload("LightGBM", schema_version=R33_PROFILE),
                **variants.LIFECYCLE_SLOTS[slot]["payload_config"],
                "oof_challenger": True,
            }
            res = _raw(modal_app.train_wf_tree_variant_challenger)(p)
            assert "error" not in res, res
            npz = np.load(io.BytesIO(bucket.values["universal/oof/c/w1/lightgbm_noetf.npz"]), allow_pickle=True)
        return npz["raw_scores"].copy()

    # Deterministic repeat + exact match against pre-F0 SHA256
    base_scores = _run(None)
    noetf_scores = _run("lgbm_noetf")
    assert _sha(base_scores.tobytes()) == "115fa9cdcb0ff2f544706b35563b76adda72cb8f9ef1be2cd2803f4f64f6da05"
    assert _sha(noetf_scores.tobytes()) == "5405f69d5aa1793e40e1f1e563d311a127bb5ca35940f561830cd46c7cb7d848"
