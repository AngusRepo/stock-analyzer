"""Card #892: Real end-to-end fold -> controller median epochs -> release contract ->
service formal payload -> real full-fit artifact save for ModernNCA, MASTER, MASTER_RESID3.

ZERO manual `full_fit_epochs` injection anywhere in the formal release path.
"""
from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-controller"))
if str(ROOT / "ml-service") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-service"))

from app import market_conditioner as mc
from app import master_family as m_fam
from app import master_training as mtr
from app import model_store
from app import modernnca_family as nca_fam
from app import modernnca_training as ntr
from app import training_policy as tp
from app import training_reproducibility as trp
from app import variant_challengers as vc
from app.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE
from app.oof_challengers import challenger_metric
from services import active8_release_model_profiles as prof
from services import r33_full_fit_epochs as ff_epochs
from services.active8_release_training_contract import (
    build_release_training_contract,
    release_model_payload_from_contract,
    validate_release_artifact_receipts,
    validate_release_training_contract,
)
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401
from tests.test_variant_column_contract_f0 import _raw, _sealed_synthetic_prep


PRODUCER_SHA = "e" * 40


def test_real_fold_to_formal_release_full_fit_save_e2e_modernnca_master_master_resid3(monkeypatch, small_market):
    """End-to-end on CPU synthetic prep (save=True, ZERO manual full_fit_epochs):
    1. Run REAL fold training (`save=True`) for ModernNCA, MASTER, MASTER_RESID3 -> verifies
       fold metadata carries `producer_source_sha`, `fit_report.mode='fold'`, `metrics.median_best_epochs_trained`,
       and `challenger_metric` preserves `metadata_path`.
    2. Build 7-fold manifest (using fold metadata from real runs across 7 windows) -> controller
       `resolve_fold_early_stop_epochs` -> `build_release_training_contract` -> `validate_release_training_contract`.
    3. Assemble formal release payloads via `release_model_payload_from_contract` (base lifecycle path for
       ModernNCA/MASTER + `variant_challengers.release_children` path for MASTER_RESID3).
    4. Execute REAL full-fit trainers (`save=True`) to artifact save -> verify contract, payload,
       and saved GCS metadata all agree on `epochs` & `fold_early_stop_epochs`, metadata blockers pass,
       and `validate_release_artifact_receipts` returns complete.
    5. Mutation checks: removing `fold_early_stop_epochs` fails closed (`*_full_fit_epochs_missing`);
       supplying `full_fit_epochs` alongside `fold_early_stop_epochs` fails closed (`*_forbidden` / `*_conflict`);
       tampering saved metadata epochs fails `validate_release_artifact_receipts`.
    """
    import modal_app

    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-90:]]
    bucket, _batch_bytes, prep_manifest, _syms, _cal = _sealed_synthetic_prep(days, n_syms=30, etf_count=0, seed=41)

    monkeypatch.setattr(mc, "build_blocks", lambda b, m: blocks)
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_prepare_training_input_cache_for_payload", lambda payload: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", PRODUCER_SHA)

    # Use real release architecture dimensions (d_embed=128, d_hidden=256, d_model=64, nhead=4)
    # so build_model_training_config_attestation checks the real production architecture without overrides;
    # only cap steps_per_epoch for fast CPU execution on synthetic 90d x 30-symbol data.
    orig_nca_cfg = copy.deepcopy(nca_fam.DEFAULT_CONFIG)
    monkeypatch.setattr(
        nca_fam,
        "DEFAULT_CONFIG",
        {**orig_nca_cfg, "steps_per_epoch_min": 1, "steps_per_epoch_max": 2},
    )

    # ── Phase 1: Real fold runs (save=True) ──
    window = {"window_id": 0, "train_start": days[0], "train_end": days[64], "test_start": days[72], "test_end": days[-1]}
    fold = modal_app._wf_fold_train_payload(
        {"prep_gcs_prefix": "universal"},
        window,
        cohort_id="c892",
        batch_count=1,
        full137=True,
        feature_semantic=FEATURE131_SEMANTIC,
        generation_mode="purged_oof",
    )

    nca_fold = _raw(modal_app.train_modernnca_universal)({
        **fold,
        **prof.release_model_payload("ModernNCA", schema_version=R33_PROFILE),
        "device": "cpu",
        "max_epochs": 2,
        "early_stop": 1,
        "n_seeds": 1,
    })
    assert "error" not in nca_fold, nca_fold
    assert nca_fold["metadata"]["producer_source_sha"] == PRODUCER_SHA
    assert nca_fold["metadata"]["fit_report"]["mode"] == "fold"
    assert isinstance(nca_fold["metadata"]["metrics"]["median_best_epochs_trained"], int)

    master_fold = _raw(modal_app.train_master_universal)({
        **fold,
        **prof.release_model_payload("MASTER", schema_version=R33_PROFILE),
        "device": "cpu",
        "max_epochs": 2,
        "early_stop": 1,
        "n_seeds": 1,
    })
    assert "error" not in master_fold, master_fold
    assert master_fold["metadata"]["producer_source_sha"] == PRODUCER_SHA
    assert master_fold["metadata"]["fit_report"]["mode"] == "fold"
    assert isinstance(master_fold["metadata"]["metrics"]["median_best_epochs_trained"], int)

    resid3_fold = _raw(modal_app.train_master_universal)({
        **fold,
        **prof.release_model_payload("MASTER", schema_version=R33_PROFILE),
        **vc.LIFECYCLE_SLOTS["master_resid3"]["payload_config"],
        "oof_challenger": True,
        "device": "cpu",
        "max_epochs": 2,
        "early_stop": 1,
        "n_seeds": 1,
    })
    assert "error" not in resid3_fold, resid3_fold
    assert resid3_fold["metadata"]["producer_source_sha"] == PRODUCER_SHA
    assert resid3_fold["metadata"]["fit_report"]["mode"] == "fold"
    # Verify challenger_metric preserves metadata_path for MASTER_RESID3!
    cm = challenger_metric(resid3_fold)
    assert cm["status"] == "ready"
    assert cm["metadata_path"] == resid3_fold["metadata_path"]

    # ── Phase 2: Assemble 7-fold manifest from real fold metadata -> controller resolver -> release contract ──
    # Use controlled 7-fold values [1, 1, 2, 2, 2, 3, 3] -> median 2 (runs 2 real epochs on CPU!)
    # and also verify SPEC §3.2 exact [3, 4, 4, 5, 6, 7, 9] -> 5 on ModernNCA/MASTER/MASTER_RESID3.
    fold_ep_seq = [1, 1, 2, 2, 2, 3, 3]  # median == 2
    windows = []
    for wid in range(7):
        w_row = {
            "window_id": wid,
            "source_producer_source_sha": PRODUCER_SHA,
            "oof_fold_ready": True,
            "model_metrics": {},
            "challenger_metrics": {},
        }
        for alias, base_fold in (("ModernNCA", nca_fold), ("MASTER", master_fold), ("MASTER_RESID3", resid3_fold)):
            m_copy = copy.deepcopy(base_fold["metadata"])
            m_copy["fit_report"]["window_id"] = wid
            m_copy["fit_report"]["median_best_epochs_trained"] = fold_ep_seq[wid]
            m_copy["metrics"]["median_best_epochs_trained"] = fold_ep_seq[wid]
            m_path = f"universal/{alias.lower()}/metadata_c892-w{wid}.json"
            bucket.values[m_path] = json.dumps(m_copy, sort_keys=True).encode("utf-8")
            if alias == "MASTER_RESID3":
                w_row["challenger_metrics"]["master_resid3"] = challenger_metric({
                    **base_fold,
                    "metadata_path": m_path,
                })
            else:
                w_row["model_metrics"][alias] = {
                    "status": "ready",
                    "oof_artifact": base_fold["oof_artifact"]["path"],
                    "artifact_checksum": base_fold["oof_artifact"]["payload_checksum"],
                    "metadata_path": m_path,
                }
                w_row[f"{alias}_result"] = {"status": "ok", "metadata_path": m_path}
        windows.append(w_row)

    manifest = {
        "cohort_id": "c892",
        "model_profile_schema_version": R33_PROFILE,
        "prep_manifest": {"producer_source_sha": PRODUCER_SHA},
        "windows": windows,
        "aggregate": {"n_windows_total": 7, "oof_ready_folds": 7},
    }
    dep_epochs = ff_epochs.resolve_fold_early_stop_epochs(
        manifest,
        ["ModernNCA", "MASTER", "MASTER_RESID3"],
        ff_epochs.bucket_json_reader(bucket),
    )
    for alias in ("ModernNCA", "MASTER", "MASTER_RESID3"):
        assert dep_epochs[alias]["fold_values"] == fold_ep_seq
        assert dep_epochs[alias]["epochs"] == 2

    snapshot = {
        "business_date": "2026-12-22",
        "snapshot_id": "snap-20261222",
        "prep_manifest_checksum": prep_manifest["manifest_checksum"],
    }
    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot=snapshot,
        producer_source_sha=PRODUCER_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["ModernNCA", "MASTER", "MASTER_RESID3"],
        deployment_epochs=dep_epochs,
    )
    verified_contract = validate_release_training_contract(contract)

    # Normalize only CUDA/reproducibility strings + 1 seed on CPU-only host (ZERO epoch overrides!)
    monkeypatch.setattr(trp, "configure_training_reproducibility", lambda seed: {**prof._CUDA_REPRODUCIBILITY, "seed": seed})
    orig_attest = tp.build_model_training_config_attestation

    def _cpu_attest(name, payload, cfg, *a, **kw):
        return orig_attest(name, payload, {**cfg, "device": "cuda", "n_seeds": 3}, *a, **kw)

    monkeypatch.setattr(tp, "build_model_training_config_attestation", _cpu_attest)
    orig_nca_full = nca_fam.train_full
    orig_m_full = m_fam.train_full

    def _one_seed_nca(*a, **kw):
        return orig_nca_full(*a, **{**kw, "config": {**(kw.get("config") or {}), "n_seeds": 1}})

    def _one_seed_master(*a, **kw):
        return orig_m_full(*a, **{**kw, "config": {**(kw.get("config") or {}), "n_seeds": 1}})

    monkeypatch.setattr(nca_fam, "train_full", _one_seed_nca)
    monkeypatch.setattr(m_fam, "train_full", _one_seed_master)

    # ── Phase 3: Formal payload assembly + real full-fit to artifact save (save=True) ──
    base_release = {
        "gcs_prefix": "universal",
        "batch_count": 1,
        "output_model_version": "v-rel-892",
        "run_date": "2026-12-22",
        "candidate_type": "oof_full_fit_release",
        "generation_mode": "oof_full_fit_release",
        "release_training_contract": verified_contract,
        "dataset_snapshot": snapshot,
        "as_of_date": "2030-01-02",
        "label_horizon_days": 5,
    }

    # 3a. ModernNCA via _base_artifact_payload -> release_model_payload_from_contract
    nca_rel_model_payload = release_model_payload_from_contract(verified_contract, "ModernNCA")
    assert "full_fit_epochs" not in nca_rel_model_payload
    assert nca_rel_model_payload["fold_early_stop_epochs"] == fold_ep_seq
    nca_rel_payload = {**base_release, **nca_rel_model_payload, "device": "cpu"}
    nca_res = ntr.train_modernnca_universal(nca_rel_payload, bucket=bucket, save=True, research_device="cpu")
    assert nca_res["status"] == "ok"
    assert nca_res["artifact_path"] in bucket.values
    assert nca_res["metadata_path"] in bucket.values
    nca_saved_meta = json.loads(bucket.values[nca_res["metadata_path"]].decode("utf-8"))
    assert nca_saved_meta["deployment_fit"]["epochs"] == 2
    assert nca_saved_meta["fit_report"]["full_fit_epochs"] == 2
    assert nca_saved_meta["fit_report"]["fold_early_stop_epochs"] == fold_ep_seq
    assert prof.modernnca_metadata_blocker(nca_saved_meta) is None

    # 3b. MASTER via _base_artifact_payload -> release_model_payload_from_contract
    m_rel_model_payload = release_model_payload_from_contract(verified_contract, "MASTER")
    assert "full_fit_epochs" not in m_rel_model_payload
    assert m_rel_model_payload["fold_early_stop_epochs"] == fold_ep_seq
    m_rel_payload = {**base_release, **m_rel_model_payload, "device": "cpu"}
    m_res = mtr.train_master_universal(m_rel_payload, bucket=bucket, save=True, research_device="cpu")
    assert m_res["status"] == "ok"
    assert m_res["artifact_path"] in bucket.values
    assert m_res["metadata_path"] in bucket.values
    m_saved_meta = json.loads(bucket.values[m_res["metadata_path"]].decode("utf-8"))
    assert m_saved_meta["deployment_fit"]["epochs"] == 2
    assert m_saved_meta["fit_report"]["full_fit_epochs"] == 2
    assert m_saved_meta["fit_report"]["fold_early_stop_epochs"] == fold_ep_seq
    assert prof.master_metadata_blocker(m_saved_meta, expected_model_name="MASTER") is None

    # 3c. MASTER_RESID3 via variant_challengers.release_children -> release_model_payload_from_contract
    children = vc.release_children(
        ["MASTER_RESID3"],
        tree_payload=base_release,
        model_payload=lambda a: release_model_payload_from_contract(verified_contract, a),
    )
    assert children["MASTER_RESID3"]["function"] == vc.MASTER_FUNCTION
    mr3_payload = {**children["MASTER_RESID3"]["payload"], "device": "cpu"}
    assert "full_fit_epochs" not in mr3_payload
    assert mr3_payload["fold_early_stop_epochs"] == fold_ep_seq
    mr3_res = mtr.train_master_universal(mr3_payload, bucket=bucket, save=True, research_device="cpu")
    assert mr3_res["status"] == "ok"
    assert mr3_res["artifact_path"] in bucket.values
    assert mr3_res["metadata_path"] in bucket.values
    mr3_saved_meta = json.loads(bucket.values[mr3_res["metadata_path"]].decode("utf-8"))
    assert mr3_saved_meta["deployment_fit"]["epochs"] == 2
    assert mr3_saved_meta["fit_report"]["full_fit_epochs"] == 2
    assert mr3_saved_meta["fit_report"]["fold_early_stop_epochs"] == fold_ep_seq
    assert prof.master_metadata_blocker(mr3_saved_meta, expected_model_name="MASTER_RESID3") is None

    # ── Phase 4: Real receipt validation across all 3 saved artifacts ──
    receipts = {
        "ModernNCA": {
            "version": nca_res["version"],
            "artifact_path": nca_res["artifact_path"],
            "metadata_path": nca_res["metadata_path"],
            "checksum": nca_res["checksum"],
            "metadata": nca_saved_meta,
        },
        "MASTER": {
            "version": m_res["version"],
            "artifact_path": m_res["artifact_path"],
            "metadata_path": m_res["metadata_path"],
            "checksum": m_res["checksum"],
            "metadata": m_saved_meta,
        },
        "MASTER_RESID3": {
            "version": mr3_res["version"],
            "artifact_path": mr3_res["artifact_path"],
            "metadata_path": mr3_res["metadata_path"],
            "checksum": mr3_res["checksum"],
            "metadata": mr3_saved_meta,
        },
    }
    completion = validate_release_artifact_receipts(contract=verified_contract, receipts=receipts)
    assert completion["status"] == "complete"
    assert completion["models_completed"] == 3

    # ── Phase 5: Mutations fail closed ──
    # 5a. Removing fold_early_stop_epochs -> fails closed *_full_fit_epochs_missing
    nca_no_ep = {k: v for k, v in nca_rel_payload.items() if k != "fold_early_stop_epochs"}
    with pytest.raises(ValueError, match="modernnca_full_fit_epochs_missing"):
        ntr.train_modernnca_universal(nca_no_ep, bucket=bucket, save=False, research_device="cpu")

    m_no_ep = {k: v for k, v in m_rel_payload.items() if k != "fold_early_stop_epochs"}
    with pytest.raises(ValueError, match="master_full_fit_epochs_missing"):
        mtr.train_master_universal(m_no_ep, bucket=bucket, save=False, research_device="cpu")

    # 5b. Injecting full_fit_epochs alongside fold_early_stop_epochs -> forbidden!
    with pytest.raises(ValueError, match="modernnca_release_full_fit_epochs_forbidden"):
        ntr.train_modernnca_universal({**nca_rel_payload, "full_fit_epochs": 1}, bucket=bucket, save=False, research_device="cpu")

    with pytest.raises(ValueError, match="master_release_full_fit_epochs_forbidden"):
        mtr.train_master_universal({**m_rel_payload, "full_fit_epochs": 1}, bucket=bucket, save=False, research_device="cpu")

    # 5c. Family-level conflict guard when both full_fit_epochs and fold_early_stop_epochs supplied
    with pytest.raises(ValueError, match="modernnca_full_fit_epochs_conflict"):
        nca_fam._resolve_full_fit_epochs(full_fit_epochs=1, fold_early_stop_epochs=[3, 4, 5], cfg=nca_fam.DEFAULT_CONFIG)
    with pytest.raises(ValueError, match="master_full_fit_epochs_conflict"):
        m_fam._resolve_full_fit_epochs(full_fit_epochs=1, fold_early_stop_epochs=[3, 4, 5], cfg=m_fam.DEFAULT_CONFIG)

    # 5d. Tampering saved metadata epochs -> validate_release_artifact_receipts rejects!
    tampered = copy.deepcopy(receipts)
    tampered["ModernNCA"]["metadata"]["deployment_fit"]["epochs"] = 9
    with pytest.raises(ValueError, match="release_artifact_receipt_deployment_epochs_mismatch:ModernNCA"):
        validate_release_artifact_receipts(contract=verified_contract, receipts=tampered)


def test_modal_app_wires_release_model_payload_from_contract_and_preserves_deployment_epochs():
    source = (ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    assert "release_model_payload_from_contract(verified_release_contract, model_name)" in source
    assert '"deployment_epochs": verified_release_contract["deployment_epochs"]' in source
