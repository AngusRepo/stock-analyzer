"""Card #892: ModernNCA / MASTER family 7-fold median full-fit epochs controller tests.

Covers SPEC output/nn-full-fit-epochs-20261222/SPEC.md §2 & §3:
- Generic family detection (ModernNCA/MASTER families + synthetic #807 O-variants, ALSTM untouched)
- Median algorithm parity with ml-service modernnca_family / master_family
- Fail-closed resolver validation (missing fold, duplicate window, 0 / >max_epochs, alias/SHA/mode mismatch)
- Lifecycle pre-seal blocking (unsealed S, exact alias+window gaps) & sealed S re-entry mismatch
- Byte-identical contract & 20 non-NN R33 payloads when S has no ModernNCA/MASTER alias
- Contract validation, receipt verification, reconciliation, and controller registration fail-closed
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(ROOT / "ml-controller"))

from services import active8_release_model_profiles as prof
from services import alpha_model_roster as roster
from services import r33_full_fit_epochs as ff_epochs
from services.active8_release_training_contract import (
    _checksum,
    build_model_training_config_attestation,
    build_release_training_contract,
    reconcile_release_artifact_receipts_from_immutable_metadata,
    release_model_payload_from_contract,
    validate_release_artifact_receipts,
    validate_release_training_contract,
)
from services.formal_feature_contract import R33_PROFILE


PRODUCER_SHA = "a" * 40
FOLD_VALUES_SPEC = [3, 4, 4, 5, 6, 7, 9]  # SPEC §3.2: median -> 5


def _fold_meta(
    alias: str,
    window_id: int,
    epoch_val: int,
    *,
    producer_sha: str = PRODUCER_SHA,
    mode: str = "fold",
    deployment_fit=None,
    variant_alias: str | None = None,
) -> dict:
    meta: dict = {
        "model_name": alias,
        "producer_source_sha": producer_sha,
        "metrics": {
            "oos_ic": 0.05,
            "median_best_epochs_trained": epoch_val,
        },
        "fit_report": {
            "mode": mode,
            "window_id": window_id,
            "median_best_epochs_trained": epoch_val,
        },
        "deployment_fit": deployment_fit,
    }
    if alias in roster.R33_VARIANT_CHALLENGER_BASE:
        base_fam, variant = roster.R33_VARIANT_CHALLENGER_BASE[alias]
        meta["variant_challenger"] = {
            "schema_version": prof.VARIANT_ARTIFACT_SCHEMA,
            "alias": variant_alias if variant_alias is not None else alias,
            "base_model": base_fam,
            "variant": variant,
            "data_transform": prof.VARIANT_DATA_TRANSFORMS[variant],
        }
    return meta


def _manifest_and_store(
    *,
    aliases: list[str] | tuple[str, ...] = ("ModernNCA", "MASTER", "MASTER_RESID3"),
    fold_values_by_alias: dict[str, list[int]] | None = None,
    n_windows: int = 7,
    producer_sha: str = PRODUCER_SHA,
) -> tuple[dict, dict[str, dict]]:
    values_map = fold_values_by_alias or {a: list(FOLD_VALUES_SPEC[:n_windows]) for a in aliases}
    store: dict[str, dict] = {}
    windows: list[dict] = []
    reverse_slots = {name: slot for slot, name in roster.R33_CHALLENGER_SLOTS.items()}
    for wid in range(n_windows):
        model_metrics: dict[str, dict] = {}
        challenger_metrics: dict[str, dict] = {}
        win: dict = {
            "window_id": wid,
            "train_range": ["2025-01-01", "2025-06-01"],
            "test_range": ["2025-06-10", "2025-07-10"],
            "source_producer_source_sha": producer_sha,
            "oof_fold_ready": True,
            "model_metrics": model_metrics,
            "challenger_metrics": challenger_metrics,
        }
        for alias in aliases:
            ep = values_map[alias][wid]
            path = f"universal/{alias.lower()}/metadata_c-w{wid}.json"
            store[path] = _fold_meta(alias, wid, ep, producer_sha=producer_sha)
            if alias in roster.R33_CHALLENGER_BASE:
                slot = reverse_slots[alias]
                challenger_metrics[slot] = {
                    "status": "ready",
                    "model": alias,
                    "oof_artifact": f"universal/oof/c/w{wid}/{alias.lower()}.npz",
                    "artifact_checksum": "b" * 64,
                    "metadata_path": path,
                }
            else:
                model_metrics[alias] = {
                    "status": "ready",
                    "oof_artifact": f"universal/oof/c/w{wid}/{alias.lower()}.npz",
                    "artifact_checksum": "b" * 64,
                    "metadata_path": path,
                }
                win[f"{alias}_result"] = {"status": "ok", "metadata_path": path}
        windows.append(win)
    manifest = {
        "cohort_id": "c-892",
        "model_set": list(roster.R33_MODELS),
        "model_profile_schema_version": R33_PROFILE,
        "test_window_days": 21,
        "end_date": "2026-10-23",
        "manifest_checksum": "m" * 64,
        "sequence_gcs_prefix": "seq",
        "prep_gcs_prefix": "universal/prep-c/",
        "prep_manifest": {"manifest_checksum": "p" * 64, "producer_source_sha": producer_sha},
        "windows": windows,
        "aggregate": {
            "n_windows_total": n_windows,
            "oof_ready_folds": n_windows,
            "per_model_promotion_evidence": {
                m: {"schema_version": "model-cpcv-evidence-v1", "method": "outer_purged_walk_forward_rank_ic",
                    "folds": n_windows, "decision": "PASS"}
                for m in roster.R33_MODELS
            },
            "challenger_promotion_evidence": {
                a: {"schema_version": "model-cpcv-evidence-v1", "method": "outer_purged_walk_forward_rank_ic",
                    "folds": n_windows, "decision": "PASS"}
                for a in aliases if a in roster.R33_CHALLENGER_BASE
            },
        },
    }
    return manifest, store


# ── 1. Generic family detection + median parity ─────────────────────────────────────────────────


def test_requires_fold_epochs_is_family_generic_and_covers_future_807_aliases(monkeypatch):
    # Current aliases
    assert ff_epochs.requires_fold_early_stop_epochs("ModernNCA") is True
    assert ff_epochs.requires_fold_early_stop_epochs("MASTER") is True
    assert ff_epochs.requires_fold_early_stop_epochs("MASTER_RESID3") is True
    # Non-ModernNCA/MASTER models including ALSTM stay untouched
    for other in ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer", "ALSTM",
                  "ExtraTrees_MKT16O", "LightGBM_H20", "TabM_MKT9"):
        assert ff_epochs.requires_fold_early_stop_epochs(other) is False

    # Future #807 O-variants automatically work purely through R33_CHALLENGER_BASE family mapping
    monkeypatch.setitem(ff_epochs.R33_CHALLENGER_BASE, "ModernNCA_MKT16O", ("ModernNCA", "mkt16o"))
    monkeypatch.setitem(ff_epochs.R33_CHALLENGER_BASE, "MASTER_MKT16O", ("MASTER", "mkt16o"))
    monkeypatch.setitem(ff_epochs.R33_CHALLENGER_BASE, "MASTER_RESID3_MKT16O", ("MASTER", "resid3_mkt16o"))
    for o_alias in ("ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"):
        assert ff_epochs.requires_fold_early_stop_epochs(o_alias) is True


def test_median_algorithm_matches_ml_service_modernnca_and_master(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "ml-service"))
    from app import master_family, modernnca_family

    cases = [
        [3, 4, 4, 5, 6, 7, 9],
        [1, 1, 1, 1, 1, 1, 1],
        [1, 2, 2, 3, 4, 5, 6],
        [4, 5],
        [5, 6],
        [2, 3, 4, 5],
        [12, 12, 12, 12, 12, 12, 12],
    ]
    assert ff_epochs.median_full_fit_epochs(FOLD_VALUES_SPEC) == 5
    for seq in cases:
        ctl = ff_epochs.median_full_fit_epochs(seq)
        assert ctl == modernnca_family.median_full_fit_epochs(seq)
        assert ctl == master_family.median_full_fit_epochs(seq)

    for bad in ([], [0], [3, 0, 4], [-1, 2], [True, 3], [3.5, 4]):
        with pytest.raises(ValueError):
            ff_epochs.median_full_fit_epochs(bad)


# ── 2. Resolver happy path + all fail-closed failure modes (SPEC §2.1 & §3.2 & §3.3) ───────────


def test_resolve_fold_early_stop_epochs_happy_path_and_empty_for_non_nn():
    manifest, store = _manifest_and_store()
    resolved = ff_epochs.resolve_fold_early_stop_epochs(
        manifest,
        ["LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"],
        lambda p: store[p],
    )
    assert set(resolved.keys()) == {"ModernNCA", "MASTER", "MASTER_RESID3"}
    for alias in ("ModernNCA", "MASTER", "MASTER_RESID3"):
        entry = resolved[alias]
        assert entry["fold_values"] == FOLD_VALUES_SPEC
        assert entry["window_ids"] == list(range(7))
        assert entry["epochs"] == 5
        assert len(entry["metadata_sha256"]) == 7
        assert all(len(s) == 64 for s in entry["metadata_sha256"])

    # When S contains no ModernNCA/MASTER alias, zero reads are performed and {} is returned.
    def _boom(_path):
        raise AssertionError("should not read metadata when no applicable alias in S")

    assert ff_epochs.resolve_fold_early_stop_epochs(manifest, ["LightGBM", "TabM", "ALSTM"], _boom) == {}


def test_resolve_rejects_missing_window_duplicate_window_and_count_mismatch():
    # Fewer than 7 folds
    m6, s6 = _manifest_and_store(n_windows=6)
    with pytest.raises(ff_epochs.FullFitEpochsError, match="window_count_below_min"):
        ff_epochs.resolve_fold_early_stop_epochs(m6, ["ModernNCA"], lambda p: s6[p])

    # Window count != aggregate.n_windows_total
    m7, s7 = _manifest_and_store(n_windows=7)
    m7["aggregate"]["n_windows_total"] = 8
    with pytest.raises(ff_epochs.FullFitEpochsError, match="window_count_mismatch"):
        ff_epochs.resolve_fold_early_stop_epochs(m7, ["ModernNCA"], lambda p: s7[p])

    # Duplicate window_id
    m_dup, s_dup = _manifest_and_store(n_windows=7)
    m_dup["windows"][3]["window_id"] = 2
    with pytest.raises(ff_epochs.FullFitEpochsError, match="duplicate_window_id:w2"):
        ff_epochs.resolve_fold_early_stop_epochs(m_dup, ["ModernNCA"], lambda p: s_dup[p])


@pytest.mark.parametrize("alias,bad_val,expected_frag", [
    ("ModernNCA", 0, "epoch_out_of_range"),
    ("ModernNCA", -2, "epoch_out_of_range"),
    ("ModernNCA", 13, "epoch_out_of_range"),  # ModernNCA max_epochs = 12 from profile
    ("MASTER", 0, "epoch_out_of_range"),
    ("MASTER", 26, "epoch_out_of_range"),  # MASTER max_epochs = 25 from profile
    ("MASTER_RESID3", 26, "epoch_out_of_range"),
    ("ModernNCA", True, "epoch_not_int"),
    ("MASTER", 4.5, "epoch_not_int"),
])
def test_resolve_rejects_invalid_or_out_of_range_epoch_values(alias, bad_val, expected_frag):
    manifest, store = _manifest_and_store(aliases=[alias])
    path = f"universal/{alias.lower()}/metadata_c-w4.json"
    store[path]["metrics"]["median_best_epochs_trained"] = bad_val
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc_info:
        ff_epochs.resolve_fold_early_stop_epochs(manifest, [alias], lambda p: store[p])
    assert alias in exc_info.value.gaps
    assert "w4" in exc_info.value.gaps[alias]
    assert expected_frag in exc_info.value.gaps[alias]["w4"]


def test_resolve_rejects_alias_sha_mode_missing_metadata_and_propagates_transport_error():
    # 1. model_name mismatch
    m, s = _manifest_and_store(aliases=["MASTER_RESID3"])
    s["universal/master_resid3/metadata_c-w2.json"]["model_name"] = "MASTER"
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc:
        ff_epochs.resolve_fold_early_stop_epochs(m, ["MASTER_RESID3"], lambda p: s[p])
    assert "model_name_mismatch" in exc.value.gaps["MASTER_RESID3"]["w2"]

    # 2. variant_challenger.alias mismatch
    m, s = _manifest_and_store(aliases=["MASTER_RESID3"])
    s["universal/master_resid3/metadata_c-w5.json"]["variant_challenger"]["alias"] = "MASTER_OTHER"
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc:
        ff_epochs.resolve_fold_early_stop_epochs(m, ["MASTER_RESID3"], lambda p: s[p])
    assert "variant_alias_mismatch" in exc.value.gaps["MASTER_RESID3"]["w5"]

    # 3. producer SHA mismatch
    m, s = _manifest_and_store(aliases=["ModernNCA"])
    s["universal/modernnca/metadata_c-w1.json"]["producer_source_sha"] = "f" * 40
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc:
        ff_epochs.resolve_fold_early_stop_epochs(m, ["ModernNCA"], lambda p: s[p])
    assert "producer_sha_mismatch" in exc.value.gaps["ModernNCA"]["w1"]

    # 4. mode != fold
    m, s = _manifest_and_store(aliases=["MASTER"])
    s["universal/master/metadata_c-w6.json"]["fit_report"]["mode"] = "full_fit"
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc:
        ff_epochs.resolve_fold_early_stop_epochs(m, ["MASTER"], lambda p: s[p])
    assert "mode_not_fold" in exc.value.gaps["MASTER"]["w6"]

    # 5. missing metadata object
    m, s = _manifest_and_store(aliases=["ModernNCA"])
    del s["universal/modernnca/metadata_c-w3.json"]
    with pytest.raises(ff_epochs.FullFitEpochsError) as exc:
        ff_epochs.resolve_fold_early_stop_epochs(m, ["ModernNCA"], lambda p: s[p])
    assert "metadata_missing" in exc.value.gaps["ModernNCA"]["w3"]

    # 6. Transient storage error MUST propagate (not converted into data gap)
    def _transient(_path):
        raise ConnectionError("gcs_503_transient")

    with pytest.raises(ConnectionError, match="gcs_503_transient"):
        ff_epochs.resolve_fold_early_stop_epochs(m, ["ModernNCA"], _transient)


# ── 3. Byte-identity for non-NN rosters (SPEC §3.4) ─────────────────────────────────────────────


def test_non_nn_roster_contract_checksum_and_payload_hashes_are_byte_identical():
    # Pre-#1050 baseline hashes (16ad8bb7a, before GNN n_seeds=3 was added by Card #1050).
    PRE_1050_CONTRACT_CHECKSUM = "ad64cf1deb280e81dfd3bea1693f90b3b9aa0fcb62b9982f08c62709daec794f"
    PRE_1050_CONTRACT_BYTES_SHA = "a564318d9541ee3c8aa5351a93da27286efe6ab82569b35c9a55421577c9a080"
    PRE_1050_GNN_PAYLOAD_HASH = "4f0fb7765e2423b4cafb29d44a2704108e6354be1704a79aa4db3cbefd200a7d"
    # Post-#1050 hashes: ONLY contract checksum/bytes and GNN payload hash change (n_seeds=3);
    # ALL other 19 model payload hashes remain byte-identical!
    EXPECTED_CONTRACT_CHECKSUM = "f63ea77d6553ca5c4af1cd7941199da538b4a20bb1a3f30b6f6792fb0bbfd78d"
    EXPECTED_CONTRACT_BYTES_SHA = "1ba3c7f09705573494e35111679cf89db3f071a84fcd7a527af2095376746b98"
    EXPECTED_PAYLOAD_HASHES = {
        "ALSTM": "7aa5e4cd5fbcf6c0a7b7bee602e9a471004dce64ec18baeab81ed31a34841455",
        "ExtraTrees": "1be60ac0b008c14784746c92bdee9fe134c3e43b827123a0820a2bc65f8e9cda",
        "ExtraTrees_MKT0": "34e653d6371fcf20fade94f79de138fea2ce49b5fdfdbf56c3498e1bf1b5b6db",
        "ExtraTrees_MKT16": "5751bfd9a9d3aa7afd21787ea66edc8392ddbbc02d746b2aa58fca674ea3c1e0",
        "ExtraTrees_MKT16O": "7466c3812fd719f0998e140f2d6f65e117061dd28fd56f97123c09b9f789ef11",
        "ExtraTrees_MKT18": "f7c409bee3b58d64a27402288775303fec98ab40b2b2c9d0f885adbe2e4e1642",
        "ExtraTrees_MKT18O": "078a923cbde5a490e3dbf57d1a1f1c275ef1904be830736244caa2b2962256b0",
        "ExtraTrees_MKT9": "898562f6e244d5e04d9d312b7b923ce6712308706e96aea3be88216bf6b96799",
        "GNN": "0755eabb4cad2f447a12192a2dd03a3d526e063e848e39a6feabc5c4165f81b4",
        "LightGBM": "1be60ac0b008c14784746c92bdee9fe134c3e43b827123a0820a2bc65f8e9cda",
        "LightGBM_CHIPFUND": "26459ddb064556b465f4db9a7ede53ae9481717864791759dcc8d2e0b1b041ca",
        "LightGBM_H20": "c1a417c7b3c504c32f5b6a5706c8dfe72cb109f546cc9417c1b416d3920ee2a2",
        "LightGBM_MKT0": "c7747ac36b7d0995291e0d93df73487e6f30b2a8fa2224df5a26758a7ce13962",
        "LightGBM_NOETF": "9c3ba6f65431bee65d2129ac4cc3db39d7828542b210778541af29cbba240249",
        "LightGBM_NOTECH": "cd8c842722b9d754badde212f1fd826feed568d7c4d9f86f217bb1053aa1c4f1",
        "PatchTST": "a5c53380d887d5fb800b65a8b2aef9aa0cb516c09fdd0a45d62dd4caac801784",
        "TabM": "f78772c34218ab5ce40d2db5815e9e79247affea9f870a7c74416ce4f0f5cc65",
        "TabM_MKT9": "7478b64f80fab5651cc99c0b6c12e5f71f60cfa8252cd95101145ae25f29f234",
        "TimeXer": "e3b66da6b5ead4349abccba1fbb1fb3096a739082e7fc459085957289b8e003b",
        "iTransformer": "726c996255271c092831308794e21a88173d030f2323e7bcf23d2aada7863be0",
    }
    snap = {"business_date": "2026-12-22", "snapshot_id": "s:2026-12-22"}
    non_nn_challengers = [m for m in roster.R33_CHALLENGER_MODELS if not ff_epochs.requires_fold_early_stop_epochs(m)]
    non_nn_roster = [*roster.R33_EIGHT_FAMILY_MODELS, *non_nn_challengers]
    # Exact 20-model baseline roster from 16ad8bb7a stays byte-identical; any newer non-NN challengers
    # (e.g. PR-2b tree O-arms) are verified below to also emit no deployment_epochs.
    baseline_non_nn_roster = [m for m in non_nn_roster if m in EXPECTED_PAYLOAD_HASHES]

    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot=snap,
        producer_source_sha=PRODUCER_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=baseline_non_nn_roster,
    )
    assert "deployment_epochs" not in contract
    assert validate_release_training_contract(contract) is contract
    assert contract["contract_checksum"] == EXPECTED_CONTRACT_CHECKSUM
    actual_bytes_sha = hashlib.sha256(
        json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert actual_bytes_sha == EXPECTED_CONTRACT_BYTES_SHA

    for model in baseline_non_nn_roster:
        payload = release_model_payload_from_contract(contract, model)
        actual_hash = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        assert actual_hash == EXPECTED_PAYLOAD_HASHES[model], f"payload drift for {model}"

    # Card #1050 proof: stripping ONLY GNN n_seeds reproduces the exact pre-#1050 contract & GNN hashes!
    stripped_contract = copy.deepcopy(contract)
    assert stripped_contract["model_profiles"]["GNN"]["payload_config"].pop("n_seeds") == 3
    assert stripped_contract["model_profiles"]["GNN"]["required_effective_config"].pop("n_seeds") == 3
    stripped_contract = _resign(stripped_contract)
    assert stripped_contract["contract_checksum"] == PRE_1050_CONTRACT_CHECKSUM
    stripped_bytes_sha = hashlib.sha256(
        json.dumps(stripped_contract, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert stripped_bytes_sha == PRE_1050_CONTRACT_BYTES_SHA
    gnn_payload_stripped = {k: v for k, v in release_model_payload_from_contract(contract, "GNN").items() if k != "n_seeds"}
    assert hashlib.sha256(
        json.dumps(gnn_payload_stripped, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest() == PRE_1050_GNN_PAYLOAD_HASH

    if len(non_nn_roster) > len(baseline_non_nn_roster):
        full_non_nn_contract = build_release_training_contract(
            run_date="2026-12-22",
            dataset_snapshot=snap,
            producer_source_sha=PRODUCER_SHA,
            model_profile_schema_version=R33_PROFILE,
            models=non_nn_roster,
        )
        assert "deployment_epochs" not in full_non_nn_contract
        assert validate_release_training_contract(full_non_nn_contract) is full_non_nn_contract
    # ALSTM fixed 2 untouched
    assert release_model_payload_from_contract(contract, "ALSTM")["full_fit_epochs"] == 2


# ── 4. Contract tamper & receipt/registration validation (SPEC §2.3, §2.4, §3.5) ────────────────


def _resign(contract: dict) -> dict:
    unsigned = {k: v for k, v in contract.items() if k != "contract_checksum"}
    return {**unsigned, "contract_checksum": _checksum(unsigned)}


def test_contract_and_receipt_validation_rejects_tampered_or_missing_deployment_epochs():
    manifest, store = _manifest_and_store()
    dep = ff_epochs.resolve_fold_early_stop_epochs(
        manifest, ["LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"], lambda p: store[p]
    )
    snap = {"business_date": "2026-12-22", "snapshot_id": "s:2026-12-22"}

    # Missing deployment_epochs when S has ModernNCA -> raises
    with pytest.raises(ValueError, match="release_training_deployment_epochs_missing"):
        build_release_training_contract(
            run_date="2026-12-22",
            dataset_snapshot=snap,
            producer_source_sha=PRODUCER_SHA,
            model_profile_schema_version=R33_PROFILE,
            models=["LightGBM", "ModernNCA"],
        )

    # Extra alias in deployment_epochs not in S -> raises
    with pytest.raises(ValueError, match="release_training_deployment_epochs_extra"):
        build_release_training_contract(
            run_date="2026-12-22",
            dataset_snapshot=snap,
            producer_source_sha=PRODUCER_SHA,
            model_profile_schema_version=R33_PROFILE,
            models=["LightGBM", "ModernNCA"],
            deployment_epochs=dep,
        )

    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot=snap,
        producer_source_sha=PRODUCER_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"],
        deployment_epochs=dep,
    )
    assert validate_release_training_contract(contract) is contract

    # Tampered epochs (re-signed) -> validate_release_training_contract rejects
    tampered = copy.deepcopy(contract)
    tampered["deployment_epochs"]["ModernNCA"]["epochs"] = 6
    with pytest.raises(ValueError, match="deployment_epochs_mismatch:ModernNCA"):
        validate_release_training_contract(_resign(tampered))

    # Dropped deployment_epochs (re-signed) -> rejects
    dropped = copy.deepcopy(contract)
    del dropped["deployment_epochs"]
    with pytest.raises(ValueError, match="deployment_epochs_missing"):
        validate_release_training_contract(_resign(dropped))

    # Extra alias added to deployment_epochs (re-signed) -> rejects
    extra_c = copy.deepcopy(contract)
    extra_c["deployment_epochs"]["LightGBM"] = copy.deepcopy(dep["ModernNCA"])
    with pytest.raises(ValueError, match="deployment_epochs_extra:LightGBM"):
        validate_release_training_contract(_resign(extra_c))

    # Build valid receipts and verify validate_release_artifact_receipts + reconciliation
    receipts = {}
    for m in contract["models"]:
        att = build_model_training_config_attestation(
            contract=contract,
            model_name=m,
            effective_config=prof.model_profile(m, schema_version=R33_PROFILE)["required_effective_config"],
        )
        meta: dict = {
            "version": "v1",
            "artifact_path": f"u/{m}.bin",
            "checksum": "c" * 64,
            "model_training_config_attestation": att,
        }
        if m in dep:
            meta["deployment_fit"] = {"performed": True, "epochs": 5}
            meta["fit_report"] = {"mode": "full_fit", "full_fit_epochs": 5, "fold_early_stop_epochs": list(FOLD_VALUES_SPEC)}
        receipts[m] = {
            "version": "v1",
            "artifact_path": f"u/{m}.bin",
            "metadata_path": f"u/{m}.json",
            "checksum": "c" * 64,
            "metadata": meta,
        }

    done = validate_release_artifact_receipts(contract=contract, receipts=receipts)
    assert done["status"] == "complete"

    # Reconcile succeeds with deployment_epochs on contract_stage
    rebuilt = reconcile_release_artifact_receipts_from_immutable_metadata(
        contract_stage={
            "status": "verified",
            "checksum": contract["contract_checksum"],
            "deployment_epochs": contract["deployment_epochs"],
        },
        run_date="2026-12-22",
        dataset_snapshot=snap,
        raw_receipts=receipts,
    )
    assert rebuilt["status"] == "complete"

    # Tamper metadata deployment_fit.epochs -> validate_release_artifact_receipts rejects!
    bad_r = copy.deepcopy(receipts)
    bad_r["MASTER"]["metadata"]["deployment_fit"]["epochs"] = 4
    with pytest.raises(ValueError, match="release_artifact_receipt_deployment_epochs_mismatch:MASTER"):
        validate_release_artifact_receipts(contract=contract, receipts=bad_r)

    # Tamper metadata fit_report.fold_early_stop_epochs -> rejects!
    bad_f = copy.deepcopy(receipts)
    bad_f["MASTER_RESID3"]["metadata"]["fit_report"]["fold_early_stop_epochs"] = [1, 1, 1, 5, 5, 5, 5]
    with pytest.raises(ValueError, match="release_artifact_receipt_fold_epochs_mismatch:MASTER_RESID3"):
        validate_release_artifact_receipts(contract=contract, receipts=bad_f)


def test_controller_registration_and_candidate_registration_reject_mismatched_epochs():
    from services.model_artifact_registry import build_artifact_records_from_retrain_followup
    from services.r33_monthly_lifecycle import register_candidates

    manifest, store = _manifest_and_store(aliases=["ModernNCA", "MASTER"])
    dep = ff_epochs.resolve_fold_early_stop_epochs(manifest, ["ModernNCA", "MASTER"], lambda p: store[p])
    snap = {"business_date": "2026-12-22", "snapshot_id": "s:2026-12-22"}
    contract = build_release_training_contract(
        run_date="2026-12-22",
        dataset_snapshot=snap,
        producer_source_sha=PRODUCER_SHA,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ModernNCA", "MASTER"],
        deployment_epochs=dep,
    )

    followup_payload = {
        "run_id": "run-892",
        "run_date": "2026-12-22",
        "candidate_version": "v892",
        "candidate_type": "oof_full_fit_release",
        "status": "completed",
        "oof_lifecycle_resume": {
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": "c-892",
            "source_manifest_checksum": "m" * 64,
            "knowledge_cutoff_date": "2026-12-22",
            "cadence": "monthly",
        },
        "stages": {
            "release_training_contract": {
                "status": "verified",
                "checksum": contract["contract_checksum"],
                "models": contract["models"],
                "deployment_epochs": contract["deployment_epochs"],
            },
            "release_model_completion": {
                "status": "complete",
                "models_completed": 3,
                "models_required": 3,
                "contract_checksum": contract["contract_checksum"],
                "receipts": {m: {"version": "v892"} for m in contract["models"]},
            },
            "train": {"artifact_registrations": {
                "LightGBM": {"status": "registered", "version": "v892", "gcs_path": "u/lgb.joblib",
                             "metadata_path": "u/lgb.json", "checksum": "sha256:" + "1" * 64, "metadata": {}},
            }},
            "artifact_lifecycle": {"results": {
                "ModernNCA": {
                    "status": "registered", "version": "v892", "artifact_path": "u/nca.pt",
                    "metadata_path": "u/nca.json", "checksum": "sha256:" + "2" * 64,
                    "metadata": {
                        "deployment_fit": {"performed": True, "epochs": 5},
                        "fit_report": {"mode": "full_fit", "full_fit_epochs": 5, "fold_early_stop_epochs": list(FOLD_VALUES_SPEC)},
                    },
                },
                "MASTER": {
                    "status": "registered", "version": "v892", "artifact_path": "u/master.pt",
                    "metadata_path": "u/master.json", "checksum": "sha256:" + "3" * 64,
                    "metadata": {
                        # Tampered epochs (6 != 5)
                        "deployment_fit": {"performed": True, "epochs": 6},
                        "fit_report": {"mode": "full_fit", "full_fit_epochs": 6, "fold_early_stop_epochs": list(FOLD_VALUES_SPEC)},
                    },
                },
            }},
        },
    }
    records = {r["model_name"]: r for r in build_artifact_records_from_retrain_followup(followup_payload)}
    assert records["ModernNCA"]["state"] != "rejected"
    assert records["MASTER"]["state"] == "rejected"
    assert "deployment_epochs_mismatch" in json.loads(records["MASTER"]["offline_gate_failed_gates"])

    # Also prove register_candidates itself refuses to upsert when metadata epochs mismatch!
    tampered_rows = [
        {"artifact_id": "ModernNCA:v892", "model_name": "ModernNCA", "version": "v892",
         "candidate_type": "oof_full_fit_release", "state": "offline_passed",
         "artifact_path": "u/nca.pt", "metadata_path": "u/nca.json",
         "checksum": "c" * 64, "training_run_id": "run-892",
         "offline_evidence_json": json.dumps({"registration": {"metadata": {
             "deployment_fit": {"performed": True, "epochs": 9},  # mismatch!
             "fit_report": {"mode": "full_fit", "full_fit_epochs": 9, "fold_early_stop_epochs": list(FOLD_VALUES_SPEC)},
         }}})},
    ]
    upserted = []
    with pytest.raises(RuntimeError, match="r33_candidate_deployment_epochs_mismatch:ModernNCA"):
        register_candidates(
            tampered_rows,
            release_models=["ModernNCA"],
            expected_run_id="run-892",
            upsert=upserted.append,
            deployment_epochs={"ModernNCA": dep["ModernNCA"]},
        )
    assert upserted == []  # NOTHING registered!


# ── 5. Real lifecycle pre-seal failure (unsealed S) + sealed re-entry verification (SPEC §2.2) ─


def test_lifecycle_pre_seal_blocks_unsealed_on_missing_epoch_and_verifies_reentry(monkeypatch):
    from test_r33_monthly_lifecycle import Bucket, Learning, Recorder, _patch_lifecycle
    from services.r33_monthly_lifecycle import run_r33_monthly_lifecycle

    manifest, store = _manifest_and_store(aliases=["ModernNCA", "MASTER", "MASTER_RESID3"])
    manifest["cohort_id"] = "c-r33"

    # Helper to run real lifecycle with REAL (unmocked!) resolve_fold_early_stop_epochs
    def _setup_real_epoch_lifecycle(man, selected):
        calls, seen = _patch_lifecycle(monkeypatch, manifest=man, selected=selected, checks_status="fail")
        # Restore the real resolver that _patch_lifecycle stubbed out!
        monkeypatch.setattr(ff_epochs, "resolve_fold_early_stop_epochs", _REAL_RESOLVE)
        return calls, seen

    _REAL_RESOLVE = ff_epochs.resolve_fold_early_stop_epochs

    # Case A: missing fold w2 metadata for MASTER -> fails pre-seal, DOES NOT SEAL S!
    bucket_bad = Bucket({p: json.dumps(doc).encode() for p, doc in store.items() if "master/metadata_c-w2" not in p})
    learning_bad = Learning()
    calls, seen = _setup_real_epoch_lifecycle(copy.deepcopy(manifest), ["LightGBM", "ModernNCA", "MASTER"])
    res_bad = asyncio.run(run_r33_monthly_lifecycle(
        manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json", cohort_id="c-r33", as_of="2026-10-30",
        cadence="monthly", calendar={"mature_max_date": "2026-10-23"}, dry_run=False, poll_only=False,
        bucket=bucket_bad, client=Recorder(), ops_query=lambda *a: [], learning_client=learning_bad,
    ))
    assert res_bad["status"] == "failed"
    assert res_bad["reason"] == "r33_full_fit_epochs_missing"
    assert "MASTER" in res_bad["full_fit_epochs_gaps"]
    assert "w2" in res_bad["full_fit_epochs_gaps"]["MASTER"]
    assert res_bad["training_dispatched"] is False
    assert "r33/monthly_candidates/c-r33/roster_selection.json" not in bucket_bad.store
    assert learning_bad.rows == {}

    # Case B: complete valid 7-fold metadata -> seals S with deployment_epochs; re-entry with same data succeeds;
    # re-entry after fold metadata tamper raises r33_full_fit_epochs_reentry_mismatch!
    bucket_ok = Bucket({p: json.dumps(doc).encode() for p, doc in store.items()})
    learning_ok = Learning()
    _setup_real_epoch_lifecycle(copy.deepcopy(manifest), ["LightGBM", "ModernNCA", "MASTER"])
    res_ok = asyncio.run(run_r33_monthly_lifecycle(
        manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json", cohort_id="c-r33", as_of="2026-10-30",
        cadence="monthly", calendar={"mature_max_date": "2026-10-23"}, dry_run=False, poll_only=False,
        bucket=bucket_ok, client=Recorder(), ops_query=lambda *a: [], learning_client=learning_ok,
    ))
    assert res_ok["reason"] == "r33_oof_checks_failed"  # passed pre-seal & sealed S!
    sealed = json.loads(bucket_ok.store["r33/monthly_candidates/c-r33/roster_selection.json"])
    assert sealed["deployment_epochs"]["ModernNCA"]["epochs"] == 5
    assert sealed["deployment_epochs"]["MASTER"]["epochs"] == 5

    # Re-entry with untouched metadata succeeds identically
    res_reentry = asyncio.run(run_r33_monthly_lifecycle(
        manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json", cohort_id="c-r33", as_of="2026-10-30",
        cadence="monthly", calendar={"mature_max_date": "2026-10-23"}, dry_run=False, poll_only=False,
        bucket=bucket_ok, client=Recorder(), ops_query=lambda *a: [], learning_client=learning_ok,
    ))
    assert res_reentry["reason"] == "r33_oof_checks_failed"

    # Tamper one fold metadata in GCS -> re-entry MUST raise!
    tampered_meta = copy.deepcopy(store["universal/modernnca/metadata_c-w0.json"])
    tampered_meta["metrics"]["median_best_epochs_trained"] = 8
    tampered_meta["fit_report"]["median_best_epochs_trained"] = 8
    bucket_ok.store["universal/modernnca/metadata_c-w0.json"] = json.dumps(tampered_meta).encode()
    with pytest.raises(ValueError, match="r33_full_fit_epochs_reentry_mismatch"):
        asyncio.run(run_r33_monthly_lifecycle(
            manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json", cohort_id="c-r33", as_of="2026-10-30",
            cadence="monthly", calendar={"mature_max_date": "2026-10-23"}, dry_run=False, poll_only=False,
            bucket=bucket_ok, client=Recorder(), ops_query=lambda *a: [], learning_client=learning_ok,
        ))


# ── 6. S1: register_candidates NaN normalization + tamper rejection ─────────────────────────────


def test_register_candidates_normalizes_nan_in_gcs_metadata_and_still_rejects_mismatch():
    from services.model_artifact_registry import _json_dumps
    from services.r33_monthly_lifecycle import register_candidates
    from test_r33_monthly_lifecycle import Bucket

    manifest, store = _manifest_and_store(aliases=["ModernNCA"])
    dep = ff_epochs.resolve_fold_early_stop_epochs(manifest, ["ModernNCA"], lambda p: store[p])

    # GCS full-fit metadata blob contains NaN / Inf (raw Python json.dumps allows NaN),
    # while model_artifact_registry._json_dumps converts non-finite floats -> null in offline_evidence_json.
    disk_meta = {
        "model_name": "ModernNCA",
        "metrics": {"oos_ic": 0.045, "spearman_std": float("nan"), "nested": [1.0, float("inf")]},
        "deployment_fit": {"performed": True, "epochs": 5},
        "fit_report": {
            "mode": "full_fit",
            "full_fit_epochs": 5,
            "fold_early_stop_epochs": list(FOLD_VALUES_SPEC),
        },
    }
    meta_path = "universal/modernnca/full_fit_meta.json"
    bucket = Bucket({meta_path: json.dumps(disk_meta, allow_nan=True).encode("utf-8")})
    row = {
        "artifact_id": "ModernNCA:v892",
        "model_name": "ModernNCA",
        "version": "v892",
        "candidate_type": "oof_full_fit_release",
        "state": "offline_passed",
        "artifact_path": "universal/modernnca/full_fit.pt",
        "metadata_path": meta_path,
        "checksum": "c" * 64,
        "training_run_id": "run-892-nan",
        "offline_evidence_json": _json_dumps({"registration": {"metadata": disk_meta}}),
    }

    upserted: list[dict] = []
    res = register_candidates(
        [row],
        release_models=["ModernNCA"],
        expected_run_id="run-892-nan",
        upsert=upserted.append,
        deployment_epochs=dep,
        bucket=bucket,
    )
    assert res["status"] == "r33_candidates_registered"
    assert len(upserted) == 1

    # Tampering a real value in GCS metadata MUST still raise r33_candidate_metadata_mismatch
    tampered_disk = copy.deepcopy(disk_meta)
    tampered_disk["metrics"]["oos_ic"] = 0.099
    bucket.store[meta_path] = json.dumps(tampered_disk, allow_nan=True).encode("utf-8")
    with pytest.raises(RuntimeError, match="r33_candidate_metadata_mismatch:ModernNCA"):
        register_candidates(
            [row],
            release_models=["ModernNCA"],
            expected_run_id="run-892-nan",
            upsert=upserted.append,
            deployment_epochs=dep,
            bucket=bucket,
        )


# ── 7. S2: dispatch_oof_full_fit_training fails closed on deployment_epochs dispatch mismatch ───


def test_dispatch_oof_full_fit_training_rejects_mismatched_and_unexpected_deployment_epochs(monkeypatch):
    from routers import retrain_trigger as rt
    from routers import walk_forward as wf
    from test_r33_monthly_lifecycle import Bucket

    manifest, store = _manifest_and_store(aliases=["ModernNCA", "MASTER"])
    bucket = Bucket({p: json.dumps(doc).encode("utf-8") for p, doc in store.items()})
    dep = ff_epochs.resolve_fold_early_stop_epochs(
        manifest, ["LightGBM", "ModernNCA", "MASTER"], ff_epochs.bucket_json_reader(bucket)
    )

    trigger_calls: list[object] = []

    async def forbidden_trigger(req, request=None):
        trigger_calls.append(req)
        raise AssertionError("trigger_universal_retrain must not be called on deployment_epochs mismatch")

    monkeypatch.setattr(rt, "trigger_universal_retrain", forbidden_trigger)

    plan_nn = {
        "status": "ready",
        "release_models": ["LightGBM", "ModernNCA", "MASTER"],
        "model_profile_schema_version": R33_PROFILE,
        "promotion_eligible_models": ["LightGBM", "ModernNCA", "MASTER"],
        "tree_models": [],
        "feature_consensus": {},
        "train_model_groups": ["tree"],
        "artifact_lifecycle_targets": [],
        "promotion_evidence": {},
    }
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan_nn)

    tampered = copy.deepcopy(dep)
    tampered["ModernNCA"]["epochs"] = dep["ModernNCA"]["epochs"] + 1
    with pytest.raises(ValueError, match="r33_full_fit_epochs_dispatch_mismatch"):
        asyncio.run(wf.dispatch_oof_full_fit_training(
            manifest=manifest,
            knowledge_cutoff_date="2026-10-30",
            bucket=bucket,
            lifecycle_cadence="monthly",
            allow_new_dispatch=True,
            candidate_only=True,
            release_models=["LightGBM", "ModernNCA", "MASTER"],
            deployment_epochs=tampered,
        ))
    assert trigger_calls == []

    # Non-NN roster receiving non-empty deployment_epochs -> r33_full_fit_epochs_unexpected
    plan_non_nn = {**plan_nn, "release_models": ["LightGBM"], "promotion_eligible_models": ["LightGBM"]}
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda _m, **_kw: plan_non_nn)
    with pytest.raises(ValueError, match="r33_full_fit_epochs_unexpected"):
        asyncio.run(wf.dispatch_oof_full_fit_training(
            manifest=manifest,
            knowledge_cutoff_date="2026-10-30",
            bucket=bucket,
            lifecycle_cadence="monthly",
            allow_new_dispatch=True,
            candidate_only=True,
            release_models=["LightGBM"],
            deployment_epochs=dep,
        ))
    assert trigger_calls == []
