from __future__ import annotations

import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml-service"))

import modal_app  # noqa: E402
from app import patchtst_universal  # noqa: E402


def test_modal_patchtst_wrapper_forwards_requested_seed(monkeypatch):
    captured = {}

    def fake_train_patchtst(**kwargs):
        captured.update(kwargs)
        return {
            "metadata": {},
            "ic_tracking": {},
            "version": "research",
            "elapsed_s": 0.1,
            "type": "test",
            "pool_update": None,
            "oof_artifact": None,
            "allowed_use": "research_only",
            "production_effect": False,
            "research_source_bundle_checksum": "a" * 64,
            "metrics": {"oos_ic": 0.01},
        }

    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(patchtst_universal, "train_patchtst", fake_train_patchtst)

    result = modal_app.train_patchtst_universal.get_raw_f()({"seed": 314})

    assert "error" not in result
    assert captured["seed"] == 314


def test_modal_patchtst_wrapper_forwards_every_nf_training_option(monkeypatch):
    """The R33 G5 #3 PatchTST folds lost nf_require_complete_horizon in this wrapper, so no fold
    carried a train_label_known_max attestation and the whole cohort failed leakage."""
    from app.neuralforecast_sequence_runtime import NF_MODEL_DEFAULTS

    captured = {}

    def fake_train_patchtst(**kwargs):
        captured.update(kwargs)
        return {"metadata": {}, "version": "research"}

    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(patchtst_universal, "train_patchtst", fake_train_patchtst)
    keys = sorted(NF_MODEL_DEFAULTS["PatchTST"]) + ["nf_require_complete_horizon", "oof_training_history_mode",
                                                    "trainer_deterministic"]
    payload = {key: f"sentinel-{key}" for key in keys}

    result = modal_app.train_patchtst_universal.get_raw_f()(payload)

    assert "error" not in result
    assert {key: captured.get(key) for key in keys} == payload


def test_r33_nf_profiles_require_complete_horizons(monkeypatch):
    """The flag the wrapper forwards comes from the R33 profile: a sequence family back among the
    training candidates carries it; the core4 profiles stay byte-identical."""
    sys.path.insert(0, str(ROOT / "ml-controller"))
    from services import active8_release_model_profiles as profiles
    from services import alpha_model_roster

    core4 = profiles._canonical(profiles._r33_profiles())
    monkeypatch.setattr(alpha_model_roster, "R33_EXCLUDED_MODELS", ("XGBoost",))
    restored = profiles._r33_profiles()
    for name in ("PatchTST", "iTransformer"):
        assert restored[name]["payload_config"]["nf_require_complete_horizon"] is True
        assert restored[name]["required_effective_config"]["training_options"]["nf_require_complete_horizon"] is True
    assert {name: profiles._canonical(restored[name]) for name in core4} == core4
