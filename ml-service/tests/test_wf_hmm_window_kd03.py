"""KD-03: each walk-forward window's record-only HMM trains on the contract env the controller cut at its train_end."""
from types import SimpleNamespace

import pytest

from tests.test_hmm_contract_v3_flag import _env
from tests.test_market_challenger_orchestrator import WINDOWS, Clock, install, run
from tests.test_market_conditioner import _raw


@pytest.fixture
def saved(monkeypatch):
    from app.regime import RegimeDetector
    calls = []
    monkeypatch.setattr(RegimeDetector, "save_to_gcs", lambda self, **kw: calls.append(kw) or True)
    return calls


def test_window_hmm_trains_on_its_contract_history(saved):
    import modal_app
    env = _env(40)
    result = _raw(modal_app.train_wf_hmm_window)(
        {"window_id": 3, "train_end": env["requested_run_date"], "market_env": env})
    assert "error" not in result, result
    assert result["saved"] is True and result["history_days"] == 40
    assert saved[0]["gcs_prefix"] == "walk_forward/w3"
    assert saved[0]["extra_metadata"]["hmm_input_date"] == env["requested_run_date"]


def test_env_cut_after_train_end_is_refused_before_fitting(saved):
    import modal_app
    env = _env(40)
    result = _raw(modal_app.train_wf_hmm_window)({"window_id": 0, "train_end": "2026-08-01", "market_env": env})
    assert result["error"].startswith("HMM_WINDOW_LOOKAHEAD:") and not saved


def test_short_verified_history_is_reported_not_padded(saved):
    import modal_app
    env = _env(25)
    result = _raw(modal_app.train_wf_hmm_window)(
        {"window_id": 0, "train_end": env["requested_run_date"], "market_env": env})
    assert result["status"] == "not_trained" and result["history_days"] == 25 and not saved


def test_orchestrator_hands_each_window_its_own_env(monkeypatch):
    import modal_app
    published = install(monkeypatch, Clock())
    received = []

    async def hmm(payload):
        received.append(payload)
        return {"window_id": payload["window_id"], "history_days": len(payload["market_env"]["history"])}
    monkeypatch.setattr(modal_app, "train_wf_hmm_window", SimpleNamespace(remote=SimpleNamespace(aio=hmm)))
    env = _env(40)
    run(hmm_windows={"0": {"env": env, "hmm_input_date": env["requested_run_date"], "history_days": 40},
                     "1": {"status": "not_trained", "reason": "ValueError:HMM_INPUT_QUALIFIED_SESSION_MISSING",
                           "history_days": 0}})
    assert [(p["window_id"], p["train_end"]) for p in received] == [(0, WINDOWS[0]["train_end"])]
    assert received[0]["market_env"] == env
    hmm = {w["window_id"]: w["hmm_result"] for w in published["manifest"]["windows"]}
    assert hmm[0] == {"window_id": 0, "history_days": 40}
    assert hmm[1]["status"] == "not_trained" and hmm[1]["reason"].endswith("QUALIFIED_SESSION_MISSING")
    assert hmm[2] == {"status": "not_trained", "reason": "hmm_window_env_missing", "history_days": 0, "window_id": 2}


def _version_mismatch(env):
    from tests.test_hmm_contract_v3_flag import V2_HASH
    from app.hmm_input_contract import CONTRACT_HASHES
    env["hmm_input_contract"] = next(h for h in CONTRACT_HASHES.values() if h != V2_HASH)


def _tampered_checksum(env):
    env["hmm_input_checksum"] = "0" * 64


@pytest.mark.parametrize("break_env,expected", [
    (_version_mismatch, "HMM_INPUT_CONTRACT_MISMATCH"),
    (_tampered_checksum, "HMM_INPUT_CHECKSUM_MISMATCH"),
    (lambda env: env.pop("requested_run_date"), "KeyError"),
    (lambda env: env.pop("hmm_input_checksum"), "HMM_INPUT_CHECKSUM_MISMATCH"),
], ids=["contract_version_mismatch", "checksum_tampered", "missing_requested_run_date", "missing_checksum"])
def test_contract_violation_is_an_error_not_missing_history(saved, break_env, expected):
    """Review B1: a broken contract must not read as the 'got 0' this fix removes."""
    import modal_app
    env = _env(40)
    train_end = env["requested_run_date"]
    break_env(env)
    result = _raw(modal_app.train_wf_hmm_window)({"window_id": 0, "train_end": train_end, "market_env": env})
    assert result["error"].startswith("HMM_INPUT_INVALID:") and expected in result["error"], result
    assert "status" not in result and not saved
