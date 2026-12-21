"""Unit, parity, gate, and endpoint tests for HMM v4 shadow (board#733 T1/T3/T4)."""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import pickle
import subprocess
import sys

from fastapi.testclient import TestClient
from google.api_core.exceptions import NotFound, PreconditionFailed
import numpy as np
import pytest

from app import hmm_input_contract as contract
from app import main as ml_main
from app.hmm_shadow_maintenance import (
    SHADOW_LEASE_PATH,
    SHADOW_POLICY_PATH,
    SHADOW_POLICY_SCHEMA,
    evaluate_shadow_gates,
    maintain_shadow_v4,
)
from app.regime_v4 import (
    SHADOW_GCS_PREFIX,
    V4FittedModel,
    apply_hysteresis,
    compute_shadow_v4_infer,
    features_v4,
    filter_posterior,
    fit_v4,
    valid_feature_rows,
)
from scripts.generate_hmm_v4_shadow_seed import build_seed_payload, run_pit_walk_forward_v4

ML_SERVICE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ML_SERVICE_ROOT.parent
V2_HASH = "8b6542b50ea5c57c768e76bd517712e42579141cc1533169f2046cffce1a5e5f"
NOW = datetime(2026, 12, 21, 12, 20, tzinfo=timezone.utc)


class FakeBlob:
    def __init__(self, bucket: "FakeBucket", name: str, generation: int | None = None):
        self.bucket = bucket
        self.name = name
        self.generation = generation

    def reload(self) -> None:
        if self.name not in self.bucket.data:
            raise NotFound(self.name)
        self.generation = self.bucket.data[self.name][0]

    def download_as_bytes(self, if_generation_match: int | None = None) -> bytes:
        if self.name not in self.bucket.data:
            raise NotFound(self.name)
        gen, raw = self.bucket.data[self.name]
        expected = if_generation_match or self.generation
        if expected is not None and gen != expected:
            raise PreconditionFailed("generation changed")
        return raw

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")

    def upload_from_string(self, value, *, content_type: str, if_generation_match: int) -> None:
        old = self.bucket.data.get(self.name, (0, b""))[0]
        if if_generation_match != old:
            raise PreconditionFailed(f"write gen mismatch: {if_generation_match} != {old}")
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        self.bucket.data[self.name] = (old + 1, raw)
        self.generation = old + 1
        self.bucket.writes.append(self.name)


class FakeBucket:
    def __init__(self) -> None:
        self.data: dict[str, tuple[int, bytes]] = {}
        self.writes: list[str] = []

    def blob(self, name: str, generation: int | None = None) -> FakeBlob:
        return FakeBlob(self, name, generation)

    def seed_json(self, name: str, value: dict) -> None:
        old = self.data.get(name, (0, b""))[0]
        self.data[name] = (old + 1, json.dumps(value, sort_keys=True).encode("utf-8"))


def _synthetic_taiex_env(n: int = 620, end_date: str = "2026-12-21") -> dict:
    rng = np.random.default_rng(733)
    base = datetime.fromisoformat(end_date).date()
    dates = [(base - timedelta(days=n - 1 - i)).isoformat() for i in range(n)]
    # Multi-regime synthetic log-return series so sticky diag HMM converges cleanly
    rets = np.zeros(n, dtype=np.float64)
    for i in range(n):
        phase = (i // 120) % 3
        if phase == 0:
            rets[i] = 0.0012 + rng.normal(0.0, 0.006)
        elif phase == 1:
            rets[i] = -0.0018 + rng.normal(0.0, 0.015)
        else:
            rets[i] = 0.0001 + rng.normal(0.0, 0.008)
    closes = (10000.0 * np.cumprod(1.0 + rets)).tolist()
    closes_by_date = {d: float(c) for d, c in zip(dates, closes)}
    return {
        "schema_version": "hmm-v4-input-env-v1",
        "benchmark": "TAIEX",
        "source": contract.SOURCE,
        "train_start": dates[0],
        "requested_run_date": dates[-1],
        "session_count": n,
        "dates": dates,
        "closes": closes,
        "closes_by_date": closes_by_date,
        "hmm_v4_input_checksum": contract.checksum(closes_by_date),
        "inference_as_of": NOW.isoformat(),
    }


def _valid_shadow_policy(extra: dict | None = None) -> dict:
    pol = {
        "schema_version": SHADOW_POLICY_SCHEMA,
        "enabled": True,
        "approved_by": "Wei",
        "approval_ref": "TEST_CARD_733",
        "target_prefix": SHADOW_GCS_PREFIX,
        "refresh_after_days": 28,
        "max_age_days": 35,
        "max_attempts_per_input": 2,
        "contracts": {
            "v4c": contract.shadow_contract_hash("v4c"),
            "v4d": contract.shadow_contract_hash("v4d"),
            "a3": contract.shadow_contract_hash("a3"),
        },
    }
    if extra:
        pol.update(extra)
    return pol


# ── T1: Contract tests ────────────────────────────────────────────────────────

def test_t1_contract_files_byte_identical_and_v2_hash_locked():
    ctl_bytes = (REPO_ROOT / "ml-controller" / "services" / "hmm_input_contract.py").read_bytes()
    svc_bytes = (REPO_ROOT / "ml-service" / "app" / "hmm_input_contract.py").read_bytes()
    assert ctl_bytes == svc_bytes
    assert hashlib.md5(ctl_bytes).hexdigest() == hashlib.md5(svc_bytes).hexdigest()
    assert contract.CONTRACT_HASH == V2_HASH
    assert set(contract.SHADOW_CONTRACTS.keys()) == {
        "hmm-taiex-v4c-shadow",
        "hmm-taiex-v4d-shadow",
        "hmm-taiex-a3-shadow",
    }
    for cand, expected_k in (("v4c", 4), ("v4d", 3), ("a3", 3)):
        cfg = contract.get_shadow_contract(cand)
        assert cfg["n_components"] == expected_k
        assert cfg["covariance_type"] == "diag"
        assert cfg["sticky_kappa"] == 50.0
        assert cfg["posterior_threshold"] == 0.75
        assert cfg["confirm_sessions"] == 2
        assert cfg["risk_owner"] == "none"
        assert cfg["source"] == "finlab.taiex_total_index"
        assert cfg["train_start"] == "2020-05-04"
        assert cfg["min_sessions"] == 500
        assert cfg["expanding"] is True
        assert cfg["refresh_after_days"] == 28
        assert cfg["max_age_days"] == 35
        assert len(contract.shadow_contract_hash(cand)) == 64


@pytest.mark.parametrize(
    "shadow_version",
    ["hmm-taiex-v4c-shadow", "hmm-taiex-v4d-shadow", "hmm-taiex-a3-shadow"],
)
def test_t1_selected_version_rejects_shadow_versions(shadow_version: str):
    env = {**os.environ, contract.CONTRACT_VERSION_ENV: shadow_version, "PYTHONPATH": str(ML_SERVICE_ROOT)}
    proc = subprocess.run(
        [sys.executable, "-c", "import app.hmm_input_contract"],
        cwd=ML_SERVICE_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode != 0
    assert "HMM_INPUT_CONTRACT_SHADOW_FORBIDDEN" in proc.stderr


# ── T3: Causal features, hysteresis, parity, and /regime/shadow-v4/infer ──────

def test_t3_features_v4_strictly_causal():
    env = _synthetic_taiex_env(120)
    closes_a = list(env["closes"])
    closes_b = list(env["closes"])
    closes_b[-1] = closes_b[-1] * 1.5  # Perturb future point t_last
    for cand in ("v4c", "v4d", "a3"):
        fa = features_v4(closes_a, cand)
        fb = features_v4(closes_b, cand)
        assert np.allclose(fa[60:-1], fb[60:-1], equal_nan=False)
        assert not np.allclose(fa[-1], fb[-1])


def test_t3_hysteresis_requires_seed_and_two_session_confirmation():
    cfg = contract.get_shadow_contract("v4c")
    with pytest.raises(ValueError, match="HMM_V4_HYSTERESIS_SEED_REQUIRED"):
        apply_hysteresis(None, [{"bull_market": 0.9, "volatile": 0.05, "sideways": 0.03, "bear_market": 0.02}], cfg)

    bear_hi = {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.10, "bear_market": 0.80}
    bear_lo = {"bull_market": 0.10, "volatile": 0.10, "sideways": 0.10, "bear_market": 0.70}

    # Day 1 >= 0.75: confirm_count=1, still bull_market
    s1 = apply_hysteresis("bull_market", [bear_hi], cfg)
    assert s1["effective_label"] == "bull_market"
    assert s1["pending_label"] == "bear_market"
    assert s1["confirm_count"] == 1

    # Drop below 0.75 resets streak
    s_drop = apply_hysteresis(
        s1["effective_label"], [bear_lo], cfg,
        prev_pending_label=s1["pending_label"], prev_confirm_count=s1["confirm_count"],
    )
    assert s_drop["effective_label"] == "bull_market"
    assert s_drop["pending_label"] is None and s_drop["confirm_count"] == 0

    # Day 2 >= 0.75 after Day 1 switches to bear_market
    s2 = apply_hysteresis(
        s1["effective_label"], [bear_hi], cfg,
        prev_pending_label=s1["pending_label"], prev_confirm_count=s1["confirm_count"],
    )
    assert s2["effective_label"] == "bear_market"
    assert s2["switched"] is True
    assert s2["pending_label"] is None and s2["confirm_count"] == 0


def test_t3_real_sa_repro_733_parity_when_local_fixtures_present():
    blocks_path = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/train-1206/backfill/blocks.pkl")
    taiex_path = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/hmm-rca-20261216/prod_taiex_recent.json")
    labels_path = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/cr-1216/sa-733/repro/labels_v4.json")
    if not (blocks_path.exists() and taiex_path.exists() and labels_path.exists()):
        pytest.skip("Local research fixtures not present in this environment")

    blocks = pickle.loads(blocks_path.read_bytes())
    hist = blocks["history"]
    i_r1 = hist["columns"].index("market_return_1d")
    b_days = sorted(hist["values"].keys())
    b_r1 = {d: float(hist["values"][d][i_r1]) for d in b_days if hist["values"][d][i_r1] is not None}

    d1_rows = json.loads(taiex_path.read_text())[0]["results"]
    d1_close = {str(r["date"])[:10]: float(r["close"]) for r in d1_rows}
    d1_days = sorted(d1_close.keys())
    for k in range(1, len(d1_days)):
        d_cur, d_prev = d1_days[k], d1_days[k - 1]
        r_d1 = d1_close[d_cur] / d1_close[d_prev] - 1.0
        if d_cur > b_days[-1]:
            b_r1[d_cur] = r_d1

    all_days = sorted(b_r1.keys())
    ret_1d = np.array([b_r1[d] for d in all_days], dtype=np.float64)
    cum = np.cumprod(1.0 + np.nan_to_num(ret_1d, nan=0.0))
    closes = cum * (d1_close[all_days[-1]] / cum[-1])

    ref_labels = json.loads(labels_path.read_text())

    expected_metrics = {
        "v4c": (7.41, 0, 5),
        "v4d": (5.51, 0, 4),
        "a3": (5.51, 0, 6),
    }
    for cand, (exp_flip_pct, exp_flash_1d, exp_p80_flips) in expected_metrics.items():
        replay = run_pit_walk_forward_v4(all_days, closes, cand, start_idx=560, refit_cadence=21)
        eff = replay["eff"]
        dates_oos = replay["dates"]
        assert len(eff) == 1053

        # Exact day-by-day parity with SA labels_v4.json for v4c and v4d
        if cand in ref_labels:
            got_map = dict(zip(dates_oos, eff))
            assert got_map == ref_labels[cand], f"Daily label mismatch for {cand}"

        flips = sum(1 for i in range(1, len(eff)) if eff[i] != eff[i - 1])
        flip_pct = round(flips / (len(eff) - 1) * 100.0, 2)
        assert flip_pct == exp_flip_pct

        runs, cur, length = [], eff[0], 1
        for lbl in eff[1:]:
            if lbl == cur:
                length += 1
            else:
                runs.append(length)
                cur, length = lbl, 1
        runs.append(length)
        assert sum(1 for r in runs if r == 1) == exp_flash_1d

        p80 = [eff[i] for i, d in enumerate(dates_oos) if d >= "2026-08-18"]
        p80_flips = sum(1 for i in range(1, len(p80)) if p80[i] != p80[i - 1])
        assert p80_flips == exp_p80_flips

        seed = build_seed_payload(replay)
        body = {k: v for k, v in seed.items() if k != "seed_checksum"}
        assert seed["seed_checksum"] == contract.checksum(body)


def test_t3_infer_endpoint_rejects_retrain_and_trained_after_as_of(monkeypatch):
    bucket = FakeBucket()
    bucket.seed_json(SHADOW_POLICY_PATH, _valid_shadow_policy())
    env = _synthetic_taiex_env(620)
    maint = maintain_shadow_v4(
        {"mode": "live", "candidates": ["v4d"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()},
        bucket=bucket,
        clock=lambda: NOW,
    )
    assert maint["candidates"]["v4d"]["status"] == "admitted"
    writes_before = list(bucket.writes)

    # Read-only inference succeeds and writes nothing
    res = compute_shadow_v4_infer("v4d", env, bucket=bucket, clock=lambda: NOW)
    assert res["candidate"] == "v4d"
    assert res["raw_label"] in ("bull_market", "volatile", "sideways", "bear_market")
    assert math.isclose(sum(res["posterior"].values()), 1.0, rel_tol=1e-6)
    assert bucket.writes == writes_before

    # force_retrain=True -> 409
    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc_retrain:
        compute_shadow_v4_infer("v4d", env, force_retrain=True, bucket=bucket, clock=lambda: NOW)
    assert exc_retrain.value.status_code == 409

    # trained_at > as_of -> 409
    earlier_env = {**env, "inference_as_of": (NOW - timedelta(hours=1)).isoformat()}
    with pytest.raises(HTTPException) as exc_pit:
        compute_shadow_v4_infer("v4d", earlier_env, bucket=bucket, clock=lambda: NOW)
    assert exc_pit.value.status_code == 409
    assert "TRAINED_AFTER_AS_OF" in exc_pit.value.detail

    # CR r1 Must-Fix 2: backfill past run_date=D when trained_at=D+3 and now=D+5 -> 409
    # even if caller passes inference_as_of=D+5 (service caps cutoff at run_date T23:59:59+08:00)
    past_env = _synthetic_taiex_env(620, end_date="2026-12-18")  # D = 2026-12-18, model trained_at = 2026-12-21 (D+3)
    now_d_plus_5 = datetime(2026, 12, 23, 12, 20, tzinfo=timezone.utc)
    past_env["inference_as_of"] = now_d_plus_5.isoformat()
    with pytest.raises(HTTPException) as exc_backfill_pit:
        compute_shadow_v4_infer("v4d", past_env, bucket=bucket, clock=lambda: now_d_plus_5)
    assert exc_backfill_pit.value.status_code == 409
    assert "TRAINED_AFTER_AS_OF" in exc_backfill_pit.value.detail

    # FastAPI HTTP endpoint test (with auth token)
    monkeypatch.setenv("ML_SERVICE_SECRET", "test-secret-token")
    monkeypatch.setattr("app.regime_v4.compute_shadow_v4_infer", lambda c, m, force_retrain=False: compute_shadow_v4_infer(c, m, force_retrain=force_retrain, bucket=bucket, clock=lambda: NOW))
    client = TestClient(ml_main.app)
    r_ok = client.post(
        "/regime/shadow-v4/infer",
        headers={"X-Service-Token": "test-secret-token"},
        json={"candidate": "v4d", "market_env": env},
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["candidate"] == "v4d"

    r_409 = client.post(
        "/regime/shadow-v4/infer",
        headers={"X-Service-Token": "test-secret-token"},
        json={"candidate": "v4d", "market_env": earlier_env},
    )
    assert r_409.status_code == 409


# ── T4: Maintenance policy, 4 gates red fixtures, write-once prefix guard ─────

def test_t4_missing_or_mismatched_policy_is_noop():
    bucket = FakeBucket()
    env = _synthetic_taiex_env(620)
    payload = {"mode": "live", "candidates": ["v4d"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()}

    # Absent policy -> noop
    res_missing = maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW)
    assert res_missing["status"] == "noop" and res_missing["training_calls"] == 0
    assert bucket.writes == []

    # Wrong approver -> noop
    bucket.seed_json(SHADOW_POLICY_PATH, _valid_shadow_policy({"approved_by": "SomeoneElse"}))
    res_bad_approver = maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW)
    assert res_bad_approver["status"] == "noop" and res_bad_approver["training_calls"] == 0
    assert bucket.writes == []

    # Wrong contract hash -> noop
    bad_contracts = _valid_shadow_policy()
    bad_contracts["contracts"]["v4d"] = "0" * 64
    bucket.seed_json(SHADOW_POLICY_PATH, bad_contracts)
    res_bad_hash = maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW)
    assert res_bad_hash["status"] == "noop" and res_bad_hash["training_calls"] == 0
    assert bucket.writes == []


def test_t4_policy_gate3_enforce_override_fails_closed_during_shadow():
    """CR r1 Must-Fix 4 / SA ruling: GCS policy setting gate3_min_agreement or non-record_only fails closed."""
    from app.hmm_shadow_maintenance import validate_shadow_policy

    env = _synthetic_taiex_env(620)
    payload = {"mode": "live", "candidates": ["v4d"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()}

    for bad_extra in ({"gate3_min_agreement": 0.90}, {"gate3_min_agreement": None}, {"gate3_mode": "enforce"}):
        pol = _valid_shadow_policy(bad_extra)
        ok, reason = validate_shadow_policy(pol, candidates=("v4d",))
        assert ok is False
        assert reason == "policy_gate3_enforce_forbidden_during_shadow"

        bucket = FakeBucket()
        bucket.seed_json(SHADOW_POLICY_PATH, pol)
        with pytest.raises(ValueError, match="HMM_SHADOW_V4_POLICY_GATE3_ENFORCE_FORBIDDEN_DURING_SHADOW"):
            maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW)
        assert bucket.writes == []


def test_t4_admission_writes_only_under_shadow_prefix_and_never_market_regime():
    bucket = FakeBucket()
    bucket.seed_json(SHADOW_POLICY_PATH, _valid_shadow_policy())
    env = _synthetic_taiex_env(620)
    res = maintain_shadow_v4(
        {"mode": "live", "candidates": ["v4c", "v4d", "a3"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()},
        bucket=bucket,
        clock=lambda: NOW,
    )
    assert res["status"] == "completed"
    assert res["training_calls"] == 3
    for cand in ("v4c", "v4d", "a3"):
        assert res["candidates"][cand]["status"] == "admitted"
        art = res["candidates"][cand]["model"]["artifact_path"]
        assert art.startswith(f"market_regime_shadow_v4/{cand}/versions/")
    assert all(p.startswith("market_regime_shadow_v4/") for p in bucket.writes)
    assert not any(p.startswith("market_regime/") for p in bucket.writes)

    # Immediate re-run is fresh (0 training calls)
    res2 = maintain_shadow_v4(
        {"mode": "live", "candidates": ["v4c", "v4d", "a3"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()},
        bucket=bucket,
        clock=lambda: NOW,
    )
    assert res2["training_calls"] == 0
    assert all(res2["candidates"][c]["status"] == "fresh" for c in ("v4c", "v4d", "a3"))


def test_t4_all_four_gates_have_red_fixtures_and_preserve_old_model():
    env = _synthetic_taiex_env(620)
    cfg = contract.get_shadow_contract("v4d")
    valid_feats = valid_feature_rows(features_v4(env["closes"], "v4d"))
    good_fitted = fit_v4(valid_feats, cfg, training_input_checksum=env["hmm_v4_input_checksum"])

    # Baseline passes all 4 gates
    base_gates = evaluate_shadow_gates(good_fitted, valid_feats, cfg, old_fitted=good_fitted)
    assert base_gates["passed"] is True
    assert base_gates["gate3_label_agreement_60d"]["mode"] == "record_only"
    assert base_gates["gate3_label_agreement_60d"]["agreement_rate"] == 1.0

    # Gate 1 red fixture: min(diag(transmat_)) < 0.80
    bad_g1 = copy.deepcopy(good_fitted)
    bad_g1.model.transmat_ = np.array([[0.50, 0.25, 0.25], [0.05, 0.90, 0.05], [0.05, 0.05, 0.90]])
    g1_res = evaluate_shadow_gates(bad_g1, valid_feats, cfg)
    assert g1_res["passed"] is False and "gate1_min_transmat_diag" in g1_res["failed_gates"]

    # Gate 2 red fixture: diag cov max/min ratio > 100
    bad_g2 = copy.deepcopy(good_fitted)
    bad_g2.model._covars_ = np.array([[0.001, 1.0, 1.0, 1.0], [1.0, 1.0, 1.0, 1.0], [1.0, 1.0, 1.0, 1.0]])
    g2_res = evaluate_shadow_gates(bad_g2, valid_feats, cfg)
    assert g2_res["passed"] is False and "gate2_max_diag_cov_ratio" in g2_res["failed_gates"]

    # Gate 3: inverted semantic map yields 0 agreement -> record-only PASSES in shadow, enforce FAILS
    flipped_map = {s: ("bull_market" if lbl == "bear_market" else "bear_market" if lbl == "bull_market" else "volatile")
                   for s, lbl in good_fitted.sem_map.items()}
    bad_g3 = V4FittedModel(
        candidate=good_fitted.candidate,
        contract_version=good_fitted.contract_version,
        contract_hash=good_fitted.contract_hash,
        model=good_fitted.model,
        mu=good_fitted.mu,
        sd=good_fitted.sd,
        sem_map=flipped_map,
        raw_means=good_fitted.raw_means,
        training_input_checksum=good_fitted.training_input_checksum,
        training_feature_checksum=good_fitted.training_feature_checksum,
        bic_used=False,
    )
    g3_record_only = evaluate_shadow_gates(bad_g3, valid_feats, cfg, old_fitted=good_fitted)
    assert g3_record_only["passed"] is True
    assert g3_record_only["gate3_label_agreement_60d"]["mode"] == "record_only"
    assert g3_record_only["gate3_label_agreement_60d"]["agreement_rate"] < 0.5

    g3_enforced = evaluate_shadow_gates(bad_g3, valid_feats, cfg, old_fitted=good_fitted, gate3_min_agreement=0.90)
    assert g3_enforced["passed"] is False and "gate3_label_agreement_60d" in g3_enforced["failed_gates"]

    # Gate 4 red fixture: bic_used=True or wrong K
    bad_g4 = V4FittedModel(
        candidate=good_fitted.candidate,
        contract_version=good_fitted.contract_version,
        contract_hash=good_fitted.contract_hash,
        model=good_fitted.model,
        mu=good_fitted.mu,
        sd=good_fitted.sd,
        sem_map=good_fitted.sem_map,
        raw_means=good_fitted.raw_means,
        bic_used=True,
    )
    g4_res = evaluate_shadow_gates(bad_g4, valid_feats, cfg)
    assert g4_res["passed"] is False and "gate4_fixed_k_no_bic" in g4_res["failed_gates"]

    # End-to-end gate failure preserves old active metadata, writes gate_failed receipt, and stops after 2 attempts
    bucket = FakeBucket()
    bucket.seed_json(SHADOW_POLICY_PATH, _valid_shadow_policy())
    old_meta = {
        "candidate": "v4d",
        "contract_hash": contract.shadow_contract_hash("v4d"),
        "artifact_generation": "1",
        "trained_at": (NOW - timedelta(days=30)).isoformat(),
    }
    bucket.seed_json("market_regime_shadow_v4/v4d/metadata.json", old_meta)
    orig_meta_entry = bucket.data["market_regime_shadow_v4/v4d/metadata.json"]

    payload = {"mode": "live", "candidates": ["v4d"], "market_env": env, "required_until": (NOW + timedelta(days=1)).isoformat()}
    for _ in range(2):
        r = maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW, fit_fn=lambda f, c, chk: bad_g1)
        assert r["candidates"]["v4d"]["status"] == "gate_failed"
        assert bucket.data["market_regime_shadow_v4/v4d/metadata.json"] == orig_meta_entry
    assert any(p.endswith("_gate_failed.json") for p in bucket.writes)

    # 3rd attempt hits max_attempts_per_input == 2
    r3 = maintain_shadow_v4(payload, bucket=bucket, clock=lambda: NOW, fit_fn=lambda f, c, chk: bad_g1)
    assert r3["candidates"]["v4d"]["status"] == "attempt_limit"
    assert r3["training_calls"] == 0
    assert not any(p.startswith("market_regime/") for p in bucket.writes)
