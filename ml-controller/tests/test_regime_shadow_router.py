"""Unit tests for `ml-controller/routers/regime_shadow.py` (board#733 T5)."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import random
import sys

from fastapi import HTTPException
from google.api_core.exceptions import NotFound, PreconditionFailed
import pytest

from routers import regime_shadow
from services.hmm_input_contract import SOURCE, checksum, get_shadow_contract, shadow_contract_hash

REPO_ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 29, 15, 20, tzinfo=timezone.utc)  # TW 23:20 post-evening-chain


class FakeBlob:
    def __init__(self, bucket: "FakeBucket", name: str):
        self.bucket = bucket
        self.name = name

    def download_as_text(self) -> str:
        if self.name not in self.bucket.data:
            raise NotFound(self.name)
        return self.bucket.data[self.name]

    def upload_from_string(self, value: str, *, content_type: str, if_generation_match: int) -> None:
        if if_generation_match == 0 and self.name in self.bucket.data:
            raise PreconditionFailed("already exists")
        self.bucket.data[self.name] = value
        self.bucket.writes.append(self.name)


class FakeBucket:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.writes: list[str] = []

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self, name)

    def seed(self, name: str, value: dict) -> None:
        self.data[name] = json.dumps(value, sort_keys=True)


class FakeMarketClient:
    def __init__(self, dates: list[str], closes: list[float]) -> None:
        self.dates = dates
        self.closes = closes

    def query(self, sql: str, params=()):
        if "WHERE session_date=?" in sql:
            target = params[0]
            return [{"session_date": target}] if target in self.dates else []
        if "FROM market_trading_sessions" in sql:
            start, end = params
            return [{"session_date": d} for d in self.dates if start <= d <= end]
        if "FROM canonical_market_index_daily" in sql:
            source, start, end = params
            return [
                {"date": d, "close": c, "source": source}
                for d, c in zip(self.dates, self.closes)
                if start <= d <= end
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")


def _make_market(n: int = 80, end: str = "2026-12-29"):
    d_end = date.fromisoformat(end)
    dates = [(d_end - timedelta(days=n - 1 - i)).isoformat() for i in range(n)]
    closes = [15000.0 + i * 10.0 for i in range(n)]
    return dates, closes, FakeMarketClient(dates, closes)


def _seed_doc(candidate: str, seed_date: str, effective: str = "bull_market") -> dict:
    body = {
        "schema_version": "hmm-shadow-v4-seed-v1",
        "candidate": candidate,
        "shadow_contract_hash": shadow_contract_hash(candidate),
        "seed_date": seed_date,
        "effective_label": effective,
        "pending_label": None,
        "confirm_count": 0,
    }
    return {**body, "seed_checksum": checksum(body)}


def _valid_policy() -> dict:
    return {
        "schema_version": "hmm-shadow-v4-maintenance-policy-v1",
        "enabled": True,
        "approved_by": "Wei",
        "approval_ref": "TEST_733",
        "target_prefix": "market_regime_shadow_v4",
        "refresh_after_days": 28,
        "max_age_days": 35,
        "max_attempts_per_input": 2,
        "contracts": {c: shadow_contract_hash(c) for c in ("v4c", "v4d", "a3")},
    }


def test_weekend_and_confirmed_holiday_skip_but_weekday_missing_calendar_fails_closed():
    _, _, client = _make_market(70, end="2026-12-25")
    bucket = FakeBucket()

    # 1. Weekend (Saturday) -> confirmed non-trading day, zero writes
    res_weekend = asyncio.run(
        regime_shadow.run_shadow_v4(
            "2026-12-26",
            market_client=client,
            bucket=bucket,
            clock=lambda: NOW,
            kv_read=lambda _k: None,
            min_sessions=70,
        )
    )
    assert res_weekend["status"] == "skipped_non_trading_day"
    assert res_weekend["reason"] == "weekend"
    assert bucket.writes == []

    # 2. Weekday confirmed in official TWSE holiday schedule -> skipped_non_trading_day
    schedule_2027 = json.dumps({
        "schemaVersion": "twse-holiday-schedule-v2",
        "source": "twse.rwd.holidaySchedule",
        "dates": ["2027-01-01"],
    })
    res_holiday_sched = asyncio.run(
        regime_shadow.run_shadow_v4(
            "2027-01-01",
            market_client=client,
            bucket=bucket,
            clock=lambda: NOW,
            kv_read=lambda k: schedule_2027 if k == "market:twse_holiday_schedule:v2:2027" else None,
            min_sessions=70,
        )
    )
    assert res_holiday_sched["status"] == "skipped_non_trading_day"
    assert res_holiday_sched["reason"] == "twse_schedule"
    assert bucket.writes == []

    # 3. Weekday confirmed via holiday:<date> KV override -> skipped_non_trading_day
    res_holiday_kv = asyncio.run(
        regime_shadow.run_shadow_v4(
            "2026-12-28",
            market_client=client,
            bucket=bucket,
            clock=lambda: NOW,
            kv_read=lambda k: '{"source":"twse.adhoc"}' if k == "holiday:2026-12-28" else None,
            min_sessions=70,
        )
    )
    assert res_holiday_kv["status"] == "skipped_non_trading_day"
    assert res_holiday_kv["reason"] == "holiday_kv"
    assert bucket.writes == []

    # 4. Weekday NOT in market_trading_sessions and NOT confirmed holiday -> fail-closed calendar_missing (503)
    schedule_2026 = json.dumps({
        "schemaVersion": "twse-holiday-schedule-v2",
        "source": "twse.rwd.holidaySchedule",
        "dates": ["2026-01-01"],
    })
    with pytest.raises(HTTPException) as exc_cal_missing:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                "2026-12-29",
                market_client=client,
                bucket=bucket,
                clock=lambda: NOW,
                kv_read=lambda k: schedule_2026 if k == "market:twse_holiday_schedule:v2:2026" else None,
                min_sessions=70,
            )
        )
    assert exc_cal_missing.value.status_code == 503
    assert "calendar_missing" in exc_cal_missing.value.detail
    assert "HMM_V4_SESSION_NOT_READY" in exc_cal_missing.value.detail
    assert bucket.writes == []

    # 5. Weekday missing from market_trading_sessions when KV lookup itself fails -> fail-closed calendar_missing
    def broken_kv(_k: str):
        raise RuntimeError("kv_unavailable")

    with pytest.raises(HTTPException) as exc_kv_err:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                "2026-12-29",
                market_client=client,
                bucket=bucket,
                clock=lambda: NOW,
                kv_read=broken_kv,
                min_sessions=70,
            )
        )
    assert exc_kv_err.value.status_code == 503
    assert "calendar_missing" in exc_kv_err.value.detail
    assert bucket.writes == []


def test_day1_seed_day2_hysteresis_idempotency_conflict_and_spawn():
    dates, closes, client = _make_market(80)
    day1, day2 = dates[-2], dates[-1]
    prev_day = dates[-3]

    bucket = FakeBucket()
    bucket.seed("market_regime_shadow_v4/maintenance-policy.json", _valid_policy())
    # Stale metadata triggers non-blocking spawn
    bucket.seed(
        "market_regime_shadow_v4/v4d/metadata.json",
        {
            "contract_hash": shadow_contract_hash("v4d"),
            "artifact_generation": "1",
            "trained_at": (NOW - timedelta(days=30)).isoformat(),
        },
    )
    bucket.seed("market_regime_shadow_v4/seeds/v4d/seed.json", _seed_doc("v4d", prev_day, "bull_market"))

    spawned_payloads = []

    async def fake_spawn(payload):
        spawned_payloads.append(payload)
        return "call-shadow-123"

    bear_post = {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.05, "bear_market": 0.85}

    async def fake_infer(cand, env):
        return {
            "candidate": cand,
            "raw_label": "bear_market",
            "posterior": bear_post,
            "model": {"sha256": "a" * 64, "generation": "1", "trained_at": (NOW - timedelta(days=1)).isoformat(), "artifact_path": f"market_regime_shadow_v4/{cand}/versions/t/model.joblib"},
        }

    # Day 1: uses E0 seed, spawns maintenance non-blocking, confirm_count=1 (stays bull_market)
    r1 = asyncio.run(
        regime_shadow.run_shadow_v4(
            day1,
            candidates=["v4d"],
            market_client=client,
            bucket=bucket,
            infer_fn=fake_infer,
            spawn_fn=fake_spawn,
            clock=lambda: NOW - timedelta(days=1),
            min_sessions=70,
        )
    )
    assert r1["status"] == "ok"
    assert r1["maintenance"] == "dispatched" and r1["maintenance_call_id"] == "call-shadow-123"
    assert len(spawned_payloads) == 1
    assert r1["candidates"]["v4d"]["status"] == "written"
    assert r1["candidates"]["v4d"]["used_seed"] is True
    assert r1["candidates"]["v4d"]["effective_label"] == "bull_market"
    assert r1["candidates"]["v4d"]["confirm_count"] == 1

    day1_path = f"market_regime_shadow_v4/daily/v4d/{day1}.json"
    day1_doc = json.loads(bucket.data[day1_path])
    assert "hysteresis_seed_checksum" in day1_doc

    # Re-running Day 1 with same semantic content (later clock) -> idempotent already_written
    r1_dup = asyncio.run(
        regime_shadow.run_shadow_v4(
            day1,
            candidates=["v4d"],
            market_client=client,
            bucket=bucket,
            infer_fn=fake_infer,
            spawn_fn=fake_spawn,
            clock=lambda: NOW - timedelta(days=1) + timedelta(minutes=5),
            min_sessions=70,
        )
    )
    assert r1_dup["candidates"]["v4d"]["status"] == "already_written"

    # Re-running Day 1 with DIFFERENT content -> HTTP 409, no overwrite
    async def conflicting_infer(cand, env):
        return {
            "candidate": cand,
            "raw_label": "bull_market",
            "posterior": {"bull_market": 0.90, "volatile": 0.03, "sideways": 0.04, "bear_market": 0.03},
            "model": {"sha256": "b" * 64, "generation": "2", "trained_at": (NOW - timedelta(days=1)).isoformat(), "artifact_path": f"market_regime_shadow_v4/{cand}/versions/t2/model.joblib"},
        }

    with pytest.raises(HTTPException) as exc_conflict:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                day1,
                candidates=["v4d"],
                market_client=client,
                bucket=bucket,
                infer_fn=conflicting_infer,
                spawn_fn=fake_spawn,
                clock=lambda: NOW - timedelta(days=1),
                min_sessions=70,
            )
        )
    assert exc_conflict.value.status_code == 409
    assert json.loads(bucket.data[day1_path]) == day1_doc

    # Day 2: reads Day 1 shadow JSON (no seed checksum!), 2nd consecutive bear >= 0.75 switches to bear_market
    r2 = asyncio.run(
        regime_shadow.run_shadow_v4(
            day2,
            candidates=["v4d"],
            market_client=client,
            bucket=bucket,
            infer_fn=fake_infer,
            spawn_fn=fake_spawn,
            clock=lambda: NOW,
            min_sessions=70,
        )
    )
    assert r2["candidates"]["v4d"]["status"] == "written"
    assert r2["candidates"]["v4d"]["used_seed"] is False
    assert r2["candidates"]["v4d"]["effective_label"] == "bear_market"
    assert r2["candidates"]["v4d"]["confirm_count"] == 0
    day2_doc = json.loads(bucket.data[f"market_regime_shadow_v4/daily/v4d/{day2}.json"])
    assert "hysteresis_seed_checksum" not in day2_doc


def test_day1_missing_or_bad_seed_fails_closed_never_argmax():
    dates, _, client = _make_market(80)
    bucket = FakeBucket()

    async def fake_infer(cand, env):
        return {
            "candidate": cand,
            "raw_label": "bear_market",
            "posterior": {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.05, "bear_market": 0.85},
            "model": {"sha256": "a" * 64, "generation": "1", "trained_at": NOW.isoformat(), "artifact_path": "market_regime_shadow_v4/v4d/versions/x/model.joblib"},
        }

    with pytest.raises(HTTPException) as exc_missing:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                dates[-1], candidates=["v4d"], market_client=client, bucket=bucket, infer_fn=fake_infer, clock=lambda: NOW, min_sessions=70
            )
        )
    assert exc_missing.value.status_code == 409 and "SEED_MISSING" in exc_missing.value.detail

    bad_seed = _seed_doc("v4d", dates[-2], "bull_market")
    bad_seed["seed_checksum"] = "0" * 64
    bucket.seed("market_regime_shadow_v4/seeds/v4d/seed.json", bad_seed)
    with pytest.raises(HTTPException) as exc_chk:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                dates[-1], candidates=["v4d"], market_client=client, bucket=bucket, infer_fn=fake_infer, clock=lambda: NOW, min_sessions=70
            )
        )
    assert exc_chk.value.status_code == 409 and "SEED_CHECKSUM_MISMATCH" in exc_chk.value.detail

    # Seed missing shadow_contract_hash -> 409 fail-closed
    no_hash_body = {
        "schema_version": "hmm-shadow-v4-seed-v1",
        "candidate": "v4d",
        "seed_date": dates[-2],
        "effective_label": "bull_market",
        "pending_label": None,
        "confirm_count": 0,
    }
    bucket.seed(
        "market_regime_shadow_v4/seeds/v4d/seed.json",
        {**no_hash_body, "seed_checksum": checksum(no_hash_body)},
    )
    with pytest.raises(HTTPException) as exc_hash:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                dates[-1], candidates=["v4d"], market_client=client, bucket=bucket, infer_fn=fake_infer, clock=lambda: NOW, min_sessions=70
            )
        )
    assert exc_hash.value.status_code == 409 and "SEED_CONTRACT_MISMATCH" in exc_hash.value.detail


def test_backfill_pit_cutoff_rejects_future_trained_model_409():
    """CR r1 Must-Fix 2: run_date=D, trained_at=D+3, now=D+5 -> cutoff=D EOD -> HTTP 409, zero writes."""
    dates, _, client = _make_market(80, end="2026-12-20")
    run_d = dates[-1]  # D = 2026-12-20
    prev_d = dates[-2]
    trained_d_plus_3 = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)
    now_d_plus_5 = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc)

    bucket = FakeBucket()
    bucket.seed("market_regime_shadow_v4/seeds/v4d/seed.json", _seed_doc("v4d", prev_d, "bull_market"))

    observed_as_of: list[str] = []

    async def pit_checking_infer(cand, env):
        observed_as_of.append(env["inference_as_of"])
        return {
            "candidate": cand,
            "raw_label": "bear_market",
            "posterior": {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.05, "bear_market": 0.85},
            "model": {
                "sha256": "a" * 64,
                "generation": "1",
                "trained_at": trained_d_plus_3.isoformat(),
                "artifact_path": f"market_regime_shadow_v4/{cand}/versions/t/model.joblib",
            },
        }

    with pytest.raises(HTTPException) as exc_pit:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                run_d,
                candidates=["v4d"],
                market_client=client,
                bucket=bucket,
                infer_fn=pit_checking_infer,
                clock=lambda: now_d_plus_5,
                min_sessions=70,
            )
        )
    assert exc_pit.value.status_code == 409
    assert "HMM_V4_MODEL_TRAINED_AFTER_AS_OF" in exc_pit.value.detail
    assert observed_as_of == [f"{run_d}T23:59:59+08:00"]
    assert bucket.writes == []


def test_backfill_past_date_never_dispatches_maintenance():
    """CR r2 Must-Fix F2: past-date backfill with stale metadata and valid policy must skip maintenance."""
    dates, _, client = _make_market(80, end="2026-12-20")
    run_d = dates[-1]  # Past run_date D = 2026-12-20
    prev_d = dates[-2]
    now_d_plus_5 = datetime(2026, 12, 25, 15, 20, tzinfo=timezone.utc)  # TW 2026-12-25 23:20
    pit_trained_at = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)  # Trained before D EOD

    bucket = FakeBucket()
    bucket.seed("market_regime_shadow_v4/maintenance-policy.json", _valid_policy())
    # Stale metadata (>28 days old as of now) that WOULD trigger maintenance on a live run
    bucket.seed(
        "market_regime_shadow_v4/v4d/metadata.json",
        {
            "contract_hash": shadow_contract_hash("v4d"),
            "artifact_generation": "1",
            "trained_at": (now_d_plus_5 - timedelta(days=30)).isoformat(),
        },
    )
    bucket.seed("market_regime_shadow_v4/seeds/v4d/seed.json", _seed_doc("v4d", prev_d, "bull_market"))

    spawned_payloads: list[dict] = []

    async def fake_spawn(payload):
        spawned_payloads.append(payload)
        return "call-should-never-run"

    async def pit_ok_infer(cand, env):
        return {
            "candidate": cand,
            "raw_label": "bear_market",
            "posterior": {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.05, "bear_market": 0.85},
            "model": {
                "sha256": "a" * 64,
                "generation": "1",
                "trained_at": pit_trained_at.isoformat(),
                "artifact_path": f"market_regime_shadow_v4/{cand}/versions/t/model.joblib",
            },
        }

    res = asyncio.run(
        regime_shadow.run_shadow_v4(
            run_d,
            candidates=["v4d"],
            market_client=client,
            bucket=bucket,
            infer_fn=pit_ok_infer,
            spawn_fn=fake_spawn,
            clock=lambda: now_d_plus_5,
            min_sessions=70,
        )
    )
    assert res["status"] == "ok"
    assert res["maintenance"] == "skipped_backfill"
    assert res["maintenance_call_id"] is None
    assert spawned_payloads == []
    assert res["candidates"]["v4d"]["status"] == "written"

    # Also verify fail-closed 503 when infer response omits model.trained_at (CR r2 Suggestion 2)
    async def missing_trained_at_infer(cand, env):
        return {
            "candidate": cand,
            "raw_label": "bear_market",
            "posterior": {"bull_market": 0.05, "volatile": 0.05, "sideways": 0.05, "bear_market": 0.85},
            "model": {"sha256": "a" * 64, "generation": "1"},
        }

    bucket_missing = FakeBucket()
    bucket_missing.seed("market_regime_shadow_v4/seeds/v4d/seed.json", _seed_doc("v4d", prev_d, "bull_market"))
    with pytest.raises(HTTPException) as exc_missing_ts:
        asyncio.run(
            regime_shadow.run_shadow_v4(
                run_d,
                candidates=["v4d"],
                market_client=client,
                bucket=bucket_missing,
                infer_fn=missing_trained_at_infer,
                spawn_fn=fake_spawn,
                clock=lambda: now_d_plus_5,
                min_sessions=70,
            )
        )
    assert exc_missing_ts.value.status_code == 503
    assert "HMM_V4_TRAINED_AT_MISSING" in exc_missing_ts.value.detail
    assert bucket_missing.writes == []


def test_controller_hysteresis_matches_research_bit_for_bit_and_enforces_prob_threshold():
    """CR r1 Must-Fix 3 (kills mutant K7): controller hysteresis matches ml-service research implementation."""
    ml_service_dir = str(REPO_ROOT / "ml-service")
    if ml_service_dir not in sys.path:
        sys.path.insert(0, ml_service_dir)
    from app.regime_v4 import apply_hysteresis as research_apply_hysteresis

    contract = get_shadow_contract("v4c")
    labels = regime_shadow.REGIME_LABELS

    # 1. Explicit P >= 0.75 boundary check (kills mutant K7 immediately)
    below_thresh = {"bull_market": 0.10, "volatile": 0.08, "sideways": 0.08, "bear_market": 0.74}
    at_thresh = {"bull_market": 0.10, "volatile": 0.08, "sideways": 0.07, "bear_market": 0.75}

    eff, pend, cnt = "bull_market", None, 0
    for _ in range(3):
        step = regime_shadow.apply_shadow_hysteresis(
            eff, below_thresh, contract, prev_pending_label=pend, prev_confirm_count=cnt
        )
        assert step["effective_label"] == "bull_market"
        assert step["pending_label"] is None and step["confirm_count"] == 0
        assert step["switched"] is False
        eff, pend, cnt = step["effective_label"], step["pending_label"], step["confirm_count"]

    s1 = regime_shadow.apply_shadow_hysteresis(
        "bull_market", at_thresh, contract, prev_pending_label=None, prev_confirm_count=0
    )
    assert s1["effective_label"] == "bull_market" and s1["pending_label"] == "bear_market" and s1["confirm_count"] == 1
    s2 = regime_shadow.apply_shadow_hysteresis(
        s1["effective_label"], at_thresh, contract,
        prev_pending_label=s1["pending_label"], prev_confirm_count=s1["confirm_count"],
    )
    assert s2["effective_label"] == "bear_market" and s2["switched"] is True and s2["confirm_count"] == 0

    # 2. 2,500-day deterministic sequence parity across thresholds, spikes, and interrupted streaks
    rng = random.Random(73303)
    ctl_eff, ctl_pend, ctl_cnt = "bull_market", None, 0
    res_eff, res_pend, res_cnt = "bull_market", None, 0
    switches = 0
    below_threshold_argmax_days = 0

    for day_idx in range(2500):
        # Mix of near-threshold (0.70..0.80), low-confidence, and high-confidence regimes
        mode = day_idx % 5
        dominant = labels[rng.randrange(len(labels))]
        if mode == 0:
            p_dom = rng.choice([0.74, 0.7499, 0.75, 0.7501, 0.76])
        elif mode == 1:
            p_dom = rng.uniform(0.40, 0.749)
        elif mode == 2:
            p_dom = rng.uniform(0.75, 0.98)
        else:
            p_dom = rng.uniform(0.55, 0.90)
        rem = 1.0 - p_dom
        others = [lbl for lbl in labels if lbl != dominant]
        weights = [rng.random() + 0.01 for _ in others]
        w_sum = sum(weights)
        post = {dominant: p_dom}
        for lbl, w in zip(others, weights):
            post[lbl] = rem * (w / w_sum)

        if dominant != ctl_eff and p_dom < 0.75:
            below_threshold_argmax_days += 1

        c_step = regime_shadow.apply_shadow_hysteresis(
            ctl_eff, post, contract, prev_pending_label=ctl_pend, prev_confirm_count=ctl_cnt
        )
        r_step = research_apply_hysteresis(
            res_eff, [post], contract, prev_pending_label=res_pend, prev_confirm_count=res_cnt
        )
        assert c_step == r_step, f"Mismatch on day {day_idx}: controller={c_step} vs research={r_step}"

        ctl_eff, ctl_pend, ctl_cnt = c_step["effective_label"], c_step["pending_label"], c_step["confirm_count"]
        res_eff, res_pend, res_cnt = r_step["effective_label"], r_step["pending_label"], r_step["confirm_count"]
        if c_step["switched"]:
            switches += 1

    assert switches >= 50
    assert below_threshold_argmax_days >= 200


def test_controller_shadow_path_guard_rejects_production_prefix_and_policy_gate3_override():
    """CR r1 Suggestion 1 (kills mutant K2) & Must-Fix 4 controller policy parity."""
    bucket = FakeBucket()
    for bad_path in ("market_regime/latest.json", "/market_regime/v2.json", "other/x.json", ""):
        with pytest.raises(ValueError, match="HMM_SHADOW_V4_FORBIDDEN_PATH"):
            regime_shadow._assert_shadow_path(bad_path)
        with pytest.raises(ValueError, match="HMM_SHADOW_V4_FORBIDDEN_PATH"):
            regime_shadow._write_once_gcs_json(bucket, bad_path, {"ok": True})
        with pytest.raises(ValueError, match="HMM_SHADOW_V4_FORBIDDEN_PATH"):
            regime_shadow._read_gcs_json(bucket, bad_path)
    assert bucket.writes == []

    # Policy containing gate3_min_agreement or non-record_only gate3_mode must be rejected
    pol_with_g3 = {**_valid_policy(), "gate3_min_agreement": 0.90}
    assert regime_shadow._shadow_policy_enabled(pol_with_g3, ("v4d",)) is False
    pol_with_mode = {**_valid_policy(), "gate3_mode": "enforce"}
    assert regime_shadow._shadow_policy_enabled(pol_with_mode, ("v4d",)) is False


def test_regime_shadow_router_has_zero_serving_kv_d1_write_references():
    src = Path(regime_shadow.__file__).read_text(encoding="utf-8")
    for forbidden in (
        "push_optuna_result",
        "build_regime_evidence_pack",
        "routers.regime",
        "from routers import regime",
        "INSERT INTO",
        "UPDATE ",
        "DELETE FROM",
    ):
        assert forbidden not in src, f"Forbidden serving/write symbol in regime_shadow.py: {forbidden}"
