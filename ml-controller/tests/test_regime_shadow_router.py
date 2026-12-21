"""Unit tests for `ml-controller/routers/regime_shadow.py` (board#733 T5)."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path

from fastapi import HTTPException
from google.api_core.exceptions import NotFound, PreconditionFailed
import pytest

from routers import regime_shadow
from services.hmm_input_contract import SOURCE, checksum, shadow_contract_hash

NOW = datetime(2026, 12, 29, 12, 20, tzinfo=timezone.utc)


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


def _make_market(n: int = 80, start: str = "2020-05-04"):
    d0 = date.fromisoformat(start)
    dates = [(d0 + timedelta(days=i)).isoformat() for i in range(n)]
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


def test_non_trading_day_skips_with_zero_writes():
    dates, _, client = _make_market(70)
    bucket = FakeBucket()
    res = asyncio.run(
        regime_shadow.run_shadow_v4(
            "2099-12-31",
            market_client=client,
            bucket=bucket,
            clock=lambda: NOW,
            min_sessions=70,
        )
    )
    assert res["status"] == "skipped_non_trading_day"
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
            clock=lambda: NOW,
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
            clock=lambda: NOW + timedelta(minutes=5),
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
                clock=lambda: NOW,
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
            clock=lambda: NOW + timedelta(days=1),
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
