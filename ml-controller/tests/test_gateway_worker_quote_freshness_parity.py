"""Cross-language parity: gateway execution_snapshot_revalidator vs Worker authoritativeExecutionSnapshot.

SPEC (board#236) acceptance #1 & #3:
Worker (`worker/src/lib/authoritativeExecutionSnapshot.ts`) and gateway
(`ml-controller/services/execution_snapshot_revalidator.py`) must agree on the
exact same matrix of cases:
  - static (`quote_session_static_book`) vs `symbol_event` vs normal (`None`)
  - `odd_lot` vs `board_lot`
  - `buy` vs `sell`
  - `stream_heartbeat_age_ms` healthy / boundary / stale / missing / negative
  - future timestamps, prior TW date, stale confirmation, `confirmed_at < source_time`, invalid `session_epoch`
  - custom KV `execution_quote_max_age_ms` (`book`, `l5_board`, `l5_odd_lot`)
  - packets both WITH and WITHOUT top-level `execution_quote_max_age_ms` (PR-A before PR-B rollout)
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest


ROOT = Path(__file__).resolve().parents[2]
CONTROLLER_DIR = ROOT / "ml-controller"
WORKER_DIR = ROOT / "worker"
if str(CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(CONTROLLER_DIR))

from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots  # noqa: E402


# Intraday Taiwan trading timestamp: 2026-12-21 10:15:30.000+08:00
NOW = datetime(2026, 12, 21, 2, 15, 30, tzinfo=timezone.utc)
NOW_MS = int(NOW.timestamp() * 1000)

_TS_BRIDGE = """
import { readFileSync } from 'node:fs'
import * as rawMod from './src/lib/authoritativeExecutionSnapshot.ts'

const mod = rawMod.default ?? rawMod
const {
  resolveAuthoritativeBuyExecutionSnapshot,
  resolveAuthoritativeSellExecutionSnapshot,
} = mod

const payload = JSON.parse(readFileSync(0, 'utf-8'))
const out = {}
for (const c of payload.cases) {
  const resolver = c.side === 'buy'
    ? resolveAuthoritativeBuyExecutionSnapshot
    : resolveAuthoritativeSellExecutionSnapshot
  const res = resolver({
    limitPrice: c.limitPrice,
    lotType: c.lotType,
    nowMs: c.nowMs,
    maxAgeMs: c.limits.book,
    sourceMaxAgeMs: {
      boardLot: c.limits.l5_board,
      oddLot: c.limits.l5_odd_lot,
      oddLotConnectionAlive: c.limits.odd_lot_connection_alive,
      oddLotStaleBoardPriceMaxTicks: c.limits.odd_lot_stale_board_price_max_ticks,
    },
    observations: [c.observation],
  })
  out[c.id] = { status: res.status, reason: res.reason }
}
console.log(JSON.stringify(out))
"""


def _find_worker_node_modules() -> Path | None:
    direct = WORKER_DIR / "node_modules"
    if (direct / "tsx").is_dir():
        return direct
    # In a git worktree, worker/node_modules typically lives in the main worktree beside git common dir.
    try:
        common = subprocess.run(
            ["git", "rev-parse", "--git-common-dir"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        common_path = (ROOT / common).resolve()
        candidate = common_path.parent / "worker" / "node_modules"
        if (candidate / "tsx").is_dir():
            return candidate
    except Exception:
        pass
    return None


def _iso(offset_ms: int) -> str:
    return (NOW - timedelta(milliseconds=offset_ms)).isoformat()


DEFAULT_LIMITS = {
    "book": 1500,
    "l5_board": 3000,
    "l5_odd_lot": 600_000,
    "odd_lot_connection_alive": 60_000,
    "odd_lot_stale_board_price_max_ticks": 5,
}

PARITY_CASES: list[dict[str, Any]] = [
    # 1. Static odd-lot (12/21 stock 1216: 25s unchanged source_time, healthy heartbeat) -> READY
    {
        "id": "static_odd_lot_25s_healthy_hb_buy",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 350,
        "session_epoch": 7,
        "expected_ready": True,
    },
    {
        "id": "static_odd_lot_176s_hb_boundary_sell",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 1500,
        "source_age_ms": 176_000,
        "confirmed_age_ms": 1500,
        "stream_heartbeat_age_ms": 10_000,
        "session_epoch": 7,
        "expected_ready": True,
    },
    # 2. Static board-lot unchanged same-session book -> READY
    {
        "id": "static_board_lot_20s_healthy_hb_buy",
        "lot_type": "board_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 900,
        "source_age_ms": 20_000,
        "confirmed_age_ms": 900,
        "stream_heartbeat_age_ms": 500,
        "session_epoch": 7,
        "expected_ready": True,
    },
    # 3. Static book heartbeat stale / missing / negative -> BLOCKED
    {
        "id": "static_odd_lot_hb_45s_within_60s_ready",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 502_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 45_000,
        "session_epoch": 7,
        "expected_ready": True,
    },
    {
        "id": "static_odd_lot_over_600s_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 600_001,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_hb_stale",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 60_001,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_connection_alive_false_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "odd_lot_connection_alive": False,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_board_lot_hb_10001ms_stale_blocked",
        "lot_type": "board_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 20_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 10_001,
        "session_epoch": 7,
        "expected_ready": False,
    },
    # 3b. Stale odd-lot (>10s) board-lot trade price deviation guard (board#816 SPEC Supplement #2)
    {
        "id": "static_odd_lot_board_price_within_5_ticks_ready",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 300_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "board_trade_price": 99.5,  # 100.0 -> 99.5 is 5 ticks @ 0.1 below bid1=100.0 -> allowed at X=5
        "session_epoch": 7,
        "expected_ready": True,
    },
    {
        "id": "static_odd_lot_board_price_over_5_ticks_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 300_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "board_trade_price": 99.4,  # 100.0 -> 99.4 is 6 ticks @ 0.1 below bid1=100.0 -> blocked at X=5
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_hb_missing",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_board_lot_hb_negative",
        "lot_type": "board_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 20_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": -1,
        "session_epoch": 7,
        "expected_ready": False,
    },
    # 4. Static book future source_time, stale confirmed_at, confirmed_at < source_time, invalid session -> BLOCKED
    {
        "id": "static_odd_lot_future_source_time",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": -500,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_stale_confirmation_1501ms",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 1501,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_confirmed_before_source",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 500,
        "confirmed_age_ms": 800,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "static_odd_lot_invalid_session_epoch",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 0,
        "expected_ready": False,
    },
    # 5. symbol_event (exchange source time governed by l5_board / l5_odd_lot)
    {
        "id": "symbol_event_odd_lot_7700ms_default_ready",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "symbol_event",
        "quote_age_ms": 200,
        "source_age_ms": 7_700,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": True,
    },
    {
        "id": "symbol_event_odd_lot_7700ms_custom_5000_blocked",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "symbol_event",
        "quote_age_ms": 200,
        "source_age_ms": 7_700,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "limits": {"book": 1500, "l5_board": 3000, "l5_odd_lot": 5000},
        "expected_ready": False,
    },
    {
        "id": "symbol_event_board_lot_4000ms_default_3000_blocked",
        "lot_type": "board_lot",
        "side": "sell",
        "confirmation_mode": "symbol_event",
        "quote_age_ms": 200,
        "source_age_ms": 4_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "symbol_event_board_lot_4000ms_custom_5000_ready",
        "lot_type": "board_lot",
        "side": "sell",
        "confirmation_mode": "symbol_event",
        "quote_age_ms": 200,
        "source_age_ms": 4_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "limits": {"book": 1500, "l5_board": 5000, "l5_odd_lot": 10_000},
        "expected_ready": True,
    },
    # 6. Normal (unconfirmed) book governed strictly by book max_age_ms (1500ms)
    {
        "id": "normal_board_lot_1500ms_inclusive_ready",
        "lot_type": "board_lot",
        "side": "buy",
        "confirmation_mode": None,
        "quote_age_ms": 1500,
        "source_age_ms": 1500,
        "confirmed_age_ms": 1500,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": True,
    },
    {
        "id": "normal_board_lot_source_1501ms_blocked",
        "lot_type": "board_lot",
        "side": "buy",
        "confirmation_mode": None,
        "quote_age_ms": 200,
        "source_age_ms": 1501,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": False,
    },
    {
        "id": "normal_odd_lot_future_source_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": None,
        "quote_age_ms": 100,
        "source_age_ms": -100,
        "confirmed_age_ms": 100,
        "stream_heartbeat_age_ms": None,
        "session_epoch": 7,
        "expected_ready": False,
    },
    # 7. Pre-PR-B rollout compatibility (no top-level execution_quote_max_age_ms, signed snapshot max_age_ms=1500)
    {
        "id": "pre_prb_static_odd_lot_25s_ready",
        "lot_type": "odd_lot",
        "side": "buy",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 950,
        "source_age_ms": 25_000,
        "confirmed_age_ms": 950,
        "stream_heartbeat_age_ms": 300,
        "session_epoch": 7,
        "include_header": False,
        "expected_ready": True,
    },
]


def _run_gateway_case(case: dict[str, Any]) -> tuple[bool, list[str]]:
    limits = case.get("limits", DEFAULT_LIMITS)
    lot = case["lot_type"]
    side = case["side"]
    limit_price = 100.5 if side == "buy" else 100.0
    include_header = case.get("include_header", True)
    packet: dict[str, Any] = {
        "intent": {
            "symbol": "1216",
            "side": side,
            "limitPrice": limit_price,
            "requestedShares": 200 if lot == "odd_lot" else 1000,
            "orderLegs": [{"lotType": lot, "shares": 200 if lot == "odd_lot" else 1000}],
        },
        "execution_snapshots": {
            lot: {"lot_type": lot, "max_age_ms": limits["book"], "session_epoch": 7},
        },
    }
    if include_header:
        packet["execution_quote_max_age_ms"] = limits

    obs: dict[str, Any] = {
        "lot_type": lot,
        "quote_age_ms": case["quote_age_ms"],
        "bid_prices": [100.0],
        "ask_prices": [100.5],
        "bid_volumes": [50],
        "ask_volumes": [50],
        "source_time": _iso(case["source_age_ms"]),
        "received_at": _iso(case["confirmed_age_ms"]),
        "confirmed_at": _iso(case["confirmed_age_ms"]),
        "confirmation_mode": case["confirmation_mode"],
        "session_epoch": case["session_epoch"],
        "static_source_max_age_ms": limits["l5_odd_lot"] if lot == "odd_lot" else limits["l5_board"],
    }
    if case["stream_heartbeat_age_ms"] is not None:
        obs["stream_heartbeat_age_ms"] = case["stream_heartbeat_age_ms"]
    if "odd_lot_connection_alive" in case:
        obs["odd_lot_connection_alive"] = case["odd_lot_connection_alive"]
    if "board_trade_price" in case:
        obs["board_trade_price"] = case["board_trade_price"]

    class Resp:
        status_code = 200

        def json(self):
            return {"status": "ok", "data": {"1216": obs}}

    env = {"SHIOAJI_PROXY_URL": "https://hub.invalid", "PROXY_SERVICE_TOKEN": "tok"}
    res = revalidate_authoritative_snapshots(packet, env=env, post_fn=lambda *a, **kw: Resp(), now=NOW)
    return len(res["errors"]) == 0, res["errors"]


@pytest.fixture(scope="module")
def worker_ts_decisions() -> dict[str, dict[str, Any]]:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node not on PATH")
    node_modules = _find_worker_node_modules()
    if node_modules is None:
        pytest.skip("worker/node_modules/tsx not installed")
    tsx_loader = node_modules / "tsx" / "dist" / "loader.mjs"
    cases_payload = []
    for case in PARITY_CASES:
        limits = case.get("limits", DEFAULT_LIMITS)
        side = case["side"]
        obs: dict[str, Any] = {
            "source": "shioaji_hub",
            "lotType": case["lot_type"],
            "bid": 100.0,
            "ask": 100.5,
            "ageMs": case["quote_age_ms"],
            "sourceTime": _iso(case["source_age_ms"]),
            "receivedAt": _iso(case["confirmed_age_ms"]),
            "sessionEpoch": case["session_epoch"],
        }
        if case["confirmation_mode"] is not None:
            obs["confirmationMode"] = case["confirmation_mode"]
        if case["stream_heartbeat_age_ms"] is not None:
            obs["streamHeartbeatAgeMs"] = case["stream_heartbeat_age_ms"]
        if "odd_lot_connection_alive" in case:
            obs["oddLotConnectionAlive"] = case["odd_lot_connection_alive"]
        if "board_trade_price" in case:
            obs["boardTradePrice"] = case["board_trade_price"]
        cases_payload.append(
            {
                "id": case["id"],
                "side": side,
                "lotType": case["lot_type"],
                "limitPrice": 100.5 if side == "buy" else 100.0,
                "nowMs": NOW_MS,
                "limits": limits,
                "observation": obs,
            }
        )
    env = {**os.environ, "NODE_PATH": str(node_modules)}
    run = subprocess.run(
        [node, "--import", tsx_loader.as_uri(), "--input-type=module", "-e", _TS_BRIDGE],
        cwd=WORKER_DIR,
        env=env,
        input=json.dumps({"cases": cases_payload}),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
    )
    if run.returncode != 0:
        raise RuntimeError(f"Worker TS bridge failed:\n{run.stdout}\n{run.stderr}")
    return json.loads(run.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("case", PARITY_CASES, ids=[c["id"] for c in PARITY_CASES])
def test_gateway_matches_expected_decision(case: dict[str, Any]) -> None:
    ready, errors = _run_gateway_case(case)
    assert ready is case["expected_ready"], f"{case['id']}: errors={errors}"


@pytest.mark.parametrize("case", PARITY_CASES, ids=[c["id"] for c in PARITY_CASES])
def test_gateway_and_worker_ts_agree_on_identical_cases(
    case: dict[str, Any], worker_ts_decisions: dict[str, dict[str, Any]]
) -> None:
    gw_ready, gw_errors = _run_gateway_case(case)
    ts = worker_ts_decisions[case["id"]]
    ts_ready = ts["status"] == "ready"
    assert gw_ready is ts_ready, (
        f"parity mismatch on {case['id']}: gateway_ready={gw_ready} ({gw_errors}) "
        f"vs worker_ts={ts}"
    )
