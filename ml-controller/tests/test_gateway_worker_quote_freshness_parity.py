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

import importlib.util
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
    # 8. board#816 SPEC Supplement #4 (F2): >10s board-lot trade applies when newer than odd-lot book,
    # and does NOT override when older than odd-lot book.
    {
        "id": "f2_stale_odd_lot_300s_board_trade_12s_newer_deviates_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 300_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "board_trade_price": 90.0,
        "board_trade_age_ms": 12_000,
        "expected_ready": False,
    },
    {
        "id": "f2_stale_odd_lot_300s_board_trade_60s_newer_deviates_blocked",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 300_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "board_trade_price": 90.0,
        "board_trade_age_ms": 60_000,
        "expected_ready": False,
    },
    {
        "id": "f2_stale_odd_lot_20s_board_trade_60s_older_than_book_ready",
        "lot_type": "odd_lot",
        "side": "sell",
        "confirmation_mode": "quote_session_static_book",
        "quote_age_ms": 200,
        "source_age_ms": 20_000,
        "confirmed_age_ms": 200,
        "stream_heartbeat_age_ms": 200,
        "session_epoch": 7,
        "board_trade_price": 90.0,
        "board_trade_age_ms": 60_000,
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
    if "board_trade_age_ms" in case:
        obs["board_trade_source_time"] = _iso(case["board_trade_age_ms"])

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
        if "board_trade_age_ms" in case:
            obs["boardTradeSourceTime"] = _iso(case["board_trade_age_ms"])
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


_REAL_PROXY_STOP_LOSS_BRIDGE = """
import { readFileSync } from 'node:fs'
import * as rawExit from './src/lib/paperExitTasks.ts'
import * as rawFixture from './src/lib/l4NativeFixture.testSupport.ts'
import * as rawScope from './src/lib/paperExecutionScope.ts'
import * as rawRisk from './src/lib/riskConfig.testSupport.ts'

const { pollIntradayStopLoss } = rawExit.default ?? rawExit
const { l4NativeFixture } = rawFixture.default ?? rawFixture
const { withPaperExecutionScope } = rawScope.default ?? rawScope
const { RISK_CONFIG_FIXTURE } = rawRisk.default ?? rawRisk

const input = JSON.parse(readFileSync(0, 'utf-8'))
const results = {}

for (const sc of input.scenarios) {
  const f = l4NativeFixture()
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = sc.nowMs
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.ports.fetchFrozen = async (req, init) => {
    const url = String(req)
    const body = init?.body ? JSON.parse(String(init.body)) : {}
    if (url.endsWith('/orderbooks') && body.lot_type === 'odd_lot') {
      return Response.json(sc.oddOrderbooksBody, { status: sc.oddOrderbooksStatus })
    }
    if (url.endsWith('/orderbooks') && body.lot_type === 'board_lot') {
      return Response.json(sc.boardOrderbooksBody, { status: sc.boardOrderbooksStatus })
    }
    if (url.endsWith('/quotes')) {
      return Response.json(sc.quotesBody, { status: 200 })
    }
    if (url.endsWith('/snapshots')) {
      return Response.json(sc.snapshotsBody, { status: 200 })
    }
    return new Response('not seeded', { status: 404 })
  }
  if (sc.onlyOddPosition) {
    f.sqls.paper.exec(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES`
      + `(1,'6199','odd holding',244,${sc.costPrice},${sc.costPrice},'2026-12-21',${sc.stopPrice})`
    )
  } else {
    f.sqls.paper.exec(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES`
      + `(1,'6199','odd holding',244,${sc.costPrice},${sc.costPrice},'2026-12-21',${sc.stopPrice}),`
      + `(1,'2330','board holding',1000,100.0,100.0,'2026-12-21',90.0)`
    )
  }
  const risk = { halt: false, forceLiquidate: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 }
  try {
    const poll = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))).result
    const sells = f.sqls.paper.prepare("SELECT symbol, shares, price, note FROM paper_orders WHERE symbol='6199' AND side='sell'").all()
    const events = f.sqls.paper.prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='6199'").all()
    const p9Row = f.sqls.paper.prepare('SELECT trade_date, last_nav, peak_nav FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date=?').get(sc.tradeDate)
    results[sc.id] = {
      poll,
      sells,
      events,
      p9Row: p9Row ?? null,
      p9Kv: Boolean(f.kvs.get(`risk:p9:1:${sc.tradeDate}`)),
    }
  } finally {
    f.close()
  }
}

console.log(JSON.stringify(results))
"""


def _load_real_proxy():
    path = ROOT / "shioaji-proxy" / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_real_e2e_card816", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_card816_real_proxy_handlers_into_worker_poll_intraday_stop_loss() -> None:
    """Real shioaji-proxy/main.py handler responses (batch_orderbooks, batch_quotes, batch_snapshots)
    fed directly into real Worker pollIntradayStopLoss (2 positions, P9/NAV verification) for:
      - F1 (SPEC Supplement #3): 3s & 8s board-lot trade x all 4 odd-lot 503 modes (deviates >5 ticks,
        >600s, connection dead, one-sided book), with REAL empty /quotes & /snapshots!
      - F2 (SPEC Supplement #4): 12s (cost 44.1 & cost 43), 60s, and 60s-older-than-20s-book!
    """
    node = shutil.which("node")
    if node is None:
        pytest.skip("node not on PATH")
    node_modules = _find_worker_node_modules()
    if node_modules is None:
        pytest.skip("worker/node_modules/tsx not installed")
    tsx_loader = node_modules / "tsx" / "dist" / "loader.mjs"

    def build_real_proxy_scenario(
        *,
        sc_id: str,
        board_age_s: int,
        odd_age_s: int,
        board_price: float,
        cost_price: float,
        stop_price: float,
        heartbeat_age_s: int = 0,
        one_sided: bool = False,
        disconnect: bool = False,
        only_odd_position: bool = False,
    ) -> dict[str, Any]:
        proxy = _load_real_proxy()
        now_tw = datetime(2026, 12, 24, 10, 30, 0, tzinfo=proxy.TW_TZ)
        proxy.get_tw_now = lambda: now_tw
        proxy.api = object()
        proxy.connected = not disconnect
        proxy._quote_session_up = not disconnect
        proxy._process_poisoned = False
        proxy._session_epoch = 21
        proxy.watch_orderbook_symbols = lambda symbols, **_kw: list(symbols)
        proxy.orderbook_refresh_wait_seconds = lambda: 0.01
        proxy.recover_orderbook_symbol_async = lambda *_a, **_kw: None

        proxy.odd_bidask_subscribed.add("6199")
        proxy.bidask_subscribed.add("2330")
        odd_ts = (now_tw - timedelta(seconds=odd_age_s)).isoformat()
        odd_book = {
            "symbol": "6199",
            "bid_prices": [] if one_sided else [44.20, 44.15, 44.10, 44.05, 44.00],
            "bid_volumes": [] if one_sided else [300, 300, 300, 300, 300],
            "ask_prices": [44.40, 44.45, 44.50, 44.55, 44.60],
            "ask_volumes": [300, 300, 300, 300, 300],
            "price": 44.30,
            "timestamp": odd_ts,
            "updated_at": odd_ts,
            "confirmed_at": odd_ts,
            "intraday_odd": True,
            "lot_type": "odd_lot",
            "session_epoch": 21,
        }
        proxy.last_odd_bidasks["6199"] = odd_book
        board_tick_ts = (now_tw - timedelta(seconds=board_age_s)).isoformat()
        proxy.last_trade_ticks["6199"] = {
            "symbol": "6199",
            "price": board_price,
            "timestamp": board_tick_ts,
            "updated_at": board_tick_ts,
            "session_epoch": 21,
        }
        hb_ts = (now_tw - timedelta(seconds=heartbeat_age_s)).isoformat()
        proxy.last_ticks["0050"] = {
            "symbol": "0050",
            "price": 195.0,
            "timestamp": hb_ts,
            "updated_at": hb_ts,
            "session_epoch": 21,
        }
        # Capture real proxy odd-lot /orderbooks response (200 or FastAPI 503 {detail: ...}).
        try:
            odd_body = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["6199"], lot_type="odd_lot"))
            odd_status = 200
        except proxy.HTTPException as exc:
            odd_status = exc.status_code
            odd_body = {"detail": exc.detail}

        # Capture real proxy /quotes and /snapshots responses for 6199 (must be empty when board_age_s > 1.5s!).
        quotes_body = proxy.batch_quotes(proxy.BatchRequest(symbols=["6199"]))
        snapshots_body = proxy.batch_snapshots(proxy.BatchRequest(symbols=["6199"]))
        if board_age_s >= 3:
            assert quotes_body["data"] == {}, f"{sc_id}: real proxy /quotes must be empty at {board_age_s}s"
            assert snapshots_body["data"] == {}, f"{sc_id}: real proxy /snapshots must be empty at {board_age_s}s"

        # Second position (2330 board-lot) healthy 200 OK from real proxy (with connected=True).
        proxy.connected = True
        proxy._quote_session_up = True
        now_iso = now_tw.isoformat()
        proxy.last_bidasks["2330"] = {
            "symbol": "2330",
            "bid_prices": [99.5, 99.0, 98.5, 98.0, 97.5],
            "bid_volumes": [50, 50, 50, 50, 50],
            "ask_prices": [100.0, 100.5, 101.0, 101.5, 102.0],
            "ask_volumes": [50, 50, 50, 50, 50],
            "price": 100.0,
            "timestamp": now_iso,
            "updated_at": now_iso,
            "confirmed_at": now_iso,
            "intraday_odd": False,
            "lot_type": "board_lot",
            "session_epoch": 21,
        }
        board_body = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["2330"], lot_type="board_lot"))

        return {
            "id": sc_id,
            "tradeDate": "2026-12-24",
            "nowMs": int(now_tw.timestamp() * 1000),
            "costPrice": cost_price,
            "stopPrice": stop_price,
            "onlyOddPosition": only_odd_position,
            "oddOrderbooksStatus": odd_status,
            "oddOrderbooksBody": odd_body,
            "boardOrderbooksStatus": 200,
            "boardOrderbooksBody": board_body,
            "quotesBody": quotes_body,
            "snapshotsBody": snapshots_body,
        }

    scenarios = [
        # F1: 3s & 8s x all 4 odd-lot 503 modes
        build_real_proxy_scenario(sc_id="f1_deviates_3s", board_age_s=3, odd_age_s=300, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f1_deviates_8s", board_age_s=8, odd_age_s=300, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f1_over600s_3s", board_age_s=3, odd_age_s=601, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f1_over600s_8s", board_age_s=8, odd_age_s=601, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f1_dead_hb_3s", board_age_s=3, odd_age_s=90, board_price=40.0, cost_price=44.1, stop_price=42.0, heartbeat_age_s=65),
        build_real_proxy_scenario(sc_id="f1_dead_disc_8s", board_age_s=8, odd_age_s=90, board_price=40.0, cost_price=44.1, stop_price=42.0, disconnect=True),
        build_real_proxy_scenario(sc_id="f1_all_dead_only_odd_disc", board_age_s=8, odd_age_s=90, board_price=40.0, cost_price=44.1, stop_price=42.0, disconnect=True, only_odd_position=True),
        build_real_proxy_scenario(sc_id="f1_onesided_3s", board_age_s=3, odd_age_s=1, board_price=40.0, cost_price=44.1, stop_price=42.0, one_sided=True),
        build_real_proxy_scenario(sc_id="f1_onesided_8s", board_age_s=8, odd_age_s=30, board_price=40.0, cost_price=44.1, stop_price=42.0, one_sided=True),
        # F2: 12s (cost 44.1 & cost 43), 60s, and 60s-older-than-20s-book
        build_real_proxy_scenario(sc_id="f2_12s_cost44_1", board_age_s=12, odd_age_s=300, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f2_12s_cost43_no_fake_tp1", board_age_s=12, odd_age_s=300, board_price=40.0, cost_price=43.0, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f2_60s_newer_than_300s", board_age_s=60, odd_age_s=300, board_price=40.0, cost_price=44.1, stop_price=42.0),
        build_real_proxy_scenario(sc_id="f2_60s_older_than_20s_book", board_age_s=60, odd_age_s=20, board_price=40.0, cost_price=44.1, stop_price=42.0),
    ]

    env = {**os.environ, "NODE_PATH": str(node_modules)}
    run = subprocess.run(
        [node, "--import", tsx_loader.as_uri(), "--input-type=module", "-e", _REAL_PROXY_STOP_LOSS_BRIDGE],
        cwd=WORKER_DIR,
        env=env,
        input=json.dumps({"scenarios": scenarios}),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
    )
    if run.returncode != 0:
        raise RuntimeError(f"Real proxy->Worker stop-loss bridge failed:\n{run.stdout}\n{run.stderr}")
    out = json.loads(run.stdout.strip().splitlines()[-1])

    expected_nav_at_40 = 1_000_000 + 244 * 40.0 + 1000 * 100.0
    # Alive-connection 503 scenarios (only odd-lot book stale / deviates / one-sided): status='ok', no unavailable event.
    for sc_id in (
        "f1_deviates_3s", "f1_deviates_8s",
        "f1_over600s_3s", "f1_over600s_8s",
        "f1_onesided_3s", "f1_onesided_8s",
        "f2_12s_cost44_1", "f2_12s_cost43_no_fake_tp1", "f2_60s_newer_than_300s",
    ):
        res = out[sc_id]
        assert res["poll"] == {"status": "ok", "positions": 2, "quoted": 2, "missing_symbols": []}, f"{sc_id}: {res['poll']}"
        assert res["sells"] == [], f"{sc_id}: MUST NOT fill against blocked odd-lot book: {res['sells']}"
        assert any(
            e["status"] == "pending" and e["reason"] == "tw_equity_odd_lot_book_required" and "停損" in str(e["detail_json"])
            for e in res["events"]
        ), f"{sc_id}: MUST record stop-loss pending waiting for book: {res['events']}"
        assert not any(e["reason"] == "holding_authoritative_market_data_unavailable" for e in res["events"]), f"{sc_id}: {res['events']}"
        assert not any("停利" in str(e["detail_json"]) for e in res["events"]), f"{sc_id}: MUST NEVER trigger fake TP1: {res['events']}"
        assert res["p9Row"] is not None and res["p9Row"]["last_nav"] == expected_nav_at_40, f"{sc_id}: P9 NAV mismatch: {res['p9Row']}"
        assert res["p9Kv"] is True, f"{sc_id}: P9 KV must be written"

    # Dead-connection 503 scenarios (CR r3 F1): MUST report partial + missing_symbols + unavailable event,
    # while STILL evaluating stop-loss & P9/NAV (0 sells, no fake TP1)!
    for sc_id in ("f1_dead_hb_3s", "f1_dead_disc_8s"):
        res = out[sc_id]
        assert res["poll"] == {"status": "partial", "positions": 2, "quoted": 1, "missing_symbols": ["6199"]}, f"{sc_id}: {res['poll']}"
        assert res["sells"] == [], f"{sc_id}: MUST NOT fill on dead connection: {res['sells']}"
        assert any(
            e["status"] == "pending" and e["reason"] == "tw_equity_odd_lot_book_required" and "停損" in str(e["detail_json"])
            for e in res["events"]
        ), f"{sc_id}: MUST STILL evaluate stop-loss on dead connection: {res['events']}"
        assert any(
            e["reason"] == "holding_authoritative_market_data_unavailable"
            for e in res["events"]
        ), f"{sc_id}: dead connection MUST emit holding_authoritative_market_data_unavailable: {res['events']}"
        assert not any("停利" in str(e["detail_json"]) for e in res["events"]), f"{sc_id}: MUST NEVER trigger fake TP1: {res['events']}"
        assert res["p9Row"] is not None and res["p9Row"]["last_nav"] == expected_nav_at_40, f"{sc_id}: P9 NAV mismatch: {res['p9Row']}"
        assert res["p9Kv"] is True, f"{sc_id}: P9 KV must be written"

    # All-positions-dead-connection scenario (CR r3 F1 L1290 guard): MUST NOT early-return before stop-loss & P9/NAV!
    all_dead = out["f1_all_dead_only_odd_disc"]
    assert all_dead["poll"] == {"status": "partial", "positions": 1, "quoted": 0, "missing_symbols": ["6199"]}, f"all_dead: {all_dead['poll']}"
    assert all_dead["sells"] == []
    assert any(
        e["status"] == "pending" and e["reason"] == "tw_equity_odd_lot_book_required" and "停損" in str(e["detail_json"])
        for e in all_dead["events"]
    ), f"all_dead MUST STILL evaluate stop-loss: {all_dead['events']}"
    assert any(
        e["reason"] == "holding_authoritative_market_data_unavailable"
        for e in all_dead["events"]
    ), f"all_dead MUST emit holding_authoritative_market_data_unavailable: {all_dead['events']}"
    assert all_dead["p9Row"] is not None and all_dead["p9Row"]["last_nav"] == 1_000_000 + 244 * 40.0
    assert all_dead["p9Kv"] is True

    # When 60s board-lot trade is OLDER than 20s odd-lot book (44.20/44.40, mid 44.30), fresher book is NOT overridden!
    older = out["f2_60s_older_than_20s_book"]
    assert older["poll"] == {"status": "ok", "positions": 2, "quoted": 2, "missing_symbols": []}
    assert older["sells"] == []
    assert not any("停損" in str(e["detail_json"]) for e in older["events"]), f"fresher 20s odd-lot book must not be overridden by 60s board trade: {older['events']}"
    assert older["p9Row"] is not None and older["p9Row"]["last_nav"] == 1_000_000 + 244 * 44.3 + 1000 * 100.0


def test_worker_ts_signed_shadow_packet_accepted_by_python_gateway_contract() -> None:
    """board#236 PR-B wire parity: Worker TS buildExecutionShadowPacket + signExecutionPacket
    must pass Python gateway validate_execution_shadow_packet and resolve_execution_quote_max_age_ms."""
    from services.broker_execution_contract import (
        resolve_execution_quote_max_age_ms,
        validate_execution_shadow_packet,
    )

    node = shutil.which("node")
    if node is None:
        pytest.skip("node not on PATH")
    node_modules = _find_worker_node_modules()
    if node_modules is None:
        pytest.skip("worker/node_modules/tsx not installed")
    tsx_loader = node_modules / "tsx" / "dist" / "loader.mjs"
    script = """
import * as rawSnap from './src/lib/authoritativeExecutionSnapshot.ts'
import * as rawIntent from './src/lib/stockvisionOrderIntent.ts'
import * as rawClient from './src/lib/liveExecutionGatewayClient.ts'
const { resolveAuthoritativeBuyExecutionSnapshot } = rawSnap.default ?? rawSnap
const { buildStockVisionOrderIntent } = rawIntent.default ?? rawIntent
const { buildExecutionShadowPacket, signExecutionPacket } = rawClient.default ?? rawClient

const quoteMaxAgeMs = {
  book: 1500,
  l5Board: 3000,
  l5OddLot: 600000,
  signal: 90000,
  oddLotConnectionAlive: 60000,
  oddLotStaleBoardPriceMaxTicks: 5,
}
const nowMs = Date.parse('2026-12-21T02:15:00.000Z')
const intent = buildStockVisionOrderIntent({
  accountId: 1,
  tradeDate: '2026-12-21',
  pending: { symbol: '1216', confidence: 0.9, risk_pct: 0.01 },
  limitPrice: 80.6,
  currentPrice: 80.6,
  budget: 40300,
  shares: 500,
  quote: { bestBid: 80.5, bestAsk: 80.6, source: 'shioaji_hub', quoteAgeMs: 900 },
  adaptivePolicy: { maxEntryChasePct: 0.006 },
})
const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
  limitPrice: 80.6,
  lotType: 'odd_lot',
  maxAgeMs: quoteMaxAgeMs.book,
  nowMs,
  sourceMaxAgeMs: {
    boardLot: quoteMaxAgeMs.l5Board,
    oddLot: quoteMaxAgeMs.l5OddLot,
    oddLotConnectionAlive: quoteMaxAgeMs.oddLotConnectionAlive,
    oddLotStaleBoardPriceMaxTicks: quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
  },
  observations: [{
    source: 'shioaji_hub',
    lotType: 'odd_lot',
    bid: 80.5,
    ask: 80.6,
    bidVolume: 1000,
    askVolume: 800,
    ageMs: 900,
    sessionEpoch: 7,
    confirmationMode: 'quote_session_static_book',
    streamHeartbeatAgeMs: 400,
    sourceTime: '2026-12-21T02:14:35.000Z',
    receivedAt: '2026-12-21T02:14:59.100Z',
  }],
})
const packet = buildExecutionShadowPacket({
  intent,
  idempotencyKey: 'shadow-1216-buy-20261221-wire-001',
  shadowScope: 'paper-parity-v1',
  snapshots: { odd_lot: snapshot },
  quoteMaxAgeMs,
  marketReference: { referencePrice: 80.0, limitUp: 88.0, limitDown: 72.0 },
  controls: {
    riskChecksPassed: true,
    killSwitchActive: false,
    marketSessionOpen: true,
    tradingDayConfirmed: true,
    marketPhase: 'continuous',
  },
  generatedAt: new Date(nowMs),
  ttlMs: 3000,
})
const signature = await signExecutionPacket(packet, 'wire-parity-secret')
console.log(JSON.stringify({ packet, signature }))
"""
    run = subprocess.run(
        [node, "--import", tsx_loader.as_uri(), "--input-type=module", "-e", script],
        cwd=WORKER_DIR,
        env={**os.environ, "NODE_PATH": str(node_modules)},
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
    )
    assert run.returncode == 0, f"Worker TS packet bridge failed:\n{run.stdout}\n{run.stderr}"
    built = json.loads(run.stdout.strip().splitlines()[-1])
    packet = built["packet"]
    signature = built["signature"]

    limits, limit_errors = resolve_execution_quote_max_age_ms(packet, env={})
    assert limit_errors == []
    assert limits == {
        "book": 1500,
        "l5_board": 3000,
        "l5_odd_lot": 600_000,
        "odd_lot_connection_alive": 60_000,
        "odd_lot_stale_board_price_max_ticks": 5,
    }
    errors = validate_execution_shadow_packet(
        packet,
        signature=signature,
        env={
            "LIVE_EXECUTION_HMAC_SECRET": "wire-parity-secret",
            "LIVE_EXECUTION_SHADOW_SCOPE": "paper-parity-v1",
            "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
        },
        risk_config={
            "system": {"killSwitch": False},
            "order": {
                "maxSingleOrderValue": 300_000,
                "maxDailyBuyOrders": 5,
                "maxDailySellOrders": 10,
                "maxPriceDeviationPct": 0.07,
            },
        },
        daily_side_order_count=0,
        now=datetime(2026, 12, 21, 2, 15, 1, tzinfo=timezone.utc),
    )
    assert errors == [], f"Python gateway rejected Worker TS signed packet: {errors}"
