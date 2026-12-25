from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_contract import (  # noqa: E402
    effective_order_value_cap,
    reduce_leg_state,
    resolve_execution_quote_max_age_ms,
    sign_packet,
    validate_execution_shadow_packet,
)


def test_sparse_authorized_order_uses_allocator_and_nav_cap_not_manual_fat_finger_cap() -> None:
    intent = {
        "riskContext": {
            "sizingAuthorization": {
                "owner": "sparse_allocator",
                "authorizedValue": 400_000,
                "portfolioValue": 2_000_000,
            },
        },
    }
    risk = {
        "order": {"maxSingleOrderValue": 300_000},
        "position": {"maxSingleNamePct": 0.25},
    }
    assert effective_order_value_cap(intent, risk) == 400_000

    intent["riskContext"]["sizingAuthorization"]["portfolioValue"] = 1_000_000
    assert effective_order_value_cap(intent, risk) == 250_000


def test_manual_order_keeps_absolute_fat_finger_cap() -> None:
    risk = {
        "order": {"maxSingleOrderValue": 300_000},
        "position": {"maxSingleNamePct": 0.25},
    }
    assert effective_order_value_cap({"riskContext": {}}, risk) == 300_000


def test_deal_before_order_callback_keeps_partial_fill() -> None:
    after_deal = reduce_leg_state(
        "SUBMITTING",
        "DEAL_CALLBACK",
        filled_shares=200,
        requested=1000,
    )
    assert after_deal == "PARTIALLY_FILLED"
    after_order = reduce_leg_state(after_deal, "ORDER_CALLBACK", callback_success=True)
    assert after_order == "PARTIALLY_FILLED"


def test_late_submit_unknown_cannot_downgrade_acknowledged_order() -> None:
    assert reduce_leg_state("ACKNOWLEDGED", "SUBMIT_UNKNOWN") == "ACKNOWLEDGED"


def test_full_fill_is_terminal_against_late_order_callback() -> None:
    filled = reduce_leg_state("UNKNOWN", "STATUS_RECONCILIATION", filled_shares=1000, requested=1000)
    assert filled == "FILLED"
    assert reduce_leg_state(filled, "ORDER_CALLBACK", callback_success=True) == "FILLED"


def test_resolve_quote_max_age_accepts_signed_packet_and_camel_aliases() -> None:
    limits, errors = resolve_execution_quote_max_age_ms(
        {"execution_quote_max_age_ms": {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000}},
        env={"LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS": "500"},
    )
    assert errors == []
    assert limits == {
        "book": 1500,
        "l5_board": 3000,
        "l5_odd_lot": 600_000,
        "odd_lot_connection_alive": 60_000,
        "odd_lot_stale_board_price_max_ticks": 5,
    }

    alias_limits, alias_errors = resolve_execution_quote_max_age_ms(
        {
            "execution_quote_max_age_ms": {
                "book": 1500,
                "l5Board": 3000,
                "l5OddLot": 600_000,
                "signal": 90_000,
                "oddLotConnectionAlive": 45_000,
                "oddLotStaleBoardPriceMaxTicks": 3,
            }
        },
    )
    assert alias_errors == []
    assert alias_limits == {
        "book": 1500,
        "l5_board": 3000,
        "l5_odd_lot": 600_000,
        "odd_lot_connection_alive": 45_000,
        "odd_lot_stale_board_price_max_ticks": 3,
    }


def test_resolve_quote_max_age_fails_closed_on_hard_cap_and_missing_sources() -> None:
    # No signed header, no snapshot max_age_ms, no env -> fail closed (no hardcoded default)
    limits, errors = resolve_execution_quote_max_age_ms({}, env={})
    assert limits is None
    assert errors == ["execution_quote_max_age_unavailable"]

    invalid_payloads = [
        None,
        "1500",
        {"book": 499, "l5_board": 3000, "l5_odd_lot": 600_000},      # below min 500
        {"book": 10_001, "l5_board": 12_000, "l5_odd_lot": 15_000}, # above hard cap 10_000
        {"book": 1500, "l5_board": 30_001, "l5_odd_lot": 600_000},   # l5_board above 30_000
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 1_800_001},   # l5_odd_lot above 1_800_000 (board#816)
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "oddLotConnectionAlive": 4_999},
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "odd_lot_connection_alive": 300_001},
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "oddLotConnectionAlive": 30_000, "odd_lot_connection_alive": 60_000},
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "oddLotStaleBoardPriceMaxTicks": 0},
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "odd_lot_stale_board_price_max_ticks": 21},
        {"book": 4000, "l5_board": 3000, "l5_odd_lot": 600_000},     # cross-field: book > l5_board
        {"book": 4000, "l5_board": 5000, "l5_odd_lot": 3000},        # cross-field: book > l5_odd_lot
        {"book": True, "l5_board": 3000, "l5_odd_lot": 600_000},     # bool rejected
        {"book": 1500, "l5_board": 3000, "l5_odd_lot": 600_000, "extra": 1},
        {"book": 1500, "l5_board": 3000, "l5Board": 4000, "l5_odd_lot": 600_000},
    ]
    for bad in invalid_payloads:
        bad_limits, bad_errors = resolve_execution_quote_max_age_ms(
            {"execution_quote_max_age_ms": bad},
            env={"LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS": "1500"},
        )
        assert bad_limits is None, bad
        assert bad_errors == ["execution_quote_max_age_invalid"], bad


def test_shadow_packet_accepts_both_with_and_without_signed_quote_max_age_at_1500ms() -> None:
    now = datetime(2026, 12, 21, 2, 15, tzinfo=timezone.utc)
    env = {
        "LIVE_EXECUTION_HMAC_SECRET": "shadow-secret",
        "LIVE_EXECUTION_SHADOW_SCOPE": "paper-parity-v1",
        "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
    }
    risk = {
        "system": {"killSwitch": False},
        "order": {
            "maxSingleOrderValue": 1_000_000,
            "maxDailyBuyOrders": 5,
            "maxDailySellOrders": 10,
            "maxPriceDeviationPct": 0.07,
        },
    }

    def build_packet(*, with_header: bool, age_ms: int = 900, snap_max_age: int | None = 1500) -> dict:
        snap: dict = {
            "schema_version": "authoritative_execution_snapshot_v2",
            "status": "ready",
            "lot_type": "odd_lot",
            "selected_source": "shioaji_hub",
            "age_ms": age_ms,
            "bid": 80.5,
            "ask": 80.6,
        }
        if snap_max_age is not None:
            snap["max_age_ms"] = snap_max_age
        pkt: dict = {
            "schema_version": "stockvision-execution-shadow-packet-v1",
            "idempotency_key": "shadow-1216-buy-20261221-001",
            "trade_date": "2026-12-21",
            "generated_at": now.isoformat(),
            "expires_at": (now + timedelta(seconds=3)).isoformat(),
            "shadow_scope": "paper-parity-v1",
            "controls": {
                "risk_checks_passed": True,
                "kill_switch_active": False,
                "market_session_open": True,
                "trading_day_confirmed": True,
                "market_phase": "continuous",
            },
            "intent": {
                "symbol": "1216",
                "side": "buy",
                "requestedShares": 200,
                "limitPrice": 80.6,
                "orderLegs": [{"lotType": "odd_lot", "shares": 200}],
            },
            "execution_snapshots": {"odd_lot": snap},
            "market_reference": {"reference_price": 80.5, "limit_up": 88.5, "limit_down": 72.5},
        }
        if with_header:
            pkt["execution_quote_max_age_ms"] = {"book": 1500, "l5_board": 3000, "l5_odd_lot": 10_000}
        return pkt

    live_cfg = {
        "schema_version": "live-config-v1",
        "mode": "paper",
        "capital_source": "broker_nav_authoritative_marks",
        "session": {"timezone": "Asia/Taipei", "continuous_open": "09:00", "continuous_close": "13:30",
                    "deferred_sell_release": "09:00"},
        "freshness": {"max_packet_age_seconds": 5, "max_broker_truth_age_seconds": 5},
        "pause": {"enabled": False, "daily_loss_pct": None, "cumulative_drawdown_pct": None},
    }
    prod_env_with_500 = {
        **env,
        "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
        "LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS": "5",
        "LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS": "500",
    }

    # 1. With signed header (PR-B): 900ms passes (<= 1500) even when prod env still has 500ms; 1501ms blocks.
    pkt_prb = build_packet(with_header=True, age_ms=900)
    assert validate_execution_shadow_packet(
        pkt_prb, signature=sign_packet(pkt_prb, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=prod_env_with_500, risk_config=risk, daily_side_order_count=0, live_config=live_cfg, now=now,
    ) == []
    pkt_stale = build_packet(with_header=True, age_ms=1501)
    assert "execution_snapshot_stale:odd_lot" in validate_execution_shadow_packet(
        pkt_stale, signature=sign_packet(pkt_stale, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=prod_env_with_500, risk_config=risk, daily_side_order_count=0, live_config=live_cfg, now=now,
    )

    # 2. Without signed header (pre-PR-B): uses signed snapshot max_age_ms=1500 even if env has 500.
    pkt_pre = build_packet(with_header=False, age_ms=900, snap_max_age=1500)
    assert validate_execution_shadow_packet(
        pkt_pre, signature=sign_packet(pkt_pre, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=prod_env_with_500, risk_config=risk, daily_side_order_count=0, live_config=live_cfg, now=now,
    ) == []

    # 3. Without signed header, without snapshot max_age_ms, without env -> fail closed!
    pkt_none = build_packet(with_header=False, age_ms=100, snap_max_age=None)
    assert "execution_quote_max_age_unavailable" in validate_execution_shadow_packet(
        pkt_none, signature=sign_packet(pkt_none, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=env, risk_config=risk, daily_side_order_count=0, live_config=live_cfg, now=now,
    )

    # 4. Header vs snapshot max_age_ms mismatch fails closed.
    pkt_mismatch = build_packet(with_header=True, age_ms=100, snap_max_age=2000)
    assert "execution_snapshot_max_age_mismatch:odd_lot" in validate_execution_shadow_packet(
        pkt_mismatch, signature=sign_packet(pkt_mismatch, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=env, risk_config=risk, daily_side_order_count=0, live_config=live_cfg, now=now,
    )


def test_extract_execution_quote_max_age_ms_enforces_single_owner_schema_and_bounds() -> None:
    from services.broker_execution_contract import extract_execution_quote_max_age_ms

    valid = {"position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 3000, "l5OddLot": 10_000, "signal": 90_000}}}
    assert extract_execution_quote_max_age_ms(valid) == {
        "book": 1500, "l5_board": 3000, "l5_odd_lot": 10_000, "signal": 90_000
    }
    for bad in (
        None,
        {},
        {"position": {}},
        {"position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 3000, "l5OddLot": 10_000}}},  # missing signal
        {"position": {"executionQuoteMaxAgeMs": {"book": 499, "l5Board": 3000, "l5OddLot": 10_000, "signal": 90_000}}},
        {"position": {"executionQuoteMaxAgeMs": {"book": 3500, "l5Board": 3000, "l5OddLot": 10_000, "signal": 90_000}}},
        {"position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 3000, "l5OddLot": 10_000, "signal": 90_000, "extra": 1}}},
    ):
        assert extract_execution_quote_max_age_ms(bad) is None
