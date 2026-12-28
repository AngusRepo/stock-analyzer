from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_contract import sign_packet  # noqa: E402
from services.finlab_execution_shadow_service import run_finlab_execution_shadow  # noqa: E402


NOW = datetime(2026, 7, 13, 1, 1, tzinfo=timezone.utc)


class ReadOnlyRepo:
    def __init__(self) -> None:
        self.daily_reads = 0

    def daily_side_order_count(self, trade_date: str, side: str) -> int:
        self.daily_reads += 1
        return 0


class BrokerGateway:
    def __init__(self) -> None:
        self.truth_reads = 0
        self.submit_calls = 0

    def revalidate_broker_truth(self, *, symbol: str):
        self.truth_reads += 1
        return {"account_match": True, "available_cash": 2_000_000, "position_shares": 5000}

    def submit_leg(self, **kwargs):
        self.submit_calls += 1
        raise AssertionError("shadow must never submit")


def _env(*, broker_read: bool = False) -> dict[str, str]:
    return {
        "LIVE_EXECUTION_SHADOW_ENABLED": "1",
        "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "1" if broker_read else "0",
        "LIVE_EXECUTION_SHADOW_SCOPE": "paper-parity-v1",
        "LIVE_EXECUTION_HMAC_SECRET": "shadow-secret",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
        "LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS": "500",
    }


def _risk() -> dict:
    return {
        "system": {"killSwitch": False},
        "order": {
            "maxSingleOrderValue": 1_000_000,
            "maxDailyBuyOrders": 5,
            "maxDailySellOrders": 10,
            "maxPriceDeviationPct": 0.07,
        },
    }


def _live_config(mode: str = "paper") -> dict:
    return {
        "schema_version": "live-config-v1",
        "mode": mode,
        "capital_source": "broker_nav_authoritative_marks",
        "session": {"timezone": "Asia/Taipei", "continuous_open": "09:00", "continuous_close": "13:30",
                    "deferred_sell_release": "09:00"},
        "freshness": {"max_packet_age_seconds": 5, "max_broker_truth_age_seconds": 5},
        "pause": {"enabled": False, "daily_loss_pct": None, "cumulative_drawdown_pct": None},
    }


def _fees() -> dict:
    return {"commission": 0.001425, "tax": 0.003, "dayTradeTax": 0.0015, "minCommission": 20}


def _packet() -> dict:
    return {
        "schema_version": "stockvision-execution-shadow-packet-v1",
        "idempotency_key": "shadow-4953-sell-20260713-001",
        "trade_date": "2026-07-13",
        "generated_at": NOW.isoformat(),
        "expires_at": (NOW + timedelta(seconds=3)).isoformat(),
        "shadow_scope": "paper-parity-v1",
        "controls": {
            "risk_checks_passed": True,
            "kill_switch_active": False,
            "market_session_open": True,
            "trading_day_confirmed": True,
            "market_phase": "continuous",
        },
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1",
            "accountId": 1,
            "tradeDate": "2026-07-13",
            "symbol": "4953",
            "side": "sell",
            "liveSubmitRequested": False,
            "requestedShares": 1200,
            "limitPrice": 142,
            "minPrice": 142,
            "maxPrice": 142,
            "orderLegs": [
                {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1, "oddLot": False},
                {"lotType": "odd_lot", "shares": 200, "finlabQuantity": 200, "oddLot": True},
            ],
        },
        "execution_quote_max_age_ms": {
            "book": 1500,
            "l5_board": 3000,
            "l5_odd_lot": 10_000,
        },
        "execution_snapshots": {
            lot: {
                "schema_version": "authoritative_execution_snapshot_v1",
                "status": "ready",
                "lot_type": lot,
                "selected_source": "shioaji_hub",
                "max_age_ms": 1500,
                "age_ms": 100,
                "bid": 142.5,
                "ask": 143.0,
            }
            for lot in ("board_lot", "odd_lot")
        },
        "market_reference": {"reference_price": 142, "limit_up": 156, "limit_down": 128},
    }


def _run(packet: dict, *, broker_read: bool = False, gateway=None, live_config=_live_config, fees=_fees,
         snapshot_revalidator=None):
    env = _env(broker_read=broker_read)
    return run_finlab_execution_shadow(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=env,
        repository=ReadOnlyRepo(),  # type: ignore[arg-type]
        gateway=gateway,
        risk_loader=_risk,
        live_config_loader=live_config,
        fees_loader=fees,
        snapshot_revalidator=snapshot_revalidator
        or (lambda _: {"errors": [], "observations": {"board_lot": {}, "odd_lot": {}}}),
        now=NOW,
    )


def test_market_shadow_is_partial_without_broker_login_or_ledger_mutation() -> None:
    gateway = BrokerGateway()
    result = _run(_packet(), gateway=gateway)
    assert result["status"] == "partial"
    assert result["reason"] == "broker_truth_shadow_disabled"
    assert result["ledger_mutation"] is False
    assert result["can_submit_real_order"] is False
    assert gateway.truth_reads == 0
    assert gateway.submit_calls == 0


def test_read_only_broker_shadow_can_pass_but_never_submit() -> None:
    gateway = BrokerGateway()
    result = _run(_packet(), broker_read=True, gateway=gateway)
    assert result["status"] == "pass"
    assert result["broker_login_used"] is True
    assert result["can_submit_real_order"] is False
    assert gateway.truth_reads == 1
    assert gateway.submit_calls == 0


def test_lot_type_mismatch_fails_closed() -> None:
    packet = _packet()
    packet["execution_snapshots"]["odd_lot"]["lot_type"] = "board_lot"
    result = _run(packet)
    assert result["status"] == "blocked"
    assert "execution_snapshot_lot_type_mismatch:odd_lot" in result["blocked_reasons"]


def test_shadow_disabled_stops_before_control_plane() -> None:
    result = run_finlab_execution_shadow(packet=_packet(), signature="bad", env={"LIVE_EXECUTION_SHADOW_ENABLED": "0"})
    assert result["reason"] == "execution_shadow_disabled"


def test_1221_1216_four_odd_lot_static_book_replays_transition_from_blocked_to_partial() -> None:
    """SPEC acceptance #2: 12/21 stock 1216 (4 odd-lot orders with 24-26s static source_time) -> partial."""
    from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots

    replay_now = datetime(2026, 12, 21, 2, 15, 30, tzinfo=timezone.utc)
    env = {
        "LIVE_EXECUTION_SHADOW_ENABLED": "1",
        "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "0",
        "LIVE_EXECUTION_SHADOW_SCOPE": "paper-parity-v1",
        "LIVE_EXECUTION_HMAC_SECRET": "shadow-secret",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
        "SHIOAJI_PROXY_URL": "https://hub.invalid",
        "PROXY_SERVICE_TOKEN": "test-token",
    }

    for idx, (source_age_ms, quote_age_ms, heartbeat_ms, with_header) in enumerate(
        [
            (24_100, 120, 280, False),  # pre-PR-B packet (signed snapshot max_age_ms=1500)
            (24_800, 820, 410, False),  # pre-PR-B packet with 820ms > old 500ms cap
            (25_400, 310, 620, True),   # PR-B packet with signed execution_quote_max_age_ms
            (26_000, 1150, 950, True),  # PR-B packet with 1150ms <= 1500ms
        ],
        start=1,
    ):
        pkt = {
            "schema_version": "stockvision-execution-shadow-packet-v1",
            "idempotency_key": f"shadow-1216-buy-20261221-00{idx}",
            "trade_date": "2026-12-21",
            "generated_at": replay_now.isoformat(),
            "expires_at": (replay_now + timedelta(seconds=3)).isoformat(),
            "shadow_scope": "paper-parity-v1",
            "controls": {
                "risk_checks_passed": True,
                "kill_switch_active": False,
                "market_session_open": True,
                "trading_day_confirmed": True,
                "market_phase": "continuous",
            },
            "intent": {
                "schemaVersion": "stockvision-order-intent-v1",
                "accountId": 1,
                "tradeDate": "2026-12-21",
                "symbol": "1216",
                "side": "buy",
                "liveSubmitRequested": False,
                "requestedShares": 200,
                "limitPrice": 80.6,
                "minPrice": 80.6,
                "maxPrice": 80.6,
                "orderLegs": [{"lotType": "odd_lot", "shares": 200, "finlabQuantity": 200, "oddLot": True}],
            },
            "execution_snapshots": {
                "odd_lot": {
                    "schema_version": "authoritative_execution_snapshot_v2",
                    "status": "ready",
                    "lot_type": "odd_lot",
                    "selected_source": "shioaji_hub",
                    "max_age_ms": 1500,
                    "age_ms": quote_age_ms,
                    "session_epoch": 3,
                    "bid": 80.5,
                    "ask": 80.6,
                }
            },
            "market_reference": {"reference_price": 80.5, "limit_up": 88.5, "limit_down": 72.5},
        }
        if with_header:
            pkt["execution_quote_max_age_ms"] = {
                "book": 1500,
                "l5_board": 3000,
                "l5_odd_lot": 600_000,
                "odd_lot_connection_alive": 60_000,
                "odd_lot_stale_board_price_max_ticks": 5,
            }

        class HubResp:
            status_code = 200

            def json(self):
                return {
                    "status": "ok",
                    "data": {
                        "1216": {
                            "lot_type": "odd_lot",
                            "quote_age_ms": quote_age_ms,
                            "bid_prices": [80.5],
                            "ask_prices": [80.6],
                            "bid_volumes": [150],
                            "ask_volumes": [300],
                            "source_time": (replay_now - timedelta(milliseconds=source_age_ms)).isoformat(),
                            "received_at": (replay_now - timedelta(milliseconds=source_age_ms)).isoformat(),
                            "confirmed_at": (replay_now - timedelta(milliseconds=quote_age_ms)).isoformat(),
                            "confirmation_mode": "quote_session_static_book",
                            "stream_heartbeat_age_ms": heartbeat_ms,
                            "static_source_max_age_ms": 600_000,
                            "session_epoch": 3,
                        }
                    },
                }

        result = run_finlab_execution_shadow(
            packet=pkt,
            signature=sign_packet(pkt, env["LIVE_EXECUTION_HMAC_SECRET"]),
            env=env,
            repository=ReadOnlyRepo(),  # type: ignore[arg-type]
            gateway=BrokerGateway(),
            risk_loader=_risk,
            live_config_loader=lambda: _live_config(),
            fees_loader=_fees,
            snapshot_revalidator=lambda p: revalidate_authoritative_snapshots(
                p, env=env, post_fn=lambda *a, **kw: HubResp(), now=replay_now
            ),
            now=replay_now,
        )
        assert result["status"] == "partial", (idx, result)
        assert result["reason"] == "broker_truth_shadow_disabled", (idx, result)
        assert result["market_risk_snapshot_passed"] is True
        assert result["hub_observations"]["odd_lot"]["stream_heartbeat_age_ms"] == heartbeat_ms


# --- trading:live_config / trading:config.fees (plan §4.5, D-5) ---

def test_shadow_runs_in_paper_mode_but_needs_a_valid_live_config() -> None:
    assert _run(_packet())["status"] == "partial"  # mode 'paper' is fine for a non-mutating shadow
    result = _run(_packet(), live_config=lambda: None)
    assert result["status"] == "blocked" and "live_config_unavailable" in result["blocked_reasons"]


def test_shadow_session_and_freshness_come_from_live_config() -> None:
    config = _live_config()
    config["session"] = {**config["session"], "continuous_close": "09:00", "deferred_sell_release": "09:00"}
    result = _run(_packet(), live_config=lambda: config)  # NOW is 09:01 Taiwan time
    assert "runtime_market_session_closed" in result["blocked_reasons"]
    config = _live_config()
    config["freshness"] = {**config["freshness"], "max_packet_age_seconds": 1}
    old_pkt = _packet()
    old_pkt["generated_at"] = (NOW - timedelta(seconds=3)).isoformat()
    result = _run(old_pkt, live_config=lambda: config)
    assert "execution_packet_stale_or_future" in result["blocked_reasons"]


def test_shadow_honors_signed_1500ms_quote_limit_even_when_env_has_500ms(monkeypatch) -> None:
    """CR r1 F2: gateway prod env LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS=500 must NOT override signed 1500ms."""
    from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots

    packet = _packet()
    packet["execution_quote_max_age_ms"] = {"book": 1500, "l5_board": 3000, "l5_odd_lot": 10_000, "signal": 90_000}
    for snap in packet["execution_snapshots"].values():
        snap["age_ms"] = 900
        snap["max_age_ms"] = 1500

    class HubResp:
        status_code = 200

        def __init__(self, lot_type: str) -> None:
            self._lot = lot_type

        def json(self):
            return {
                "status": "ok",
                "data": {
                    "4953": {
                        "lot_type": self._lot,
                        "quote_age_ms": 900,
                        "bid_prices": [142.5],
                        "ask_prices": [143.0],
                        "bid_volumes": [10],
                        "ask_volumes": [10],
                        "source_time": (NOW - timedelta(milliseconds=900)).isoformat(),
                        "received_at": (NOW - timedelta(milliseconds=900)).isoformat(),
                        "session_epoch": 1,
                    }
                },
            }

    env = {
        **_env(),
        "SHIOAJI_PROXY_URL": "https://hub.example.test",
        "PROXY_SERVICE_TOKEN": "hub-token",
        "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
        "LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS": "5",
        "LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS": "500",
    }
    result = run_finlab_execution_shadow(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        env=env,
        repository=ReadOnlyRepo(),  # type: ignore[arg-type]
        risk_loader=_risk,
        live_config_loader=_live_config,
        fees_loader=_fees,
        snapshot_revalidator=lambda p: revalidate_authoritative_snapshots(
            p, env=env, post_fn=lambda url, headers, json, timeout: HubResp(json["lot_type"]), now=NOW
        ),
        now=NOW,
    )
    assert result["status"] == "partial" and result["market_risk_snapshot_passed"] is True


def _buy_packet() -> dict:
    packet = _packet()
    packet["intent"].update(side="buy", limitPrice=143, minPrice=143, maxPrice=143)
    return packet


def test_shadow_broker_cash_check_fails_closed_without_fees() -> None:
    assert _run(_buy_packet(), broker_read=True, gateway=BrokerGateway())["status"] == "pass"
    result = _run(_buy_packet(), broker_read=True, gateway=BrokerGateway(), fees=lambda: None)
    assert result["blocked_reasons"] == ["trading_fees_unavailable"]


def test_shadow_sell_does_not_read_fees() -> None:
    def fees():
        raise AssertionError("a sell needs no fee owner")

    assert _run(_packet(), broker_read=True, gateway=BrokerGateway(), fees=fees)["status"] == "pass"


def test_shadow_broker_cash_check_includes_the_minimum_commission() -> None:
    class Cash(BrokerGateway):
        def __init__(self, cash: float) -> None:
            super().__init__()
            self.cash = cash

        def revalidate_broker_truth(self, *, symbol: str):
            return {**super().revalidate_broker_truth(symbol=symbol), "available_cash": self.cash}

    packet = _buy_packet()
    packet["intent"].update(requestedShares=10, orderLegs=[
        {"lotType": "odd_lot", "shares": 10, "finlabQuantity": 10, "oddLot": True}])
    # 1430 notional + max(2.04, 20) commission = 1450; the old 1.005 buffer accepted 1440.
    assert _run(packet, broker_read=True, gateway=Cash(1440))["blocked_reasons"] == [
        "broker_cash_insufficient_at_shadow"]
    assert _run(packet, broker_read=True, gateway=Cash(1449.99))["blocked_reasons"] == [
        "broker_cash_insufficient_at_shadow"]
    assert _run(packet, broker_read=True, gateway=Cash(1450))["status"] == "pass"


def test_shadow_sell_needs_the_whole_position() -> None:
    class Held(BrokerGateway):
        def __init__(self, shares: int) -> None:
            super().__init__()
            self.shares = shares

        def revalidate_broker_truth(self, *, symbol: str):
            return {**super().revalidate_broker_truth(symbol=symbol), "position_shares": self.shares}

    assert _run(_packet(), broker_read=True, gateway=Held(1200))["status"] == "pass"
    assert _run(_packet(), broker_read=True, gateway=Held(1199))["blocked_reasons"] == [
        "broker_position_insufficient_at_shadow"]
