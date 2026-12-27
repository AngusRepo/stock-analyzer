from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from typing import Any, Mapping
import pytest


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_contract import packet_hash, sign_packet  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.finlab_execution_gateway import BrokerOrderRejected, LiveSubmissionBlocked  # noqa: E402


TEST_NOW = datetime(2026, 7, 13, 1, 1, tzinfo=timezone.utc)


def _intent(**overrides: object) -> dict:
    intent = {
        "schemaVersion": "stockvision-order-intent-v1",
        "accountId": 1,
        "tradeDate": "2026-07-13",
        "symbol": "4953",
        "side": "sell",
        "liveSubmitRequested": False,
        "requestedShares": 3209,
        "limitPrice": 142,
        "minPrice": 142,
        "maxPrice": 142,
        "orderLegs": [
            {"lotType": "board_lot", "shares": 3000, "finlabQuantity": 3, "oddLot": False},
            {"lotType": "odd_lot", "shares": 209, "finlabQuantity": 209, "oddLot": True},
        ],
    }
    intent.update(overrides)
    return intent


def _ready_env(cert_path: Path) -> dict[str, str]:
    cert_path.write_text("dummy", encoding="utf-8")
    return {
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "SHIOAJI_API_KEY": "api-key",
        "SHIOAJI_SECRET_KEY": "secret-key",
        "SHIOAJI_CERT_PASSWORD": "cert-password",
        "SHIOAJI_CERT_PATH": str(cert_path),
        "SHIOAJI_CERT_PERSON_ID": "A123456789",
        "SHIOAJI_ACCOUNT_ID": "unit-test-account",
        "LIVE_EXECUTION_HMAC_SECRET": "unit-test-signing-secret",
        "LIVE_TRADING_APPROVAL_SCOPE": "pilot-2026-07-13",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2099-01-01T00:00:00Z",
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
    }


def _risk(kill_switch: bool = False) -> dict:
    return {
        "system": {"killSwitch": kill_switch},
        "order": {
            "maxSingleOrderValue": 1_000_000,
            "maxDailyBuyOrders": 5,
            "maxDailySellOrders": 10,
            "maxPriceDeviationPct": 0.07,
        },
    }


def _live_config(mode: str = "live") -> dict:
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


def _packet(intent: dict | None = None, **overrides: object) -> dict:
    now = TEST_NOW
    value = {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": "paper-to-live-test-4953-sell-001",
        "trade_date": "2026-07-13",
        "generated_at": now.isoformat(),
        "expires_at": (now + timedelta(seconds=5)).isoformat(),
        "approval": {"approved_by": "Wei", "scope": "pilot-2026-07-13"},
        "controls": {
            "risk_checks_passed": True,
            "kill_switch_active": False,
            "market_session_open": True,
            "trading_day_confirmed": True,
            "market_phase": "continuous",
            "broker_truth_ready": True,
        },
        "intent": intent or _intent(),
        "execution_quote_max_age_ms": {
            "book": 1500,
            "l5_board": 3000,
            "l5_odd_lot": 10_000,
        },
        "execution_snapshots": {
            "board_lot": {
                "schema_version": "authoritative_execution_snapshot_v1",
                "status": "ready",
                "lot_type": "board_lot",
                "selected_source": "shioaji_hub",
                "max_age_ms": 1500,
                "age_ms": 100,
                "bid": 142.5,
                "ask": 143.0,
            },
            "odd_lot": {
                "schema_version": "authoritative_execution_snapshot_v1",
                "status": "ready",
                "lot_type": "odd_lot",
                "selected_source": "shioaji_hub",
                "max_age_ms": 1500,
                "age_ms": 120,
                "bid": 142.5,
                "ask": 143.0,
            },
        },
        "broker_truth": {
            "status": "ready",
            "observed_at": now.isoformat(),
            "exchange": "TSE",
            "reference_price": 142,
            "limit_up": 156,
            "limit_down": 128,
            "available_cash": 2_000_000,
            "position_shares": 5000,
        },
    }
    value.update(overrides)
    return value


class MemoryRepository:
    def __init__(self, *, seeded_buys: Mapping[str, int] | None = None) -> None:
        self.intents: dict[str, dict[str, Any]] = {}
        self.legs: dict[str, list[dict[str, Any]]] = {}
        self.events: list[tuple[str, dict[str, Any], str]] = []
        self.seeded_buys: dict[str, int] = (
            {"4953": 5000} if seeded_buys is None else {k: int(v) for k, v in seeded_buys.items()}
        )

    def seed_filled_buy(self, symbol: str, shares: int, *, broker_order_id: str | None = None,
                        trade_date: str = "2026-07-12", key: str | None = None) -> str:
        idx = len(self.intents) + 1
        intent_id = f"seed-buy-{idx}"
        idem_key = key or f"seed-buy:{symbol}:{idx}"
        self.intents[idem_key] = {
            "intent_id": intent_id,
            "packet_hash": f"seed-hash-{idx}",
            "trade_date": trade_date,
            "side": "buy",
            "symbol": symbol,
            "status": "FILLED",
        }
        self.legs[intent_id] = [{
            "leg_id": f"{intent_id}-leg-0",
            "intent_id": intent_id,
            "leg_key": "0:odd_lot",
            "client_tag": f"SDB{idx:03d}",
            "lot_type": "odd_lot",
            "requested_shares": int(shares),
            "broker_quantity": int(shares),
            "status": "FILLED",
            "broker_order_id": broker_order_id or f"broker-buy-{idx}",
            "filled_shares": int(shares),
        }]
        return intent_id

    def find_intent(self, key: str):
        return self.intents.get(key)

    def daily_side_order_count(self, trade_date: str, side: str) -> int:
        return len([row for row in self.intents.values() if row["trade_date"] == trade_date and row["side"] == side])

    def open_sell_shares(self, trade_date: str, symbol: str, *, exclude_key: str) -> int:
        open_states = {"RESERVED", "SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "UNKNOWN"}
        return sum(max(0, int(leg["requested_shares"]) - int(leg.get("filled_shares") or 0))
                   for key, row in self.intents.items()
                   if key != exclude_key and row["trade_date"] == trade_date and row["side"] == "sell"
                   and row["symbol"] == symbol
                   for leg in self.legs[row["intent_id"]] if leg["status"] in open_states)

    def system_sellable_shares(self, symbol: str, *, exclude_key: str = "") -> int:
        open_states = {"RESERVED", "SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "UNKNOWN"}
        filled_buy = max(0, int(self.seeded_buys.get(symbol, 0)))
        filled_sell = 0
        open_sell = 0
        for key, row in self.intents.items():
            if row["symbol"] != symbol:
                continue
            side = row["side"]
            for leg in self.legs.get(row["intent_id"], []):
                filled = int(leg.get("filled_shares") or 0)
                has_broker_id = bool(str(leg.get("broker_order_id") or "").strip())
                if side == "buy":
                    if has_broker_id and filled > 0:
                        filled_buy += filled
                elif side == "sell":
                    if exclude_key and key == exclude_key:
                        continue
                    if has_broker_id and filled > 0:
                        filled_sell += filled
                    if leg.get("status") in open_states:
                        open_sell += max(0, int(leg.get("requested_shares") or 0) - filled)
        return max(0, filled_buy - filled_sell - open_sell)

    def reserve_intent(self, packet: Mapping[str, Any]) -> dict[str, Any]:
        key = str(packet["idempotency_key"])
        digest = packet_hash(packet)
        existing = self.intents.get(key)
        if existing and existing["packet_hash"] != digest:
            return {"status": "conflict", "intent_id": existing["intent_id"], "row": existing}
        if existing:
            return {"status": "replay", "intent_id": existing["intent_id"], "row": existing}
        intent_id = f"intent-{len(self.intents) + 1}"
        intent = packet["intent"]
        row = {
            "intent_id": intent_id,
            "packet_hash": digest,
            "trade_date": packet["trade_date"],
            "side": intent["side"],
            "symbol": intent["symbol"],
            "status": "RESERVED",
        }
        self.intents[key] = row
        self.legs[intent_id] = [
            {
                "leg_id": f"{intent_id}-leg-{index}",
                "intent_id": intent_id,
                "leg_key": f"{index}:{leg['lotType']}",
                "client_tag": f"TST{index:03d}",
                "lot_type": leg["lotType"],
                "requested_shares": leg["shares"],
                "broker_quantity": leg["finlabQuantity"],
                "status": "RESERVED",
                "broker_order_id": None,
            }
            for index, leg in enumerate(intent["orderLegs"])
        ]
        return {"status": "reserved", "intent_id": intent_id, "row": row}

    def list_legs(self, intent_id: str):
        return [dict(row) for row in self.legs[intent_id]]

    def claim_leg(self, intent_id: str, leg_key: str):
        row = next(row for row in self.legs[intent_id] if row["leg_key"] == leg_key)
        if row["status"] != "RESERVED":
            return None
        row["status"] = "SUBMITTING"
        return dict(row)

    def mark_submit_ack(self, leg_id: str, broker_order_id: str, payload: Mapping[str, Any]):
        row = next(row for rows in self.legs.values() for row in rows if row["leg_id"] == leg_id)
        row["status"] = "ACKNOWLEDGED"
        row["broker_order_id"] = broker_order_id
        return dict(row)

    def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]):
        row = next(row for rows in self.legs.values() for row in rows if row["leg_id"] == leg_id)
        row["status"] = "UNKNOWN"
        row["last_error"] = error

    def mark_submit_rejected(self, leg_id: str, error: str, payload: Mapping[str, Any]):
        row = next(row for rows in self.legs.values() for row in rows if row["leg_id"] == leg_id)
        row["status"] = "REJECTED"

    def record_broker_event(self, event_type: str, payload: Mapping[str, Any], *, source: str):
        self.events.append((event_type, dict(payload), source))
        return {"matched": False}

    def recoverable_legs(self):
        return [row for rows in self.legs.values() for row in rows if row["status"] in {"UNKNOWN", "ACKNOWLEDGED"}]


class FakeGateway:
    def __init__(self, fail_call: int | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail_call = fail_call

    def assert_live_submission_allowed(self, *, side: str | None = None, trading_date: str | None = None):
        return None

    def submit_leg(self, **kwargs: Any) -> str:
        self.calls.append(kwargs)
        if self.fail_call == len(self.calls):
            raise TimeoutError("broker outcome unavailable")
        return f"order-{len(self.calls)}"

    def health(self):
        return {"healthy": True, "connected": True}

    def revalidate_broker_truth(self, *, symbol: str):
        return {
            "status": "ready",
            "available_cash": 2_000_000,
            "position_shares": 5000,
            "account_match": True,
        }


def _run(tmp_path: Path, repo: MemoryRepository, gateway: FakeGateway, packet: dict, **kwargs: Any) -> dict:
    env = _ready_env(tmp_path / "cert.pfx")
    return run_finlab_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=gateway,  # type: ignore[arg-type]
        risk_loader=lambda: _risk(),
        live_config_loader=kwargs.pop("live_config_loader", _live_config),
        fees_loader=kwargs.pop("fees_loader", _fees),
        snapshot_revalidator=kwargs.pop("snapshot_revalidator", lambda _: {"errors": [], "observations": {}}),
        now=TEST_NOW,
        **kwargs,
    )


def test_live_submit_disabled_blocks_before_repository(tmp_path: Path) -> None:
    packet = _packet()
    result = run_finlab_live_submit(
        packet=packet,
        allow_live_submit=True,
        env={"FINLAB_LIVE_SUBMIT_ENABLED": "0"},
    )
    assert result["status"] == "blocked"
    assert result["reason"] == "finlab_live_submit_disabled"


def test_legacy_intent_without_signed_packet_is_blocked() -> None:
    result = run_finlab_live_submit(intent=_intent(), allow_live_submit=True)
    assert result["reason"] == "signed_execution_packet_required"


def test_invalid_signature_blocks_before_reservation(tmp_path: Path) -> None:
    env = _ready_env(tmp_path / "cert.pfx")
    repo = MemoryRepository()
    result = run_finlab_live_submit(
        packet=_packet(),
        signature="bad",
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=FakeGateway(),  # type: ignore[arg-type]
        risk_loader=lambda: _risk(),
        live_config_loader=_live_config,
        fees_loader=_fees,
        now=TEST_NOW,
    )
    assert result["status"] == "blocked"
    assert "execution_packet_signature_invalid" in result["blocked_reasons"]
    assert repo.intents == {}


def test_valid_packet_splits_board_and_odd_lot_once(tmp_path: Path) -> None:
    repo = MemoryRepository()
    gateway = FakeGateway()
    result = _run(tmp_path, repo, gateway, _packet())
    assert result["status"] == "submitted"
    assert [call["quantity"] for call in gateway.calls] == [3, 209]
    assert [call["odd_lot"] for call in gateway.calls] == [False, True]
    assert all(call["exchange"] == "TSE" for call in gateway.calls)
    assert [call["client_tag"] for call in gateway.calls] == ["TST000", "TST001"]
    assert [row["broker_order_id"] for row in result["legs"]] == ["order-1", "order-2"]


def test_second_leg_timeout_preserves_first_ack_and_blocks_resubmit(tmp_path: Path) -> None:
    repo = MemoryRepository()
    gateway = FakeGateway(fail_call=2)
    packet = _packet()
    first = _run(tmp_path, repo, gateway, packet)
    assert first["status"] == "unknown"
    assert [row["status"] for row in first["legs"]] == ["ACKNOWLEDGED", "UNKNOWN"]
    second = _run(tmp_path, repo, gateway, packet)
    assert second["status"] == "idempotent_replay"
    assert len(gateway.calls) == 2, "replay must never resubmit ACKNOWLEDGED or UNKNOWN legs"


def test_explicit_odd_lot_rejection_preserves_acknowledged_board_leg(tmp_path: Path) -> None:
    class RejectOddGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            if kwargs["odd_lot"]:
                self.calls.append(kwargs)
                raise BrokerOrderRejected("broker_order_rejected")
            return super().submit_leg(**kwargs)

    repo = MemoryRepository()
    gateway = RejectOddGateway()
    result = _run(tmp_path, repo, gateway, _packet())
    assert result["status"] == "partial"
    assert [row["status"] for row in result["legs"]] == ["ACKNOWLEDGED", "REJECTED"]
    assert len(result["submitted_orders"]) == 1


def test_paper_return_between_legs_preserves_board_ack_and_blocks_odd_leg(tmp_path: Path) -> None:
    class PauseAfterBoard(FakeGateway):
        def submit_leg(self, **kwargs):
            if self.calls:
                raise LiveSubmissionBlocked("live_submission_paused_by_paper_return")
            return super().submit_leg(**kwargs)

    repo, gateway = MemoryRepository(), PauseAfterBoard()
    result = _run(tmp_path, repo, gateway, _packet())
    assert result["status"] == "partial"
    assert result["reason"] == "live_submission_paused_by_paper_return"
    assert result["can_submit_real_order"] is False
    assert [row["status"] for row in result["legs"]] == ["ACKNOWLEDGED", "REJECTED"]
    assert len(gateway.calls) == 1
    # Reconciliation keeps the existing acknowledged order; a replay cannot submit more.
    assert _run(tmp_path, repo, gateway, _packet())["status"] == "idempotent_replay"
    assert len(gateway.calls) == 1


def test_paper_return_blocks_before_broker_truth_and_intent_reservation(tmp_path: Path) -> None:
    class Paused(FakeGateway):
        def assert_live_submission_allowed(self, *, side: str | None = None, trading_date: str | None = None):
            raise LiveSubmissionBlocked("live_submission_paused_by_paper_return")

        def revalidate_broker_truth(self, **kwargs):
            pytest.fail("paused submission must not query broker")

    repo, gateway = MemoryRepository(), Paused()
    result = _run(tmp_path, repo, gateway, _packet())
    assert result["status"] == "blocked"
    assert result["reason"] == "live_submission_paused_by_paper_return"
    assert not repo.intents and not gateway.calls


def test_each_leg_uses_new_market_data_before_broker_submit(tmp_path: Path) -> None:
    checks = []

    def revalidate(packet: Mapping[str, Any]) -> dict:
        lots = [leg["lotType"] for leg in packet["intent"]["orderLegs"]]
        checks.append(lots)
        return {"errors": ["authoritative_hub_book_stale:odd_lot"] if lots == ["odd_lot"] else []}

    repo, gateway = MemoryRepository(), FakeGateway()
    result = _run(tmp_path, repo, gateway, _packet(), snapshot_revalidator=revalidate)
    assert checks == [["board_lot", "odd_lot"], ["board_lot"], ["odd_lot"]]
    assert result["status"] == "partial"
    assert [call["odd_lot"] for call in gateway.calls] == [False]
    assert [row["status"] for row in result["legs"]] == ["ACKNOWLEDGED", "REJECTED"]


def test_runtime_kill_switch_blocks_even_when_signed_packet_says_false(tmp_path: Path) -> None:
    env = _ready_env(tmp_path / "cert.pfx")
    packet = _packet()
    result = run_finlab_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        repository=MemoryRepository(),
        gateway=FakeGateway(),  # type: ignore[arg-type]
        risk_loader=lambda: _risk(kill_switch=True),
        live_config_loader=_live_config,
        fees_loader=_fees,
        now=TEST_NOW,
    )
    assert result["status"] == "blocked"
    assert "runtime_kill_switch_active_or_unknown" in result["blocked_reasons"]


def test_general_ml_controller_role_cannot_submit(tmp_path: Path) -> None:
    env = _ready_env(tmp_path / "cert.pfx")
    env.pop("EXECUTION_GATEWAY_SERVICE_ROLE")
    packet = _packet()
    gateway = FakeGateway()
    result = run_finlab_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        repository=MemoryRepository(),
        gateway=gateway,  # type: ignore[arg-type]
        risk_loader=lambda: _risk(),
        live_config_loader=_live_config,
        fees_loader=_fees,
        snapshot_revalidator=lambda _: {"errors": [], "observations": {}},
        now=TEST_NOW,
    )
    assert result["reason"] == "dedicated_execution_gateway_service_required"
    assert gateway.calls == []


def test_live_submit_fails_closed_when_quote_max_age_missing_or_exceeds_hard_cap(tmp_path: Path) -> None:
    repo = MemoryRepository()
    gateway = FakeGateway()
    pkt_missing = _packet()
    pkt_missing.pop("execution_quote_max_age_ms")
    for snap in pkt_missing["execution_snapshots"].values():
        snap.pop("max_age_ms", None)
    res_missing = _run(tmp_path, repo, gateway, pkt_missing)
    assert res_missing["status"] == "blocked"
    assert "execution_quote_max_age_unavailable" in res_missing["blocked_reasons"]
    assert gateway.calls == []

    pkt_over_cap = _packet(execution_quote_max_age_ms={"book": 10_001, "l5_board": 12_000, "l5_odd_lot": 15_000})
    res_cap = _run(tmp_path, repo, gateway, pkt_over_cap)
    assert res_cap["status"] == "blocked"
    assert "execution_quote_max_age_invalid" in res_cap["blocked_reasons"]
    assert gateway.calls == []


def test_e2e_expiry_during_gateway_control_read_blocks_before_place_order(tmp_path: Path) -> None:
    """End-to-end expiry test: run_finlab_live_submit -> PersistentFinlabExecutionGateway.submit_leg
    blocks before _place_direct when the clock crosses expires_at during gateway control read."""
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

    env = _ready_env(tmp_path / "cert.pfx")
    repo = MemoryRepository()
    clock = {"now": TEST_NOW}
    control_reads = {"count": 0}

    class SlowControlOnLegSubmit:
        def closed_reason(self):
            control_reads["count"] += 1
            if control_reads["count"] >= 2:
                # Advance past packet expires_at (TEST_NOW + 5s) during gateway.submit_leg's read.
                clock["now"] = TEST_NOW + timedelta(seconds=6)
            return None

    gateway = PersistentFinlabExecutionGateway(
        repo,  # type: ignore[arg-type]
        env=env,
        submission_control=SlowControlOnLegSubmit(),
        now=lambda: clock["now"],
    )
    gateway._started = True
    gateway._connected = True
    placed: list[dict[str, Any]] = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "should-not-place"  # type: ignore[method-assign]
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}  # type: ignore[method-assign]
    gateway._trade_cache_degraded = lambda: False  # type: ignore[method-assign]
    gateway.revalidate_broker_truth = lambda *, symbol: {  # type: ignore[method-assign]
        "status": "ready",
        "available_cash": 2_000_000,
        "position_shares": 5000,
        "account_match": True,
    }

    packet = _packet()
    result = run_finlab_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=gateway,
        risk_loader=lambda: _risk(),
        live_config_loader=_live_config,
        fees_loader=_fees,
        snapshot_revalidator=lambda _: {"errors": [], "observations": {}},
        now=lambda: clock["now"],
    )
    assert result["status"] == "blocked"
    assert result["reason"] == "execution_packet_expired_before_place_order"
    assert placed == [], "0 orders must reach broker when packet expires during gateway control read"
    assert control_reads["count"] == 2


# --- trading:live_config / trading:config.fees (plan §4.5, D-5) ---

def _small_buy_packet(cash: float) -> dict:
    intent = _intent(side="buy", limitPrice=143, minPrice=143, maxPrice=143, requestedShares=10,
                     orderLegs=[{"lotType": "odd_lot", "shares": 10, "finlabQuantity": 10, "oddLot": True}])
    packet = _packet(intent, idempotency_key="paper-to-live-test-4953-buy-001")
    packet["broker_truth"]["available_cash"] = cash
    return packet


@pytest.mark.parametrize("fees", [
    None,
    {"tax": 0.003, "minCommission": 20},  # commission missing
    {"commission": 0.001425, "tax": 0.003},  # minCommission missing
    {"commission": -0.001, "minCommission": 20},
    {"commission": True, "minCommission": 20},
    {"commission": float("nan"), "minCommission": 20},
])
def test_a_buy_without_readable_fees_never_reaches_the_broker(tmp_path: Path, fees) -> None:
    gateway = FakeGateway()
    repo = MemoryRepository()
    result = _run(tmp_path, repo, gateway, _small_buy_packet(2_000_000), fees_loader=lambda: fees)
    assert result["status"] == "blocked"
    assert "trading_fees_unavailable" in result["blocked_reasons"]
    assert gateway.calls == [] and repo.intents == {}


def test_the_buy_cash_buffer_includes_the_minimum_commission(tmp_path: Path) -> None:
    # 10 x 143 = 1430; commission max(1430 x 0.001425, 20) = 20, so 1450 is needed.
    # The old 1.005 buffer (1437.15) would have let 1440 through.
    gateway = FakeGateway()
    result = _run(tmp_path, MemoryRepository(), gateway, _small_buy_packet(1440))
    assert "broker_cash_insufficient" in result["blocked_reasons"] and gateway.calls == []
    gateway = FakeGateway()
    assert _run(tmp_path, MemoryRepository(), gateway, _small_buy_packet(1450))["status"] == "submitted"
    assert len(gateway.calls) == 1


def test_the_broker_cash_recheck_at_submit_uses_the_same_fee_rule(tmp_path: Path) -> None:
    class ShortCashGateway(FakeGateway):
        def revalidate_broker_truth(self, *, symbol: str):
            return {**super().revalidate_broker_truth(symbol=symbol), "available_cash": 1449}

    gateway = ShortCashGateway()
    result = _run(tmp_path, MemoryRepository(), gateway, _small_buy_packet(1450))
    assert result["blocked_reasons"] == ["broker_cash_insufficient_at_submit"] and gateway.calls == []


@pytest.mark.parametrize("config,reason", [
    (None, "live_config_unavailable"),
    ({**_live_config(), "mode": "paper"}, "live_config_mode_not_live"),
    ({**_live_config(), "extra": 1}, "live_config_root_keys_invalid"),
    ({**_live_config(), "freshness": {"max_packet_age_seconds": 5, "max_snapshot_age_ms": 500}},
     "live_config_freshness_keys_invalid"),
    ({**_live_config(), "freshness": {"max_packet_age_seconds": 86400, "max_broker_truth_age_seconds": 5}},
     "live_config_freshness_max_packet_age_seconds_out_of_bounds"),
    ({**_live_config(), "pause": {"enabled": True, "daily_loss_pct": -0.01, "cumulative_drawdown_pct": -0.02}},
     "live_config_pause_not_implemented"),
])
def test_live_submit_requires_a_valid_live_config_in_live_mode(tmp_path: Path, config, reason) -> None:
    gateway = FakeGateway()
    result = _run(tmp_path, MemoryRepository(), gateway, _packet(), live_config_loader=lambda: config)
    assert result["status"] == "blocked" and reason in result["blocked_reasons"]
    assert gateway.calls == []


def test_the_session_window_comes_from_live_config(tmp_path: Path) -> None:
    config = _live_config()
    config["session"] = {**config["session"], "continuous_open": "09:05", "deferred_sell_release": "09:05"}
    gateway = FakeGateway()  # TEST_NOW is 09:01 Taiwan time
    result = _run(tmp_path, MemoryRepository(), gateway, _packet(), live_config_loader=lambda: config)
    assert "runtime_market_session_closed" in result["blocked_reasons"] and gateway.calls == []


def test_freshness_comes_from_live_config_and_env_only_tightens_it(tmp_path: Path) -> None:
    packet = _packet(generated_at=(TEST_NOW - timedelta(seconds=3)).isoformat())
    loose = _run(tmp_path, MemoryRepository(), FakeGateway(), packet)
    assert loose["status"] == "submitted"
    config = _live_config()
    config["freshness"] = {**config["freshness"], "max_packet_age_seconds": 2}
    tight = _run(tmp_path, MemoryRepository(), FakeGateway(), packet, live_config_loader=lambda: config)
    assert "execution_packet_stale_or_future" in tight["blocked_reasons"]


@pytest.mark.parametrize("cap,blocked_reason", [
    ("2", "execution_packet_stale_or_future"),  # env cap tighter than KV wins
    ("60", None),  # a looser env cap never widens KV
    ("abc", "live_config_env_cap_invalid:LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS"),
    ("0", "live_config_env_cap_invalid:LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS"),
])
def test_the_env_freshness_value_is_only_an_upper_bound(tmp_path: Path, cap, blocked_reason) -> None:
    env = _ready_env(tmp_path / "cert.pfx")
    env["LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS"] = cap
    packet = _packet(generated_at=(TEST_NOW - timedelta(seconds=3)).isoformat())
    result = run_finlab_live_submit(
        packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]), allow_live_submit=True,
        env=env, repository=MemoryRepository(), gateway=FakeGateway(),  # type: ignore[arg-type]
        risk_loader=lambda: _risk(), live_config_loader=_live_config, fees_loader=_fees,
        snapshot_revalidator=lambda _: {"errors": [], "observations": {}}, now=TEST_NOW,
    )
    if blocked_reason is None:
        assert result["status"] == "submitted"
    else:
        assert blocked_reason in result["blocked_reasons"]


def test_live_submit_honors_signed_1500ms_quote_limit_even_when_env_has_500ms(tmp_path: Path) -> None:
    """CR r1 F2: gateway prod env LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS=500 must NOT override signed 1500ms."""
    from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots

    env = _ready_env(tmp_path / "cert.pfx")
    env["SHIOAJI_PROXY_URL"] = "https://hub.example.test"
    env["PROXY_SERVICE_TOKEN"] = "hub-token"
    env["LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS"] = "5"
    env["LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS"] = "5"
    env["LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS"] = "500"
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
                        "source_time": (TEST_NOW - timedelta(milliseconds=900)).isoformat(),
                        "received_at": (TEST_NOW - timedelta(milliseconds=900)).isoformat(),
                        "session_epoch": 1,
                    }
                },
            }

    result = run_finlab_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        repository=MemoryRepository(),
        gateway=FakeGateway(),  # type: ignore[arg-type]
        risk_loader=lambda: _risk(),
        live_config_loader=_live_config,
        fees_loader=_fees,
        snapshot_revalidator=lambda p: revalidate_authoritative_snapshots(
            p, env=env, post_fn=lambda url, headers, json, timeout: HubResp(json["lot_type"]), now=TEST_NOW
        ),
        now=TEST_NOW,
    )
    assert result["status"] == "submitted"


def test_a_live_config_loader_error_blocks_before_the_broker(tmp_path: Path) -> None:
    def broken():
        raise TimeoutError("kv")

    gateway = FakeGateway()
    result = _run(tmp_path, MemoryRepository(), gateway, _packet(), live_config_loader=broken)
    assert result["reason"] == "execution_control_plane_unavailable:TimeoutError" and gateway.calls == []


class _Position(FakeGateway):
    def __init__(self, shares: int) -> None:
        super().__init__()
        self.shares = shares

    def revalidate_broker_truth(self, *, symbol: str):
        return {**super().revalidate_broker_truth(symbol=symbol), "position_shares": self.shares}


def test_a_sell_above_the_broker_position_never_reaches_the_broker(tmp_path: Path) -> None:
    assert _run(tmp_path, MemoryRepository(), _Position(3209), _packet())["status"] == "submitted"
    gateway = _Position(3208)
    result = _run(tmp_path, MemoryRepository(), gateway, _packet())
    assert result["blocked_reasons"] == ["broker_position_insufficient_at_submit"] and gateway.calls == []


@pytest.mark.parametrize("leg_status,blocked", [("ACKNOWLEDGED", True), ("UNKNOWN", True), ("RESERVED", True),
                                                ("FILLED", False), ("REJECTED", False), ("CANCELLED", False)])
def test_other_open_sells_today_hold_their_shares(tmp_path: Path, leg_status: str, blocked: bool) -> None:
    repo = MemoryRepository()
    earlier = _packet(idempotency_key="live-intake:paper_orders:earlier")
    repo.reserve_intent(earlier)
    for leg in repo.legs["intent-1"]:
        leg["status"] = leg_status
    gateway = _Position(5000)  # 3209 already in an earlier sell; 1791 left for this one
    result = _run(tmp_path, repo, gateway, _packet())
    assert (result.get("blocked_reasons") == ["broker_position_insufficient_at_submit"]) is blocked
    assert (gateway.calls == []) is blocked


def test_a_replay_of_the_same_key_does_not_count_its_own_legs(tmp_path: Path) -> None:
    repo, gateway = MemoryRepository(), _Position(3209)
    packet = _packet()
    assert _run(tmp_path, repo, gateway, packet)["status"] == "submitted"
    assert _run(tmp_path, repo, gateway, packet)["status"] == "idempotent_replay"


def test_a_packet_without_an_explicit_kill_switch_false_is_blocked(tmp_path: Path) -> None:
    packet = _packet()
    del packet["controls"]["kill_switch_active"]
    assert "kill_switch_active_or_unknown" in _run(tmp_path, MemoryRepository(), FakeGateway(), packet)["blocked_reasons"]


def test_pre_reservation_blocks_are_marked_only_while_the_key_has_no_intent(tmp_path: Path) -> None:
    """Wei 10/29: blocked_before_reservation=True tells the Live intake no broker order exists."""
    stale = {"snapshot_revalidator": lambda _: {"errors": ["hub_stale"], "observations": {}}}
    hub = _run(tmp_path, MemoryRepository(), FakeGateway(), _packet(), **stale)
    assert hub["status"] == "blocked" and hub["blocked_before_reservation"] is True

    def boom(_):
        raise TimeoutError("hub")

    failed = _run(tmp_path, MemoryRepository(), FakeGateway(), _packet(), snapshot_revalidator=boom)
    assert failed["reason"].startswith("pre_submit_revalidation_failed") and failed["blocked_before_reservation"] is True
    signature = run_finlab_live_submit(packet=_packet(), signature="bad", allow_live_submit=True,
                                       env=_ready_env(tmp_path / "cert.pfx"), repository=MemoryRepository(),
                                       gateway=FakeGateway())  # type: ignore[arg-type]
    assert signature["blocked_before_reservation"] is True

    repo = MemoryRepository()
    first = _run(tmp_path, repo, FakeGateway(), _packet())
    assert first["status"] == "submitted"
    again = _run(tmp_path, repo, FakeGateway(), _packet(), **stale)  # the key already reached the broker
    assert again["status"] == "blocked" and again["blocked_before_reservation"] is False

    class Unreadable(MemoryRepository):
        calls = 0

        def find_intent(self, key: str):
            self.calls += 1
            if self.calls > 1:  # readable for the submit path, not for the confirmation
                raise TimeoutError("d1")
            return None

    unreadable = _run(tmp_path, Unreadable(), FakeGateway(), _packet(), **stale)
    assert unreadable["status"] == "blocked" and unreadable["blocked_before_reservation"] is False
    disabled = run_finlab_live_submit(packet=_packet(), allow_live_submit=True, env={"FINLAB_LIVE_SUBMIT_ENABLED": "0"})
    assert disabled["blocked_before_reservation"] is False  # no repository to confirm with


def test_post_reservation_answers_never_carry_the_pre_reservation_mark(tmp_path: Path) -> None:
    repo = MemoryRepository()
    reserved = _run(tmp_path, repo, FakeGateway(), _packet())
    assert reserved.get("blocked_before_reservation") is not True
    conflict = _run(tmp_path, repo, FakeGateway(), _packet(intent=_intent(requestedShares=7)))
    assert conflict.get("blocked_before_reservation") is not True


def test_the_open_sell_check_runs_under_the_submit_lock(tmp_path: Path, monkeypatch) -> None:
    """Two concurrent sells cannot both pass the position check before either reserves."""
    import services.finlab_live_submit_service as service

    held = []

    class Lock:
        def __enter__(self):
            held.append(True)

        def __exit__(self, *exc):
            held.pop()

    class Repo(MemoryRepository):
        seen: list[bool] = []

        def open_sell_shares(self, trade_date: str, symbol: str, *, exclude_key: str) -> int:
            self.seen.append(bool(held))
            return super().open_sell_shares(trade_date, symbol, exclude_key=exclude_key)

        def reserve_intent(self, packet):
            assert held  # reservation also happens under the same lock
            return super().reserve_intent(packet)

    monkeypatch.setattr(service, "_SUBMIT_LOCK", Lock())
    repo = Repo()
    assert _run(tmp_path, repo, _Position(5000), _packet())["status"] == "submitted"
    assert repo.seen == [True]

    class Broken(MemoryRepository):
        def open_sell_shares(self, trade_date: str, symbol: str, *, exclude_key: str) -> int:
            raise TimeoutError("d1")

    gateway = _Position(5000)
    result = _run(tmp_path, Broken(), gateway, _packet())
    assert result["reason"].startswith("pre_submit_revalidation_failed") and gateway.calls == []


# --- CR r2 F5: Gateway enforces system execution ledger sellable shares (Wei 12/26 AQ) ---

def _sell_packet(shares: int, *, key: str = "live-sell-f5-001", symbol: str = "4953") -> dict:
    board, odd = (shares // 1000) * 1000, shares % 1000
    legs = []
    if board:
        legs.append({"lotType": "board_lot", "shares": board, "finlabQuantity": board // 1000, "oddLot": False})
    if odd:
        legs.append({"lotType": "odd_lot", "shares": odd, "finlabQuantity": odd, "oddLot": True})
    return _packet(
        _intent(symbol=symbol, side="sell", requestedShares=shares, orderLegs=legs),
        idempotency_key=key,
    )


def test_cr_r2_f5_gateway_rejects_sell_exceeding_system_ledger_even_when_broker_holds_more(tmp_path: Path) -> None:
    """Wei 12/26 AQ (dedicated algo account):
    1) Zero system buy record -> REJECTED with system_ledger_no_buy_record_at_submit.
    2) System has buy record -> sell cap uses broker actual minus open sells (under-counted ledger never blocks stop-loss!).
    """
    # 1) Broker has 3,000 shares, system bought 0 -> REJECTED!
    repo_empty = MemoryRepository(seeded_buys={})
    gw_empty = _Position(3000)
    res_empty = _run(tmp_path, repo_empty, gw_empty, _sell_packet(500, key="live-intake:f5-sell-empty-001"))
    assert res_empty["status"] == "blocked"
    assert res_empty["blocked_reasons"] == ["system_ledger_no_buy_record_at_submit"]
    assert gw_empty.calls == []

    # 2) System bought 500 (filled with broker_order_id), broker has 500 -> sell 501 rejected by broker cap, sell 500 succeeds.
    repo_500 = MemoryRepository(seeded_buys={})
    repo_500.seed_filled_buy("4953", 500, broker_order_id="BUY-500")
    gw_over = _Position(500)
    res_over = _run(tmp_path, repo_500, gw_over, _sell_packet(501, key="live-intake:f5-sell-over-001"))
    assert res_over["blocked_reasons"] == ["broker_position_insufficient_at_submit"]
    assert gw_over.calls == []

    gw_ok = _Position(500)
    res_ok = _run(tmp_path, repo_500, gw_ok, _sell_packet(500, key="live-intake:f5-sell-ok-001"))
    assert res_ok["status"] == "submitted"
    assert len(gw_ok.calls) == 1 and gw_ok.calls[0]["quantity"] == 500
    assert res_ok["sign_to_submit_ms"] is not None and res_ok["sign_to_submit_ms"] >= 0.0
    assert res_ok["submitted_orders"][0]["sign_to_submit_ms"] >= 0.0

    # 3) Partially filled earlier sell (requested 200, filled 80 -> remaining open 120); broker holds 420 (500 - 80) -> 300 free.
    repo_part = MemoryRepository(seeded_buys={})
    repo_part.seed_filled_buy("4953", 500, broker_order_id="BUY-P")
    earlier = _sell_packet(200, key="live-intake:f5-sell-earlier-001")
    reserved = repo_part.reserve_intent(earlier)
    leg = repo_part.legs[reserved["intent_id"]][0]
    leg["status"] = "PARTIALLY_FILLED"
    leg["broker_order_id"] = "SELL-P1"
    leg["filled_shares"] = 80
    assert repo_part.system_sellable_shares("4953", exclude_key="live-intake:f5-sell-next-001") == 300
    assert _run(
        tmp_path, repo_part, _Position(420), _sell_packet(301, key="live-intake:f5-sell-next-over-001")
    )["blocked_reasons"] == ["broker_position_insufficient_at_submit"]
    assert _run(
        tmp_path, repo_part, _Position(420), _sell_packet(300, key="live-intake:f5-sell-next-ok-001")
    )["status"] == "submitted"


def test_cr_r2_f5_gateway_fails_closed_when_system_ledger_unreadable(tmp_path: Path) -> None:
    """Wei 12/26 AQ: unreadable execution ledger in gateway MUST fail closed (0 orders sent)."""
    class BrokenLedgerRepo(MemoryRepository):
        def system_sellable_shares(self, symbol: str, *, exclude_key: str = "") -> int:
            raise TimeoutError("d1 execution ledger unavailable")

    gateway = _Position(5000)
    result = _run(tmp_path, BrokenLedgerRepo(), gateway, _sell_packet(100, key="live-intake:f5-sell-broken-001"))
    assert result["status"] == "blocked"
    assert result["reason"] == "pre_submit_revalidation_failed:TimeoutError"
    assert gateway.calls == []


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
