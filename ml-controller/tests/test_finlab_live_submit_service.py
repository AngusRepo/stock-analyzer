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
    def __init__(self) -> None:
        self.intents: dict[str, dict[str, Any]] = {}
        self.legs: dict[str, list[dict[str, Any]]] = {}
        self.events: list[tuple[str, dict[str, Any], str]] = []

    def find_intent(self, key: str):
        return self.intents.get(key)

    def daily_side_order_count(self, trade_date: str, side: str) -> int:
        return len([row for row in self.intents.values() if row["trade_date"] == trade_date and row["side"] == side])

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
        snapshot_revalidator=lambda _: {"errors": [], "observations": {}},
        now=lambda: clock["now"],
    )
    assert result["status"] == "blocked"
    assert result["reason"] == "execution_packet_expired_before_place_order"
    assert placed == [], "0 orders must reach broker when packet expires during gateway control read"
    assert control_reads["count"] == 2
