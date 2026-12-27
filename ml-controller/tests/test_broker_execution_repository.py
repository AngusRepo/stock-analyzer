from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import sys


ROOT = Path(__file__).resolve().parents[1]
REPO = ROOT.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402


def _packet(key: str = "repository-idempotency-key-001") -> dict:
    now = datetime.now(timezone.utc)
    return {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": key,
        "trade_date": "2026-07-13",
        "generated_at": now.isoformat(),
        "expires_at": (now + timedelta(seconds=5)).isoformat(),
        "approval": {"scope": "pilot"},
        "intent": {
            "accountId": 1,
            "tradeDate": "2026-07-13",
            "symbol": "4953",
            "side": "sell",
            "requestedShares": 3209,
            "limitPrice": 142,
            "orderLegs": [
                {"lotType": "board_lot", "shares": 3000, "finlabQuantity": 3},
                {"lotType": "odd_lot", "shares": 209, "finlabQuantity": 209},
            ],
        },
    }


def _repository() -> tuple[D1BrokerExecutionRepository, sqlite3.Connection]:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    migration = (REPO / "worker" / "migration_broker_execution_gateway_2026_07_13.sql").read_text(encoding="utf-8")
    conn.executescript(migration)

    def query(sql, params, timeout):
        return [dict(row) for row in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        cursor = conn.execute(sql, params or [])
        rows = [dict(row) for row in cursor.fetchall()] if cursor.description else []
        conn.commit()
        return {"success": True, "results": rows, "meta": {"changes": cursor.rowcount}}

    return D1BrokerExecutionRepository(query, execute), conn


def test_reservation_is_idempotent_and_repairs_legs() -> None:
    repo, conn = _repository()
    packet = _packet()
    first = repo.reserve_intent(packet)
    second = repo.reserve_intent(packet)
    assert first["intent_id"] == second["intent_id"]
    assert len(repo.list_legs(first["intent_id"])) == 2
    assert all(len(row["client_tag"]) == 6 and row["client_tag"].isalnum() for row in repo.list_legs(first["intent_id"]))
    assert conn.execute("SELECT COUNT(*) FROM broker_execution_intents").fetchone()[0] == 1


def test_same_idempotency_key_with_different_payload_is_conflict() -> None:
    repo, _ = _repository()
    repo.reserve_intent(_packet())
    changed = _packet()
    changed["intent"]["limitPrice"] = 141.5
    assert repo.reserve_intent(changed)["status"] == "conflict"


def test_deal_before_submit_ack_is_attached_and_reduced_after_order_id_known() -> None:
    repo, conn = _repository()
    reservation = repo.reserve_intent(_packet())
    intent_id = reservation["intent_id"]
    leg = repo.claim_leg(intent_id, "0:board_lot")
    assert leg is not None
    unmatched = repo.record_broker_event(
        "DEAL_CALLBACK",
        {
            "broker_order_id": "broker-order-1",
            "quantity": 1000,
            "price": 142,
            "exchange_sequence": "deal-001",
            "event_time": "2026-07-13T09:01:00+08:00",
        },
        source="test",
    )
    assert unmatched["matched"] is False
    updated = repo.mark_submit_ack(leg["leg_id"], "broker-order-1", {"intent_id": intent_id})
    assert updated["status"] == "PARTIALLY_FILLED"
    stored = repo.list_legs(intent_id)[0]
    assert stored["filled_shares"] == 1000
    event = conn.execute("SELECT leg_id FROM broker_execution_events WHERE exchange_sequence='deal-001'").fetchone()
    assert event["leg_id"] == leg["leg_id"]


def test_unknown_leg_cannot_be_claimed_for_automatic_retry() -> None:
    repo, _ = _repository()
    reservation = repo.reserve_intent(_packet())
    intent_id = reservation["intent_id"]
    leg = repo.claim_leg(intent_id, "0:board_lot")
    assert leg is not None
    repo.mark_submit_unknown(leg["leg_id"], "timeout", {"intent_id": intent_id})
    assert repo.claim_leg(intent_id, "0:board_lot") is None


def test_lifecycle_exposes_partial_board_ack_and_odd_rejection() -> None:
    repo, _ = _repository()
    packet = _packet()
    reservation = repo.reserve_intent(packet)
    intent_id = reservation["intent_id"]
    board = repo.claim_leg(intent_id, "0:board_lot")
    odd = repo.claim_leg(intent_id, "1:odd_lot")
    assert board is not None and odd is not None
    repo.mark_submit_ack(board["leg_id"], "board-order-1", {"intent_id": intent_id})
    repo.mark_submit_rejected(odd["leg_id"], "broker_order_rejected", {"intent_id": intent_id})
    lifecycle = repo.intent_lifecycle(packet["idempotency_key"])
    assert lifecycle is not None
    assert lifecycle["execution_outcome"] == "partial"
    assert [leg["status"] for leg in lifecycle["legs"]] == ["ACKNOWLEDGED", "REJECTED"]


def test_multiple_deals_accumulate_once_and_duplicate_event_is_ignored() -> None:
    repo, conn = _repository()
    reservation = repo.reserve_intent(_packet())
    intent_id = reservation["intent_id"]
    leg = repo.claim_leg(intent_id, "0:board_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "broker-order-2", {"intent_id": intent_id})
    first = {
        "broker_order_id": "broker-order-2",
        "quantity": 1000,
        "exchange_sequence": "deal-a",
        "event_time": "2026-07-13T09:01:01+08:00",
    }
    second = {**first, "exchange_sequence": "deal-b", "event_time": "2026-07-13T09:01:02+08:00"}
    repo.record_broker_event("DEAL_CALLBACK", first, source="test")
    repo.record_broker_event("DEAL_CALLBACK", first, source="test")
    repo.record_broker_event("DEAL_CALLBACK", second, source="test")
    stored = repo.list_legs(intent_id)[0]
    assert stored["filled_shares"] == 2000
    assert stored["status"] == "PARTIALLY_FILLED"
    assert conn.execute("SELECT COUNT(*) FROM broker_execution_events WHERE event_type='DEAL_CALLBACK'").fetchone()[0] == 2


def test_official_event_id_deduplicates_replayed_odd_lot_fill() -> None:
    repo, conn = _repository()
    reservation = repo.reserve_intent(_packet())
    leg = repo.claim_leg(reservation["intent_id"], "1:odd_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "odd-order-1", {"intent_id": reservation["intent_id"]})
    fill = {
        "broker_order_id": "odd-order-1", "event_id": "v1:SD:session:7",
        "filled_shares": 100, "event_time": "2026-07-13T09:01:01+08:00",
    }
    repo.record_broker_event("DEAL_CALLBACK", fill, source="test")
    repo.record_broker_event("DEAL_CALLBACK", {**fill, "event_time": "2026-07-13T09:01:02+08:00"}, source="test")
    assert repo.list_legs(reservation["intent_id"])[1]["filled_shares"] == 100
    assert conn.execute("SELECT COUNT(*) FROM broker_execution_events WHERE event_type='DEAL_CALLBACK'").fetchone()[0] == 1


def test_reconciliation_can_close_cancelled_order() -> None:
    repo, _ = _repository()
    reservation = repo.reserve_intent(_packet())
    intent_id = reservation["intent_id"]
    leg = repo.claim_leg(intent_id, "0:board_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "broker-order-3", {"intent_id": intent_id})
    repo.record_broker_event(
        "STATUS_RECONCILIATION",
        {"broker_order_id": "broker-order-3", "status": "Cancelled", "exchange_sequence": "cancel-a"},
        source="test",
    )
    assert repo.list_legs(intent_id)[0]["status"] == "CANCELLED"


def test_unknown_submit_recovers_by_six_character_client_tag() -> None:
    repo, _ = _repository()
    reservation = repo.reserve_intent(_packet())
    intent_id = reservation["intent_id"]
    leg = repo.claim_leg(intent_id, "0:board_lot")
    assert leg is not None
    repo.mark_submit_unknown(leg["leg_id"], "place_order_timeout", {"intent_id": intent_id})
    result = repo.record_broker_event(
        "STATUS_RECONCILIATION",
        {
            "client_tag": leg["client_tag"],
            "broker_order_id": "late-order-id",
            "status": "Submitted",
            "exchange_sequence": "late-ack-1",
        },
        source="restart_recovery",
    )
    assert result["matched"] is True
    recovered = repo.list_legs(intent_id)[0]
    assert recovered["status"] == "ACKNOWLEDGED"
    assert recovered["broker_order_id"] == "late-order-id"

def test_open_sell_shares_counts_other_open_sell_legs_of_the_symbol_today() -> None:
    repo, conn = _repository()
    repo.reserve_intent(_packet("repository-open-sell-001"))  # RESERVED legs: 3000 + 209
    assert repo.open_sell_shares("2026-07-13", "4953", exclude_key="repository-open-sell-002") == 3209
    assert repo.open_sell_shares("2026-07-13", "4953", exclude_key="repository-open-sell-001") == 0
    assert repo.open_sell_shares("2026-07-14", "4953", exclude_key="x") == 0
    assert repo.open_sell_shares("2026-07-13", "2330", exclude_key="x") == 0
    conn.execute("UPDATE broker_execution_legs SET status='FILLED' WHERE lot_type='board_lot'")
    assert repo.open_sell_shares("2026-07-13", "4953", exclude_key="x") == 209
    conn.execute("UPDATE broker_execution_legs SET status='REJECTED'")
    assert repo.open_sell_shares("2026-07-13", "4953", exclude_key="x") == 0


def _side_packet(key: str, *, symbol: str = "2330", side: str = "buy", shares: int = 500,
                 trade_date: str = "2026-07-13") -> dict:
    odd = shares % 1000
    board = (shares // 1000) * 1000
    legs = []
    if board:
        legs.append({"lotType": "board_lot", "shares": board, "finlabQuantity": board // 1000, "oddLot": False})
    if odd:
        legs.append({"lotType": "odd_lot", "shares": odd, "finlabQuantity": odd, "oddLot": True})
    return {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": key,
        "trade_date": trade_date,
        "approval": {"approved_by": "Wei", "scope": "pilot-2026-07-13"},
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1",
            "accountId": 1,
            "tradeDate": trade_date,
            "symbol": symbol,
            "side": side,
            "requestedShares": shares,
            "limitPrice": 100,
            "minPrice": 100,
            "maxPrice": 100,
            "orderLegs": legs,
        },
    }


def test_cr_r2_f5_system_sellable_shares_sql_ledger_exact_accounting() -> None:
    """CR r2 F5: system_sellable_shares counts ONLY broker-confirmed system buys minus filled & open sells."""
    repo, conn = _repository()
    # 0) No system buys -> 0 sellable.
    assert repo.system_sellable_shares("2330") == 0

    # 1) System buy of 500 reserved but no broker_order_id -> 0 sellable even if filled_shares tampered.
    buy1 = repo.reserve_intent(_side_packet("buy-no-oid", side="buy", shares=500))["intent_id"]
    conn.execute("UPDATE broker_execution_legs SET filled_shares=500 WHERE intent_id=?", [buy1])
    assert repo.system_sellable_shares("2330") == 0

    # 2) System buy of 500 acked + partially filled 300 -> 300 sellable.
    buy2 = repo.reserve_intent(_side_packet("buy-partial", side="buy", shares=500))["intent_id"]
    leg_buy2 = repo.claim_leg(buy2, "0:odd_lot")
    assert leg_buy2 is not None
    repo.mark_submit_ack(leg_buy2["leg_id"], "B-ORD-1", {"intent_id": buy2})
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "B-ORD-1", "quantity": 300, "price": 100, "exchange_sequence": "b1"},
        source="deal_callback",
    )
    assert repo.system_sellable_shares("2330") == 300

    # Complete remaining 200 fill -> 500 sellable.
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "B-ORD-1", "quantity": 200, "price": 100, "exchange_sequence": "b2"},
        source="deal_callback",
    )
    assert repo.system_sellable_shares("2330") == 500

    # 3) System sell of 200 partially fills 80 -> filled_sell=80, open_sell=120 -> sellable=300 (no double-count!).
    sell1 = repo.reserve_intent(_side_packet("sell-1", side="sell", shares=200))["intent_id"]
    leg_sell1 = repo.claim_leg(sell1, "0:odd_lot")
    assert leg_sell1 is not None
    repo.mark_submit_ack(leg_sell1["leg_id"], "S-ORD-1", {"intent_id": sell1})
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "S-ORD-1", "quantity": 80, "price": 101, "exchange_sequence": "s1"},
        source="deal_callback",
    )
    ledger = repo.system_position_ledger("2330")
    assert {k: ledger[k] for k in ("filled_buy_shares", "filled_sell_shares", "open_sell_shares", "sellable_shares")} == {
        "filled_buy_shares": 500,
        "filled_sell_shares": 80,
        "open_sell_shares": 120,
        "sellable_shares": 300,
    }
    assert ledger["has_system_buy"] is True
    assert ledger["ledger_shares"] == 420
    assert ledger["ledger_untrustworthy"] is False
    # Excluding sell-1 itself (for replay) restores full 500 sellable.
    assert repo.system_sellable_shares("2330", exclude_key="sell-1") == 500

    # Complete sell-1 fill (120 more -> 200 filled, 0 open) -> sellable stays 300.
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "S-ORD-1", "quantity": 120, "price": 101, "exchange_sequence": "s2"},
        source="deal_callback",
    )
    ledger2 = repo.system_position_ledger("2330")
    assert {k: ledger2[k] for k in ("filled_buy_shares", "filled_sell_shares", "open_sell_shares", "sellable_shares")} == {
        "filled_buy_shares": 500,
        "filled_sell_shares": 200,
        "open_sell_shares": 0,
        "sellable_shares": 300,
    }

    # Rejected sell leg (0 filled) does NOT reduce sellable shares.
    sell2 = repo.reserve_intent(_side_packet("sell-rej", side="sell", shares=100))["intent_id"]
    leg_sell2 = repo.claim_leg(sell2, "0:odd_lot")
    assert leg_sell2 is not None
    repo.mark_submit_rejected(leg_sell2["leg_id"], "broker_rejected", {"intent_id": sell2})
    assert repo.system_sellable_shares("2330") == 300


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({'execution': "d1"})):
        yield
