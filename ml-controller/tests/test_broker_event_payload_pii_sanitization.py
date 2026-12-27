"""Wei 12/27 AQ (Card #987 / PR #943): strip/mask PII before persisting
`broker_execution_events.payload_json` across EVERY write path.

Invariants verified:
1. Single shared recursive sanitizer (`sanitize_broker_event_payload_for_storage` +
   `serialize_broker_event_payload_json`) shares the exact field-name definitions
   used by `_KV_SECRET_RE` (no duplicate field lists).
2. `person_id`, `username`, `broker_id`, `web_id` (and secret keys) are REMOVED;
   `account_id` keeps ONLY the last 3 characters (`****543`; <=3 chars masked fully).
3. `account_scope` is NEVER modified (used by `_matches_saved` / `supersedes` checks).
4. Trading/audit fields (`broker_order_id`, `ordno`, `seqno`, `price`, `shares`,
   `quantity`, `filled_at`, `ts`, `fill_seq`, `client_tag`, `symbol`, `side`,
   `fee_twd`, `tax_twd`) remain 100% identical; reconciliation & idempotency unchanged.
5. In-memory dicts/objects passed to callbacks or backfill are NEVER mutated.
6. Parse-failure / unparseable objects NEVER fall back to `str()`/`repr()`; they
   persist strictly `{"event_type": ..., "payload_omitted": True, "detail": "payload 已略過"}`.
7. Mutation kill proof: bypassing the sanitizer to identity causes the DB-readback
   PII assertion to fail RED.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from services import live_gateway_backfill_adapter as adapter
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway, _raw_payload
from services.live_gateway_backfill_adapter import (
    PAYLOAD_OMITTED_DETAIL,
    _DROP_PII_AND_SECRET_FIELDS,
    _KV_SECRET_RE,
    _MASK_LAST3_PII_FIELDS,
    sanitize_broker_event_payload_for_storage,
    serialize_broker_event_payload_json,
)
from services.live_ledger import LiveLedger
from services.live_position_alignment import (
    MISSED_FILL_MANUAL_SOURCE,
    align_ledger_with_broker,
    record_missed_fill,
)
from test_live_gateway_auto_backfill_wiring_987 import (
    SECRET_ENV,
    FakeBrokerApi,
    FakeSinopacAccount,
    OpenSubmissionControl,
    _leg_by_boid,
    _live_cfg,
    _make_world,
    _stock_deal_event,
)
from test_live_intake import DAY, NEXT, _order, _tw


FAKE_PERSON_ID = "A123456789"
FAKE_USERNAME = "TEST_USER_NAME"
FAKE_ACCOUNT_ID = "9876543"
MASKED_ACCOUNT_ID = "****543"
FAKE_BROKER_ID = "9A95"
FAKE_WEB_ID = "WEB998877"
ACCOUNT_SCOPE = "live:sinopac:trial-987"
APPROVAL_SHA = "a" * 64


class _OrderEventDictLike:
    """Mimics shioaji 1.7.7 OrderEventDict: .get()/.keys() only, not Mapping, no attrs."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def keys(self):
        return list(self._data.keys())


class _UnparseableBrokerObject:
    """Opaque object whose str()/repr() embeds raw PII (both labeled and bare)."""

    def __repr__(self) -> str:
        return (
            f"OpaqueShioajiEvent(person_id={FAKE_PERSON_ID!r}, username={FAKE_USERNAME!r}, "
            f"account_id={FAKE_ACCOUNT_ID!r}, raw={FAKE_PERSON_ID}/{FAKE_USERNAME}/{FAKE_ACCOUNT_ID})"
        )

    def __str__(self) -> str:
        return self.__repr__()


class _BrokenMappingLike:
    """Looks mapping-like (.get/.keys) but raises during .keys() and leaks PII in repr()."""

    def get(self, key: str, default: Any = None) -> Any:
        raise RuntimeError(f"boom {FAKE_PERSON_ID} {FAKE_USERNAME} {FAKE_ACCOUNT_ID}")

    def keys(self):
        raise RuntimeError(f"boom {FAKE_PERSON_ID} {FAKE_USERNAME} {FAKE_ACCOUNT_ID}")

    def __repr__(self) -> str:
        return f"BrokenMap({FAKE_PERSON_ID}, {FAKE_USERNAME}, {FAKE_ACCOUNT_ID})"


def _all_event_rows(world) -> list[dict[str, Any]]:
    return world.gw_repo._query(
        "SELECT event_id, event_type, source, payload_json FROM broker_execution_events ORDER BY rowid ASC",
        [],
        5.0,
    )


def _assert_db_has_zero_pii(rows: list[dict[str, Any]]) -> None:
    assert rows, "expected at least one row in broker_execution_events"
    for row in rows:
        raw_json = str(row.get("payload_json") or "")
        assert FAKE_PERSON_ID not in raw_json, f"person_id leaked in {row['event_type']}/{row['source']}: {raw_json}"
        assert FAKE_USERNAME not in raw_json, f"username leaked in {row['event_type']}/{row['source']}: {raw_json}"
        assert FAKE_ACCOUNT_ID not in raw_json, f"full account_id leaked in {row['event_type']}/{row['source']}: {raw_json}"
        assert FAKE_BROKER_ID not in raw_json, f"broker_id leaked in {row['event_type']}/{row['source']}: {raw_json}"
        assert FAKE_WEB_ID not in raw_json, f"web_id leaked in {row['event_type']}/{row['source']}: {raw_json}"


def _make_gateway_and_world(api: FakeBrokerApi | None = None, *, requested: int = 500, held: int = 500):
    w = _make_world()
    w.run([_order(1, "buy", requested, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = held
    clock = lambda: _tw(NEXT, "08:40")
    broker_api = api or FakeBrokerApi(holdings={"2330": held})
    gw = PersistentFinlabExecutionGateway(
        w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(broker_api),
        submission_control=OpenSubmissionControl(),
        clock=clock,
        now=lambda: clock().astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        holdings_query=lambda _acct: {"2330": held},
    )
    return w, gw, broker_api


def _drain_gateway_events(gw: PersistentFinlabExecutionGateway) -> list[dict[str, Any]]:
    results = []
    while not gw._events.empty():
        event_type, payload, source = gw._events.get_nowait()
        results.append(gw.repository.record_broker_event(event_type, payload, source=source))
    return results


def test_shared_field_definitions_and_recursive_sanitizer_unit():
    # Single-owner field list: _KV_SECRET_RE derives from the exact same sets, and account_scope is excluded.
    assert "account_scope" not in _MASK_LAST3_PII_FIELDS
    assert "account_scope" not in _DROP_PII_AND_SECRET_FIELDS
    assert {"person_id", "username", "broker_id", "web_id"} <= _DROP_PII_AND_SECRET_FIELDS
    assert "account_id" in _MASK_LAST3_PII_FIELDS
    for key in _MASK_LAST3_PII_FIELDS | _DROP_PII_AND_SECRET_FIELDS:
        assert _KV_SECRET_RE.search(f"{key}=secret123"), f"_KV_SECRET_RE missing shared key {key}"

    nested_account = _OrderEventDictLike({
        "account_type": "S",
        "person_id": FAKE_PERSON_ID,
        "Person_ID": FAKE_PERSON_ID,
        "username": FAKE_USERNAME,
        "UserName": FAKE_USERNAME,
        "account_id": FAKE_ACCOUNT_ID,
        "broker_id": FAKE_BROKER_ID,
        "web_id": FAKE_WEB_ID,
        "signed": True,
    })
    original = {
        "broker_order_id": "BO-1",
        "ordno": "ORD01",
        "seqno": "SEQ01",
        "price": 100.5,
        "shares": 500,
        "quantity": 500,
        "filled_at": "2026-12-26T02:01:00+00:00",
        "ts": 1766714460.0,
        "fill_seq": "FSEQ-1",
        "client_tag": "TAG987",
        "symbol": "2330",
        "side": "buy",
        "fee_twd": 20.0,
        "tax_twd": 0.0,
        "account_scope": ACCOUNT_SCOPE,
        "order": _OrderEventDictLike({
            "id": "BO-1",
            "account": nested_account,
            "items": [
                {"ACCOUNT_ID": "1234567", "PERSON_ID": FAKE_PERSON_ID, "qty": 100},
                {"account_id": "123", "username": FAKE_USERNAME},
                {"account_id": "12"},
                {"account_id": ""},
                {"account_id": None},
                {"account_id": 9876543},
            ],
        }),
    }
    original_snapshot = copy.deepcopy({
        "person_id": nested_account.get("person_id"),
        "username": nested_account.get("username"),
        "account_id": nested_account.get("account_id"),
        "account_scope": original["account_scope"],
    })

    cleaned = sanitize_broker_event_payload_for_storage(original, event_type="ORDER_CALLBACK")
    raw_json = serialize_broker_event_payload_json(original, event_type="ORDER_CALLBACK")

    # Zero raw PII anywhere in serialized JSON.
    for secret in (FAKE_PERSON_ID, FAKE_USERNAME, FAKE_ACCOUNT_ID, "1234567", FAKE_BROKER_ID, FAKE_WEB_ID):
        assert secret not in raw_json

    # Account masking rules + short account full mask + idempotency.
    acc = cleaned["order"]["account"]
    assert "person_id" not in acc and "Person_ID" not in acc
    assert "username" not in acc and "UserName" not in acc
    assert "broker_id" not in acc and "web_id" not in acc
    assert acc["account_id"] == MASKED_ACCOUNT_ID
    assert acc["account_type"] == "S" and acc["signed"] is True

    items = cleaned["order"]["items"]
    assert items[0] == {"ACCOUNT_ID": "****567", "qty": 100}
    assert items[1] == {"account_id": "***"}
    assert items[2] == {"account_id": "**"}
    assert items[3] == {"account_id": ""}
    assert items[4] == {"account_id": None}
    assert items[5] == {"account_id": MASKED_ACCOUNT_ID}

    # Idempotent on second pass.
    assert sanitize_broker_event_payload_for_storage(cleaned, event_type="ORDER_CALLBACK") == cleaned

    # account_scope and all trading/audit fields preserved verbatim.
    assert cleaned["account_scope"] == ACCOUNT_SCOPE
    for k in (
        "broker_order_id", "ordno", "seqno", "price", "shares", "quantity",
        "filled_at", "ts", "fill_seq", "client_tag", "symbol", "side", "fee_twd", "tax_twd",
    ):
        assert cleaned[k] == original[k]

    # Original in-memory objects MUST NOT be mutated.
    assert nested_account.get("person_id") == original_snapshot["person_id"]
    assert nested_account.get("username") == original_snapshot["username"]
    assert nested_account.get("account_id") == original_snapshot["account_id"]
    assert original["account_scope"] == original_snapshot["account_scope"]


def test_realtime_order_update_and_fill_callbacks_strip_pii_without_mutating_memory():
    w, gw, _ = _make_gateway_and_world(requested=500, held=500)

    # 1. Real-time _on_order_update with nested OrderEventDict order.account + plain dict variant.
    nested_order_account = _OrderEventDictLike({
        "account_type": "S",
        "person_id": FAKE_PERSON_ID,
        "username": FAKE_USERNAME,
        "account_id": FAKE_ACCOUNT_ID,
        "broker_id": FAKE_BROKER_ID,
    })
    order_event_dict = _OrderEventDictLike({
        "event_id": "EVT-ORD-PII-1",
        "operation": _OrderEventDictLike({"op_type": "New", "op_code": "00"}),
        "order": _OrderEventDictLike({
            "id": "BO-1",
            "ordno": "ORD-001",
            "seqno": "SEQ-ORD-1",
            "custom_field": "TAG1",
            "price": 100.0,
            "quantity": 500,
            "account": nested_order_account,
        }),
        "status": _OrderEventDictLike({
            "id": "BO-1",
            "status": "Submitted",
            "exchange_ts": "2026-12-26T02:00:00+00:00",
        }),
    })
    order_event_plain = {
        "event_id": "EVT-ORD-PII-2",
        "operation": {"op_type": "New", "op_code": "00"},
        "order": {
            "id": "BO-1",
            "ordno": "ORD-002",
            "seqno": "SEQ-ORD-2",
            "custom_field": "TAG1",
            "account": {
                "person_id": FAKE_PERSON_ID,
                "username": FAKE_USERNAME,
                "account_id": FAKE_ACCOUNT_ID,
                "broker_id": FAKE_BROKER_ID,
            },
        },
        "status": {"id": "BO-1", "status": "Submitted", "exchange_ts": "2026-12-26T02:00:05+00:00"},
    }
    plain_order_copy = copy.deepcopy(order_event_plain)

    gw._on_order_update(SimpleNamespace(org_event=order_event_dict, status="Submitted", order_id="BO-1"))
    gw._on_order_update(SimpleNamespace(org_event=order_event_plain, status="Submitted", order_id="BO-1"))

    # 2. Real-time _on_fill with OrderEventDict containing top-level + nested PII.
    fill_dict = {
        "trade_id": "BO-1",
        "event_id": "EVT-DEAL-PII-1",
        "custom_field": "TAG1",
        "order_lot": "IntradayOdd",
        "quantity": 500,
        "price": 100.5,
        "ts": "2026-12-26T02:01:00+00:00",
        "exchange_seq": "EX-DEAL-PII-1",
        "person_id": FAKE_PERSON_ID,
        "username": FAKE_USERNAME,
        "account_id": FAKE_ACCOUNT_ID,
        "broker_id": FAKE_BROKER_ID,
        "web_id": FAKE_WEB_ID,
    }
    fill_event = _OrderEventDictLike(dict(fill_dict))
    gw._on_fill(SimpleNamespace(org_event=fill_event))

    _drain_gateway_events(gw)

    # Original in-memory objects MUST remain untouched.
    assert nested_order_account.get("person_id") == FAKE_PERSON_ID
    assert nested_order_account.get("username") == FAKE_USERNAME
    assert nested_order_account.get("account_id") == FAKE_ACCOUNT_ID
    assert order_event_plain == plain_order_copy
    assert fill_event.get("person_id") == FAKE_PERSON_ID
    assert fill_event.get("username") == FAKE_USERNAME
    assert fill_event.get("account_id") == FAKE_ACCOUNT_ID

    # Direct DB readback of EVERY row in broker_execution_events.
    rows = _all_event_rows(w)
    _assert_db_has_zero_pii(rows)

    order_rows = [r for r in rows if r["event_type"] == "ORDER_CALLBACK"]
    assert len(order_rows) == 2
    for row in order_rows:
        parsed = json.loads(row["payload_json"])
        acc = parsed["raw"]["order"]["account"]
        assert acc["account_id"] == MASKED_ACCOUNT_ID
        assert "person_id" not in acc and "username" not in acc and "broker_id" not in acc
        assert parsed["broker_order_id"] == "BO-1"

    deal_rows = [r for r in rows if r["event_type"] == "DEAL_CALLBACK"]
    assert len(deal_rows) == 1
    deal_parsed = json.loads(deal_rows[0]["payload_json"])
    assert deal_parsed["raw"]["account_id"] == MASKED_ACCOUNT_ID
    assert "person_id" not in deal_parsed["raw"]
    assert "username" not in deal_parsed["raw"]
    assert deal_parsed["broker_order_id"] == "BO-1"
    assert deal_parsed["filled_shares"] == 500
    assert deal_parsed["price"] == 100.5
    assert deal_parsed["exchange_sequence"] == "EX-DEAL-PII-1"

    # Reconciliation/leg update completely unchanged.
    leg = _leg_by_boid(w, "BO-1")
    assert leg["filled_shares"] == 500
    assert leg["average_fill_price"] == 100.5
    assert leg["status"] == "FILLED"


def test_auto_backfill_poll_recovery_manual_backfill_alignment_and_corp_action_strip_pii_and_keep_account_scope():
    # --- Path A: Pre-open auto-backfill (reconcile_prior_day_fills_before_open -> record_missed_fill) ---
    deal_with_pii = _stock_deal_event(
        trade_id="BO-1",
        quantity=500,
        price=101.25,
        exchange_seq="EX-AUTO-1",
        account_id=FAKE_ACCOUNT_ID,
        broker_id=FAKE_BROKER_ID,
    )
    deal_with_pii[1]["person_id"] = FAKE_PERSON_ID
    deal_with_pii[1]["username"] = FAKE_USERNAME
    deal_with_pii[1]["web_id"] = FAKE_WEB_ID
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[deal_with_pii])
    w, gw, _ = _make_gateway_and_world(api, requested=500, held=500)
    from services.live_gateway_backfill_adapter import build_shioaji_fill_history_query

    gw._account = FakeSinopacAccount(api)
    gw._started = True
    gw._connected = True
    fill_query = build_shioaji_fill_history_query(
        lambda: gw._account,
        env={**SECRET_ENV, "SHIOAJI_ACCOUNT_ID": FAKE_ACCOUNT_ID},
    )
    res_auto = gw.reconcile_prior_day_fills_before_open(
        trade_date=NEXT,
        query_broker_fills=fill_query,
        broker_holdings={"2330": 500},
        account_scope=ACCOUNT_SCOPE,
    )
    assert res_auto["status"] == "ok"
    assert len(res_auto["backfilled_legs"]) == 1
    assert res_auto["backfilled_legs"][0]["filled_shares"] == 500
    assert res_auto["backfilled_legs"][0]["average_fill_price"] == 101.25
    # Original deal dict in memory not mutated.
    assert deal_with_pii[1]["person_id"] == FAKE_PERSON_ID
    assert deal_with_pii[1]["account_id"] == FAKE_ACCOUNT_ID

    # --- Path B: Order-status polling / broker order recovery (reconcile_once + direct STATUS_RECONCILIATION) ---
    trade_obj = SimpleNamespace(
        status=SimpleNamespace(
            id="BO-1",
            status="Filled",
            deal_quantity=500,
            deals=[SimpleNamespace(quantity=500, price=101.25)],
            modified_time="2026-12-26T02:02:00+00:00",
        ),
        order=SimpleNamespace(
            id="BO-1",
            custom_field="TAG1",
            order_lot="IntradayOdd",
            ordno="ORD-POLL-1",
            seqno="SEQ-POLL-1",
            account={"person_id": FAKE_PERSON_ID, "username": FAKE_USERNAME, "account_id": FAKE_ACCOUNT_ID},
        ),
    )
    api.trades = [trade_obj]
    rec_summary = gw.reconcile_once()
    assert rec_summary["status"] == "ok"
    # Direct STATUS_RECONCILIATION containing nested PII also sanitized.
    poll_payload = {
        "broker_order_id": "BO-1",
        "client_tag": "TAG1",
        "status": "Filled",
        "filled_shares": 500,
        "average_fill_price": 101.25,
        "modified_time": "2026-12-26T02:02:30+00:00",
        "event_time": "2026-12-26T02:02:30+00:00",
        "exchange_sequence": "SEQ-POLL-PII",
        "raw_account": {
            "person_id": FAKE_PERSON_ID,
            "username": FAKE_USERNAME,
            "account_id": FAKE_ACCOUNT_ID,
        },
    }
    w.gw_repo.record_broker_event("STATUS_RECONCILIATION", poll_payload, source="shioaji_update_status")
    assert poll_payload["raw_account"]["person_id"] == FAKE_PERSON_ID  # in-memory untouched

    # --- Path C: Manual backfill (record_missed_fill) on a second leg with account_scope + wei_approval ---
    w2 = _make_world()
    w2.run([_order(2, "buy", 300, 102.0, day=DAY, hhmm="10:05")], _tw(DAY, "10:06"))
    w2.broker.holdings["2330"] = 300
    approval_with_pii = {
        "approver": "wei",
        "approved_at": "2026-12-27T01:00:00+00:00",
        "note": "manual missed fill",
        "person_id": FAKE_PERSON_ID,
        "username": FAKE_USERNAME,
        "account_id": FAKE_ACCOUNT_ID,
    }
    res_manual = record_missed_fill(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        broker_order_id="BO-1",
        shares=300,
        price=102.5,
        filled_at="2026-12-26T02:05:30+00:00",
        actor="m1-c",
        source=MISSED_FILL_MANUAL_SOURCE,
        fill_seq="MAN-SEQ-1",
        symbol="2330",
        side="buy",
        trade_date=DAY,
        fee_twd=20.0,
        tax_twd=0.0,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        evidence_sha256=APPROVAL_SHA,
        wei_approval=approval_with_pii,
        broker_holdings={"2330": 300},
        now=datetime(2026, 12, 27, 1, 0, tzinfo=timezone.utc),
    )
    assert res_manual["ok"] is True
    assert res_manual["status"] == "backfilled"
    assert res_manual["leg_filled_shares"] == 300
    # Idempotent replay still succeeds cleanly!
    res_manual_replay = record_missed_fill(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        broker_order_id="BO-1",
        shares=300,
        price=102.5,
        filled_at="2026-12-26T02:05:30+00:00",
        actor="m1-c",
        source=MISSED_FILL_MANUAL_SOURCE,
        fill_seq="MAN-SEQ-1",
        symbol="2330",
        side="buy",
        trade_date=DAY,
        fee_twd=20.0,
        tax_twd=0.0,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        evidence_sha256=APPROVAL_SHA,
        wei_approval=approval_with_pii,
        broker_holdings={"2330": 300},
        now=datetime(2026, 12, 27, 1, 0, tzinfo=timezone.utc),
    )
    assert res_manual_replay["ok"] is True and res_manual_replay["replayed"] is True

    # --- Path D: align_ledger_with_broker + supersedes + _matches_saved replay (account_scope untouched!) ---
    align_res = align_ledger_with_broker(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        {"2330": 200},
        actor="m1-c",
        reason="emergency manual sell",
        request_id="ALIGN-PII-1",
        evidence_sha256=APPROVAL_SHA,
        wei_approval=approval_with_pii,
        alignment_kind="manual_sell",
        net_proceeds_twd=10100.0,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        today=NEXT,
        now=datetime(2026, 12, 27, 1, 5, tzinfo=timezone.utc),
    )
    assert align_res["aligned"] is True
    # Replay must match saved via _matches_saved and account_scope!
    align_replay = align_ledger_with_broker(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        {"2330": 200},
        actor="m1-c",
        reason="emergency manual sell",
        request_id="ALIGN-PII-1",
        evidence_sha256=APPROVAL_SHA,
        wei_approval=approval_with_pii,
        alignment_kind="manual_sell",
        net_proceeds_twd=10100.0,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        today=NEXT,
        now=datetime(2026, 12, 27, 1, 5, tzinfo=timezone.utc),
    )
    assert align_replay["status"] == "idempotent_replay"
    # Supersedes check verifies target.get("account_scope") == clean_scope!
    align_supersede = align_ledger_with_broker(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        {"2330": 200},
        actor="m1-c",
        reason="corrected net proceeds",
        request_id="ALIGN-PII-2",
        evidence_sha256=APPROVAL_SHA,
        wei_approval=approval_with_pii,
        alignment_kind="manual_sell",
        net_proceeds_twd=10150.0,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        supersedes_alignment_id="ALIGN-PII-1",
        today=NEXT,
        now=datetime(2026, 12, 27, 1, 6, tzinfo=timezone.utc),
    )
    assert align_supersede["status"] == "aligned"

    # --- Path E: LiveLedger.record_corporate_action_confirmation ---
    ledger = LiveLedger(
        query=w2.gw_repo._query,
        execute=w2.gw_repo._execute,
        now=lambda: datetime(2026, 12, 27, 1, 10, tzinfo=timezone.utc),
    )
    corp = ledger.record_corporate_action_confirmation(
        confirmation_id="CA-PII-1",
        account_scope=ACCOUNT_SCOPE,
        business_date=NEXT,
        symbol="2330",
        event_type="stock_dividend",
        wei_approval_text="Wei approved 2026-12-27",
        evidence_sha256=APPROVAL_SHA,
        actor="m1-c",
    )
    assert corp["account_scope"] == ACCOUNT_SCOPE

    # Verify DB readback on BOTH worlds: ZERO PII anywhere, account_scope 100% preserved, masked account_id present!
    rows_w1 = _all_event_rows(w)
    rows_w2 = _all_event_rows(w2)
    _assert_db_has_zero_pii(rows_w1)
    _assert_db_has_zero_pii(rows_w2)

    # Verify auto-backfill DEAL_CALLBACK preserved all audit fields + account_scope verbatim.
    auto_deals = [r for r in rows_w1 if r["event_type"] == "DEAL_CALLBACK"]
    assert len(auto_deals) == 1
    auto_payload = json.loads(auto_deals[0]["payload_json"])
    assert auto_payload["account_scope"] == ACCOUNT_SCOPE
    assert auto_payload["broker_order_id"] == "BO-1"
    assert auto_payload["filled_shares"] == 500
    assert auto_payload["price"] == 101.25
    assert auto_payload["fill_seq"] == "EX-AUTO-1"

    # Verify poll STATUS_RECONCILIATION with raw_account masked account_id to ****543.
    poll_pii_rows = [
        json.loads(r["payload_json"])
        for r in rows_w1
        if r["event_type"] == "STATUS_RECONCILIATION" and "raw_account" in str(r["payload_json"])
    ]
    assert len(poll_pii_rows) == 1
    assert poll_pii_rows[0]["raw_account"] == {"account_id": MASKED_ACCOUNT_ID}

    # Verify manual backfill + alignment + corporate action preserved account_scope verbatim!
    for row in rows_w2:
        parsed = json.loads(row["payload_json"])
        if "account_scope" in parsed:
            assert parsed["account_scope"] == ACCOUNT_SCOPE
        if isinstance(parsed.get("wei_approval"), dict):
            assert parsed["wei_approval"].get("account_id") == MASKED_ACCOUNT_ID
            assert "person_id" not in parsed["wei_approval"]
            assert "username" not in parsed["wei_approval"]


def test_parse_failure_fallback_omits_payload_with_zero_pii():
    w, gw, _ = _make_gateway_and_world(requested=500, held=500)

    opaque = _UnparseableBrokerObject()
    broken = _BrokenMappingLike()

    # 1. _raw_payload itself NEVER calls repr() on unparseable or broken objects.
    for obj in (opaque, broken):
        raw_ord = _raw_payload(obj, event_type="ORDER_CALLBACK")
        assert raw_ord == {
            "event_type": "ORDER_CALLBACK",
            "payload_omitted": True,
            "detail": PAYLOAD_OMITTED_DETAIL,
        }
        assert "repr" not in raw_ord

    # 2. Real-time _on_order_update and _on_fill with unparseable objects.
    gw._on_order_update(opaque)
    gw._on_fill(opaque)
    gw._on_order_update(SimpleNamespace(org_event=broken))
    gw._on_fill(SimpleNamespace(org_event=broken))
    _drain_gateway_events(gw)

    # 3. Direct record_broker_event with unparseable payload AND nested unparseable/broken values.
    w.gw_repo.record_broker_event("ORDER_CALLBACK", opaque, source="shioaji_order_callback")  # type: ignore[arg-type]
    w.gw_repo.record_broker_event("ORDER_CALLBACK", broken, source="shioaji_order_callback")  # type: ignore[arg-type]
    w.gw_repo.record_broker_event(
        "ORDER_CALLBACK",
        {"broker_order_id": "BO-1", "exchange_sequence": "SEQ-OPAQUE", "raw": opaque},
        source="shioaji_order_callback",
    )
    w.gw_repo.record_broker_event(
        "ORDER_CALLBACK",
        {"broker_order_id": "BO-1", "exchange_sequence": "SEQ-BROKEN", "raw": broken},
        source="shioaji_order_callback",
    )

    rows = _all_event_rows(w)
    _assert_db_has_zero_pii(rows)

    omitted_rows = [r for r in rows if PAYLOAD_OMITTED_DETAIL in str(r["payload_json"])]
    assert len(omitted_rows) >= 7, f"expected omitted marker on all parse-failure rows, got {len(omitted_rows)}"
    broken_nested = [
        json.loads(r["payload_json"])
        for r in omitted_rows
        if "SEQ-BROKEN" in str(r["payload_json"])
    ]
    assert len(broken_nested) == 1
    assert broken_nested[0]["broker_order_id"] == "BO-1"
    assert broken_nested[0]["raw"]["payload_omitted"] is True
    assert broken_nested[0]["raw"]["detail"] == PAYLOAD_OMITTED_DETAIL
    for row in omitted_rows:
        parsed = json.loads(row["payload_json"])
        marker = parsed if parsed.get("payload_omitted") is True else parsed.get("raw")
        assert isinstance(marker, dict)
        assert marker.get("payload_omitted") is True
        assert marker.get("detail") == PAYLOAD_OMITTED_DETAIL
        assert str(marker.get("event_type") or "").strip() != ""


def test_mutation_kill_disabling_sanitizer_turns_db_readback_red(monkeypatch):
    """Mutation kill proof: bypassing the shared sanitizer to identity MUST fail DB-readback assertions."""
    monkeypatch.setattr(adapter, "sanitize_broker_event_payload_for_storage", lambda payload, **_kw: payload)

    # Path 1: real-time callback -> record_broker_event.
    w, gw, _ = _make_gateway_and_world(requested=500, held=500)
    gw._on_order_update(
        SimpleNamespace(
            org_event={
                "event_id": "EVT-MUT-1",
                "operation": {"op_type": "New", "op_code": "00"},
                "order": {
                    "id": "BO-1",
                    "seqno": "SEQ-MUT-1",
                    "account": {
                        "person_id": FAKE_PERSON_ID,
                        "username": FAKE_USERNAME,
                        "account_id": FAKE_ACCOUNT_ID,
                    },
                },
                "status": {"id": "BO-1", "status": "Submitted"},
            },
            status="Submitted",
            order_id="BO-1",
        )
    )
    _drain_gateway_events(gw)
    with pytest.raises(AssertionError, match="leaked"):
        _assert_db_has_zero_pii(_all_event_rows(w))

    # Path 2: manual backfill -> record_missed_fill (live_position_alignment.py write path).
    w2 = _make_world()
    w2.run([_order(3, "buy", 200, 100.0, day=DAY, hhmm="10:10")], _tw(DAY, "10:11"))
    w2.broker.holdings["2330"] = 200
    record_missed_fill(
        w2.gw_repo._query,
        w2.gw_repo._execute,
        broker_order_id="BO-1",
        shares=200,
        price=100.0,
        filled_at="2026-12-26T02:10:30+00:00",
        actor="m1-c",
        source=MISSED_FILL_MANUAL_SOURCE,
        fill_seq="MUT-SEQ-2",
        symbol="2330",
        side="buy",
        trade_date=DAY,
        business_date=NEXT,
        account_scope=ACCOUNT_SCOPE,
        enforce_unclosed_snapshot=True,
        evidence_sha256=APPROVAL_SHA,
        wei_approval={
            "approver": "wei",
            "approved_at": "2026-12-27T01:00:00+00:00",
            "person_id": FAKE_PERSON_ID,
            "username": FAKE_USERNAME,
            "account_id": FAKE_ACCOUNT_ID,
        },
        broker_holdings={"2330": 200},
        now=datetime(2026, 12, 27, 1, 0, tzinfo=timezone.utc),
    )
    with pytest.raises(AssertionError, match="leaked"):
        _assert_db_has_zero_pii(_all_event_rows(w2))
