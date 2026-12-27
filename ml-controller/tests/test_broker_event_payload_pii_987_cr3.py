"""CR r3 (PR #943): one odd value must not erase a fill, and PII inside text is redacted too. Fake data only."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace

import pytest

from services.finlab_live_submit_service import _sanitize
from services.live_gateway_backfill_adapter import sanitize_sensitive_text, serialize_broker_event_payload_json
from test_broker_event_payload_pii_sanitization import (
    FAKE_ACCOUNT_ID,
    FAKE_PERSON_ID,
    FAKE_USERNAME,
    MASKED_ACCOUNT_ID,
    _all_event_rows,
    _drain_gateway_events,
    _make_gateway_and_world,
)

# Same text as repr(shioaji.Account(...)).
ACCOUNT_REPR = (
    f"StockAccount(person_id='{FAKE_PERSON_ID}', broker_id='9A95', account_id='{FAKE_ACCOUNT_ID}', "
    f"signed=true, username='{FAKE_USERNAME}')"
)
ACCOUNT_DICT = {"person_id": FAKE_PERSON_ID, "username": FAKE_USERNAME, "account_id": FAKE_ACCOUNT_ID}
TEXTS = [ACCOUNT_REPR, json.dumps(ACCOUNT_DICT), json.dumps(json.dumps(ACCOUNT_DICT)), str(ACCOUNT_DICT)]


class _ShioajiEnumLike:
    """shioaji enums claim to be str and Enum through __class__, yet json.dumps refuses them."""

    value = "Buy"

    @property
    def __class__(self):
        return _StrEnum


class _StrEnum(str, Enum):
    Buy = "Buy"


def _no_pii(text) -> None:
    for secret in (FAKE_PERSON_ID, FAKE_USERNAME, FAKE_ACCOUNT_ID):
        assert secret not in str(text)


def _leg(w):
    return w.gw_repo._query("SELECT * FROM broker_execution_legs ORDER BY rowid LIMIT 1", [], 5.0)[0]


def test_fill_with_shioaji_enum_keeps_its_shares_and_price():
    action = _ShioajiEnumLike()
    assert isinstance(action, str) and isinstance(action, Enum)
    with pytest.raises(TypeError):
        json.dumps(action)
    w, gw, _ = _make_gateway_and_world(requested=500, held=500)
    gw._on_fill(SimpleNamespace(org_event={
        "trade_id": "BO-1", "exchange_seq": "EX-1", "order_lot": "IntradayOdd", "quantity": 500, "price": 100.5,
        "ts": 1766714460.0, "action": action, "tick": Decimal("0.5"), "day": date(2026, 1, 2),
    }))
    _drain_gateway_events(gw)
    deals = [json.loads(r["payload_json"]) for r in _all_event_rows(w) if r["event_type"] == "DEAL_CALLBACK"]
    assert len(deals) == 1
    assert deals[0]["filled_shares"] == 500 and deals[0]["price"] == 100.5
    assert deals[0]["raw"]["action"] == "Buy"
    assert deals[0]["raw"]["tick"] == 0.5 and deals[0]["raw"]["day"] == "2026-01-02"
    leg = _leg(w)
    assert (leg["status"], leg["filled_shares"], leg["average_fill_price"]) == ("FILLED", 500, 100.5)


def test_one_unreadable_value_is_omitted_alone():
    class Hostile:
        def __getattr__(self, name):
            raise ValueError(ACCOUNT_REPR)

    stored = json.loads(serialize_broker_event_payload_json(
        {"broker_order_id": "BO-1", "filled_shares": 500, "price": 100.5, "bad": Hostile()}, event_type="DEAL_CALLBACK"))
    assert (stored["broker_order_id"], stored["filled_shares"], stored["price"]) == ("BO-1", 500, 100.5)
    assert stored["bad"]["payload_omitted"] is True
    _no_pii(stored)


@pytest.mark.parametrize("text", TEXTS)
def test_labeled_pii_inside_text_is_redacted(text):
    _no_pii(sanitize_sensitive_text(text, env={}))
    _no_pii(_sanitize(text, {}))


@pytest.mark.parametrize("text", TEXTS)
@pytest.mark.parametrize("method", ["mark_submit_unknown", "mark_submit_rejected"])
def test_submit_error_text_never_stores_pii(method, text):
    w, _, _ = _make_gateway_and_world()
    leg = _leg(w)
    getattr(w.gw_repo, method)(leg["leg_id"], f"AccountNotSignError:{text}", {"intent_id": leg["intent_id"]})
    _no_pii(_leg(w)["last_error"])
    assert _leg(w)["last_error"].startswith("AccountNotSignError:")
    rows = [r["payload_json"] for r in _all_event_rows(w)]
    assert any("AccountNotSignError" in r for r in rows)
    _no_pii(rows)


@pytest.mark.parametrize("text", TEXTS)
def test_callback_message_text_never_stores_pii(text):
    w, gw, _ = _make_gateway_and_world()
    gw._on_order_update(SimpleNamespace(status="Failed", order_id="BO-1", org_event={
        "event_id": "E1", "operation": {"op_type": "New", "op_code": "88", "op_msg": f"err {text}"},
        "order": {"id": "BO-1", "seqno": "S1", "account": text}, "status": {"id": "BO-1"},
    }))
    _drain_gateway_events(gw)
    rows = [r["payload_json"] for r in _all_event_rows(w) if r["event_type"] == "ORDER_CALLBACK"]
    assert len(rows) == 1 and "err " in rows[0]
    _no_pii(rows)


def test_field_spelling_variants_and_operator_text():
    stored = json.loads(serialize_broker_event_payload_json({
        "account_scope": "live:sinopac:trial",
        "a": {"personId": FAKE_PERSON_ID, "User-Name": FAKE_USERNAME, "accountId": FAKE_ACCOUNT_ID},
        "wei_approval_text": "account_id=trial-note",
    }))
    assert stored == {"account_scope": "live:sinopac:trial", "a": {"accountId": MASKED_ACCOUNT_ID},
                      # Replays compare operator text, so it is stored verbatim.
                      "wei_approval_text": "account_id=trial-note"}
