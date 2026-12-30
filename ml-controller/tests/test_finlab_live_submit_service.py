from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from pathlib import Path
import sys
import time
import traceback
from types import SimpleNamespace
from typing import Any, Mapping

import pytest


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_contract import packet_hash, sign_packet  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.finlab_execution_gateway import BrokerOrderRejected  # noqa: E402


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


def _format_record(record: logging.LogRecord) -> str:
    return logging.Formatter().format(record)


def test_unknown_submit_outcome_returns_only_fixed_error_code_and_scrubs_server_log(
    tmp_path: Path,
    caplog: Any,
) -> None:
    jwt_token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signaturevalue123"
    bearer_token = "tok_live_abc123XYZ"
    raw_exc_marker = "broker-socket-reset-raw-exception-text"
    raw_msg = (
        f"{raw_exc_marker} /app/services/finlab_live_submit_service.py "
        f"symbol=4953 2330.TW price=142 shares=3209 qty=209 amount=455678 "
        f"NT$123,456 987,654.50元 api_key=api-key secret=secret-key "
        f"Bearer {bearer_token} jwt={jwt_token} "
        f"cert-password unit-test-signing-secret"
    )

    class SecretLeakingGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                exc = RuntimeError(raw_msg)
                exc.status_code = 502  # type: ignore[attr-defined]
                raise exc
            return f"order-{len(self.calls)}"

    repo = MemoryRepository()
    gateway = SecretLeakingGateway()
    packet = _packet()

    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        first = _run(tmp_path, repo, gateway, packet)

    # Caller unknown-outcome contract stays intact with fixed error code only.
    assert first["status"] == "unknown"
    assert first["reason"] == "broker_submit_outcome_unknown_reconciliation_required"
    assert first["error_code"] == "broker_submit_outcome_unknown"
    assert "error" not in first
    assert "trace_tail" not in first
    assert "error_type" not in first
    assert [row["status"] for row in first["legs"]] == ["ACKNOWLEDGED", "UNKNOWN"]
    assert first["legs"][1]["last_error"] == "broker_submit_outcome_unknown"

    # Response must NEVER expose container paths, traceback lines, raw exception text, or secrets.
    serialized = json.dumps(first, ensure_ascii=False)
    for forbidden in (
        raw_exc_marker,
        "Traceback",
        'File "',
        "/app/services/",
        "finlab_live_submit_service.py",
        "test_finlab_live_submit_service.py",
        "api-key",
        "secret-key",
        "cert-password",
        "unit-test-signing-secret",
        bearer_token,
        jwt_token,
    ):
        assert forbidden not in serialized, f"Response leaked forbidden diagnostic/secret: {forbidden}"

    # Server log is single-line, allowlist-only: intent_id, leg_key, error_code, error_type, status_code, hash, frames.
    error_records = [rec for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert len(error_records) == 1
    rec = error_records[0]
    assert rec.exc_info is None
    formatted = _format_record(rec)
    assert "\n" not in formatted and "\r" not in formatted
    expected_hash = hashlib.sha256(raw_msg.encode("utf-8")).hexdigest()[:8]
    assert f"intent_id={first['intent_id']}" in formatted
    assert "leg_key=1:odd_lot" in formatted
    assert "error_code=broker_submit_outcome_unknown" in formatted
    assert "error_type=RuntimeError" in formatted
    assert "status_code=502" in formatted
    assert f"msg_len={len(raw_msg)}" in formatted
    assert f"msg_sha256={expected_hash}" in formatted
    assert "frames=" in formatted
    assert "submit_leg:" in formatted
    assert "/app/services/" not in formatted
    for forbidden_in_log in (
        raw_exc_marker,
        "4953",
        "2330.TW",
        "142",
        "3209",
        "209",
        "455678",
        "123,456",
        "987,654.50",
        "api-key",
        "secret-key",
        "cert-password",
        "unit-test-signing-secret",
        bearer_token,
        jwt_token,
    ):
        assert forbidden_in_log not in formatted, f"Server log leaked sensitive value: {forbidden_in_log}"

    # Idempotent replay behavior after unknown outcome remains unchanged.
    second = _run(tmp_path, repo, gateway, packet)
    assert second["status"] == "idempotent_replay"
    assert len(gateway.calls) == 2


@pytest.mark.parametrize(
    ("label", "message", "forbidden_values"),
    [
        ("json_token", '{"token": "tok_json_secret_999"}', ("tok_json_secret_999",)),
        ("pydict_access_token", "{'access_token': 'tok_pydict_secret_888'}", ("tok_pydict_secret_888",)),
        ("basic_auth", "Authorization: Basic dXNlcjpzZWNyZXQ=", ("dXNlcjpzZWNyZXQ=", "Basic")),
        ("lowercase_bearer", "bearer lower_bearer_tok_777", ("lower_bearer_tok_777",)),
        ("url_credentials", "https://trader:super_pass_666@broker.example.com/v1/order", ("super_pass_666", "trader")),
        ("json_price_qty", '{"price": 142.0, "quantity": 3}', ("142.0", "142", '"quantity"')),
        ("pydict_price_amount", "{'price': 142.5, 'amount': 427500}", ("142.5", "427500")),
        ("plain_limit_price", "limit 142.0 rejected", ("142.0", "142")),
        ("zh_price", "委託價格142.0超過漲停", ("142.0", "142", "委託價格")),
        ("zh_balance", "可用餘額不足 1234567", ("1234567", "可用餘額")),
        ("json_other_stock", '{"stock_id": "2330"}', ("2330",)),
        ("colon_secret_lookalike", "access_token:raw_tok_444", ("raw_tok_444",)),
        ("colon_ticker_lookalike", "finlab_security_master_market_unknown:2330", ("2330",)),
        ("colon_price_lookalike", "price:142", ("142",)),
    ],
)
def test_unknown_submit_adversarial_exception_messages_never_leak_to_log_or_response(
    tmp_path: Path,
    caplog: Any,
    label: str,
    message: str,
    forbidden_values: tuple[str, ...],
) -> None:
    class AdversarialGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                raise RuntimeError(message)
            return f"order-{len(self.calls)}"

    repo = MemoryRepository()
    gateway = AdversarialGateway()
    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet())

    assert result["status"] == "unknown"
    assert result["error_code"] == "broker_submit_outcome_unknown"
    serialized = json.dumps(result, ensure_ascii=False)
    error_records = [rec for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert len(error_records) == 1
    assert error_records[0].exc_info is None
    formatted = _format_record(error_records[0])
    assert "\n" not in formatted and "\r" not in formatted
    assert f"intent_id={result['intent_id']}" in formatted
    expected_hash = hashlib.sha256(message.encode("utf-8")).hexdigest()[:8]
    assert f"msg_sha256={expected_hash}" in formatted
    for forbidden in forbidden_values:
        assert forbidden not in formatted, f"[{label}] leaked {forbidden!r} into server log: {formatted}"
        assert forbidden not in serialized, f"[{label}] leaked {forbidden!r} into response"


def test_unknown_submit_clean_outer_with_dirty_cause_never_leaks_cause_payload(
    tmp_path: Path,
    caplog: Any,
) -> None:
    class ChainedCauseGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                try:
                    cause = ConnectionError('{"token": "cause_tok_555", "price": 142.0, "stock_id": "2330"}')
                    cause.response = SimpleNamespace(status_code=503)  # type: ignore[attr-defined]
                    raise cause
                except ConnectionError as inner:
                    raise RuntimeError("broker_order_id_empty") from inner
            return f"order-{len(self.calls)}"

    repo = MemoryRepository()
    gateway = ChainedCauseGateway()
    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet())

    assert result["status"] == "unknown"
    error_records = [rec for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert len(error_records) == 1
    formatted = _format_record(error_records[0])
    assert "\n" not in formatted and "\r" not in formatted
    assert f"intent_id={result['intent_id']}" in formatted
    assert "error_type=RuntimeError" in formatted
    assert "cause_types=ConnectionError" in formatted
    assert "status_code=503" in formatted
    assert "internal_code=broker_order_id_empty" in formatted
    assert "cause_frames=" in formatted
    for forbidden in ("cause_tok_555", "142.0", "2330"):
        assert forbidden not in formatted


def test_unknown_submit_huge_digit_exception_is_fast_and_does_not_leak(
    tmp_path: Path,
    caplog: Any,
) -> None:
    huge_digits = "9" * 20_000

    class HugeDigitGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                raise RuntimeError(huge_digits)
            return f"order-{len(self.calls)}"

    repo = MemoryRepository()
    gateway = HugeDigitGateway()
    started = time.perf_counter()
    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet())
    elapsed = time.perf_counter() - started

    assert result["status"] == "unknown"
    assert elapsed < 0.5, f"huge digit exception took too long: {elapsed:.3f}s"
    formatted = _format_record(caplog.records[-1])
    assert "msg_len=20000" in formatted
    assert "99999999" not in formatted
    assert f"intent_id={result['intent_id']}" in formatted


def test_unknown_submit_log_must_include_exact_intent_id_for_reconciliation(
    tmp_path: Path,
    caplog: Any,
) -> None:
    """Mutation guard: removing intent_id from the unknown-submit log MUST fail this test."""
    repo = MemoryRepository()
    gateway = FakeGateway(fail_call=2)
    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet())

    assert result["status"] == "unknown"
    intent_id = result["intent_id"]
    assert intent_id
    error_records = [rec for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert len(error_records) == 1
    formatted = _format_record(error_records[0])
    assert f"intent_id={intent_id}" in formatted
    assert "leg_key=1:odd_lot" in formatted


def test_unknown_submit_db_failure_in_mark_submit_unknown_does_not_chain_broker_exception(
    tmp_path: Path,
    caplog: Any,
) -> None:
    class FailingMarkUnknownRepo(MemoryRepository):
        def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]):
            raise RuntimeError("d1_mark_unknown_write_failed")

    class SecretGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                raise RuntimeError('{"token":"tok_db1_secret","price":142.0,"stock_id":"4953"}')
            return f"order-{len(self.calls)}"

    repo = FailingMarkUnknownRepo()
    gateway = SecretGateway()
    packet = _packet()

    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        with pytest.raises(RuntimeError, match="d1_mark_unknown_write_failed") as exc_info:
            _run(tmp_path, repo, gateway, packet)

    raised = exc_info.value
    assert raised.__context__ is None
    assert raised.__cause__ is None
    full_tb = "".join(traceback.format_exception(type(raised), raised, raised.__traceback__))
    assert "During handling of the above exception" not in full_tb
    for forbidden in ("tok_db1_secret", "142.0", "4953"):
        assert forbidden not in full_tb
        for rec in caplog.records:
            assert forbidden not in _format_record(rec)

    # Leg remains SUBMITTING (non-retryable); second attempt must replay without resubmitting.
    intent_id = next(iter(repo.legs))
    assert [row["status"] for row in repo.legs[intent_id]] == ["ACKNOWLEDGED", "SUBMITTING"]
    replay = _run(tmp_path, repo, gateway, packet)
    assert replay["status"] == "idempotent_replay"
    assert len(gateway.calls) == 2


def test_unknown_submit_db_failure_in_list_legs_does_not_chain_broker_exception(
    tmp_path: Path,
    caplog: Any,
) -> None:
    class FailingListLegsAfterUnknownRepo(MemoryRepository):
        def __init__(self) -> None:
            super().__init__()
            self.fail_next_list = False

        def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]):
            super().mark_submit_unknown(leg_id, error, payload)
            self.fail_next_list = True

        def list_legs(self, intent_id: str):
            if self.fail_next_list:
                self.fail_next_list = False
                raise RuntimeError("d1_list_legs_read_failed")
            return super().list_legs(intent_id)

    class SecretGateway(FakeGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            if len(self.calls) == 2:
                raise RuntimeError('{"token":"tok_db2_secret","price":142.5,"balance":1234567}')
            return f"order-{len(self.calls)}"

    repo = FailingListLegsAfterUnknownRepo()
    gateway = SecretGateway()
    packet = _packet()

    with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
        with pytest.raises(RuntimeError, match="d1_list_legs_read_failed") as exc_info:
            _run(tmp_path, repo, gateway, packet)

    raised = exc_info.value
    assert raised.__context__ is None
    assert raised.__cause__ is None
    full_tb = "".join(traceback.format_exception(type(raised), raised, raised.__traceback__))
    assert "During handling of the above exception" not in full_tb
    for forbidden in ("tok_db2_secret", "142.5", "1234567"):
        assert forbidden not in full_tb
        for rec in caplog.records:
            assert forbidden not in _format_record(rec)

    # Leg is persisted as UNKNOWN (non-retryable); once reads recover, replay never resubmits.
    intent_id = next(iter(repo.legs))
    assert [row["status"] for row in repo.legs[intent_id]] == ["ACKNOWLEDGED", "UNKNOWN"]
    replay = _run(tmp_path, repo, gateway, packet)
    assert replay["status"] == "idempotent_replay"
    assert len(gateway.calls) == 2


def test_pre_submit_revalidation_failure_logs_allowlisted_summary_without_leaking_secrets(
    tmp_path: Path,
    caplog: Any,
) -> None:
    class FailingBrokerTruthGateway(FakeGateway):
        def revalidate_broker_truth(self, *, symbol: str):
            raise RuntimeError('{"token":"pre_tok_333","balance":987654,"stock_id":"4953"}')

    repo = MemoryRepository()
    gateway = FailingBrokerTruthGateway()
    with caplog.at_level(logging.WARNING, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet())

    assert result["status"] == "blocked"
    assert result["reason"] == "pre_submit_revalidation_failed:RuntimeError"
    warn_records = [rec for rec in caplog.records if rec.levelno >= logging.WARNING]
    assert len(warn_records) == 1
    assert warn_records[0].exc_info is None
    formatted = _format_record(warn_records[0])
    assert "\n" not in formatted and "\r" not in formatted
    assert "stage=revalidation" in formatted
    assert "error_type=RuntimeError" in formatted
    for forbidden in ("pre_tok_333", "987654", "4953"):
        assert forbidden not in formatted


def test_cr_r2_fixed_internal_code_allowlist_and_http_status_code_bounds() -> None:
    """CR r2 Must-Fix #2: only exact codes in ALLOWED_SAFE_INTERNAL_CODES are emitted;
    all lowercase/underscore broker/secret strings fall back to msg_len + msg_sha256,
    and status_code is emitted strictly for 100..599."""
    from services.broker_execution_contract import format_safe_exception_summary

    # Allowlisted static internal code still emitted
    ok = format_safe_exception_summary(RuntimeError("broker_order_id_empty"))
    assert "internal_code=broker_order_id_empty" in ok

    # All 5 CR r2 Must-Fix #2 counterexamples MUST be redacted to msg_len + msg_sha256
    for secret_like in (
        "login_failed:token:abc_secret_xyz",
        "token_secret_val_abc",
        "sk_live_abc_def_ghi",
        "order_rejected:price_99_qty_12",
        "account_a12b34c56_locked",
    ):
        line = format_safe_exception_summary(RuntimeError(secret_like))
        assert "internal_code=" not in line, line
        assert "msg_len=" in line and "msg_sha256=" in line
        assert secret_like not in line
        for token in ("abc_secret", "token_secret", "sk_live", "price_99", "a12b34c56"):
            assert token not in line

    # status_code bounds: 100..599 allowed; 7-digit / <100 / >=600 / bool rejected
    class StatusExc(RuntimeError):
        def __init__(self, msg: str, status_code: Any) -> None:
            super().__init__(msg)
            self.status_code = status_code

    assert "status_code=503" in format_safe_exception_summary(StatusExc("boom", 503))
    for bad_code in (1234567, 99, 600, 0, -1, True):
        line = format_safe_exception_summary(StatusExc("boom", bad_code))
        assert "status_code=" not in line, (bad_code, line)


def test_cr_r2_broken_exception_str_and_response_persist_unknown_without_raising(
    tmp_path: Path,
    caplog: Any,
) -> None:
    """CR r2 Must-Fix #1: if submit_leg raises an exception whose `__str__` or `.response`
    property itself raises, submit_live_execution_packet MUST still mark the leg UNKNOWN
    and return status='unknown' without raising or chaining."""
    class BrokenStrExc(RuntimeError):
        def __str__(self) -> str:
            raise RuntimeError("str_exploded")

    class BrokenResponseExc(RuntimeError):
        @property
        def response(self):
            raise RuntimeError("response_exploded")

    for bad_exc in (BrokenStrExc("raw_secret"), BrokenResponseExc("raw_secret")):
        class BrokenGateway(FakeGateway):
            def submit_leg(self, **kwargs: Any) -> str:
                self.calls.append(kwargs)
                if len(self.calls) == 2:
                    raise bad_exc
                return f"order-{len(self.calls)}"

        repo = MemoryRepository()
        gateway = BrokenGateway()
        with caplog.at_level(logging.ERROR, logger="services.finlab_live_submit_service"):
            result = _run(tmp_path, repo, gateway, _packet())
        assert result["status"] == "unknown"
        intent_id = next(iter(repo.legs))
        assert [row["status"] for row in repo.legs[intent_id]] == ["ACKNOWLEDGED", "UNKNOWN"]
        assert any("diagnostic_unavailable" in _format_record(rec) for rec in caplog.records)
        assert "raw_secret" not in "\n".join(_format_record(r) for r in caplog.records)


def test_cr_r2_per_leg_market_revalidation_exception_blocks_leg_without_broker_submit(
    tmp_path: Path,
    caplog: Any,
) -> None:
    """CR r2 SA test requirement: if per-leg market data revalidation raises an exception
    before submit_leg, that leg MUST be marked REJECTED, return blocked, and NEVER submit."""
    repo = MemoryRepository()
    gateway = FakeGateway()
    call_count = {"n": 0}

    def flaky_revalidator(leg_packet: Mapping[str, Any]) -> Mapping[str, Any]:
        call_count["n"] += 1
        # Initial packet-level revalidation passes; per-leg revalidation raises!
        if call_count["n"] >= 2:
            raise RuntimeError('{"token":"leg_reval_secret","price":88.5}')
        return {"ok": True, "errors": []}

    with caplog.at_level(logging.WARNING, logger="services.finlab_live_submit_service"):
        result = _run(tmp_path, repo, gateway, _packet(), snapshot_revalidator=flaky_revalidator)

    assert result["status"] == "blocked"
    assert result["reason"] == "leg_market_data_revalidation_failed"
    assert gateway.calls == []
    intent_id = next(iter(repo.legs))
    assert repo.legs[intent_id][0]["status"] == "REJECTED"
    formatted_logs = "\n".join(_format_record(r) for r in caplog.records)
    assert "stage=leg_revalidation" in formatted_logs
    assert "leg_reval_secret" not in formatted_logs
    assert "88.5" not in formatted_logs

