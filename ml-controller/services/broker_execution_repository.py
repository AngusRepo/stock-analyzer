"""Durable D1 repository for live broker intents, legs and callback events."""

from __future__ import annotations

import base64
import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Protocol

from services.broker_execution_contract import canonical_json, packet_hash, reduce_leg_state
from services.pg_native_routing import (
    DualSql,
    FlowRoutingContext,
    routed_execute,
    routed_query,
)


# Card #953 (P0): Checked-in PG-native SQL pairs for execution domain (D1 SQL kept byte-identical).
_EXEC_SQL_DAILY_SIDE_COUNT = DualSql(
    statement_id="exec.intents.daily_side_count",
    d1_sql="""SELECT COUNT(*) AS n FROM broker_execution_intents
               WHERE trade_date=? AND side=? AND status NOT IN ('BLOCKED','REJECTED')""",
    pg_sql=(
        "SELECT COUNT(*) AS n FROM execution.broker_execution_intents "
        "WHERE trade_date = $1 AND side = $2 AND status NOT IN ('BLOCKED', 'REJECTED')"
    ),
)
_EXEC_SQL_INSERT_INTENT = DualSql(
    statement_id="exec.intents.reserve",
    d1_sql="""INSERT INTO broker_execution_intents
               (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,packet_hash,
                approval_scope,requested_shares,limit_price,intent_json,packet_json)
               VALUES (?,?,?,?,?,?,'RESERVED',?,?,?,?,?,?)
               ON CONFLICT(idempotency_key) DO NOTHING""",
    pg_sql=(
        "INSERT INTO execution.broker_execution_intents "
        "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
        "approval_scope, requested_shares, limit_price, intent_json, packet_json) "
        "VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, $8, $9, $10, $11, $12) "
        "ON CONFLICT (idempotency_key) DO NOTHING"
    ),
)
_EXEC_INTENT_COLS = (
    "intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
    "approval_scope, requested_shares, limit_price, intent_json, packet_json, blocked_reason, "
    "created_at, updated_at"
)
_EXEC_LEG_COLS = (
    "leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, "
    "status, broker_order_id, submit_attempts, filled_shares, average_fill_price, last_error, "
    "claimed_at, acknowledged_at, completed_at, created_at, updated_at"
)
_EXEC_LEG_ALIASED_COLS = (
    "l.leg_id, l.intent_id, l.leg_key, l.client_tag, l.lot_type, l.requested_shares, l.broker_quantity, "
    "l.status, l.broker_order_id, l.submit_attempts, l.filled_shares, l.average_fill_price, l.last_error, "
    "l.claimed_at, l.acknowledged_at, l.completed_at, l.created_at, l.updated_at"
)
_EXEC_EVENT_COLS = (
    "event_id, intent_id, leg_id, broker_order_id, client_tag, event_type, event_status, "
    "event_time, exchange_sequence, payload_json, source, received_at"
)

_EXEC_SQL_FIND_INTENT = DualSql(
    statement_id="exec.intents.find_by_idempotency_key",
    d1_sql="SELECT * FROM broker_execution_intents WHERE idempotency_key=? LIMIT 1",
    pg_sql=f"SELECT {_EXEC_INTENT_COLS} FROM execution.broker_execution_intents WHERE idempotency_key = $1 LIMIT 1",
)
_EXEC_SQL_INSERT_LEG = DualSql(
    statement_id="exec.legs.reserve",
    d1_sql="""INSERT INTO broker_execution_legs
                   (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,broker_quantity,status)
                   VALUES (?,?,?,?,?,?,?,'RESERVED')
                   ON CONFLICT(intent_id,leg_key) DO NOTHING""",
    pg_sql=(
        "INSERT INTO execution.broker_execution_legs "
        "(leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, status) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 'RESERVED') "
        "ON CONFLICT (intent_id, leg_key) DO NOTHING"
    ),
)
_EXEC_SQL_LIST_LEGS = DualSql(
    statement_id="exec.legs.list_by_intent",
    d1_sql="SELECT * FROM broker_execution_legs WHERE intent_id=? ORDER BY leg_key",
    pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs WHERE intent_id = $1 ORDER BY leg_key",
)
_EXEC_SQL_CLAIM_LEG = DualSql(
    statement_id="exec.legs.claim",
    d1_sql="""UPDATE broker_execution_legs
               SET status='SUBMITTING',submit_attempts=submit_attempts+1,claimed_at=CURRENT_TIMESTAMP,
                   updated_at=CURRENT_TIMESTAMP,last_error=NULL
               WHERE intent_id=? AND leg_key=? AND status='RESERVED' AND broker_order_id IS NULL
               RETURNING *""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = 'SUBMITTING', submit_attempts = submit_attempts + 1, "
        "claimed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
        "last_error = NULL "
        "WHERE intent_id = $1 AND leg_key = $2 AND status = 'RESERVED' AND broker_order_id IS NULL "
        f"RETURNING {_EXEC_LEG_COLS}"
    ),
)
_EXEC_SQL_MARK_INTENT_SUBMITTING = DualSql(
    statement_id="exec.intents.mark_submitting",
    d1_sql="UPDATE broker_execution_intents SET status='SUBMITTING',updated_at=CURRENT_TIMESTAMP WHERE intent_id=?",
    pg_sql=(
        "UPDATE execution.broker_execution_intents "
        "SET status = 'SUBMITTING', "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE intent_id = $1"
    ),
)
_EXEC_SQL_EVENTS_FOR_ORDER_ALL = DualSql(
    statement_id="exec.events.for_order_all",
    d1_sql="""SELECT * FROM broker_execution_events
               WHERE (broker_order_id=? OR client_tag=?) ORDER BY event_time,received_at,event_id""",
    pg_sql=(
        f"SELECT {_EXEC_EVENT_COLS} FROM execution.broker_execution_events "
        "WHERE (broker_order_id = $1 OR client_tag = $2) "
        "ORDER BY event_time, received_at, event_id"
    ),
)
_EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED = DualSql(
    statement_id="exec.events.for_order_unmatched",
    d1_sql="""SELECT * FROM broker_execution_events
               WHERE (broker_order_id=? OR client_tag=?) AND leg_id IS NULL ORDER BY event_time,received_at,event_id""",
    pg_sql=(
        f"SELECT {_EXEC_EVENT_COLS} FROM execution.broker_execution_events "
        "WHERE (broker_order_id = $1 OR client_tag = $2) AND leg_id IS NULL "
        "ORDER BY event_time, received_at, event_id"
    ),
)
_EXEC_SQL_APPLY_EVENT_LEG = DualSql(
    statement_id="exec.legs.apply_event",
    d1_sql="""UPDATE broker_execution_legs SET status=?,filled_shares=MAX(filled_shares,?),
               average_fill_price=COALESCE(?,average_fill_price),completed_at=COALESCE(?,completed_at),
               updated_at=CURRENT_TIMESTAMP WHERE leg_id=?""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = $1, filled_shares = GREATEST(filled_shares, $2::bigint), "
        "average_fill_price = COALESCE($3::double precision, average_fill_price), "
        "completed_at = COALESCE($4::text, completed_at), "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $5"
    ),
)
_EXEC_SQL_REFRESH_INTENT_STATUS = DualSql(
    statement_id="exec.intents.refresh_status",
    d1_sql="UPDATE broker_execution_intents SET status=?,updated_at=CURRENT_TIMESTAMP WHERE intent_id=?",
    pg_sql=(
        "UPDATE execution.broker_execution_intents "
        "SET status = $1, "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE intent_id = $2"
    ),
)
_EXEC_SQL_GET_LEG = DualSql(
    statement_id="exec.legs.get_by_id",
    d1_sql="SELECT * FROM broker_execution_legs WHERE leg_id=? LIMIT 1",
    pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs WHERE leg_id = $1 LIMIT 1",
)
_EXEC_SQL_MARK_SUBMIT_ACK = DualSql(
    statement_id="exec.legs.mark_submit_ack",
    d1_sql="""UPDATE broker_execution_legs SET status=?,broker_order_id=?,acknowledged_at=CURRENT_TIMESTAMP,
               updated_at=CURRENT_TIMESTAMP WHERE leg_id=? AND (broker_order_id IS NULL OR broker_order_id=?)""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = $1, broker_order_id = $2, "
        "acknowledged_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $3 AND (broker_order_id IS NULL OR broker_order_id = $4)"
    ),
)
_EXEC_SQL_LINK_EVENT_LEG = DualSql(
    statement_id="exec.events.link_leg",
    d1_sql="UPDATE broker_execution_events SET leg_id=?,intent_id=? WHERE event_id=?",
    pg_sql="UPDATE execution.broker_execution_events SET leg_id = $1, intent_id = $2 WHERE event_id = $3",
)
_EXEC_SQL_MARK_SUBMIT_UNKNOWN = DualSql(
    statement_id="exec.legs.mark_submit_unknown",
    d1_sql="UPDATE broker_execution_legs SET status='UNKNOWN',last_error=?,updated_at=CURRENT_TIMESTAMP WHERE leg_id=?",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = 'UNKNOWN', last_error = $1, "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $2"
    ),
)
_EXEC_SQL_GET_LEG_INTENT_ID = DualSql(
    statement_id="exec.legs.get_intent_id",
    d1_sql="SELECT intent_id FROM broker_execution_legs WHERE leg_id=? LIMIT 1",
    pg_sql="SELECT intent_id FROM execution.broker_execution_legs WHERE leg_id = $1 LIMIT 1",
)
_EXEC_SQL_MARK_SUBMIT_REJECTED = DualSql(
    statement_id="exec.legs.mark_submit_rejected",
    d1_sql="""UPDATE broker_execution_legs SET status='REJECTED',last_error=?,completed_at=CURRENT_TIMESTAMP,
               updated_at=CURRENT_TIMESTAMP WHERE leg_id=?""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = 'REJECTED', last_error = $1, "
        "completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $2"
    ),
)
_EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG = DualSql(
    statement_id="exec.legs.match_order_or_tag",
    d1_sql="""SELECT * FROM broker_execution_legs
               WHERE (? IS NOT NULL AND broker_order_id=?) OR (? IS NOT NULL AND client_tag=?) LIMIT 1""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs "
        "WHERE ($1::text IS NOT NULL AND broker_order_id = $2::text) "
        "OR ($3::text IS NOT NULL AND client_tag = $4::text) LIMIT 1"
    ),
)
_EXEC_SQL_BACKFILL_LEG_ORDER_ID = DualSql(
    statement_id="exec.legs.backfill_order_id",
    d1_sql="""UPDATE broker_execution_legs SET broker_order_id=?,updated_at=CURRENT_TIMESTAMP
                   WHERE leg_id=? AND broker_order_id IS NULL""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET broker_order_id = $1, "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $2 AND broker_order_id IS NULL"
    ),
)
_EXEC_SQL_GET_EVENT = DualSql(
    statement_id="exec.events.get_by_id",
    d1_sql="SELECT event_id,leg_id FROM broker_execution_events WHERE event_id=? LIMIT 1",
    pg_sql="SELECT event_id, leg_id FROM execution.broker_execution_events WHERE event_id = $1 LIMIT 1",
)
_EXEC_SQL_INSERT_EVENT = DualSql(
    statement_id="exec.events.insert",
    d1_sql="""INSERT INTO broker_execution_events
               (event_id,intent_id,leg_id,broker_order_id,client_tag,event_type,event_status,event_time,
                exchange_sequence,payload_json,source)
               VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING""",
    pg_sql=(
        "INSERT INTO execution.broker_execution_events "
        "(event_id, intent_id, leg_id, broker_order_id, client_tag, event_type, event_status, event_time, "
        "exchange_sequence, payload_json, source) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) "
        "ON CONFLICT (event_id) DO NOTHING"
    ),
)
_EXEC_SQL_RECOVERABLE_LEGS = DualSql(
    statement_id="exec.legs.recoverable",
    d1_sql="""SELECT l.*,i.trade_date,i.symbol,i.side FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id=l.intent_id
               WHERE l.status IN ('SUBMITTING','UNKNOWN')
               ORDER BY l.updated_at""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_ALIASED_COLS}, i.trade_date, i.symbol, i.side "
        "FROM execution.broker_execution_legs l "
        "JOIN execution.broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE l.status IN ('SUBMITTING', 'UNKNOWN') "
        "ORDER BY l.updated_at"
    ),
)

EXECUTION_REPO_DUAL_SQLS: tuple[DualSql, ...] = (
    _EXEC_SQL_DAILY_SIDE_COUNT,
    _EXEC_SQL_INSERT_INTENT,
    _EXEC_SQL_FIND_INTENT,
    _EXEC_SQL_INSERT_LEG,
    _EXEC_SQL_LIST_LEGS,
    _EXEC_SQL_CLAIM_LEG,
    _EXEC_SQL_MARK_INTENT_SUBMITTING,
    _EXEC_SQL_EVENTS_FOR_ORDER_ALL,
    _EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED,
    _EXEC_SQL_APPLY_EVENT_LEG,
    _EXEC_SQL_REFRESH_INTENT_STATUS,
    _EXEC_SQL_GET_LEG,
    _EXEC_SQL_MARK_SUBMIT_ACK,
    _EXEC_SQL_LINK_EVENT_LEG,
    _EXEC_SQL_MARK_SUBMIT_UNKNOWN,
    _EXEC_SQL_GET_LEG_INTENT_ID,
    _EXEC_SQL_MARK_SUBMIT_REJECTED,
    _EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG,
    _EXEC_SQL_BACKFILL_LEG_ORDER_ID,
    _EXEC_SQL_GET_EVENT,
    _EXEC_SQL_INSERT_EVENT,
    _EXEC_SQL_RECOVERABLE_LEGS,
)


QueryFn = Callable[[str, list[Any] | None, float], list[dict[str, Any]]]
ExecuteFn = Callable[[str, list[Any] | None, float], dict[str, Any]]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _intent_id(idempotency_key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"stockvision:broker-intent:{idempotency_key}"))


def _leg_id(intent_id: str, leg_key: str) -> str:
    return str(uuid.uuid5(uuid.UUID(intent_id), leg_key))


def _client_tag(leg_id: str) -> str:
    # Shioaji stock custom_field is alphanumeric and limited to six characters.
    return base64.b32encode(hashlib.sha256(leg_id.encode("utf-8")).digest()).decode("ascii")[:6]


def _event_id(payload: Mapping[str, Any], event_type: str) -> str:
    broker_event_id = str(payload.get("event_id") or "").strip()
    if broker_event_id:
        return hashlib.sha256(f"{event_type}:{broker_event_id}".encode("utf-8")).hexdigest()
    stable = str(payload.get("exchange_sequence") or "").strip()
    if stable:
        material = (
            f"{event_type}:{stable}:{payload.get('broker_order_id') or ''}:"
            f"{payload.get('client_tag') or payload.get('custom_field') or ''}:"
            f"{payload.get('status') or ''}:{payload.get('operation') or ''}:{payload.get('event_time') or ''}"
        )
    else:
        material = f"{event_type}:{canonical_json(payload)}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


class BrokerExecutionRepository(Protocol):
    def find_intent(self, idempotency_key: str) -> dict[str, Any] | None: ...
    def intent_lifecycle(self, idempotency_key: str) -> dict[str, Any] | None: ...
    def daily_side_order_count(self, trade_date: str, side: str) -> int: ...
    def reserve_intent(self, packet: Mapping[str, Any]) -> dict[str, Any]: ...
    def list_legs(self, intent_id: str) -> list[dict[str, Any]]: ...
    def claim_leg(self, intent_id: str, leg_key: str) -> dict[str, Any] | None: ...
    def mark_submit_ack(self, leg_id: str, broker_order_id: str, payload: Mapping[str, Any]) -> dict[str, Any]: ...
    def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None: ...
    def mark_submit_rejected(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None: ...
    def record_broker_event(self, event_type: str, payload: Mapping[str, Any], *, source: str) -> dict[str, Any]: ...
    def recoverable_legs(self) -> list[dict[str, Any]]: ...


class D1BrokerExecutionRepository:
    def __init__(
        self,
        query_fn: QueryFn | None = None,
        execute_fn: ExecuteFn | None = None,
        *,
        routing: FlowRoutingContext | None = None,
    ) -> None:
        if query_fn is None or execute_fn is None:
            from services.d1_domain_client import D1DataDomain, client_for_domain

            client = client_for_domain(D1DataDomain.EXECUTION)
            query_fn = query_fn or client.query
            execute_fn = execute_fn or client.execute
        self._query = query_fn
        self._execute = execute_fn
        self._routing = routing

    def _run_query(self, dual_sql: DualSql, params: list[Any] | None, timeout: float = 5.0) -> list[dict[str, Any]]:
        return routed_query(
            "execution",
            lambda sql, p=None: self._query(sql, p, timeout),
            dual_sql,
            params,
            routing=self._routing,
            timeout=timeout,
        )

    def _run_execute(self, dual_sql: DualSql, params: list[Any] | None, timeout: float = 5.0) -> dict[str, Any]:
        return routed_execute(
            "execution",
            lambda sql, p=None: self._execute(sql, p, timeout),
            dual_sql,
            params,
            routing=self._routing,
            timeout=timeout,
        )

    def daily_side_order_count(self, trade_date: str, side: str) -> int:
        rows = self._run_query(_EXEC_SQL_DAILY_SIDE_COUNT, [trade_date, side], 5.0)
        return int((rows[0] if rows else {}).get("n") or 0)

    def intent_lifecycle(self, idempotency_key: str) -> dict[str, Any] | None:
        intent = self.find_intent(idempotency_key)
        if intent is None:
            return None
        legs = self.list_legs(str(intent.get("intent_id") or ""))
        statuses = {str(leg.get("status") or "") for leg in legs}
        outcome = (
            "reconciliation_required" if "UNKNOWN" in statuses or "SUBMITTING" in statuses
            else "partial" if statuses & {"ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED"} and statuses & {"REJECTED", "CANCELLED"}
            else str(intent.get("status") or "").lower()
        )
        return {"intent": intent, "legs": legs, "execution_outcome": outcome}

    def reserve_intent(self, packet: Mapping[str, Any]) -> dict[str, Any]:
        intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
        key = str(packet.get("idempotency_key") or "")
        intent_id = _intent_id(key)
        digest = packet_hash(packet)
        side = str(intent.get("side") or "").lower()
        limit = float(intent.get("limitPrice") or intent.get("limit_price") or intent.get("maxPrice") or intent.get("minPrice") or 0)
        shares = int(intent.get("requestedShares") or intent.get("requested_shares") or 0)
        approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
        self._run_execute(
            _EXEC_SQL_INSERT_INTENT,
            [
                intent_id,
                key,
                int(intent.get("accountId") or intent.get("account_id") or 0),
                str(packet.get("trade_date") or intent.get("tradeDate") or ""),
                str(intent.get("symbol") or ""),
                side,
                digest,
                str(approval.get("scope") or ""),
                shares,
                limit,
                canonical_json(intent),
                canonical_json(packet),
            ],
            5.0,
        )
        rows = self._run_query(_EXEC_SQL_FIND_INTENT, [key], 5.0)
        if not rows:
            raise RuntimeError("broker_intent_reservation_not_persisted")
        row = rows[0]
        if str(row.get("packet_hash") or "") != digest:
            return {"status": "conflict", "intent_id": row.get("intent_id"), "row": row}

        for index, leg in enumerate(intent.get("orderLegs") or intent.get("order_legs") or []):
            if not isinstance(leg, Mapping):
                continue
            current_lot = str(leg.get("lotType") or leg.get("lot_type") or "")
            leg_key = f"{index}:{current_lot}"
            self._run_execute(
                _EXEC_SQL_INSERT_LEG,
                [
                    _leg_id(intent_id, leg_key),
                    intent_id,
                    leg_key,
                    _client_tag(_leg_id(intent_id, leg_key)),
                    current_lot,
                    int(leg.get("shares") or 0),
                    int(leg.get("finlabQuantity") or leg.get("finlab_quantity") or 0),
                ],
                5.0,
            )
        return {
            "status": "reserved" if str(row.get("status")) == "RESERVED" else "replay",
            "intent_id": intent_id,
            "row": row,
        }

    def list_legs(self, intent_id: str) -> list[dict[str, Any]]:
        return self._run_query(_EXEC_SQL_LIST_LEGS, [intent_id], 5.0)

    def claim_leg(self, intent_id: str, leg_key: str) -> dict[str, Any] | None:
        result = self._run_execute(_EXEC_SQL_CLAIM_LEG, [intent_id, leg_key], 5.0)
        rows = result.get("results") or []
        if rows:
            self._run_execute(_EXEC_SQL_MARK_INTENT_SUBMITTING, [intent_id], 5.0)
            return rows[0]
        return None

    def _event_rows_for_order(self, broker_order_id: str, client_tag: str, *, unmatched_only: bool = False) -> list[dict[str, Any]]:
        dual = _EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED if unmatched_only else _EXEC_SQL_EVENTS_FOR_ORDER_ALL
        return self._run_query(dual, [broker_order_id, client_tag], 5.0)

    def _apply_event_to_leg(self, leg: Mapping[str, Any], event_type: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        requested = int(leg.get("requested_shares") or 0)
        prior_filled = int(leg.get("filled_shares") or 0)
        event_quantity = int(payload.get("filled_shares") or payload.get("quantity") or 0)
        filled = prior_filled + event_quantity if event_type == "DEAL_CALLBACK" else max(prior_filled, event_quantity)
        next_status = reduce_leg_state(
            str(leg.get("status") or "RESERVED"),
            event_type,
            filled_shares=filled,
            requested=requested,
            callback_success=payload.get("success") is not False,
            broker_status=str(payload.get("status") or ""),
        )
        average_price = payload.get("average_fill_price") or payload.get("price") or leg.get("average_fill_price")
        completed = _utc_now() if next_status in {"FILLED", "CANCELLED", "REJECTED"} else None
        self._run_execute(
            _EXEC_SQL_APPLY_EVENT_LEG,
            [next_status, filled, average_price, completed, leg.get("leg_id")],
            5.0,
        )
        self._refresh_intent_status(str(leg.get("intent_id") or ""))
        return {**dict(leg), "status": next_status, "filled_shares": max(int(leg.get("filled_shares") or 0), filled)}

    def _refresh_intent_status(self, intent_id: str) -> None:
        if not intent_id:
            return
        legs = self.list_legs(intent_id)
        statuses = {str(leg.get("status") or "RESERVED") for leg in legs}
        if not statuses:
            return
        if statuses == {"FILLED"}:
            status = "FILLED"
        elif "UNKNOWN" in statuses:
            status = "UNKNOWN"
        elif "PARTIALLY_FILLED" in statuses or "FILLED" in statuses:
            status = "PARTIALLY_FILLED"
        elif "SUBMITTING" in statuses:
            status = "SUBMITTING"
        elif statuses <= {"REJECTED"}:
            status = "REJECTED"
        elif statuses <= {"CANCELLED"}:
            status = "CANCELLED"
        elif statuses & {"ACKNOWLEDGED"}:
            status = "ACKNOWLEDGED"
        else:
            status = "RESERVED"
        self._run_execute(_EXEC_SQL_REFRESH_INTENT_STATUS, [status, intent_id], 5.0)

    def mark_submit_ack(self, leg_id: str, broker_order_id: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        if not broker_order_id.strip():
            raise RuntimeError("broker_order_id_empty")
        rows = self._run_query(_EXEC_SQL_GET_LEG, [leg_id], 5.0)
        if not rows:
            raise RuntimeError("broker_leg_not_found")
        leg = rows[0]
        next_status = reduce_leg_state(str(leg.get("status") or "SUBMITTING"), "SUBMIT_ACK")
        self._run_execute(
            _EXEC_SQL_MARK_SUBMIT_ACK,
            [next_status, broker_order_id, leg_id, broker_order_id],
            5.0,
        )
        client_tag = str(leg.get("client_tag") or "")
        event_payload = {**dict(payload), "broker_order_id": broker_order_id, "client_tag": client_tag, "leg_id": leg_id}
        self.record_broker_event("SUBMIT_ACK", event_payload, source="execution_gateway")
        current = {**leg, "status": next_status, "broker_order_id": broker_order_id}
        for event in self._event_rows_for_order(broker_order_id, client_tag, unmatched_only=True):
            try:
                raw = json.loads(str(event.get("payload_json") or "{}"))
            except json.JSONDecodeError:
                raw = {}
            current = self._apply_event_to_leg(current, str(event.get("event_type") or ""), raw)
            self._run_execute(
                _EXEC_SQL_LINK_EVENT_LEG,
                [leg_id, leg.get("intent_id"), event.get("event_id")],
                5.0,
            )
        return current

    def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None:
        self._run_execute(_EXEC_SQL_MARK_SUBMIT_UNKNOWN, [error[:500], leg_id], 5.0)
        rows = self._run_query(_EXEC_SQL_GET_LEG_INTENT_ID, [leg_id], 5.0)
        if rows:
            self._refresh_intent_status(str(rows[0].get("intent_id") or ""))
        self.record_broker_event("SUBMIT_UNKNOWN", {**dict(payload), "leg_id": leg_id, "error": error[:500]}, source="execution_gateway")

    def mark_submit_rejected(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None:
        self._run_execute(_EXEC_SQL_MARK_SUBMIT_REJECTED, [error[:500], leg_id], 5.0)
        rows = self._run_query(_EXEC_SQL_GET_LEG_INTENT_ID, [leg_id], 5.0)
        if rows:
            self._refresh_intent_status(str(rows[0].get("intent_id") or ""))
        self.record_broker_event("SUBMIT_REJECTED", {**dict(payload), "leg_id": leg_id, "error": error[:500]}, source="execution_gateway")

    def record_broker_event(self, event_type: str, payload: Mapping[str, Any], *, source: str) -> dict[str, Any]:
        broker_order_id = str(payload.get("broker_order_id") or payload.get("trade_id") or payload.get("id") or "").strip() or None
        client_tag = str(payload.get("client_tag") or payload.get("custom_field") or "").strip() or None
        event_time = str(payload.get("event_time") or payload.get("datetime") or payload.get("ts") or _utc_now())
        exchange_sequence = str(payload.get("exchange_sequence") or payload.get("exchange_seq") or "").strip() or None
        legs = self._run_query(
            _EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG,
            [broker_order_id, broker_order_id, client_tag, client_tag],
            5.0,
        ) if broker_order_id or client_tag else []
        leg = legs[0] if legs else None
        if leg and broker_order_id and not str(leg.get("broker_order_id") or ""):
            self._run_execute(_EXEC_SQL_BACKFILL_LEG_ORDER_ID, [broker_order_id, leg.get("leg_id")], 5.0)
            leg = {**leg, "broker_order_id": broker_order_id}
        event_id = _event_id({**dict(payload), "broker_order_id": broker_order_id, "exchange_sequence": exchange_sequence}, event_type)
        existing = self._run_query(_EXEC_SQL_GET_EVENT, [event_id], 5.0)
        if existing:
            return {"event_id": event_id, "matched": bool(existing[0].get("leg_id")), "duplicate": True, "leg": leg}
        self._run_execute(
            _EXEC_SQL_INSERT_EVENT,
            [
                event_id,
                leg.get("intent_id") if leg else payload.get("intent_id"),
                leg.get("leg_id") if leg else payload.get("leg_id"),
                broker_order_id,
                client_tag,
                event_type,
                str(payload.get("status") or "received"),
                event_time,
                exchange_sequence,
                canonical_json(payload),
                source,
            ],
            5.0,
        )
        updated = self._apply_event_to_leg(leg, event_type, payload) if leg else None
        return {"event_id": event_id, "matched": bool(leg), "leg": updated}

    def recoverable_legs(self) -> list[dict[str, Any]]:
        return self._run_query(_EXEC_SQL_RECOVERABLE_LEGS, None, 5.0)

    def find_intent(self, idempotency_key: str) -> dict[str, Any] | None:
        rows = self._run_query(_EXEC_SQL_FIND_INTENT, [idempotency_key], 5.0)
        return rows[0] if rows else None
