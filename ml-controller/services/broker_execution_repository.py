"""Durable D1 repository for live broker intents, legs and callback events."""

from __future__ import annotations

import base64
import hashlib
import json
import math
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Protocol

from services.broker_execution_contract import canonical_json, packet_hash, reduce_leg_state
from services.pg_native_routing import (
    DualSql,
    FlowRoutingContext,
    active_routing_engine,
    current_flow_routing,
    routed_execute,
    routed_pg_transaction,
    routed_query,
)

# Card #980: Share execution:live_ledger_and_nav:v1 lock symmetrically with
# live_position_alignment.py and live_ledger.py for all broker_execution_* writes.
EXEC_LEDGER_AND_NAV_PG_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
EXEC_LEDGER_AND_NAV_PG_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))"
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
    d1_sql="""UPDATE broker_execution_legs SET status=?,filled_shares=?,
               average_fill_price=COALESCE(?,average_fill_price),completed_at=COALESCE(?,completed_at),
               last_error=COALESCE(?,last_error),
               updated_at=CURRENT_TIMESTAMP WHERE leg_id=?""",
    pg_sql=(
        "UPDATE execution.broker_execution_legs "
        "SET status = $1, filled_shares = $2::bigint, "
        "average_fill_price = COALESCE($3::double precision, average_fill_price), "
        "completed_at = COALESCE($4::text, completed_at), "
        "last_error = COALESCE($5::text, last_error), "
        "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
        "WHERE leg_id = $6"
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
        "OR ($3::text IS NOT NULL AND client_tag = $4::text) "
        "ORDER BY leg_id LIMIT 1"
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
        "ORDER BY l.updated_at, l.leg_id"
    ),
)
_EXEC_SQL_PRE_SUBMIT_STATS = DualSql(
    statement_id="exec.intents.pre_submit_stats",
    d1_sql="""SELECT
                 EXISTS(SELECT 1 FROM broker_execution_intents WHERE idempotency_key=?) AS key_exists,
                 (SELECT COUNT(*) FROM broker_execution_intents
                  WHERE trade_date=? AND side=? AND status NOT IN ('BLOCKED','REJECTED')) AS daily_count""",
    pg_sql=(
        "SELECT "
        "EXISTS(SELECT 1 FROM execution.broker_execution_intents WHERE idempotency_key = $1) AS key_exists, "
        "(SELECT COUNT(*) FROM execution.broker_execution_intents "
        "WHERE trade_date = $2 AND side = $3 AND status NOT IN ('BLOCKED', 'REJECTED')) AS daily_count"
    ),
)
_EXEC_SQL_UNCLOSED_LEGS_LTE_ACTIVE = DualSql(
    statement_id="exec.legs.unclosed_lte_active",
    d1_sql="""SELECT l.*, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE i.trade_date <= ?
                 AND l.status IN ('ACKNOWLEDGED','PARTIALLY_FILLED','SUBMITTING','UNKNOWN')
               ORDER BY i.trade_date, l.updated_at, l.leg_id""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_ALIASED_COLS}, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json "
        "FROM execution.broker_execution_legs l "
        "JOIN execution.broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE i.trade_date <= $1 "
        "AND l.status IN ('ACKNOWLEDGED', 'PARTIALLY_FILLED', 'SUBMITTING', 'UNKNOWN') "
        "ORDER BY i.trade_date, l.updated_at, l.leg_id"
    ),
)
_EXEC_SQL_UNCLOSED_LEGS_LT_ACTIVE = DualSql(
    statement_id="exec.legs.unclosed_lt_active",
    d1_sql="""SELECT l.*, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE i.trade_date < ?
                 AND l.status IN ('ACKNOWLEDGED','PARTIALLY_FILLED','SUBMITTING','UNKNOWN')
               ORDER BY i.trade_date, l.updated_at, l.leg_id""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_ALIASED_COLS}, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json "
        "FROM execution.broker_execution_legs l "
        "JOIN execution.broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE i.trade_date < $1 "
        "AND l.status IN ('ACKNOWLEDGED', 'PARTIALLY_FILLED', 'SUBMITTING', 'UNKNOWN') "
        "ORDER BY i.trade_date, l.updated_at, l.leg_id"
    ),
)
_EXEC_SQL_UNCLOSED_LEGS_LTE_ALL = DualSql(
    statement_id="exec.legs.unclosed_lte_all",
    d1_sql="""SELECT l.*, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE i.trade_date <= ?
                 AND l.status IN ('RESERVED','ACKNOWLEDGED','PARTIALLY_FILLED','SUBMITTING','UNKNOWN')
               ORDER BY i.trade_date, l.updated_at, l.leg_id""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_ALIASED_COLS}, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json "
        "FROM execution.broker_execution_legs l "
        "JOIN execution.broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE i.trade_date <= $1 "
        "AND l.status IN ('RESERVED', 'ACKNOWLEDGED', 'PARTIALLY_FILLED', 'SUBMITTING', 'UNKNOWN') "
        "ORDER BY i.trade_date, l.updated_at, l.leg_id"
    ),
)
_EXEC_SQL_UNCLOSED_LEGS_LT_ALL = DualSql(
    statement_id="exec.legs.unclosed_lt_all",
    d1_sql="""SELECT l.*, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE i.trade_date < ?
                 AND l.status IN ('RESERVED','ACKNOWLEDGED','PARTIALLY_FILLED','SUBMITTING','UNKNOWN')
               ORDER BY i.trade_date, l.updated_at, l.leg_id""",
    pg_sql=(
        f"SELECT {_EXEC_LEG_ALIASED_COLS}, i.trade_date, i.symbol, i.side, i.idempotency_key, i.packet_json "
        "FROM execution.broker_execution_legs l "
        "JOIN execution.broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE i.trade_date < $1 "
        "AND l.status IN ('RESERVED', 'ACKNOWLEDGED', 'PARTIALLY_FILLED', 'SUBMITTING', 'UNKNOWN') "
        "ORDER BY i.trade_date, l.updated_at, l.leg_id"
    ),
)
_EXEC_SQL_SCOPE_BUY_NOTIONAL = DualSql(
    statement_id="exec.intents.scope_buy_notional",
    d1_sql="""SELECT COALESCE(SUM(i.requested_shares * i.limit_price), 0) AS total
               FROM broker_execution_intents i
               WHERE i.approval_scope=? AND i.side='buy' AND i.idempotency_key!=?
                 AND (
                   i.status NOT IN ('BLOCKED','REJECTED')
                   OR EXISTS (
                     SELECT 1 FROM broker_execution_legs l
                     WHERE l.intent_id = i.intent_id
                       AND (
                         (l.broker_order_id IS NOT NULL AND TRIM(l.broker_order_id) != '')
                         OR COALESCE(l.filled_shares, 0) > 0
                       )
                   )
                 )""",
    pg_sql=(
        "SELECT COALESCE(SUM(i.requested_shares * i.limit_price), 0) AS total "
        "FROM execution.broker_execution_intents i "
        "WHERE i.approval_scope = $1 AND i.side = 'buy' AND i.idempotency_key <> $2 "
        "AND ("
        "  i.status NOT IN ('BLOCKED', 'REJECTED') "
        "  OR EXISTS ("
        "    SELECT 1 FROM execution.broker_execution_legs l "
        "    WHERE l.intent_id = i.intent_id "
        "      AND ((l.broker_order_id IS NOT NULL AND btrim(l.broker_order_id) <> '') "
        "           OR COALESCE(l.filled_shares, 0) > 0)"
        "  )"
        ")"
    ),
)
_EXEC_SQL_SCOPE_BUY_NOTIONAL_SINCE = DualSql(
    statement_id="exec.intents.scope_buy_notional_since",
    d1_sql="""SELECT COALESCE(SUM(i.requested_shares * i.limit_price), 0) AS total
               FROM broker_execution_intents i
               WHERE i.approval_scope=? AND i.side='buy' AND i.idempotency_key!=? AND i.trade_date >= ?
                 AND (
                   i.status NOT IN ('BLOCKED','REJECTED')
                   OR EXISTS (
                     SELECT 1 FROM broker_execution_legs l
                     WHERE l.intent_id = i.intent_id
                       AND (
                         (l.broker_order_id IS NOT NULL AND TRIM(l.broker_order_id) != '')
                         OR COALESCE(l.filled_shares, 0) > 0
                       )
                   )
                 )""",
    pg_sql=(
        "SELECT COALESCE(SUM(i.requested_shares * i.limit_price), 0) AS total "
        "FROM execution.broker_execution_intents i "
        "WHERE i.approval_scope = $1 AND i.side = 'buy' AND i.idempotency_key <> $2 AND i.trade_date >= $3 "
        "AND ("
        "  i.status NOT IN ('BLOCKED', 'REJECTED') "
        "  OR EXISTS ("
        "    SELECT 1 FROM execution.broker_execution_legs l "
        "    WHERE l.intent_id = i.intent_id "
        "      AND ((l.broker_order_id IS NOT NULL AND btrim(l.broker_order_id) <> '') "
        "           OR COALESCE(l.filled_shares, 0) > 0)"
        "  )"
        ")"
    ),
)
_EXEC_SQL_OPEN_BUY_SYMBOLS = DualSql(
    statement_id="exec.intents.open_buy_symbols",
    d1_sql="""SELECT DISTINCT i.symbol
               FROM broker_execution_intents i
               WHERE i.trade_date=? AND i.side='buy' AND i.idempotency_key!=?
                 AND (
                   i.status NOT IN ('BLOCKED','REJECTED')
                   OR EXISTS (
                     SELECT 1 FROM broker_execution_legs l
                     WHERE l.intent_id = i.intent_id
                       AND (
                         (l.broker_order_id IS NOT NULL AND TRIM(l.broker_order_id) != '')
                         OR COALESCE(l.filled_shares, 0) > 0
                       )
                   )
                 )""",
    pg_sql=(
        "SELECT DISTINCT i.symbol "
        "FROM execution.broker_execution_intents i "
        "WHERE i.trade_date = $1 AND i.side = 'buy' AND i.idempotency_key <> $2 "
        "AND ("
        "  i.status NOT IN ('BLOCKED', 'REJECTED') "
        "  OR EXISTS ("
        "    SELECT 1 FROM execution.broker_execution_legs l "
        "    WHERE l.intent_id = i.intent_id "
        "      AND ((l.broker_order_id IS NOT NULL AND btrim(l.broker_order_id) <> '') "
        "           OR COALESCE(l.filled_shares, 0) > 0)"
        "  )"
        ")"
    ),
)
_EXEC_SQL_EVENTS_FOR_LEG = DualSql(
    statement_id="exec.events.for_leg",
    d1_sql=(
        "SELECT * FROM broker_execution_events WHERE leg_id = ? "
        "UNION SELECT * FROM broker_execution_events WHERE broker_order_id = ? "
        "UNION SELECT * FROM broker_execution_events WHERE client_tag = ? "
        "ORDER BY event_time, received_at, event_id"
    ),
    pg_sql=(
        f"SELECT {_EXEC_EVENT_COLS} FROM execution.broker_execution_events "
        "WHERE leg_id = $1::text OR broker_order_id = $2::text OR client_tag = $3::text "
        "ORDER BY event_time, received_at, event_id"
    ),
)
_EXEC_SQL_EVENTS_FOR_LEG_NO_ORDER = DualSql(
    statement_id="exec.events.for_leg_no_order",
    d1_sql=(
        "SELECT * FROM broker_execution_events WHERE leg_id = ? "
        "UNION SELECT * FROM broker_execution_events WHERE client_tag = ? "
        "ORDER BY event_time, received_at, event_id"
    ),
    pg_sql=(
        f"SELECT {_EXEC_EVENT_COLS} FROM execution.broker_execution_events "
        "WHERE leg_id = $1::text OR client_tag = $2::text "
        "ORDER BY event_time, received_at, event_id"
    ),
)
_EXEC_SQL_MATCH_LEG_BY_ORDER_ID = DualSql(
    statement_id="exec.legs.match_order_id",
    d1_sql="SELECT * FROM broker_execution_legs WHERE broker_order_id=? LIMIT 1",
    pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs WHERE broker_order_id = $1 LIMIT 1",
)
_EXEC_SQL_MATCH_LEG_BY_CLIENT_TAG = DualSql(
    statement_id="exec.legs.match_client_tag",
    d1_sql="SELECT * FROM broker_execution_legs WHERE client_tag=? LIMIT 1",
    pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs WHERE client_tag = $1 LIMIT 1",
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
    _EXEC_SQL_PRE_SUBMIT_STATS,
    _EXEC_SQL_UNCLOSED_LEGS_LTE_ACTIVE,
    _EXEC_SQL_UNCLOSED_LEGS_LT_ACTIVE,
    _EXEC_SQL_UNCLOSED_LEGS_LTE_ALL,
    _EXEC_SQL_UNCLOSED_LEGS_LT_ALL,
    _EXEC_SQL_SCOPE_BUY_NOTIONAL,
    _EXEC_SQL_SCOPE_BUY_NOTIONAL_SINCE,
    _EXEC_SQL_OPEN_BUY_SYMBOLS,
    _EXEC_SQL_EVENTS_FOR_LEG,
    _EXEC_SQL_EVENTS_FOR_LEG_NO_ORDER,
    _EXEC_SQL_MATCH_LEG_BY_ORDER_ID,
    _EXEC_SQL_MATCH_LEG_BY_CLIENT_TAG,
)
from services.live_position_alignment import (
    ALIGNMENT_EVENT_SOURCE,
    ALIGNMENT_EVENT_STATUS,
    ALIGNMENT_EVENT_TYPE,
    ALIGNMENT_SCHEMA_VERSION,
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    compute_all_system_position_ledgers,
    compute_system_position_ledger,
    is_expired_unsubmitted_reserved_leg,
    list_broker_ledger_alignments,
    normalize_broker_holdings,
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


def _extract_exchange_seqno(payload: Mapping[str, Any]) -> str:
    """Extract per-fill / exchange sequence number across Shioaji / test payload aliases."""
    for key in ("exchange_sequence", "exchange_seq", "exchange_seqno", "trade_seqno", "seqno"):
        val = str(payload.get(key) or "").strip()
        if val:
            return val
    raw = payload.get("raw")
    if isinstance(raw, Mapping):
        for key in ("exchange_seq", "exchange_seqno", "trade_seqno", "seqno"):
            val = str(raw.get(key) or "").strip()
            if val:
                return val
    return ""


def _event_id(payload: Mapping[str, Any], event_type: str) -> str:
    ev_type = str(event_type or "").upper()
    broker_order_id = str(payload.get("broker_order_id") or payload.get("trade_id") or payload.get("id") or "").strip()
    stable = _extract_exchange_seqno(payload)
    broker_event_id = str(payload.get("event_id") or "").strip()

    if ev_type == "DEAL_CALLBACK":
        # CR r4 F8: deduplicate fills by (broker_order_id, exchange_seqno) regardless of
        # whether event_id is present or empty; fall back to event_id / full fill payload
        # only when exchange_seqno is absent.
        if broker_order_id and stable:
            material = f"DEAL_CALLBACK:seq:{broker_order_id}:{stable}"
            return hashlib.sha256(material.encode("utf-8")).hexdigest()
        if broker_event_id:
            return hashlib.sha256(f"{event_type}:{broker_event_id}".encode("utf-8")).hexdigest()
        material = f"{event_type}:{canonical_json(payload)}"
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    if broker_event_id:
        return hashlib.sha256(f"{event_type}:{broker_event_id}".encode("utf-8")).hexdigest()

    if ev_type == "STATUS_RECONCILIATION" and (stable or broker_order_id):
        # When broker modified_time is empty (synthetic wall-clock timestamp), exclude
        # event_time from the dedup hash so unchanged repeated reconciliations do not
        # accumulate duplicate rows while real status/fill changes still record.
        synthetic_time = payload.get("event_time_synthetic") is True or (
            "modified_time" in payload and not str(payload.get("modified_time") or "").strip()
        )
        time_part = "" if synthetic_time else str(payload.get("event_time") or "")
        filled_part = "" if payload.get("filled_shares") is None else str(payload.get("filled_shares"))
        avg_part = "" if payload.get("average_fill_price") is None else str(payload.get("average_fill_price"))
        material = (
            f"{event_type}:{stable}:{broker_order_id}:"
            f"{payload.get('client_tag') or payload.get('custom_field') or ''}:"
            f"{payload.get('status') or ''}:{filled_part}:{avg_part}:"
            f"{payload.get('operation') or ''}:{time_part}"
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    if stable:
        material = (
            f"{event_type}:{stable}:{broker_order_id}:"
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
    def open_sell_shares(self, trade_date: str, symbol: str, *, exclude_key: str) -> int: ...
    def system_position_ledger(
        self, symbol: str, *, exclude_key: str = "", today: str | None = None, now: datetime | None = None
    ) -> dict[str, Any]: ...
    def system_sellable_shares(
        self, symbol: str, *, exclude_key: str = "", today: str | None = None, now: datetime | None = None
    ) -> int: ...
    def scope_buy_notional(self, approval_scope: str, *, exclude_key: str = "", start_date: str | None = None) -> float: ...
    def open_buy_symbols(self, trade_date: str, *, exclude_key: str = "") -> list[str]: ...
    def reserve_intent(self, packet: Mapping[str, Any]) -> dict[str, Any]: ...
    def list_legs(self, intent_id: str) -> list[dict[str, Any]]: ...
    def claim_leg(self, intent_id: str, leg_key: str) -> dict[str, Any] | None: ...
    def mark_submit_ack(self, leg_id: str, broker_order_id: str, payload: Mapping[str, Any]) -> dict[str, Any]: ...
    def mark_submit_unknown(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None: ...
    def mark_submit_rejected(self, leg_id: str, error: str, payload: Mapping[str, Any]) -> None: ...
    def record_broker_event(self, event_type: str, payload: Mapping[str, Any], *, source: str) -> dict[str, Any]: ...
    def recoverable_legs(self) -> list[dict[str, Any]]: ...


def _positive_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed > 0 else None


def recompute_leg_fills_from_events(
    events: Iterable[Mapping[str, Any]],
    *,
    requested_shares: int = 0,
) -> dict[str, Any]:
    """CR r3 F1 + PR #916 R1: idempotently recompute filled_shares AND weighted average_fill_price
    from the deduplicated broker_execution_events rows for a single leg.

    - Never accumulates prior_filled + event_qty (eliminating deal+reconcile double-counting).
    - Never overwrites average_fill_price with the last fill's price: computes exact weighted
      sum(qty * price) / sum(qty) across deduplicated DEAL_CALLBACK events, falling back to
      reconcile's weighted average when reconcile total > deal sum and reconcile provides avg price.
    - Caps trusted_filled_shares at requested_shares and flags exceeds_requested when raw > requested.
    """
    seen_ids: set[str] = set()
    seen_deal_seq_keys: set[tuple[str, str]] = set()
    event_filled_shares = 0
    deal_notional = 0.0
    deal_priced_shares = 0
    reconcile_filled_shares = 0
    reconcile_avg_price: float | None = None

    for row in events:
        if not isinstance(row, Mapping):
            continue
        eid = str(row.get("event_id") or "").strip()
        if eid:
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
        ev_type = str(row.get("event_type") or "").upper()
        raw_payload = row.get("payload_json")
        if isinstance(raw_payload, Mapping):
            payload: Mapping[str, Any] = raw_payload
        elif isinstance(raw_payload, str) and raw_payload.strip():
            try:
                parsed = json.loads(raw_payload)
                payload = parsed if isinstance(parsed, Mapping) else {}
            except (TypeError, ValueError):
                payload = {}
        else:
            payload = row

        if ev_type == "DEAL_CALLBACK":
            # CR r4 F8: deduplicate fills by (broker_order_id, exchange_seqno) even if
            # legacy or mixed rows arrived once with event_id and once with empty event_id.
            deal_order_id = str(
                row.get("broker_order_id")
                or payload.get("broker_order_id")
                or payload.get("trade_id")
                or payload.get("id")
                or ""
            ).strip()
            deal_seqno = str(row.get("exchange_sequence") or "").strip() or _extract_exchange_seqno(payload)
            if deal_order_id and deal_seqno:
                seq_key = (deal_order_id, deal_seqno)
                if seq_key in seen_deal_seq_keys:
                    continue
                seen_deal_seq_keys.add(seq_key)
            qty = max(0, int(payload.get("filled_shares") or payload.get("quantity") or 0))
            if qty > 0:
                event_filled_shares += qty
                price = _positive_float(payload.get("price") if payload.get("price") is not None else payload.get("average_fill_price"))
                if price is not None:
                    deal_notional += qty * price
                    deal_priced_shares += qty
        elif ev_type == "STATUS_RECONCILIATION":
            rec_qty = max(0, int(payload.get("filled_shares") or payload.get("quantity") or 0))
            rec_price = _positive_float(
                payload.get("average_fill_price") if payload.get("average_fill_price") is not None else payload.get("price")
            )
            if rec_qty > reconcile_filled_shares:
                reconcile_filled_shares = rec_qty
                reconcile_avg_price = rec_price
            elif rec_qty == reconcile_filled_shares and rec_qty > 0 and rec_price is not None:
                reconcile_avg_price = rec_price

    raw_filled_shares = max(event_filled_shares, reconcile_filled_shares)
    req = max(0, int(requested_shares or 0))
    exceeds_requested = req > 0 and raw_filled_shares > req
    trusted_filled_shares = min(raw_filled_shares, req) if req > 0 else raw_filled_shares

    average_fill_price: float | None = None
    if event_filled_shares >= reconcile_filled_shares and deal_priced_shares > 0:
        average_fill_price = deal_notional / deal_priced_shares
    elif reconcile_filled_shares > event_filled_shares and reconcile_avg_price is not None:
        average_fill_price = reconcile_avg_price
    elif deal_priced_shares > 0:
        average_fill_price = deal_notional / deal_priced_shares
    elif reconcile_avg_price is not None:
        average_fill_price = reconcile_avg_price

    return {
        "event_filled_shares": event_filled_shares,
        "reconcile_filled_shares": reconcile_filled_shares,
        "raw_filled_shares": raw_filled_shares,
        "trusted_filled_shares": trusted_filled_shares,
        "exceeds_requested": exceeds_requested,
        "average_fill_price": average_fill_price,
    }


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
        self._routing = routing if routing is not None else current_flow_routing()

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
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=timeout, lock_timeout=5.0) as tx:
                tx.execute(EXEC_LEDGER_AND_NAV_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.broker.lock_timeout")
                tx.query(EXEC_LEDGER_AND_NAV_PG_LOCK_SQL, (), statement_id="exec.broker.lock")
                return tx.execute(
                    dual_sql.pg_sql,
                    () if params is None else params,
                    statement_id=dual_sql.statement_id,
                )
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

    def pre_submit_intent_stats(
        self, idempotency_key: str, trade_date: str, side: str
    ) -> tuple[bool, int]:
        """Single round-trip checking whether idempotency_key exists AND daily side order count."""
        rows = self._run_query(_EXEC_SQL_PRE_SUBMIT_STATS, [idempotency_key, trade_date, side], 5.0)
        row = rows[0] if rows else {}
        return bool(row.get("key_exists")), int(row.get("daily_count") or 0)

    def system_position_ledger(
        self,
        symbol: str,
        *,
        exclude_key: str = "",
        today: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Breakdown of system-bought, system-sold, open-sell, alignment, and sellable shares for symbol."""
        return compute_system_position_ledger(
            self._query, symbol, exclude_key=exclude_key, today=today, now=now, routing=self._routing
        )

    def all_system_position_ledgers(
        self,
        *,
        exclude_key: str = "",
        today: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Per-symbol system execution ledgers for all symbols in one batched query."""
        return compute_all_system_position_ledgers(
            self._query, exclude_key=exclude_key, today=today, now=now, routing=self._routing
        )

    def system_sellable_shares(
        self,
        symbol: str,
        *,
        exclude_key: str = "",
        today: str | None = None,
        now: datetime | None = None,
    ) -> int:
        """Shares of symbol currently sellable per system ledger."""
        return int(self.system_position_ledger(symbol, exclude_key=exclude_key, today=today, now=now)["sellable_shares"])

    def open_sell_shares(
        self,
        trade_date: str,
        symbol: str,
        *,
        exclude_key: str = "",
        now: datetime | None = None,
    ) -> int:
        """Unfilled shares on non-terminal sell legs (excluding expired RESERVED and exclude_key).

        Uses the exact same shared ledger computation as live intake (CR r3 F2).
        """
        return int(
            self.system_position_ledger(symbol, exclude_key=exclude_key, today=trade_date, now=now)["open_sell_shares"]
        )

    def check_broker_ledger_alignment(
        self,
        broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
        *,
        broker_open_orders: Iterable[Mapping[str, Any]] | None = None,
        today: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        return check_broker_ledger_alignment(
            self._query, broker_holdings, broker_open_orders=broker_open_orders,
            today=today, now=now, routing=self._routing,
        )

    def align_ledger_with_broker(
        self,
        broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
        *,
        actor: str,
        reason: str,
        request_id: str | None = None,
        evidence_sha256: str | None = None,
        wei_approval: Mapping[str, Any] | None = None,
        broker_open_orders: Iterable[Mapping[str, Any]] | None = None,
        allow_adopt_unbought: bool = False,
        alignment_kind: str | None = None,
        net_proceeds_twd: float | int | None = None,
        business_date: str | None = None,
        expected_deltas: Mapping[str, int] | None = None,
        resolve_prior_day_legs: bool = True,
        today: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        return align_ledger_with_broker(
            self._query,
            self._execute,
            broker_holdings,
            actor=actor,
            reason=reason,
            request_id=request_id,
            evidence_sha256=evidence_sha256,
            wei_approval=wei_approval,
            broker_open_orders=broker_open_orders,
            allow_adopt_unbought=allow_adopt_unbought,
            alignment_kind=alignment_kind,
            net_proceeds_twd=net_proceeds_twd,
            business_date=business_date,
            expected_deltas=expected_deltas,
            resolve_prior_day_legs=resolve_prior_day_legs,
            today=today,
            now=now,
            routing=self._routing,
        )

    def list_broker_ledger_alignments(self, *, limit: int = 50) -> list[dict[str, Any]]:
        return list_broker_ledger_alignments(self._query, limit=limit, routing=self._routing)

    def unclosed_legs_for_date(
        self,
        trade_date: str,
        *,
        include_today: bool = True,
        include_reserved: bool = False,
    ) -> list[dict[str, Any]]:
        """CR r4 F3: unclosed broker-facing legs up to trade_date (today + all prior days,
        or strictly prior days when include_today=False for pre-market reconcile)."""
        if include_today:
            dual = _EXEC_SQL_UNCLOSED_LEGS_LTE_ALL if include_reserved else _EXEC_SQL_UNCLOSED_LEGS_LTE_ACTIVE
        else:
            dual = _EXEC_SQL_UNCLOSED_LEGS_LT_ALL if include_reserved else _EXEC_SQL_UNCLOSED_LEGS_LT_ACTIVE
        return self._run_query(dual, [str(trade_date)], 5.0)

    def unreconciled_prior_day_legs(self, today: str, *, now: datetime | None = None) -> list[dict[str, Any]]:
        """All non-terminal legs from prior trading days (excluding expired unsubmitted RESERVED)."""
        ledgers = self.all_system_position_ledgers(today=today, now=now)
        legs: list[dict[str, Any]] = []
        for sym in sorted(ledgers.keys()):
            legs.extend(ledgers[sym]["unreconciled_prior_day_legs"])
        return legs

    def scope_buy_notional(
        self,
        approval_scope: str,
        *,
        exclude_key: str = "",
        start_date: str | None = None,
    ) -> float:
        """Cumulative buy notional under one trial authorization scope (F3).

        Excludes only orders with no broker_order_id and 0 filled_shares (never reached
        the broker). Broker-submitted / cancel-failed / partially-filled / CANCELLED /
        UNKNOWN orders are always counted at full requested notional.
        """
        if start_date:
            rows = self._run_query(
                _EXEC_SQL_SCOPE_BUY_NOTIONAL_SINCE,
                [approval_scope, exclude_key, start_date],
                5.0,
            )
        else:
            rows = self._run_query(
                _EXEC_SQL_SCOPE_BUY_NOTIONAL,
                [approval_scope, exclude_key],
                5.0,
            )
        return float((rows[0] if rows else {}).get("total") or 0.0)

    def open_buy_symbols(self, trade_date: str, *, exclude_key: str = "") -> list[str]:
        """Symbols with buy intents today that may hold or have reached the broker (F3)."""
        rows = self._run_query(_EXEC_SQL_OPEN_BUY_SYMBOLS, [trade_date, exclude_key], 5.0)
        return sorted({str(row.get("symbol") or "").strip() for row in rows if str(row.get("symbol") or "").strip()})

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

    def _events_for_leg(self, leg: Mapping[str, Any]) -> list[dict[str, Any]]:
        leg_id = str(leg.get("leg_id") or "").strip() or None
        broker_order_id = str(leg.get("broker_order_id") or "").strip() or None
        client_tag = str(leg.get("client_tag") or "").strip() or None
        if not (leg_id or broker_order_id or client_tag):
            return []
        # D1 只送有值的子句，和 PR #917 一字不差（還沒拿到券商單號時少一段）。
        if leg_id and client_tag and not broker_order_id:
            return self._run_query(_EXEC_SQL_EVENTS_FOR_LEG_NO_ORDER, [leg_id, client_tag], 5.0)
        return self._run_query(_EXEC_SQL_EVENTS_FOR_LEG, [leg_id, broker_order_id, client_tag], 5.0)

    def _apply_event_to_leg(self, leg: Mapping[str, Any], event_type: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        requested = int(leg.get("requested_shares") or 0)
        prior_filled = int(leg.get("filled_shares") or 0)
        ev_upper = str(event_type or "").upper()
        if ev_upper in {"DEAL_CALLBACK", "STATUS_RECONCILIATION"}:
            recomputed = recompute_leg_fills_from_events(self._events_for_leg(leg), requested_shares=requested)
            filled = int(recomputed["raw_filled_shares"])
            average_price = recomputed["average_fill_price"]
        else:
            filled = prior_filled
            average_price = leg.get("average_fill_price")
        next_status = reduce_leg_state(
            str(leg.get("status") or "RESERVED"),
            event_type,
            filled_shares=filled,
            requested=requested,
            callback_success=payload.get("success") is not False,
            broker_status=str(payload.get("status") or ""),
        )
        completed = _utc_now() if next_status in {"FILLED", "CANCELLED", "REJECTED"} else None
        resolution_reason = str(payload.get("resolution_reason") or "").strip()[:500] or None
        self._run_execute(
            _EXEC_SQL_APPLY_EVENT_LEG,
            [next_status, filled, average_price, completed, resolution_reason, leg.get("leg_id")],
            5.0,
        )
        self._refresh_intent_status(str(leg.get("intent_id") or ""))
        effective_avg = average_price if average_price is not None else leg.get("average_fill_price")
        return {
            **dict(leg),
            "status": next_status,
            "filled_shares": filled,
            "average_fill_price": effective_avg,
            "last_error": resolution_reason if resolution_reason is not None else leg.get("last_error"),
        }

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
        unmatched_events = self._event_rows_for_order(broker_order_id, client_tag, unmatched_only=True)
        for event in unmatched_events:
            self._run_execute(
                _EXEC_SQL_LINK_EVENT_LEG,
                [leg_id, leg.get("intent_id"), event.get("event_id")],
                5.0,
            )
        for event in unmatched_events:
            try:
                raw = json.loads(str(event.get("payload_json") or "{}"))
            except json.JSONDecodeError:
                raw = {}
            current = self._apply_event_to_leg(current, str(event.get("event_type") or ""), raw)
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
        exchange_sequence = _extract_exchange_seqno(payload) or None
        leg_id_hint = str(payload.get("leg_id") or "").strip() or None
        legs: list[dict[str, Any]] = []
        if broker_order_id:
            legs = self._run_query(_EXEC_SQL_MATCH_LEG_BY_ORDER_ID, [broker_order_id], 5.0)
        if not legs and client_tag:
            legs = self._run_query(_EXEC_SQL_MATCH_LEG_BY_CLIENT_TAG, [client_tag], 5.0)
        if not legs and leg_id_hint:
            legs = self._run_query(_EXEC_SQL_GET_LEG, [leg_id_hint], 5.0)
        leg = legs[0] if legs else None
        if leg and broker_order_id and not str(leg.get("broker_order_id") or ""):
            self._run_execute(_EXEC_SQL_BACKFILL_LEG_ORDER_ID, [broker_order_id, leg.get("leg_id")], 5.0)
            leg = {**leg, "broker_order_id": broker_order_id}
        event_id = _event_id({**dict(payload), "broker_order_id": broker_order_id, "exchange_sequence": exchange_sequence}, event_type)
        existing = self._run_query(_EXEC_SQL_GET_EVENT, [event_id], 5.0)
        if existing:
            # CR r4 F7: even when the event row already exists (e.g. prior retry crashed after
            # inserting the event but before updating broker_execution_legs), still link leg_id
            # if missing and run idempotent leg recomputation from events.
            if leg and not existing[0].get("leg_id"):
                self._run_execute(
                    _EXEC_SQL_LINK_EVENT_LEG,
                    [leg.get("leg_id"), leg.get("intent_id"), event_id],
                    5.0,
                )
            updated = self._apply_event_to_leg(leg, event_type, payload) if leg else None
            return {
                "event_id": event_id,
                "matched": bool(leg or existing[0].get("leg_id")),
                "duplicate": True,
                "leg": updated,
            }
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
