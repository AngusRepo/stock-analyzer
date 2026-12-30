"""Read-only pre-session private state capture with native table ownership.

Only the chosen paper account/history, immutable stock identities and existing
screener rows are copied. Market/model data are read through the sealed source
recorder, not copied from a future end-of-day database into an earlier frame.
"""
from __future__ import annotations

import hashlib
import re
import sqlite3
from datetime import date
from pathlib import Path

from services.native_paper_sandbox import PrivatePaperStore
from services.paired_nav_journal import digest, encode

IDENTIFIER = re.compile(r'^[A-Za-z_][A-Za-z_0-9]*$')


# `sql` value of the PG list-tables query: "read the SQLite DDL from worker/domain-schemas/<domain>.sql".
NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE = 'pg:worker/domain-schemas'


def _domain_file_query(domain: str):
    """Return `(query(sql, params), sha256)` over an empty SQLite database built from the domain's schema file."""
    roots = [parent for parent in Path(__file__).resolve().parents[1:3] if (parent / 'worker/domain-schemas').is_dir()]
    if not roots:
        raise ValueError('native_bootstrap_domain_schema_missing:' + domain)
    raw_bytes = (roots[0] / 'worker/domain-schemas' / f'{domain}.sql').read_bytes()
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript(raw_bytes.decode('utf-8'))
    return (lambda sql, params: [dict(row) for row in db.execute(sql, params)]), hashlib.sha256(raw_bytes).hexdigest()


def capture_native_bootstrap(*, domain_queries: dict, ownership: dict[str, str], account_id: int,
                             signal_date: str, frozen_kv: dict[str, str], max_rows: int | None = None,
                             max_copy_bytes: int = 512 * 1024 * 1024) -> dict:
    if type(account_id) is not int or account_id <= 0:
        raise ValueError('native_bootstrap_account_invalid')
    date.fromisoformat(signal_date)
    if ((max_rows is not None and (type(max_rows) is not int or max_rows <= 0))
            or type(max_copy_bytes) is not int or max_copy_bytes <= 0):
        raise ValueError('native_bootstrap_copy_budget_invalid')
    if any(not IDENTIFIER.fullmatch(table) for table in ownership):
        raise ValueError('native_bootstrap_table_identifier_invalid')
    def collect():
        schema, rows, auxiliary = {}, {}, []
        schema_checksums, file_queries = {}, {}
        copied_bytes = 0
        for domain in sorted(set(ownership.values())):
            query = domain_queries[domain]
            # No row data from unrelated user/chat/research tables is copied.
            on_pg = None
            def _load_file_query(sql, params, _dom=domain):
                if _dom not in file_queries:
                    file_queries[_dom], schema_checksums[_dom] = _domain_file_query(_dom)
                return file_queries[_dom](sql, params)
            for source in (query, _load_file_query):
                tables = source("SELECT name,sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL ORDER BY name", [])
                objects = source("SELECT name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') AND sql IS NOT NULL ORDER BY name", [])
                if all(item['sql'] != NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE for item in tables):
                    break
                # The private store is SQLite: PG DDL cannot run in it, and a DDL rebuilt from pg_catalog has no
                # DEFAULT / CHECK / trigger. Read the same two lists from the file both databases are built from.
                on_pg = {item['name'] for item in tables if ownership.get(item['name']) == domain}
            missing = sorted((on_pg or set()) - {item['name'] for item in tables})
            if missing:
                raise ValueError('native_bootstrap_domain_schema_table_missing:' + ','.join(missing))
            if on_pg is not None:
                extra = sorted({item['name'] for item in tables if ownership.get(item['name']) == domain} - on_pg)
                if extra:
                    raise ValueError('native_bootstrap_domain_schema_table_extra:' + ','.join(extra))
            for item in tables:
                table = item['name']
                if ownership.get(table) == domain and (on_pg is None or table in on_pg):
                    schema[table] = item['sql']
            for item in objects:
                if ownership.get(item['tbl_name']) == domain and (on_pg is None or item['tbl_name'] in on_pg):
                    auxiliary.append(item)
        for required in ('paper_accounts', 'paper_positions', 'paper_orders', 'paper_settlements',
                         'paper_intraday_nav_risk_v1', 'paper_daily_snapshots', 'paper_p5_rearms_v1', 'paper_corporate_entitlements_v1', 'paper_corporate_sessions_v1',
                         'stocks', 'daily_recommendations', 'market_risk_quality_v1'):
            if required not in schema:
                raise ValueError('native_bootstrap_required_schema_missing:' + required)
        for table in sorted(schema):
            domain = ownership[table]
            if domain != 'paper' and table not in {'stocks', 'daily_recommendations'}:
                continue
            query = domain_queries[domain]
            columns, *file_cols_list = [
                src('SELECT cid, name, type, "notnull", dflt_value, pk FROM pragma_table_info(?)', [table])
                for src in ((query, file_queries[domain]) if domain in file_queries else (query,))
            ]
            names = {column['name'] for column in columns}
            if file_cols_list:
                file_names = {column['name'] for column in file_cols_list[0]}
                extra_cols = sorted(names - file_names)
                if extra_cols:
                    raise ValueError('native_bootstrap_domain_schema_columns_extra:' + table + ':' + ','.join(extra_cols))
                missing_cols = sorted(file_names - names)
                if missing_cols:
                    raise ValueError('native_bootstrap_domain_schema_columns_missing:' + table + ':' + ','.join(missing_cols))
            primary = [column['name'] for column in sorted(columns, key=lambda c: c['pk']) if column['pk']]
            if any(not IDENTIFIER.fullmatch(name) for name in primary):
                raise ValueError('native_bootstrap_column_identifier_invalid')
            if not primary:
                raise ValueError('native_bootstrap_table_order_missing:' + table)
            if table == 'paper_accounts':
                where, args = ' WHERE id=?', [account_id]
            elif 'account_id' in names:
                where, args = ' WHERE account_id=?', [account_id]
            elif table == 'daily_recommendations':
                where, args = ' WHERE date=?', [signal_date]
            else:
                # Paper-owned shared calibrations / pending state have no
                # account field in the native schema; clone them only at start.
                where, args = '', []
            if table.startswith('l4_'):
                # Private comparisons own fresh plans and rewards, never the formal account's ledger.
                rows[table] = []
                continue
            copied = []
            cursor = None
            event_history = table == 'paper_execution_events'
            if event_history and (primary != ['id'] or 'account_id' not in names):
                raise ValueError('native_bootstrap_event_key_invalid')
            integer_key = (len(primary) == 1 and any(c['name'] == primary[0]
                and str(c['type']).upper() == 'INTEGER' for c in columns))
            while True:
                if integer_key:
                    # Preserve the complete account audit history. A row-count
                    # ceiling grows stale even for small records; bound bytes
                    # instead. The account/created index would sort all account
                    # rows on every page; the INTEGER PRIMARY KEY advances once.
                    key = primary[0]
                    after = ((' AND ' if where else ' WHERE ') + key + '>?') if cursor is not None else ''
                    page = query('SELECT * FROM ' + table + ' NOT INDEXED' + where + after + ' ORDER BY ' + key + ' LIMIT ?',
                                 [*args, *([cursor] if cursor is not None else []), 1000])
                    for row in page:
                        current = row.get(key)
                        if type(current) is not int or (cursor is not None and current <= cursor):
                            raise ValueError('native_bootstrap_event_cursor_invalid' if event_history else 'native_bootstrap_integer_cursor_invalid:' + table)
                        cursor = current
                else:
                    page = query('SELECT * FROM ' + table + where + ' ORDER BY ' + ','.join(primary) + ' LIMIT ? OFFSET ?',
                                 [*args, 1000, len(copied)])
                if page and names - set(page[0]):
                    # On PG the column list is written in the registry; a column added later must not vanish.
                    raise ValueError('native_bootstrap_columns_missing:' + table)
                if page and set(page[0]) - names:
                    # Reject unexpected extra columns (e.g. drifted projection or synthetic legacy_rowid).
                    raise ValueError('native_bootstrap_columns_extra:' + table)
                copied_bytes += len(encode(page).encode('utf-8'))
                if copied_bytes > max_copy_bytes:
                    raise ValueError('native_bootstrap_copy_bytes_exceeded:' + table)
                copied.extend(page)
                if not event_history and max_rows is not None and len(copied) > max_rows:
                    raise ValueError('native_bootstrap_copy_bound_exceeded:' + table)
                if len(page) < 1000:
                    break
            rows[table] = copied
        return {'schema': schema, 'rows': rows, 'auxiliary': auxiliary}, schema_checksums

    first, first_schema_checksums = collect()
    second, second_schema_checksums = collect()
    if digest(first) != digest(second) or first_schema_checksums != second_schema_checksums:
        raise ValueError('native_bootstrap_source_changed_during_capture')
    if len(first['rows']['paper_accounts']) != 1:
        raise ValueError('native_bootstrap_account_missing_or_ambiguous')
    private_domains = {'paper', 'ops', 'execution'}
    source_tables = {table: ownership[table] for table in first['schema']
                     if ownership[table] not in private_domains and table not in {'stocks', 'daily_recommendations'}}
    db = sqlite3.connect(':memory:')
    db.set_authorizer(PrivatePaperStore._authorize)
    try:
        # Restore rows before triggers, as in a logical snapshot restore;
        # preserve every owner index/trigger for subsequent native execution.
        for table in sorted(first['schema']):
            db.execute(first['schema'][table])
        for table, rows in first['rows'].items():
            for row in rows:
                fields = sorted(row)
                if any(not IDENTIFIER.fullmatch(field) for field in fields):
                    raise ValueError('native_bootstrap_column_identifier_invalid')
                db.execute('INSERT INTO ' + table + '(' + ','.join(fields) + ') VALUES('
                           + ','.join('?' for _ in fields) + ')', [row[field] for field in fields])
        for item in first['auxiliary']:
            db.execute(item['sql'])
        db.execute('CREATE TABLE _native_private_kv(key TEXT PRIMARY KEY,value TEXT NOT NULL,expires_ms REAL,metadata TEXT)')
        for key, raw in sorted(frozen_kv.items()):
            if not isinstance(raw, str):
                raise ValueError('native_bootstrap_kv_nontext')
            db.execute('INSERT INTO _native_private_kv VALUES(?,?,NULL,NULL)', (key, raw))
        raw = '\n'.join(db.iterdump())
    finally:
        db.close()
    return {'state_sql': raw, 'state_checksum': hashlib.sha256(raw.encode()).hexdigest(),
            'source_tables': source_tables, 'source_checksum': digest(first),
            'domain_schema_checksums': first_schema_checksums,
            'seed_rows': first['rows']['daily_recommendations'], 'stock_rows': first['rows']['stocks'],
            'production_effect': False}


# ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL & catalog readers (additive; D1 unchanged) ──
# Note: `db.execute('INSERT INTO ...')` inside `capture_native_bootstrap` writes strictly into the
# ephemeral in-memory `sqlite3.connect(':memory:')` sandbox (exempt non-D1 local SQLite).
# The 5 domain-read statements inside `collect()` run against live D1/PG domain databases and map
# to PG16 catalog introspection (`pg_catalog.pg_class`, `pg_index`, `pg_trigger`, `pg_attribute`)
# and schema-qualified keyset/offset page queries (stripping SQLite-only `NOT INDEXED`).

_NATIVE_BOOTSTRAP_ALLOWED_DOMAINS = frozenset({
    "core", "execution", "learning", "market", "ops", "paper", "research",
})

# Authoritative schema table list for `capture_native_bootstrap` (all 36 non-`l4_*` paper tables
# plus `core.daily_recommendations` and `core.stocks`). Explicit non-`legacy_rowid` column lists
# are supplied for every PG table carrying a synthetic `legacy_rowid` column.
_NATIVE_BOOTSTRAP_PG_TABLE_SPECS: tuple[
    tuple[str, str, str | None, tuple[str, ...], bool, tuple[str, ...] | None],
    ...,
] = (
    ('paper', 'allocation_context_manifests_v1', None, ('snapshot_id',), False, ('snapshot_id', 'signal_date', 'source_run_id', 'snapshot_kind', 'manifest_checksum', 'cold_locator', 'payload_bytes', 'part_count', 'prospective', 'frozen_at', 'created_at')),
    ('paper', 'data_domain_cutover_probe_canary', None, ('probe_id',), False, ('probe_id', 'domain', 'payload', 'updated_at')),
    ('paper', 'decision_logs', None, ('id',), True, None),
    ('paper', 'exit_shadow_log', None, ('id',), True, None),
    ('paper', 'paper_accounts', 'id', ('id',), True, None),
    ('paper', 'paper_atr_once_v1', 'account_id', ('account_id', 'trade_date', 'symbol', 'policy'), False, ('account_id', 'trade_date', 'symbol', 'policy', 'first_signal_ms', 'status', 'evidence_json', 'created_at')),
    ('paper', 'paper_challenger_candidates', None, ('id',), True, None),
    ('paper', 'paper_challenger_daily_metrics', None, ('id',), True, None),
    ('paper', 'paper_corporate_entitlements_v1', 'account_id', ('account_id', 'action_id'), False, ('account_id', 'action_id', 'symbol', 'kind', 'ex_date', 'eligible_shares', 'cash_due', 'shares_due', 'whole_shares_due', 'fractional_treatment', 'cash_rounding', 'share_cost_basis', 'position_basis_json', 'rights_json', 'payable_date', 'terms_json', 'source_checksum', 'recognized_at', 'settled', 'settled_at')),
    ('paper', 'paper_corporate_sessions_v1', 'account_id', ('account_id', 'session_date'), False, ('account_id', 'session_date', 'source_checksum', 'processed_at')),
    ('paper', 'paper_daily_plan_heads_v1', 'account_id', ('account_id', 'trade_date'), False, ('account_id', 'trade_date', 'checksum', 'plan_id')),
    ('paper', 'paper_daily_plan_reviews_v1', 'account_id', ('account_id', 'trade_date', 'checksum'), False, ('account_id', 'trade_date', 'checksum', 'plan_id', 'previous_hash', 'revision', 'payload_json', 'created_at')),
    ('paper', 'paper_daily_snapshots', 'account_id', ('id',), True, None),
    ('paper', 'paper_decision_attribution', None, ('id',), True, None),
    ('paper', 'paper_execution_events', 'account_id', ('id',), True, None),
    ('paper', 'paper_exit_intents', 'account_id', ('intent_key',), False, ('intent_key', 'account_id', 'trade_date', 'symbol', 'entry_date', 'requested_shares', 'remaining_shares', 'stop_price', 'stop_version', 'trigger_price', 'trigger_time', 'received_at', 'session_epoch', 'trigger_source', 'state', 'attempt_count', 'last_attempt_at', 'next_attempt_at', 'last_error', 'resolution_order_id', 'resolved_at', 'created_at', 'updated_at')),
    ('paper', 'paper_intraday_nav_risk_v1', 'account_id', ('account_id', 'trade_date'), False, ('account_id', 'trade_date', 'peak_nav', 'last_nav', 'halted', 'updated_at')),
    ('paper', 'paper_kelly_calibration_artifacts_v1', None, ('artifact_id',), False, ('artifact_id', 'run_id', 'method', 'knowledge_cutoff_date', 'trained_through_date', 'confidence_semantic', 'bins_json', 'average_win_return', 'average_loss_return', 'fractional_kelly', 'max_kelly_pct', 'source_checksum', 'payload_checksum', 'created_at')),
    ('paper', 'paper_kelly_calibration_head_v1', None, ('singleton_id',), True, None),
    ('paper', 'paper_kelly_calibration_runs_v1', None, ('run_id',), False, ('run_id', 'artifact_version', 'knowledge_cutoff_date', 'status', 'confidence_semantic', 'sample_count', 'date_count', 'train_dates_json', 'purge_dates_json', 'oos_dates_json', 'source_checksum', 'artifact_checksum', 'gates_json', 'metrics_json', 'created_at')),
    ('paper', 'paper_or_range_v1', 'account_id', ('account_id', 'trade_date', 'symbol'), False, ('account_id', 'trade_date', 'symbol', 'or_high', 'or_low', 'source', 'latched_ms', 'revisions_json', 'subscribed_at')),
    ('paper', 'paper_order_intents', 'account_id', ('intent_key',), False, ('intent_key', 'account_id', 'trade_date', 'symbol', 'side', 'source', 'status', 'order_id', 'error_message', 'created_at', 'updated_at')),
    ('paper', 'paper_order_sizing_v1', None, ('order_id',), True, None),
    ('paper', 'paper_orders', 'account_id', ('id',), True, None),
    ('paper', 'paper_p5_rearms_v1', 'account_id', ('id',), True, None),
    ('paper', 'paper_positions', 'account_id', ('id',), True, None),
    ('paper', 'paper_retention_releases_v1', None, ('artifact_id',), False, ('artifact_id', 'checksum', 'dataset_id', 'row_count', 'released_at')),
    ('paper', 'paper_rotation_outcomes_v1', 'account_id', ('account_id', 'order_id', 'as_of_date'), False, ('account_id', 'order_id', 'as_of_date', 'status', 'payload_json')),
    ('paper', 'paper_second_breakout_signals_v2', 'account_id', ('account_id', 'trade_date', 'symbol', 'policy', 'signal_ms'), False, ('account_id', 'trade_date', 'symbol', 'policy', 'signal_ms', 'evidence_json', 'recorded_at')),
    ('paper', 'paper_second_breakout_state_v2', 'account_id', ('account_id', 'trade_date', 'symbol', 'policy'), False, ('account_id', 'trade_date', 'symbol', 'policy', 'first_signal_ms', 'evaluated_ms', 'status', 'evidence_json', 'created_at')),
    ('paper', 'paper_settlements', 'account_id', ('id',), True, None),
    ('paper', 'pending_buy_filter_audit', None, ('id',), True, None),
    ('paper', 'pending_buy_items', None, ('id',), True, None),
    ('paper', 'pending_buy_runs', None, ('id',), True, None),
    ('paper', 'premarket_serving_predictions_v1', None, ('prediction_date', 'stock_id'), False, ('prediction_date', 'stock_id', 'producer_run_id', 'model_name', 'entry_price', 'stop_loss', 'target1', 'target2', 'forecast_data', 'execution_checksum', 'generated_at')),
    ('paper', 'promotion_audit_events', None, ('id',), True, None),
    ('core', 'daily_recommendations', 'date', ('id',), True, None),
    ('core', 'stocks', None, ('id',), True, None),
)


def build_native_bootstrap_table_specs_pg_sql():
    """Return authoritative (domain, table, where_col, pk_cols, is_int_key, explicit_cols) specs."""
    return _NATIVE_BOOTSTRAP_PG_TABLE_SPECS


def build_native_bootstrap_list_tables_pg_sql(domain: str) -> str:
    """Build 0-param PG catalog query for `SELECT name,sql FROM sqlite_master WHERE type='table' ...`."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    return f"""
SELECT c.relname AS name, '{NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE}' AS sql
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = '{domain}'
   AND c.relkind IN ('r', 'p')
 ORDER BY c.relname ASC
""".strip()


def build_native_bootstrap_list_auxiliary_pg_sql(domain: str) -> str:
    """Build 0-param PG catalog query for `SELECT name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') ...`."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    return f"""
SELECT name, tbl_name, sql
  FROM (
    SELECT c.relname AS name,
           t.relname AS tbl_name,
           pg_catalog.pg_get_indexdef(i.indexrelid) AS sql
      FROM pg_catalog.pg_index i
      JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
      JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
     WHERE n.nspname = '{domain}'
       AND i.indisvalid
       AND NOT i.indisprimary
    UNION ALL
    SELECT tg.tgname AS name,
           t.relname AS tbl_name,
           pg_catalog.pg_get_triggerdef(tg.oid) AS sql
      FROM pg_catalog.pg_trigger tg
      JOIN pg_catalog.pg_class t ON t.oid = tg.tgrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
     WHERE n.nspname = '{domain}'
       AND NOT tg.tgisinternal
       AND tg.tgenabled IN ('O', 'A')
       AND tg.tgqual IS NULL
       AND COALESCE(array_length(tg.tgattr::int2[], 1), 0) = 0
  ) AS aux
 ORDER BY name ASC, tbl_name ASC
""".strip()


def build_native_bootstrap_table_info_pg_sql(domain: str) -> str:
    """Build 1-param (`$1 = table`) PG catalog query for `SELECT cid, name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?)`."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    return f"""
SELECT (a.attnum - 1)::int AS cid,
       a.attname AS name,
       CASE WHEN a.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype)
            THEN 'INTEGER'
            ELSE pg_catalog.format_type(a.atttypid, a.atttypmod)
       END AS type,
       CASE WHEN a.attnotnull THEN 1 ELSE 0 END AS notnull,
       pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS dflt_value,
       COALESCE(pk.pk_pos, 0)::int AS pk
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  LEFT JOIN (
    SELECT u.attnum, u.ord::int AS pk_pos
      FROM pg_catalog.pg_index i
      JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid
      JOIN pg_catalog.pg_namespace tn ON tn.oid = tc.relnamespace
      CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS u(attnum, ord)
     WHERE tn.nspname = '{domain}'
       AND tc.relname = $1
       AND i.indisprimary
       AND u.ord <= i.indnkeyatts
  ) AS pk ON pk.attnum = a.attnum
 WHERE n.nspname = '{domain}'
   AND c.relname = $1
   AND a.attnum > 0
   AND NOT a.attisdropped
   AND a.attname <> 'legacy_rowid'
 ORDER BY a.attnum ASC
""".strip()


NATIVE_BOOTSTRAP_LIST_TABLES_PG_SQL = build_native_bootstrap_list_tables_pg_sql("paper")
NATIVE_BOOTSTRAP_LIST_AUXILIARY_PG_SQL = build_native_bootstrap_list_auxiliary_pg_sql("paper")
NATIVE_BOOTSTRAP_TABLE_INFO_PG_SQL = build_native_bootstrap_table_info_pg_sql("core")


def inspect_native_bootstrap_pg_catalog(pg_query, *, domain: str, table: str) -> dict:
    """Verify PG16 table, index/trigger, and column metadata via real catalog queries."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    if not IDENTIFIER.fullmatch(table):
        raise ValueError(f"native_bootstrap_table_identifier_invalid:{table}")
    tables = [row["name"] for row in pg_query(build_native_bootstrap_list_tables_pg_sql(domain), [])]
    auxiliary = list(pg_query(build_native_bootstrap_list_auxiliary_pg_sql(domain), []))
    columns = list(pg_query(build_native_bootstrap_table_info_pg_sql(domain), [table]))
    return {"tables": tables, "auxiliary": auxiliary, "columns": columns}


def build_native_bootstrap_integer_page_pg_sql(
    domain: str,
    table: str,
    key: str,
    *,
    where_column: str | None = None,
    has_cursor: bool = False,
    columns: tuple[str, ...] | list[str] | None = None,
) -> str:
    """Build PG-native keyset-paginated read matching `capture_native_bootstrap` integer_key path."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    if not IDENTIFIER.fullmatch(table) or not IDENTIFIER.fullmatch(key):
        raise ValueError("native_bootstrap_identifier_invalid")
    if columns is not None:
        filtered = [col for col in columns if col != "legacy_rowid"]
        if not filtered or any(not IDENTIFIER.fullmatch(col) for col in filtered):
            raise ValueError("native_bootstrap_column_identifier_invalid")
        select_sql = ", ".join(filtered)
    else:
        select_sql = "*"
    clauses: list[str] = []
    idx = 1
    if where_column is not None:
        if not IDENTIFIER.fullmatch(where_column):
            raise ValueError("native_bootstrap_where_column_invalid")
        clauses.append(f"{where_column} = ${idx}")
        idx += 1
    if has_cursor:
        clauses.append(f"{key} > ${idx}")
        idx += 1
    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return f"SELECT {select_sql} FROM {domain}.{table}{where_sql} ORDER BY {key} ASC LIMIT ${idx}"


def build_native_bootstrap_offset_page_pg_sql(
    domain: str,
    table: str,
    primary_columns: tuple[str, ...] | list[str],
    *,
    where_column: str | None = None,
    columns: tuple[str, ...] | list[str] | None = None,
) -> str:
    """Build PG-native offset-paginated read matching `capture_native_bootstrap` non-integer PK path."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    if not IDENTIFIER.fullmatch(table):
        raise ValueError("native_bootstrap_table_identifier_invalid")
    if not primary_columns or any(not IDENTIFIER.fullmatch(col) for col in primary_columns):
        raise ValueError("native_bootstrap_column_identifier_invalid")
    if columns is not None:
        filtered = [col for col in columns if col != "legacy_rowid"]
        if not filtered or any(not IDENTIFIER.fullmatch(col) for col in filtered):
            raise ValueError("native_bootstrap_column_identifier_invalid")
        select_sql = ", ".join(filtered)
    else:
        select_sql = "*"
    idx = 1
    where_sql = ""
    if where_column is not None:
        if not IDENTIFIER.fullmatch(where_column):
            raise ValueError("native_bootstrap_where_column_invalid")
        where_sql = f" WHERE {where_column} = ${idx}"
        idx += 1
    order_sql = ", ".join(f"{col} ASC" for col in primary_columns)
    return f"SELECT {select_sql} FROM {domain}.{table}{where_sql} ORDER BY {order_sql} LIMIT ${idx} OFFSET ${idx + 1}"
