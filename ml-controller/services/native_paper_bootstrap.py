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

from services.native_paper_sandbox import PrivatePaperStore
from services.paired_nav_journal import digest, encode

IDENTIFIER = re.compile(r'^[A-Za-z_][A-Za-z_0-9]*$')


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
        copied_bytes = 0
        for domain in sorted(set(ownership.values())):
            query = domain_queries[domain]
            # No row data from unrelated user/chat/research tables is copied.
            for item in query("SELECT name,sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL ORDER BY name", []):
                table = item['name']
                if ownership.get(table) == domain:
                    schema[table] = item['sql']
            for item in query("SELECT name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') AND sql IS NOT NULL ORDER BY name", []):
                if ownership.get(item['tbl_name']) == domain:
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
            columns = query('PRAGMA table_info(' + table + ')', [])
            names = {column['name'] for column in columns}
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
                copied_bytes += len(encode(page).encode('utf-8'))
                if copied_bytes > max_copy_bytes:
                    raise ValueError('native_bootstrap_copy_bytes_exceeded:' + table)
                copied.extend(page)
                if not event_history and max_rows is not None and len(copied) > max_rows:
                    raise ValueError('native_bootstrap_copy_bound_exceeded:' + table)
                if len(page) < 1000:
                    break
            rows[table] = copied
        return {'schema': schema, 'rows': rows, 'auxiliary': auxiliary}

    first = collect()
    if digest(first) != digest(collect()):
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

NATIVE_BOOTSTRAP_LIST_TABLES_PG_SQL = """
SELECT c.relname AS name
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1
   AND c.relkind IN ('r', 'p')
 ORDER BY c.relname ASC
""".strip()

NATIVE_BOOTSTRAP_LIST_AUXILIARY_PG_SQL = """
SELECT name, tbl_name, sql
  FROM (
    SELECT c.relname AS name,
           t.relname AS tbl_name,
           pg_catalog.pg_get_indexdef(i.indexrelid) AS sql
      FROM pg_catalog.pg_index i
      JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
      JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
     WHERE n.nspname = $1
       AND i.indisvalid
       AND NOT i.indisprimary
    UNION ALL
    SELECT tg.tgname AS name,
           t.relname AS tbl_name,
           pg_catalog.pg_get_triggerdef(tg.oid) AS sql
      FROM pg_catalog.pg_trigger tg
      JOIN pg_catalog.pg_class t ON t.oid = tg.tgrelid
      JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
     WHERE n.nspname = $1
       AND NOT tg.tgisinternal
       AND tg.tgenabled IN ('O', 'A')
       AND tg.tgqual IS NULL
       AND COALESCE(array_length(tg.tgattr::int2[], 1), 0) = 0
  ) AS aux
 ORDER BY name ASC, tbl_name ASC
""".strip()

NATIVE_BOOTSTRAP_TABLE_INFO_PG_SQL = """
SELECT (a.attnum - 1)::int AS cid,
       a.attname AS name,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,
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
     WHERE tn.nspname = $1
       AND tc.relname = $2
       AND i.indisprimary
       AND u.ord <= i.indnkeyatts
  ) AS pk ON pk.attnum = a.attnum
 WHERE n.nspname = $1
   AND c.relname = $2
   AND a.attnum > 0
   AND NOT a.attisdropped
 ORDER BY a.attnum ASC
""".strip()


def inspect_native_bootstrap_pg_catalog(pg_query, *, domain: str, table: str) -> dict:
    """Verify PG16 table, index/trigger, and column metadata via real catalog queries."""
    if domain not in _NATIVE_BOOTSTRAP_ALLOWED_DOMAINS:
        raise ValueError(f"native_bootstrap_domain_invalid:{domain}")
    if not IDENTIFIER.fullmatch(table):
        raise ValueError(f"native_bootstrap_table_identifier_invalid:{table}")
    tables = [row["name"] for row in pg_query(NATIVE_BOOTSTRAP_LIST_TABLES_PG_SQL, [domain])]
    auxiliary = list(pg_query(NATIVE_BOOTSTRAP_LIST_AUXILIARY_PG_SQL, [domain]))
    columns = list(pg_query(NATIVE_BOOTSTRAP_TABLE_INFO_PG_SQL, [domain, table]))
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
