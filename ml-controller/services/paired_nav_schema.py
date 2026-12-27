"""Read-only preflight for additive journal rollout, including old local 0040.

CREATE TABLE IF NOT EXISTS does not upgrade CHECK constraints. Reject incompatible
schema before archiving any parts; never leave a success-looking partial seal.
"""
import re


def validate_paired_nav_schema(query) -> dict:
    names = ('paired_nav_frozen_parts_v1', 'paired_nav_frozen_manifests_v1', 'paired_nav_daily_journal_v1')
    rows = query("SELECT name,sql FROM sqlite_master WHERE type='table' AND name IN (?,?,?)", list(names))
    tables = {row['name']: row['sql'] or '' for row in rows}
    if set(tables) != set(names):
        raise RuntimeError('paired_nav_migration_0040_missing')
    sql = tables[names[1]]
    match = re.search(r'CHECK\s*\(\s*snapshot_kind\s+IN\s*\(([^)]+)\)\s*\)', sql, re.I)
    if match is None or set(re.findall(r"'([^']+)'", match.group(1))) != {
        'allocation_context', 'allocation_pair', 'execution_pair', 'execution_receipt',
    }:
        raise RuntimeError('paired_nav_schema_kind_constraint_incompatible')
    for table, required in {
        names[0]: {'snapshot_id', 'part_no', 'payload_text'},
        names[1]: {'snapshot_id', 'signal_date', 'source_run_id', 'frozen_at', 'payload_checksum',
                   'part_count', 'prospective', 'snapshot_kind', 'parent_snapshot_id'},
        names[2]: {'pair_id', 'session_date', 'snapshot_id', 'previous_checksum',
                   'payload_json', 'payload_checksum', 'recorded_at'},
    }.items():
        columns = {row['name'] for row in query(f'PRAGMA table_info({table})', [])}
        if not required <= columns:
            raise RuntimeError('paired_nav_schema_columns_incompatible:' + table)
    triggers = query("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN (?,?,?)", list(names))
    available = {row['name']: row['sql'] or '' for row in triggers}
    for stem, table, reason in (
        ('paired_nav_parts', names[0], 'paired_nav_immutable_part'),
        ('paired_nav_manifest', names[1], 'paired_nav_immutable_manifest'),
        ('paired_nav_journal', names[2], 'paired_nav_immutable_journal'),
    ):
        for suffix, operation in (('update', 'UPDATE'), ('delete', 'DELETE'), ('replace', 'INSERT')):
            name = f'{stem}_no_{suffix}_v1'
            body = available.get(name, '')
            if (not re.search(r'BEFORE\s+' + operation + r'\s+ON\s+' + table + r'\b', body, re.I)
                    or not re.search(r"RAISE\s*\(\s*ABORT\s*,\s*'" + reason + "'\\s*\\)", body, re.I)
                    or suffix == 'replace' and not re.search(r'RAISE\s*\(\s*IGNORE\s*\)', body, re.I)):
                raise RuntimeError('paired_nav_schema_immutability_missing:' + name)
    # NAV integrity is independent of the retired assessment-budget experiment.
    # Existing 0042 records remain immutable, but are not an accounting prerequisite.
    return {'schema': 'paired-nav-journal-v1', 'status': 'ready', 'schema_writes': 0}


# ---- Cloud SQL PostgreSQL 16 PG-native SQL constants & runtime verifier (Card #956 956-ng, unwired) ----
# Read-only catalog preflight for `learning.paired_nav_frozen_parts_v1`,
# `learning.paired_nav_frozen_manifests_v1`, and `learning.paired_nav_daily_journal_v1`.
# D1 SQL above remains 100% untouched.
PAIRED_NAV_SCHEMA_TABLES = (
    'paired_nav_frozen_parts_v1',
    'paired_nav_frozen_manifests_v1',
    'paired_nav_daily_journal_v1',
)

PAIRED_NAV_REQUIRED_SNAPSHOT_KINDS = frozenset({
    'allocation_context',
    'allocation_pair',
    'execution_pair',
    'execution_receipt',
})

PAIRED_NAV_REQUIRED_COLUMNS_BY_TABLE = {
    PAIRED_NAV_SCHEMA_TABLES[0]: frozenset({'snapshot_id', 'part_no', 'payload_text'}),
    PAIRED_NAV_SCHEMA_TABLES[1]: frozenset({
        'snapshot_id', 'signal_date', 'source_run_id', 'frozen_at', 'payload_checksum',
        'part_count', 'prospective', 'snapshot_kind', 'parent_snapshot_id',
    }),
    PAIRED_NAV_SCHEMA_TABLES[2]: frozenset({
        'pair_id', 'session_date', 'snapshot_id', 'previous_checksum',
        'payload_json', 'payload_checksum', 'recorded_at',
    }),
}

PG_PAIRED_NAV_SCHEMA_SQL = {
    'tables_and_check_constraints': {
        'statement_key': 'system_meta:read:65d701ca5e0e0b8c',
        'pg_sql': (
            "SELECT c.relname::text AS name, "
            "COALESCE(string_agg(pg_catalog.pg_get_constraintdef(con.oid), '; ' ORDER BY con.conname), '')::text AS check_defs "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "LEFT JOIN pg_catalog.pg_constraint con "
            "  ON con.conrelid = c.oid AND con.contype = 'c' "
            "WHERE n.nspname = 'learning' "
            "  AND c.relkind IN ('r', 'p') "
            "  AND c.relname IN ($1, $2, $3) "
            "GROUP BY c.relname "
            "ORDER BY c.relname ASC"
        ),
    },
    'table_columns': {
        'statement_key': 'system_meta:read:cdbaa894759588e6',
        'pg_sql': (
            "SELECT a.attname::text AS name "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'learning' "
            "  AND c.relkind IN ('r', 'p') "
            "  AND c.relname = $1 "
            "  AND a.attnum > 0 "
            "  AND NOT a.attisdropped "
            "ORDER BY a.attnum ASC"
        ),
    },
    'immutability_triggers': {
        'statement_key': 'system_meta:read:6ea17bf277fe442e',
        'pg_sql': (
            "SELECT c.relname::text AS table_name, "
            "t.tgname::text AS name, "
            "t.tgenabled::text AS tgenabled, "
            "t.tgtype::integer AS tgtype, "
            "(t.tgqual IS NULL) AS no_when, "
            "(COALESCE(array_length(t.tgattr::int2[], 1), 0) = 0) AS no_col_filter, "
            "pg_catalog.pg_get_functiondef(t.tgfoid)::text AS fn_def "
            "FROM pg_catalog.pg_trigger t "
            "JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE NOT t.tgisinternal "
            "  AND n.nspname = 'learning' "
            "  AND c.relname IN ($1, $2, $3) "
            "ORDER BY c.relname ASC, t.tgname ASC"
        ),
    },
}


def _extract_pg_snapshot_kind_check_values(check_defs: str) -> set[str] | None:
    """Parse PostgreSQL `pg_get_constraintdef` output for `snapshot_kind` CHECK constraint."""
    # PG normalizes `CHECK(snapshot_kind IN ('a','b'))` to:
    #   CHECK ((snapshot_kind = ANY (ARRAY['a'::text, 'b'::text])))
    m_any = re.search(
        r'snapshot_kind\s*=\s*ANY\s*\(\s*ARRAY\s*\[([^\]]+)\]\s*\)',
        check_defs,
        re.I,
    )
    if m_any is not None:
        return set(re.findall(r"'([^']+)'", m_any.group(1)))
    m_in = re.search(r'snapshot_kind\s+IN\s*\(([^)]+)\)', check_defs, re.I)
    if m_in is not None:
        return set(re.findall(r"'([^']+)'", m_in.group(1)))
    return None


def validate_paired_nav_schema_pg(query) -> dict:
    """PG16 counterpart of `validate_paired_nav_schema`.

    Inspects `pg_class`/`pg_constraint`/`pg_attribute`/`pg_trigger` catalog metadata directly:
      - Verifies all 3 tables exist in schema `learning`.
      - Verifies `snapshot_kind` CHECK constraint allows the exact 4 required kinds.
      - Verifies all required non-dropped columns on each table.
      - Verifies all 9 immutability triggers (allowing `translate_triggers.py`'s optional `t\\d{3}_`
        ordering prefix) have `tgenabled IN ('O', 'A')`, `tgqual IS NULL` (`no_when`), empty
        `tgattr` (`no_col_filter`), `BEFORE ... FOR EACH ROW` event bitmask (`tgtype`), and
        matching `RAISE EXCEPTION` + `RETURN NULL` (for `replace`) inside `pg_get_functiondef`.
    """
    rows = query(
        PG_PAIRED_NAV_SCHEMA_SQL['tables_and_check_constraints']['pg_sql'],
        list(PAIRED_NAV_SCHEMA_TABLES),
    )
    tables = {row['name']: row.get('check_defs') or '' for row in rows}
    if set(tables) != set(PAIRED_NAV_SCHEMA_TABLES):
        raise RuntimeError('paired_nav_migration_0040_missing')

    manifest_kinds = _extract_pg_snapshot_kind_check_values(tables[PAIRED_NAV_SCHEMA_TABLES[1]])
    if manifest_kinds != PAIRED_NAV_REQUIRED_SNAPSHOT_KINDS:
        raise RuntimeError('paired_nav_schema_kind_constraint_incompatible')

    for table, required in PAIRED_NAV_REQUIRED_COLUMNS_BY_TABLE.items():
        col_rows = query(PG_PAIRED_NAV_SCHEMA_SQL['table_columns']['pg_sql'], [table])
        columns = {row['name'] for row in col_rows}
        if not required <= columns:
            raise RuntimeError('paired_nav_schema_columns_incompatible:' + table)

    trigger_rows = query(
        PG_PAIRED_NAV_SCHEMA_SQL['immutability_triggers']['pg_sql'],
        list(PAIRED_NAV_SCHEMA_TABLES),
    )
    # Index triggers by (table_name, canonical_name) stripping translate_triggers.py's `tNNN_` prefix
    by_table_and_canonical: dict[tuple[str, str], dict] = {}
    for row in trigger_rows:
        tbl = str(row.get('table_name') or '')
        raw_name = str(row.get('name') or '')
        canonical = re.sub(r'^t\d{3}_', '', raw_name)
        by_table_and_canonical[(tbl, canonical)] = row

    # PG pg_trigger.tgtype bitmasks: ROW=1, BEFORE=2, INSERT=4, DELETE=8, UPDATE=16
    for stem, table, reason in (
        ('paired_nav_parts', PAIRED_NAV_SCHEMA_TABLES[0], 'paired_nav_immutable_part'),
        ('paired_nav_manifest', PAIRED_NAV_SCHEMA_TABLES[1], 'paired_nav_immutable_manifest'),
        ('paired_nav_journal', PAIRED_NAV_SCHEMA_TABLES[2], 'paired_nav_immutable_journal'),
    ):
        for suffix, event_bit in (('update', 16), ('delete', 8), ('replace', 4)):
            expected_name = f'{stem}_no_{suffix}_v1'
            trg = by_table_and_canonical.get((table, expected_name))
            if trg is None:
                raise RuntimeError('paired_nav_schema_immutability_missing:' + expected_name)
            enabled = str(trg.get('tgenabled') or '')
            tgtype = int(trg.get('tgtype') or 0)
            fn_def_lower = str(trg.get('fn_def') or '').lower()
            if (
                enabled not in ('O', 'A')
                or not bool(trg.get('no_when'))
                or not bool(trg.get('no_col_filter'))
                or (tgtype & 1) == 0
                or (tgtype & 2) == 0
                or (tgtype & event_bit) == 0
                or 'raise exception' not in fn_def_lower
                or reason not in fn_def_lower
                or (suffix == 'replace' and 'return null' not in fn_def_lower)
            ):
                raise RuntimeError('paired_nav_schema_immutability_missing:' + expected_name)

    return {'schema': 'paired-nav-journal-v1', 'status': 'ready', 'schema_writes': 0}
