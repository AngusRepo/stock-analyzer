"""MK-4 (D1-CAP-V2): archive, then delete, the large-trader rows of market-db canonical_regime_context_daily
that lanes.regime_context.d1_category_scope of data/finlab_source_contract.json no longer keeps.

Since MK-1 (#285) the materializer writes only the in-scope categories; the rows before it hold every
FinLab category. No reader selects the out-of-scope ones (other.ts applies the same predicate; DQ /
readiness / orchestrator read the latest day only). The scope is read from the contract, never listed
here, and each day's categories are checked against both the SQL LIKE predicate (Worker
finLabRegimeContextScopePredicate) and the materializer's casefold-substring filter before anything runs.

  preflight --date D            read-only counts for D (total / keep / delete per dataset)
  estimate                      read-only per-date counts for every date of the two datasets
  export --date D --out DIR     read-only: out-of-scope rows of D -> DIR/date=D/part.parquet + manifest.json,
                                plus the FinLab raw parquet of each row's run as second evidence
  upload --manifest M [--dry-run]   copy parquet + manifest to GCS (no overwrite), read back, sha256 check;
                                resumable (an object already there with the same sha256 counts as put);
                                --dry-run only reads GCS: auth, prefix listing, target objects absent / same
  delete --manifest M --confirm PHRASE | --draft   write the guarded DELETE SQL file (never executes it)
  verify --date D --manifest M  read-only after the DELETE: keep unchanged, out-of-scope rows 0, the date's
                                other datasets (futures_inst, pcr, ...) unchanged, size_after
  rollback-sql --manifest M     INSERT OR IGNORE file restoring the archived rows (each statement < 90 KB)

Every D1 statement is read-only (SELECT / EXPLAIN only; enforced) and is EXPLAINed first; a SCAN aborts.
The DELETE goes to the executor as a file (worker/node_modules/.bin/wrangler, pinned 4.100.0:
`wrangler d1 execute stockvision-market-db --remote --json --file`),
guarded so it aborts before deleting anything that does not match the manifest. The GCS bucket comes
from --bucket or MK4_GCS_BUCKET and is printed as <bucket>.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import date as Date, datetime, timedelta, timezone
import fnmatch
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[2]
WORKER = ROOT / 'worker'
CONTRACT = ROOT / 'data' / 'finlab_source_contract.json'
DB_NAME = 'stockvision-market-db'
WRANGLER_VERSION = '4.100.0'  # worker/package.json pin; the local binary is used, never an npx download
TABLE = 'canonical_regime_context_daily'
PK_INDEX = 'sqlite_autoindex_canonical_regime_context_daily_1'  # (date, dataset, field, category, source)
COLUMNS = ('date', 'dataset', 'field', 'category', 'value', 'text_value', 'source', 'lineage_json',
           'as_of_date', 'created_at')
PK_COLUMNS = ('date', 'dataset', 'field', 'category', 'source')
ARCHIVE_PREFIX = 'd1-archive/market/canonical_regime_context_daily/mk4-large-trader'
FINLAB_RAW = 'finlab/v4/backfill/{run}/raw/regime_context/{dataset}.parquet'
SCHEMA_VERSION = 'mk4-large-trader-prune-v2'  # v2: preflight.other_datasets (verify checks them)
MAX_BATCH = 5000
MAX_STATEMENT_BYTES = 90_000  # D1 caps one SQL statement at 100 KB
EXPORT_PAGE = 5000
ESTIMATE_DATES_PER_QUERY = 10


class Abort(RuntimeError):
    pass


# ---------------------------------------------------------------- scope

def load_scope(path: Path = CONTRACT) -> dict[str, tuple[str, ...]]:
    scope = json.loads(path.read_text(encoding='utf-8'))['lanes']['regime_context']['d1_category_scope']
    if not scope or any(not parts or any(not str(p) for p in parts) for parts in scope.values()):
        raise Abort('scope_empty_or_blank_part')
    return {dataset: tuple(str(p) for p in parts) for dataset, parts in scope.items()}


def q(value: str) -> str:
    if '\x00' in value:
        raise Abort('nul_in_sql_text')
    return "'" + value.replace("'", "''") + "'"


def keep_sql(parts: tuple[str, ...]) -> str:
    """Same test as finLabRegimeContextScopePredicate: category LIKE '%part%' for any part."""
    return '(' + ' OR '.join(f'category LIKE {q("%" + p + "%")}' for p in parts) + ')'


def keep_case_sql(scope: dict[str, tuple[str, ...]]) -> str:
    return '(' + ' OR '.join(f'(dataset = {q(d)} AND {keep_sql(p)})' for d, p in scope.items()) + ')'


def keep_py(scope: dict[str, tuple[str, ...]], dataset: str, category: str) -> bool:
    """The materializer's filter (build_regime_context_rows): casefold substring."""
    return dataset not in scope or any(p.casefold() in category.casefold() for p in scope[dataset])


def datasets_sql(scope: dict[str, tuple[str, ...]]) -> str:
    return '(' + ', '.join(q(d) for d in scope) + ')'


# ---------------------------------------------------------------- D1 access (read-only)

READ_ONLY_PREFIXES = ('SELECT', 'EXPLAIN', 'WITH')
# A WITH (or EXPLAIN) can still carry a write: `WITH x AS (...) DELETE FROM ...`. Checked outside string literals.
WRITE_KEYWORDS = re.compile(r'\b(INSERT|UPDATE|DELETE|REPLACE|UPSERT|CREATE|DROP|ALTER|ATTACH|DETACH|PRAGMA|VACUUM|REINDEX)\b',
                            re.IGNORECASE)


# The tool's own SQL never uses comments or quoted identifiers; refusing them keeps the keyword check
# from being hidden behind `/* ' */` or `"a'b"`, which would unbalance the string-literal strip.
HIDING_SYNTAX = re.compile(r'--|/\*|\*/|["`\[\]]')


def assert_read_only(sql: str) -> None:
    head = sql.lstrip().split(None, 1)[0].upper() if sql.strip() else ''
    bare = re.sub(r"'(?:[^']|'')*'", "''", sql)  # drop string literals: a category may read like a keyword
    if (head not in READ_ONLY_PREFIXES or HIDING_SYNTAX.search(bare) or "'" in bare.replace("''", '')
            or ';' in bare.rstrip().rstrip(';') or WRITE_KEYWORDS.search(bare)):
        raise Abort('non_read_only_sql_refused:' + sql[:60])


class D1:
    def __init__(self) -> None:
        self.log: list[dict[str, Any]] = []

    def run(self, sql: str) -> tuple[list[dict], dict]:
        raise NotImplementedError

    def query(self, sql: str, purpose: str, *, explain: bool = True) -> tuple[list[dict], dict]:
        assert_read_only(sql)
        plan = self.explain(sql) if explain else None
        rows, meta = self.run(sql)
        self.log.append({'purpose': purpose, 'sql': sql, 'plan': plan, 'rows_read': meta.get('rows_read'),
                         'size_after': meta.get('size_after')})
        return rows, meta

    def explain(self, sql: str) -> list[str]:
        assert_read_only(sql)
        rows, _ = self.run('EXPLAIN QUERY PLAN ' + sql)
        details = [str(r.get('detail', '')) for r in rows]
        scans = [d for d in details if d.startswith('SCAN') and d != 'SCAN CONSTANT ROW']
        if scans:
            raise Abort('explain_scan:' + ' | '.join(scans) + ' :: ' + sql[:200])
        return details


def wrangler_bin(worker: Path = WORKER) -> str:
    """worker/node_modules/.bin/wrangler at the package.json pin (a worktree may link node_modules to the main checkout)."""
    path = worker / 'node_modules' / '.bin' / 'wrangler'
    if not path.exists():
        raise Abort(f'wrangler_missing:{path} (npm ci in worker/, or link node_modules to the main checkout)')
    out = subprocess.run([str(path), '--version'], cwd=worker, capture_output=True, text=True, encoding='utf-8', timeout=120)
    found = re.findall(r'\b\d+\.\d+\.\d+\b', out.stdout)
    version = found[0] if found else ''
    if out.returncode or version != WRANGLER_VERSION:
        raise Abort(f'wrangler_version_{version or "unknown"}_not_{WRANGLER_VERSION}')
    return str(path)


class WranglerD1(D1):
    def __init__(self) -> None:
        super().__init__()
        self.bin: str | None = None

    def run(self, sql: str) -> tuple[list[dict], dict]:
        assert_read_only(sql)
        self.bin = self.bin or wrangler_bin()
        out = subprocess.run([self.bin, 'd1', 'execute', DB_NAME, '--remote', '--json', '--command', sql],
                             cwd=WORKER, capture_output=True, text=True, encoding='utf-8', timeout=600)
        if out.returncode:
            raise Abort(f'wrangler_failed:{out.stderr.strip()[-600:]}')
        payload = json.loads(out.stdout)[0]
        if not payload.get('success', True):
            raise Abort('d1_statement_failed')
        return payload['results'], payload.get('meta', {})


class SqliteD1(D1):
    """Local simulation; opened read-only so the tool cannot write here either."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self.conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
        self.conn.row_factory = sqlite3.Row

    def run(self, sql: str) -> tuple[list[dict], dict]:
        rows = [dict(r) for r in self.conn.execute(sql).fetchall()]
        pages = self.conn.execute('PRAGMA page_count').fetchone()[0] * self.conn.execute('PRAGMA page_size').fetchone()[0]
        return rows, {'size_after': pages, 'rows_read': None}


# ---------------------------------------------------------------- GCS (or a local stand-in)

class Storage:
    def uri(self, obj: str) -> str:  # printable (redacted)
        raise NotImplementedError

    def check_access(self) -> dict:
        raise NotImplementedError

    def ls(self, prefix: str) -> list[str]:
        """Object names under prefix (read-only); [] when none match."""
        raise NotImplementedError

    def cat(self, obj: str) -> bytes | None:
        raise NotImplementedError

    def put(self, local: Path, obj: str) -> None:
        raise NotImplementedError


class GcsStorage(Storage):
    def __init__(self, bucket: str) -> None:
        if not bucket:
            raise Abort('bucket_missing:pass --bucket or set MK4_GCS_BUCKET')
        self.bucket = bucket

    def uri(self, obj: str) -> str:
        return f'gs://<bucket>/{obj}'

    def _gcloud(self, *args: str, timeout: int = 600) -> subprocess.CompletedProcess:
        gcloud = shutil.which('gcloud')
        if not gcloud:
            raise Abort('gcloud_not_found')
        out = subprocess.run([gcloud, 'storage', *args], capture_output=True, timeout=timeout)
        out.stderr = out.stderr.replace(self.bucket.encode(), b'<bucket>')
        return out

    def check_access(self) -> dict:
        gcloud = shutil.which('gcloud')
        if not gcloud:
            raise Abort('gcloud_not_found')
        out = subprocess.run([gcloud, 'auth', 'list', '--filter=status:ACTIVE', '--format=value(account)'],
                             capture_output=True, text=True, timeout=120)
        if out.returncode or not out.stdout.strip():
            raise Abort('gcloud_no_active_account')
        return {'gcloud_auth': 'active_account_present'}  # the account itself is not printed

    def ls(self, prefix: str) -> list[str]:
        out = self._gcloud('ls', f'gs://{self.bucket}/{prefix}', timeout=300)
        if out.returncode:
            if b'matched no objects' in out.stderr:
                return []
            raise Abort('gcs_ls_failed:' + out.stderr.decode('utf-8', 'replace')[-400:])
        head = f'gs://{self.bucket}/'
        return [line[len(head):] for line in out.stdout.decode('utf-8').splitlines() if line.startswith(head)]

    def cat(self, obj: str) -> bytes | None:
        out = self._gcloud('cat', f'gs://{self.bucket}/{obj}')  # single stream, hard timeout
        if out.returncode:
            if b'No URLs matched' in out.stderr or b'matched no objects' in out.stderr or b'404' in out.stderr:
                return None
            raise Abort('gcs_cat_failed:' + out.stderr.decode('utf-8', 'replace')[-400:])
        return out.stdout

    def put(self, local: Path, obj: str) -> None:
        out = self._gcloud('cp', '--if-generation-match=0', str(local), f'gs://{self.bucket}/{obj}')
        if out.returncode:
            raise Abort('gcs_put_failed:' + out.stderr.decode('utf-8', 'replace')[-400:])


class LocalStorage(Storage):
    def __init__(self, root: Path) -> None:
        self.root = root

    def uri(self, obj: str) -> str:
        return f'local://{obj}'

    def check_access(self) -> dict:
        if not self.root.is_dir():
            raise Abort('local_gcs_dir_missing')
        return {'gcloud_auth': 'local_stand_in'}

    def ls(self, prefix: str) -> list[str]:
        base = self.root / prefix
        return sorted(str(p.relative_to(self.root)) for p in base.rglob('*') if p.is_file()) if base.is_dir() else []

    def cat(self, obj: str) -> bytes | None:
        path = self.root / obj
        return path.read_bytes() if path.is_file() else None

    def put(self, local: Path, obj: str) -> None:
        path = self.root / obj
        if path.exists():
            raise Abort('object_exists:' + obj)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(local.read_bytes())


# ---------------------------------------------------------------- helpers

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def check_date(value: str) -> str:
    try:
        return Date.fromisoformat(value).isoformat()
    except ValueError as error:
        raise Abort('bad_date:' + value) from error


def pk_digest(rows: list[dict]) -> str:
    lines = sorted('\x1f'.join(str(r[c]) for c in PK_COLUMNS) for r in rows)
    return sha256_bytes('\n'.join(lines).encode('utf-8'))


def content_digest(rows: list[dict]) -> str:
    body = [json.dumps([r['rowid']] + [r[c] for c in COLUMNS], ensure_ascii=False, separators=(',', ':'))
            for r in sorted(rows, key=lambda r: (r['dataset'], r['rowid']))]
    return sha256_bytes('\n'.join(body).encode('utf-8'))


def object_paths(day: str) -> dict[str, str]:
    base = f'{ARCHIVE_PREFIX}/date={day}'
    return {'parquet': f'{base}/part.parquet', 'manifest': f'{base}/manifest.json'}


def confirm_phrase(day: str, rows: int) -> str:
    return f'MK4-DELETE {day} {rows}'


# ---------------------------------------------------------------- preflight / estimate

def check_index(d1: D1) -> None:
    rows, _ = d1.query(f"SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = {q(TABLE)}",
                       'index_inventory', explain=False)
    names = {r['name'] for r in rows}
    if PK_INDEX not in names:
        raise Abort('pk_index_missing:' + ','.join(sorted(names)))


def category_counts_sql(scope: dict[str, tuple[str, ...]], day: str) -> str:
    return (f'SELECT dataset, category, COUNT(*) AS n, MAX(CASE WHEN {keep_case_sql(scope)} THEN 1 ELSE 0 END) AS keep_sql '
            f'FROM {TABLE} INDEXED BY {PK_INDEX} WHERE date = {q(day)} AND dataset IN {datasets_sql(scope)} '
            f'GROUP BY dataset, category')


def other_dataset_counts(d1: D1, scope: dict[str, tuple[str, ...]], day: str) -> dict[str, int]:
    """Rows per dataset of the date outside the prune (futures_inst, pcr, ...): the DELETE must leave them as they are."""
    rows, _ = d1.query(f'SELECT dataset, COUNT(*) AS n FROM {TABLE} INDEXED BY {PK_INDEX} WHERE date = {q(day)} '
                       f'AND dataset NOT IN {datasets_sql(scope)} GROUP BY dataset', f'preflight_other_datasets:{day}')
    return {r['dataset']: int(r['n']) for r in sorted(rows, key=lambda r: r['dataset'])}


def preflight(d1: D1, scope: dict[str, tuple[str, ...]], day: str, *, expect_keep: int | None = None) -> dict:
    day = check_date(day)
    check_index(d1)
    rows, meta = d1.query(category_counts_sql(scope, day), f'preflight_category_counts:{day}')
    per: dict[str, dict[str, Any]] = {d: {'total': 0, 'keep': 0, 'delete': 0, 'categories': 0,
                                          'keep_categories': {}} for d in scope}
    disagreements = []
    for r in rows:
        dataset, category, n = r['dataset'], r['category'], int(r['n'])
        sql_keep, py_keep = bool(r['keep_sql']), keep_py(scope, dataset, category)
        if sql_keep != py_keep:
            disagreements.append({'dataset': dataset, 'category': category, 'sql_keep': sql_keep, 'materializer_keep': py_keep})
        slot = per[dataset]
        slot['total'] += n
        slot['categories'] += 1
        if sql_keep:
            slot['keep'] += n
            slot['keep_categories'][category] = n
        else:
            slot['delete'] += n
    if disagreements:
        raise Abort('scope_predicate_disagreement:' + json.dumps(disagreements[:5], ensure_ascii=False))
    for dataset, slot in per.items():
        if slot['total'] and not slot['keep']:
            raise Abort(f'keep_zero:{dataset}:{day}: deleting would leave the reader no in-scope row')
    keep = sum(s['keep'] for s in per.values())
    if expect_keep is not None and keep != expect_keep:
        raise Abort(f'keep_rows_{keep}_not_expected_{expect_keep}:{day}')
    return {'date': day, 'datasets': per, 'other_datasets': other_dataset_counts(d1, scope, day),
            'total_rows': sum(s['total'] for s in per.values()), 'keep_rows': keep,
            'delete_rows': sum(s['delete'] for s in per.values()), 'size_after': meta.get('size_after'),
            'rows_read': meta.get('rows_read'), 'checked_at': now()}


def estimate(d1: D1, scope: dict[str, tuple[str, ...]], *, chunk: int = ESTIMATE_DATES_PER_QUERY) -> dict:
    check_index(d1)
    bounds = []
    for dataset in scope:
        for order in ('ASC', 'DESC'):
            rows, _ = d1.query(f'SELECT date FROM {TABLE} WHERE dataset = {q(dataset)} ORDER BY date {order} LIMIT 1',
                               f'estimate_bound:{dataset}:{order}')
            if rows:
                bounds.append(rows[0]['date'])
    if not bounds:
        return {'dates': [], 'total_rows': 0, 'keep_rows': 0, 'delete_rows': 0}
    lo, hi = Date.fromisoformat(min(bounds)), Date.fromisoformat(max(bounds))
    days = [(lo + timedelta(days=i)).isoformat() for i in range((hi - lo).days + 1)]
    per_date: dict[str, dict[str, dict[str, int]]] = {}
    rows_read = 0
    for i in range(0, len(days), chunk):
        part = days[i:i + chunk]
        sql = (f'SELECT date, dataset, COUNT(*) AS total, SUM(CASE WHEN {keep_case_sql(scope)} THEN 1 ELSE 0 END) AS keep '
               f'FROM {TABLE} INDEXED BY {PK_INDEX} WHERE date IN ({", ".join(q(d) for d in part)}) '
               f'AND dataset IN {datasets_sql(scope)} GROUP BY date, dataset')
        rows, meta = d1.query(sql, f'estimate_counts:{part[0]}..{part[-1]}')
        rows_read += int(meta.get('rows_read') or 0)
        for r in rows:
            per_date.setdefault(r['date'], {})[r['dataset']] = {'total': int(r['total']), 'keep': int(r['keep']),
                                                                'delete': int(r['total']) - int(r['keep'])}
    flat = [s for v in per_date.values() for s in v.values()]
    keep_zero = sorted(d for d, v in per_date.items() if any(s['total'] and not s['keep'] for s in v.values()))
    return {'first_date': min(per_date) if per_date else None, 'last_date': max(per_date) if per_date else None,
            'dates': len(per_date), 'date_dataset_pairs': len(flat),
            'total_rows': sum(s['total'] for s in flat), 'keep_rows': sum(s['keep'] for s in flat),
            'delete_rows': sum(s['delete'] for s in flat),
            'by_dataset': {d: {k: sum(v[d][k] for v in per_date.values() if d in v) for k in ('total', 'keep', 'delete')}
                           for d in scope},
            'dates_with_keep_zero': keep_zero, 'rows_read': rows_read, 'per_date': dict(sorted(per_date.items()))}


# ---------------------------------------------------------------- export

def _arrow():
    import pyarrow as pa
    import pyarrow.parquet as pq
    return pa, pq


def arrow_schema():
    pa, _ = _arrow()
    return pa.schema([('rowid', pa.int64())] + [
        (c, pa.float64() if c == 'value' else pa.string()) for c in COLUMNS])


def normalize_row(r: dict) -> dict:
    out = {'rowid': int(r['rowid'])}
    for c in COLUMNS:
        v = r.get(c)
        if c == 'value':
            if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))):
                raise Abort(f'value_not_numeric:rowid={out["rowid"]}')
            v = None if v is None else float(v)
            if v is not None and not math.isfinite(v):
                raise Abort(f'value_not_finite:rowid={out["rowid"]}')
        elif v is not None and not isinstance(v, str):
            raise Abort(f'{c}_not_text:rowid={out["rowid"]}')
        elif v is None and c not in ('text_value',):
            raise Abort(f'{c}_null:rowid={out["rowid"]}')
        out[c] = v
    return out


def export_rows(d1: D1, scope: dict[str, tuple[str, ...]], day: str, dataset: str, *, page: int = EXPORT_PAGE) -> list[dict]:
    rows: list[dict] = []
    last = -1
    cols = ', '.join(COLUMNS)
    while True:
        sql = (f'SELECT rowid AS rowid, {cols} FROM {TABLE} INDEXED BY {PK_INDEX} '
               f'WHERE date = {q(day)} AND dataset = {q(dataset)} AND NOT {keep_sql(scope[dataset])} '
               f'AND rowid > {last} ORDER BY rowid LIMIT {int(page)}')
        batch, _ = d1.query(sql, f'export_page:{dataset}:{day}:after_rowid={last}')
        rows.extend(normalize_row(r) for r in batch)
        if len(batch) < page:
            return rows
        last = int(batch[-1]['rowid'])


def write_parquet(rows: list[dict], path: Path) -> None:
    pa, pq = _arrow()
    ordered = sorted(rows, key=lambda r: (r['dataset'], r['rowid']))
    table = pa.Table.from_pylist(ordered, schema=arrow_schema())
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression='zstd')


def read_parquet_rows(data: bytes | Path) -> list[dict]:
    _, pq = _arrow()
    source = io.BytesIO(data) if isinstance(data, bytes) else str(data)
    table = pq.ParquetFile(source).read()  # not read_table: the date=D directory would become a hive partition
    if table.schema.names != ['rowid', *COLUMNS]:
        raise Abort('parquet_columns_unexpected:' + ','.join(table.schema.names))
    return table.to_pylist()


def finlab_raw_rows(raw_path: Path, *, run: str, dataset: str, day: str) -> list[dict]:
    """Rebuild D1 rows from a FinLab raw parquet with the materializer's own row builder."""
    controller = str(ROOT / 'ml-controller')
    if controller not in sys.path:
        sys.path.insert(0, controller)
    from services.finlab_canonical_materializer import _context_rows_from_frame, _read_parquet
    rows = _context_rows_from_frame(_read_parquet(raw_path), run_id=run, generated_at=day, artifact_root=raw_path.parent,
                                    lane='regime_context', dataset=dataset, source=f'finlab.{dataset}',
                                    field_alias=None, start_date=day, end_date=day)
    deduped = {(r['field'], r['category']): r for r in rows if r['date'] == day}
    return list(deduped.values())


# Materializer layout before the large-trader category gained " / <option type>" and " / <expiry>" (the
# rows of the June 2026 backfill runs): category = the contract name; every other non-date column, expiry,
# key_date and option type included, is a field; of a name's several expiries the last raw row wins.
LEGACY_DATE_COLUMNS = frozenset({'date', 'trading_date', 'data_date', '__index_level_0__'})
LEGACY_CATEGORY_COLUMNS = ('symbol', 'stock_id', 'contract', 'category', 'name', '商品', '契約')


def finlab_raw_rows_legacy(raw_path: Path, *, day: str) -> list[dict]:
    controller = str(ROOT / 'ml-controller')
    if controller not in sys.path:
        sys.path.insert(0, controller)
    from services.finlab_canonical_materializer import _clean_text, _coerce_number, _date_value, _read_parquet, _rows
    skip = {c.lower() for c in LEGACY_DATE_COLUMNS | set(LEGACY_CATEGORY_COLUMNS)}
    out: dict[tuple[str, str], dict] = {}
    for raw in _rows(_read_parquet(raw_path)):
        if _date_value(raw) != day:
            continue
        category = next((_clean_text(raw[c]) for c in LEGACY_CATEGORY_COLUMNS if _clean_text(raw.get(c))), None) or 'market'
        for column, value in raw.items():
            field = str(column).strip()
            if field.lower() in skip:
                continue
            num = _coerce_number(value)
            text = None if num is not None else _clean_text(value)
            if num is None and text is None:
                continue
            out[(field, category)] = {'field': field, 'category': category, 'value': num, 'text_value': text}
    return list(out.values())


# Materializer layout between 864f839f (2026-07-01 19:47) and 03fe7328 (2026-07-03 08:55):
# category = "<contract> / <expiry>" (without option type); 買賣權 stays as a field; last raw row wins.
PRE_OPTION_TYPE_CATEGORY_ORDER = ('symbol', 'stock_id', 'contract', 'category', 'name')
PRE_OPTION_TYPE_CATEGORY_COLUMNS = frozenset({'symbol', 'stock_id', 'contract', 'category', 'name', '商品', '契約'})
PRE_OPTION_TYPE_EXPIRY_COLUMNS = ('到期月份(週別)', 'expiry', 'contract_month', 'month', 'settlement_month')


def finlab_raw_rows_pre_option_type(raw_path: Path, *, day: str) -> list[dict]:
    controller = str(ROOT / 'ml-controller')
    if controller not in sys.path:
        sys.path.insert(0, controller)
    from services.finlab_canonical_materializer import (
        _clean_text, _coerce_number, _date_value, _first_row_value, _read_parquet, _rows,
    )
    skip = {c.lower() for c in LEGACY_DATE_COLUMNS | PRE_OPTION_TYPE_CATEGORY_COLUMNS | set(PRE_OPTION_TYPE_EXPIRY_COLUMNS)} | {'key_date'}
    out: dict[tuple[str, str], dict] = {}
    for raw in _rows(_read_parquet(raw_path)):
        if _date_value(raw) != day:
            continue
        category = _clean_text(_first_row_value(raw, PRE_OPTION_TYPE_CATEGORY_ORDER)) or 'market'
        expiry = _clean_text(_first_row_value(raw, PRE_OPTION_TYPE_EXPIRY_COLUMNS))
        if expiry:
            category = f'{category} / {expiry}'
        for column, value in raw.items():
            field = str(column).strip()
            if field.lower() in skip:
                continue
            num = _coerce_number(value)
            text = None if num is not None else _clean_text(value)
            if num is None and text is None:
                continue
            out[(field, category)] = {'field': field, 'category': category, 'value': num, 'text_value': text}
    return list(out.values())


def parse_evidence_runs(specs: list[str] | None, scope_datasets: Iterable[str]) -> dict[str, str]:
    """Parse `--evidence-run [<dataset-or-glob>=]<run_id>` specs into `{dataset: run_id}`."""
    datasets = tuple(scope_datasets)
    overrides: dict[str, str] = {}
    for raw_spec in specs or ():
        spec = str(raw_spec).strip()
        if not spec:
            raise Abort('bad_evidence_run:empty')
        if '=' in spec:
            pattern, run_id = spec.split('=', 1)
            pattern, run_id = pattern.strip(), run_id.strip()
        else:
            pattern, run_id = '*', spec
        if not pattern or not run_id or '/' in run_id or '..' in run_id or any(ch.isspace() for ch in run_id):
            raise Abort(f'bad_evidence_run:{spec}')
        matched = [ds for ds in datasets if fnmatch.fnmatchcase(ds, pattern)]
        if not matched:
            raise Abort(f'evidence_run_matched_no_dataset:{spec}')
        for ds in matched:
            if ds in overrides and overrides[ds] != run_id:
                raise Abort(f'evidence_run_conflict:{ds}:{overrides[ds]}!={run_id}')
            overrides[ds] = run_id
    return overrides


def same_value(a: dict, b: dict) -> bool:
    av, bv = a.get('value'), b.get('value')
    if (av is None) != (bv is None):
        return False
    if av is not None and not math.isclose(float(av), float(bv), rel_tol=1e-12, abs_tol=0.0):
        return False
    return (a.get('text_value') or None) == (b.get('text_value') or None)


def compare_group(group: list[dict], raw: dict[tuple[str, str], dict]) -> dict:
    matched = mismatched = missing = 0
    examples = []
    for r in group:
        other = raw.get((r['field'], r['category']))
        if other is None:
            missing += 1
        elif same_value(r, other):
            matched += 1
        else:
            mismatched += 1
            if len(examples) < 10:
                examples.append({'rowid': r['rowid'], 'field': r['field'], 'category': r['category'],
                                 'd1': [r['value'], r['text_value']], 'raw': [other.get('value'), other.get('text_value')]})
    return dict(raw=raw, matched=matched, value_mismatch=mismatched, missing_in_raw=missing, examples=examples)


def finlab_raw_check(rows: list[dict], scope: dict[str, tuple[str, ...]], day: str, storage: Storage | None,
                     out_dir: Path, *, evidence_runs: dict[str, str] | None = None) -> dict:
    """Second evidence only: never blocks the export (except explicit invalid --evidence-run misuse)."""
    overrides = dict(evidence_runs or {})
    if storage is None:
        if overrides:
            raise Abort('evidence_run_requires_storage')
        return {'status': 'skipped', 'reason': 'no_storage'}
    result: dict[str, Any] = {'status': 'checked', 'runs': {}, 'matched': 0, 'value_mismatch': 0, 'missing_in_raw': 0,
                              'raw_out_of_scope_not_in_d1': 0, 'mismatch_examples': []}
    overrides_used: list[dict[str, str]] = []
    override_extra_oos = 0
    by_run: dict[tuple[str, str], list[dict]] = {}
    for r in rows:
        try:
            run = json.loads(r['lineage_json'])['run_id']
        except (ValueError, KeyError, TypeError):
            run = None
        by_run.setdefault((str(run), r['dataset']), []).append(r)
    for (run, dataset), group in sorted(by_run.items()):
        obj = FINLAB_RAW.format(run=run, dataset=dataset)
        key = f'{run}/{dataset}'
        entry: dict[str, Any] = {'object': storage.uri(obj), 'd1_rows': len(group)}
        result['runs'][key] = entry
        override_run = overrides.get(dataset)
        try:
            data = storage.cat(obj) if run != 'None' else None
        except Abort as error:
            if override_run:
                raise Abort(f'evidence_run_lineage_check_failed:{dataset}:{run}:{str(error)[:200]}') from error
            data, entry['error'] = None, str(error)[:300]
        if override_run and data is not None:
            raise Abort(f'evidence_run_refused_lineage_raw_exists:{dataset}:{run}')
        effective_run = run
        used_override = False
        if data is None and override_run:
            used_override = True
            effective_run = override_run
            override_obj = FINLAB_RAW.format(run=override_run, dataset=dataset)
            override_record = {
                'dataset': dataset,
                'lineage_run': run,
                'evidence_run': override_run,
                'reason': 'lineage_raw_missing',
            }
            overrides_used.append(override_record)
            entry.update(
                lineage_run=run,
                lineage_object=storage.uri(obj),
                lineage_status='raw_missing',
                object=storage.uri(override_obj),
                evidence_run_override=override_record,
            )
            try:
                data = storage.cat(override_obj)
            except Abort as error:
                data, entry['error'] = None, str(error)[:300]
        if data is None:
            entry['status'] = 'raw_missing'
            result['missing_in_raw'] += len(group)
            continue
        local = out_dir / 'finlab_raw' / effective_run / f'{dataset}.parquet'
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(data)
        entry.update(raw_bytes=len(data), raw_sha256=sha256_bytes(data))
        try:
            builders = {
                'current': lambda: finlab_raw_rows(local, run=effective_run, dataset=dataset, day=day),
                'pre_option_type': lambda: finlab_raw_rows_pre_option_type(local, day=day),
                'legacy_pre_expiry': lambda: finlab_raw_rows_legacy(local, day=day),
            }
            compared = {name: compare_group(group, {(x['field'], x['category']): x for x in build()})
                        for name, build in builders.items()}
        except Exception as error:  # noqa: BLE001 - evidence is best effort
            entry['status'] = 'rebuild_failed:' + type(error).__name__ + ':' + str(error)[:200]
            result['missing_in_raw'] += len(group)
            continue
        # The layout the rows were written in is the one whose keys they hit; one layout per run group, never mixed.
        layout = max(compared, key=lambda name: (compared[name]['matched'] + compared[name]['value_mismatch'],
                                                 name == 'current'))
        chosen = compared[layout]
        raw, matched, mismatched, missing = chosen['raw'], chosen['matched'], chosen['value_mismatch'], chosen['missing_in_raw']
        for example in chosen['examples']:
            if len(result['mismatch_examples']) < 10:
                result['mismatch_examples'].append(example)
        d1_keys = {(r['field'], r['category']) for r in group}
        extra = sum(1 for k in raw if k not in d1_keys and not keep_py(scope, dataset, k[1]))
        if used_override:
            override_extra_oos += extra
        entry.update(status='compared', layout=layout, raw_rows_for_date=len(raw), matched=matched,
                     value_mismatch=mismatched, missing_in_raw=missing, raw_out_of_scope_not_in_d1=extra,
                     matched_by_layout={name: c['matched'] for name, c in compared.items()})
        result['matched'] += matched
        result['value_mismatch'] += mismatched
        result['missing_in_raw'] += missing
        result['raw_out_of_scope_not_in_d1'] += extra
    if overrides_used:
        result['evidence_run_override'] = overrides_used
    total = len(rows)
    all_ok = (bool(total) and result['matched'] == total and result['value_mismatch'] == 0
              and result['missing_in_raw'] == 0 and override_extra_oos == 0)
    result['status'] = 'all_matched' if all_ok else ('partial' if result['matched'] else 'unmatched')
    return result


def export(d1: D1, scope: dict[str, tuple[str, ...]], day: str, out: Path, *, storage: Storage | None,
           contract: Path = CONTRACT, page: int = EXPORT_PAGE, expect_keep: int | None = None,
           evidence_runs: list[str] | dict[str, str] | None = None) -> Path:
    day = check_date(day)
    overrides = parse_evidence_runs(evidence_runs, scope.keys()) if isinstance(evidence_runs, list) else dict(evidence_runs or {})
    if overrides and storage is None:
        raise Abort('evidence_run_requires_storage')
    before = preflight(d1, scope, day, expect_keep=expect_keep)
    if not before['delete_rows']:
        raise Abort(f'nothing_to_delete:{day}')
    rows: list[dict] = []
    for dataset in scope:
        got = export_rows(d1, scope, day, dataset, page=page)
        if len(got) != before['datasets'][dataset]['delete']:
            raise Abort(f'export_count_mismatch:{dataset}:{len(got)}!={before["datasets"][dataset]["delete"]}')
        if any(keep_py(scope, dataset, r['category']) for r in got):
            raise Abort(f'export_holds_in_scope_row:{dataset}')
        rows.extend(got)
    after = preflight(d1, scope, day, expect_keep=expect_keep)
    for dataset in scope:
        b, a = before['datasets'][dataset], after['datasets'][dataset]
        if (b['total'], b['keep'], b['delete']) != (a['total'], a['keep'], a['delete']):
            raise Abort(f'table_changed_during_export:{dataset}')
    if before['other_datasets'] != after['other_datasets']:
        raise Abort('table_changed_during_export:other_datasets')
    day_dir = out / f'date={day}'
    parquet = day_dir / 'part.parquet'
    write_parquet(rows, parquet)
    back = read_parquet_rows(parquet)
    if len(back) != len(rows) or pk_digest(back) != pk_digest(rows) or content_digest(back) != content_digest(rows):
        raise Abort('parquet_readback_mismatch')
    batches = plan_batches(rows)
    second = finlab_raw_check(rows, scope, day, storage, day_dir, evidence_runs=overrides)
    manifest = {
        'schema_version': SCHEMA_VERSION,
        'created_at': now(),
        'database': DB_NAME,
        'table': TABLE,
        'date': day,
        'scope': {'contract': str(contract.resolve().relative_to(ROOT)) if contract.resolve().is_relative_to(ROOT) else str(contract),
                  'contract_sha256': sha256_file(contract), 'd1_category_scope': {d: list(p) for d, p in scope.items()},
                  'keep_predicate_sql': {d: keep_sql(p) for d, p in scope.items()}},
        'preflight': before,
        'rows': len(rows),
        'rows_by_dataset': {d: before['datasets'][d]['delete'] for d in scope},
        'keep_by_dataset': {d: before['datasets'][d]['keep'] for d in scope},
        'rowid_range_by_dataset': {d: [min(r['rowid'] for r in rows if r['dataset'] == d),
                                       max(r['rowid'] for r in rows if r['dataset'] == d)]
                                   for d in scope if any(r['dataset'] == d for r in rows)},
        'pk_sha256': pk_digest(rows),
        'content_sha256': content_digest(rows),
        'parquet': {'file': parquet.name, 'bytes': parquet.stat().st_size, 'sha256': sha256_file(parquet),
                    'compression': 'zstd', 'schema': [[f.name, str(f.type)] for f in arrow_schema()],
                    'sort': 'dataset, rowid'},
        'size_after_at_export': after['size_after'],
        'batches': batches,
        'confirm_phrase': confirm_phrase(day, len(rows)),
        'gcs_objects': object_paths(day),
        'finlab_raw_evidence': second,
        'queries': d1.log,
        'upload': None,
    }
    if second.get('evidence_run_override'):
        manifest['evidence_run_override'] = second['evidence_run_override']
    (day_dir / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding='utf-8')
    return day_dir / 'manifest.json'


# ---------------------------------------------------------------- upload

def load_manifest(path: Path) -> tuple[dict, Path]:
    manifest = json.loads(path.read_text(encoding='utf-8'))
    if manifest.get('schema_version') != SCHEMA_VERSION:
        raise Abort('manifest_schema_version')
    parquet = path.parent / manifest['parquet']['file']
    if sha256_file(parquet) != manifest['parquet']['sha256']:
        raise Abort('local_parquet_sha256_mismatch')
    return manifest, parquet


def gcs_object_states(manifest_path: Path, manifest: dict, storage: Storage) -> dict[str, str]:
    """Read-only: absent / same (a resumed upload already put it) / other (never overwritten) per archive object."""
    objs = manifest['gcs_objects']
    listed = set(storage.ls(objs['parquet'].rsplit('/', 1)[0] + '/'))
    want = {'parquet': manifest['parquet']['sha256'], 'manifest': sha256_file(manifest_path)}
    states = {}
    for kind, obj in objs.items():
        if obj not in listed:
            states[kind] = 'absent'
            continue
        data = storage.cat(obj)
        states[kind] = 'absent' if data is None else ('same' if sha256_bytes(data) == want[kind] else 'other')
    return states


def upload(manifest_path: Path, storage: Storage, *, dry_run: bool) -> dict:
    """Resumable: an object already in GCS with the expected sha256 counts as put; any other content aborts."""
    manifest, parquet = load_manifest(manifest_path)
    objs = manifest['gcs_objects']
    plan = {'date': manifest['date'], 'rows': manifest['rows'], 'parquet_sha256': manifest['parquet']['sha256'],
            'parquet_bytes': manifest['parquet']['bytes'],
            'objects': {k: storage.uri(v) for k, v in objs.items()}, 'dry_run': dry_run}
    if dry_run:
        plan['access'] = storage.check_access()
        states = gcs_object_states(manifest_path, manifest, storage)
        plan['object_states'] = states
        if 'other' in states.values():
            raise Abort('gcs_object_exists_with_other_content:' + json.dumps(states))
        plan['would_do'] = [
            'skip parquet put (already in GCS, sha256 matches)' if states['parquet'] == 'same' else 'put parquet (if-generation-match=0)',
            'cat parquet -> sha256 + row/pk digest check',
            'keep manifest.upload (resume)' if manifest.get('upload') else 'write manifest.upload',
            'skip manifest put (already in GCS, sha256 matches)' if states['manifest'] == 'same' else 'put manifest (if-generation-match=0)',
            'cat manifest -> sha256 check', 'write upload_receipt.json']
        (manifest_path.parent / 'upload_dry_run.json').write_text(json.dumps(plan, ensure_ascii=False, indent=1), encoding='utf-8')
        return plan
    existing = storage.cat(objs['parquet'])
    if existing is not None and sha256_bytes(existing) != manifest['parquet']['sha256']:
        raise Abort('gcs_parquet_exists_with_other_content')
    if existing is None:
        storage.put(parquet, objs['parquet'])
    back = storage.cat(objs['parquet'])
    if back is None or sha256_bytes(back) != manifest['parquet']['sha256']:
        raise Abort('gcs_parquet_readback_sha256_mismatch')
    rows = read_parquet_rows(back)
    if len(rows) != manifest['rows'] or pk_digest(rows) != manifest['pk_sha256'] or content_digest(rows) != manifest['content_sha256']:
        raise Abort('gcs_parquet_readback_rows_mismatch')
    mark = manifest.get('upload')
    if mark:  # an earlier run marked the local manifest; it may or may not have reached GCS
        if (mark.get('parquet_sha256'), mark.get('rows')) != (manifest['parquet']['sha256'], manifest['rows']) \
                or mark.get('parquet_object') != storage.uri(objs['parquet']):
            raise Abort('manifest_upload_mark_inconsistent')
    else:
        if storage.cat(objs['manifest']) is not None:
            raise Abort('gcs_manifest_exists_but_local_manifest_not_marked')
        manifest['upload'] = {'verified': True, 'verified_at': now(), 'parquet_object': storage.uri(objs['parquet']),
                              'parquet_sha256': manifest['parquet']['sha256'], 'rows': len(rows)}
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding='utf-8')
    local_sha = sha256_file(manifest_path)
    remote = storage.cat(objs['manifest'])
    if remote is not None and sha256_bytes(remote) != local_sha:
        raise Abort('gcs_manifest_exists_with_other_content')
    if remote is None:
        storage.put(manifest_path, objs['manifest'])
    back = storage.cat(objs['manifest'])
    if back is None or sha256_bytes(back) != local_sha:
        raise Abort('gcs_manifest_readback_sha256_mismatch')
    receipt = {'date': manifest['date'], 'manifest_sha256': local_sha,
               'parquet_sha256': manifest['parquet']['sha256'], 'rows': manifest['rows'],
               'objects': {k: storage.uri(v) for k, v in objs.items()},
               'resumed': {'parquet_already_in_gcs': existing is not None, 'manifest_already_in_gcs': remote is not None},
               'verified_at': now()}
    (manifest_path.parent / 'upload_receipt.json').write_text(json.dumps(receipt, ensure_ascii=False, indent=1), encoding='utf-8')
    return receipt


# ---------------------------------------------------------------- delete SQL

def plan_batches(rows: list[dict], size: int = MAX_BATCH) -> list[dict]:
    if not 0 < size <= MAX_BATCH:
        raise Abort(f'batch_size_out_of_range:{size}')
    out = []
    for dataset in sorted({r['dataset'] for r in rows}):
        ids = sorted(r['rowid'] for r in rows if r['dataset'] == dataset)
        if len(set(ids)) != len(ids):
            raise Abort('duplicate_rowid:' + dataset)
        for i in range(0, len(ids), size):
            chunk = ids[i:i + size]
            out.append({'dataset': dataset, 'rowid_lo': chunk[0], 'rowid_hi': chunk[-1], 'rows': len(chunk)})
    return out


def guard(condition: str, tag: str) -> str:
    # json() of a non-JSON string raises "malformed JSON", which aborts the --file run at this statement.
    return f"SELECT json(CASE WHEN {condition} THEN '1' ELSE {q('mk4_guard_failed:' + tag)} END) AS mk4_guard;"


def delete_where(scope: dict[str, tuple[str, ...]], day: str, batch: dict) -> str:
    return (f"date = {q(day)} AND dataset = {q(batch['dataset'])} AND rowid BETWEEN {int(batch['rowid_lo'])} AND "
            f"{int(batch['rowid_hi'])} AND NOT {keep_sql(scope[batch['dataset']])}")


def build_delete_sql(manifest: dict, scope: dict[str, tuple[str, ...]], batches: list[dict], *, draft: bool,
                     manifest_sha256: str) -> str:
    day = manifest['date']
    if sum(b['rows'] for b in batches) != manifest['rows']:
        raise Abort('batches_do_not_sum_to_manifest_rows')
    lines = [f'-- MK-4 large-trader prune: {TABLE} date={day}',
             f"-- manifest_sha256={manifest_sha256} rows={manifest['rows']} batches={len(batches)} (<= {MAX_BATCH} rows each)",
             '-- Each guard raises "malformed JSON" (aborting the file) when its count is off; a batch whose rows are',
             '-- already gone (re-run after an interrupted run) passes with 0 and deletes nothing.']
    if draft:
        lines += ['-- DRAFT: the GCS upload is not verified. The first statement aborts the file on purpose.',
                  "SELECT json('mk4_draft_upload_not_verified') AS mk4_guard;"]
    for dataset, keep in manifest['keep_by_dataset'].items():
        pred = f'date = {q(day)} AND dataset = {q(dataset)}'
        lines.append(f'-- guard: in-scope rows of {dataset} stay {keep}; out-of-scope rows <= {manifest["rows_by_dataset"][dataset]}')
        lines.append(guard(f'(SELECT COUNT(*) FROM {TABLE} INDEXED BY {PK_INDEX} WHERE {pred} AND {keep_sql(scope[dataset])}) = {int(keep)}',
                           f'keep:{dataset}'))
        lines.append(guard(f'(SELECT COUNT(*) FROM {TABLE} INDEXED BY {PK_INDEX} WHERE {pred} AND NOT {keep_sql(scope[dataset])}) '
                           f'<= {int(manifest["rows_by_dataset"][dataset])}', f'total:{dataset}'))
    for i, batch in enumerate(batches, 1):
        where = delete_where(scope, day, batch)
        lines.append(f"-- batch {i}/{len(batches)}: {batch['dataset']} rowid {batch['rowid_lo']}..{batch['rowid_hi']} rows={batch['rows']}")
        lines.append(guard(f"(SELECT COUNT(*) FROM {TABLE} WHERE {where}) IN ({int(batch['rows'])}, 0)", f'batch{i}:pre'))
        lines.append(f'DELETE FROM {TABLE} WHERE {where};')
        lines.append(guard(f'(SELECT COUNT(*) FROM {TABLE} WHERE {where}) = 0', f'batch{i}:post'))
    for dataset, keep in manifest['keep_by_dataset'].items():
        pred = f'date = {q(day)} AND dataset = {q(dataset)}'
        lines.append(f'-- final: {dataset} out-of-scope rows 0, in-scope rows {keep}')
        lines.append(guard(f'(SELECT COUNT(*) FROM {TABLE} INDEXED BY {PK_INDEX} WHERE {pred} AND NOT {keep_sql(scope[dataset])}) = 0',
                           f'final_zero:{dataset}'))
        lines.append(guard(f'(SELECT COUNT(*) FROM {TABLE} INDEXED BY {PK_INDEX} WHERE {pred} AND {keep_sql(scope[dataset])}) = {int(keep)}',
                           f'final_keep:{dataset}'))
    check_statement_bytes([line for line in lines if not line.startswith('--')], 'delete')
    return '\n'.join(lines) + '\n'


def delete(manifest_path: Path, scope: dict[str, tuple[str, ...]], *, storage: Storage | None, confirm: str | None,
           draft: bool, batch_size: int = MAX_BATCH, d1: D1 | None = None) -> dict:
    manifest, parquet = load_manifest(manifest_path)
    manifest_sha = sha256_file(manifest_path)
    day = manifest['date']
    if {d: list(p) for d, p in scope.items()} != manifest['scope']['d1_category_scope']:
        raise Abort('scope_changed_since_export')
    if not draft:
        receipt_path = manifest_path.parent / 'upload_receipt.json'
        if not receipt_path.is_file():
            raise Abort('upload_receipt_missing: run upload (not --dry-run) first, or use --draft')
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        if receipt.get('manifest_sha256') != manifest_sha or not (manifest.get('upload') or {}).get('verified'):
            raise Abort('manifest_not_the_uploaded_one')
        if storage is None:
            raise Abort('storage_required_for_gcs_recheck')
        back = storage.cat(manifest['gcs_objects']['parquet'])
        if back is None or sha256_bytes(back) != manifest['parquet']['sha256']:
            raise Abort('gcs_parquet_recheck_failed')
        if confirm != manifest['confirm_phrase']:
            raise Abort('confirm_phrase_mismatch: expected the manifest confirm_phrase')
    rows = read_parquet_rows(parquet)
    if len(rows) != manifest['rows'] or pk_digest(rows) != manifest['pk_sha256']:
        raise Abort('parquet_rows_mismatch')
    batches = plan_batches(rows, batch_size)
    plans = {}
    if d1 is not None:  # EXPLAIN the WHERE shapes (as SELECTs; nothing is executed against the table)
        b = batches[0]
        plans['batch'] = d1.explain(f'SELECT rowid FROM {TABLE} WHERE {delete_where(scope, day, b)}')
        plans['guard'] = d1.explain(f"SELECT COUNT(*) FROM {TABLE} INDEXED BY {PK_INDEX} WHERE date = {q(day)} "
                                    f"AND dataset = {q(b['dataset'])} AND NOT {keep_sql(scope[b['dataset']])}")
    sql = build_delete_sql(manifest, scope, batches, draft=draft, manifest_sha256=manifest_sha)
    name = f'delete_{day}.DRAFT.sql' if draft else f'delete_{day}.sql'
    out = manifest_path.parent / name
    out.write_text(sql, encoding='utf-8')
    result = {'date': day, 'sql_file': str(out), 'sql_sha256': sha256_file(out), 'draft': draft, 'rows': manifest['rows'],
              'batches': len(batches), 'max_batch_rows': max(b['rows'] for b in batches), 'explain': plans,
              'execute_with': f'cd worker && ./node_modules/.bin/wrangler d1 execute {DB_NAME} --remote --json --file <sql_file>'
                              f'  (wrangler {WRANGLER_VERSION}; check with --version first)',
              'verify_with': f'python tools/d1/mk4_large_trader_prune.py verify --date {day} --manifest <manifest>'}
    (manifest_path.parent / ('delete_plan.DRAFT.json' if draft else 'delete_plan.json')).write_text(
        json.dumps(result, ensure_ascii=False, indent=1), encoding='utf-8')
    return result


# ---------------------------------------------------------------- verify / rollback

def verify(d1: D1, scope: dict[str, tuple[str, ...]], manifest_path: Path, day: str) -> dict:
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    day = check_date(day)
    if manifest['date'] != day:
        raise Abort('manifest_date_mismatch')
    if 'other_datasets' not in manifest.get('preflight', {}):
        raise Abort('manifest_has_no_other_datasets: re-export with this version')
    now_ = preflight(d1, scope, day)
    keep_ok = all(now_['datasets'][d]['keep'] == k for d, k in manifest['keep_by_dataset'].items())
    others_before, others_now = manifest['preflight']['other_datasets'], now_['other_datasets']
    others_ok = others_now == others_before
    remaining = now_['delete_rows']
    if not others_ok:
        status = 'other_datasets_changed'
    elif keep_ok and remaining == 0:
        status = 'deleted_verified'
    elif keep_ok and remaining == manifest['rows']:
        status = 'not_deleted'
    elif keep_ok and remaining < manifest['rows']:
        status = 'partial'
    else:
        status = 'mismatch'
    before, after = manifest.get('size_after_at_export'), now_.get('size_after')
    result = {'date': day, 'status': status, 'keep_unchanged': keep_ok, 'other_datasets_unchanged': others_ok,
              'other_datasets_at_export': others_before, 'other_datasets_now': others_now,
              'out_of_scope_remaining': remaining,
              'deleted_rows': manifest['rows'] - remaining if keep_ok else None, 'manifest_rows': manifest['rows'],
              'size_after_at_export': before, 'size_after_now': after,
              'size_delta_bytes': (after - before) if isinstance(before, int) and isinstance(after, int) else None,
              'note': 'size delta includes every other market-db write since the export',
              'preflight': now_, 'checked_at': now()}
    (manifest_path.parent / f'verify_{day}.json').write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding='utf-8')
    return result


def check_statement_bytes(statements: list[str], what: str) -> int:
    sizes = [len(stmt.encode('utf-8')) for stmt in statements]
    worst = max(sizes, default=0)
    if worst >= MAX_STATEMENT_BYTES:
        raise Abort(f'{what}_statement_{sizes.index(worst) + 1}_bytes_{worst}_not_below_{MAX_STATEMENT_BYTES}')
    return worst


def sql_literal(value: Any) -> str:
    if value is None:
        return 'NULL'
    if isinstance(value, float):
        if not math.isfinite(value):
            raise Abort('non_finite_value')
        return repr(value)
    return q(str(value))


def rollback_sql(manifest_path: Path, *, rows_per_statement: int = 50) -> Path:
    if rows_per_statement < 1:
        raise Abort('rows_per_statement_below_1')
    manifest, parquet = load_manifest(manifest_path)
    rows = read_parquet_rows(parquet)
    if len(rows) != manifest['rows'] or content_digest(rows) != manifest['content_sha256']:
        raise Abort('parquet_rows_mismatch')
    day = manifest['date']
    cols = ', '.join(COLUMNS)
    statements = []
    for i in range(0, len(rows), rows_per_statement):
        values = ',\n'.join('(' + ', '.join(sql_literal(r[c]) for c in COLUMNS) + ')' for r in rows[i:i + rows_per_statement])
        statements.append(f'INSERT OR IGNORE INTO {TABLE} ({cols}) VALUES\n{values};')
    worst = check_statement_bytes(statements, 'rollback')
    lines = [f'-- MK-4 rollback: re-insert {len(rows)} archived rows of {TABLE} date={day}',
             '-- INSERT OR IGNORE: a row whose PK exists already stays as it is. Run verify afterwards',
             f"-- (status not_deleted = all {len(rows)} rows are back).",
             f'-- {len(statements)} statements of <= {rows_per_statement} rows; largest {worst} bytes (< {MAX_STATEMENT_BYTES}).',
             *statements]
    out = manifest_path.parent / f'rollback_{day}.sql'
    out.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    return out


# ---------------------------------------------------------------- CLI

def make_d1(args) -> D1:
    return SqliteD1(Path(args.sqlite)) if args.sqlite else WranglerD1()


def make_storage(args, *, required: bool) -> Storage | None:
    if args.local_gcs_dir:
        return LocalStorage(Path(args.local_gcs_dir))
    bucket = args.bucket or os.environ.get('MK4_GCS_BUCKET', '')
    if not bucket:
        if required:
            raise Abort('bucket_missing:pass --bucket or set MK4_GCS_BUCKET')
        return None
    return GcsStorage(bucket)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--contract', default=str(CONTRACT))
    parser.add_argument('--sqlite', help='local sqlite file instead of remote market-db (simulation)')
    parser.add_argument('--bucket', help='GCS bucket (default $MK4_GCS_BUCKET); printed as <bucket>')
    parser.add_argument('--local-gcs-dir', help='directory standing in for GCS (simulation)')
    sub = parser.add_subparsers(dest='cmd', required=True)
    p = sub.add_parser('preflight')
    p.add_argument('--date', required=True)
    p.add_argument('--expect-keep', type=int)
    p.add_argument('--out', help='write the result JSON here')
    p = sub.add_parser('estimate')
    p.add_argument('--out', help='write the result JSON here')
    p = sub.add_parser('export')
    p.add_argument('--date', required=True)
    p.add_argument('--out', required=True)
    p.add_argument('--expect-keep', type=int)
    p.add_argument('--skip-finlab-raw', action='store_true')
    p.add_argument('--evidence-run', action='append', default=[],
                   help='override FinLab raw run ONLY when lineage raw is raw_missing: [<dataset-or-glob>=]<run_id>')
    p = sub.add_parser('upload')
    p.add_argument('--manifest', required=True)
    p.add_argument('--dry-run', action='store_true')
    p = sub.add_parser('delete')
    p.add_argument('--manifest', required=True)
    p.add_argument('--confirm')
    p.add_argument('--draft', action='store_true', help='SQL before the upload is verified; aborts if executed')
    p.add_argument('--batch-size', type=int, default=MAX_BATCH)
    p.add_argument('--no-explain', action='store_true')
    p = sub.add_parser('verify')
    p.add_argument('--date', required=True)
    p.add_argument('--manifest', required=True)
    p = sub.add_parser('rollback-sql')
    p.add_argument('--manifest', required=True)
    p.add_argument('--rows-per-statement', type=int, default=50, help='lower it if a statement reaches MAX_STATEMENT_BYTES')
    args = parser.parse_args(argv)
    try:
        scope = load_scope(Path(args.contract))
        if args.cmd == 'preflight':
            d1 = make_d1(args)
            result = preflight(d1, scope, args.date, expect_keep=args.expect_keep)
            result['queries'] = d1.log
        elif args.cmd == 'estimate':
            d1 = make_d1(args)
            result = estimate(d1, scope)
            result['queries'] = d1.log
        elif args.cmd == 'export':
            storage = None if args.skip_finlab_raw else make_storage(args, required=False)
            path = export(make_d1(args), scope, args.date, Path(args.out), storage=storage, contract=Path(args.contract),
                          expect_keep=args.expect_keep, evidence_runs=args.evidence_run)
            m = json.loads(path.read_text(encoding='utf-8'))
            result = {'manifest': str(path), 'rows': m['rows'], 'rows_by_dataset': m['rows_by_dataset'],
                      'keep_by_dataset': m['keep_by_dataset'], 'parquet': m['parquet'], 'batches': len(m['batches']),
                      'confirm_phrase': m['confirm_phrase'], 'finlab_raw_evidence_status': m['finlab_raw_evidence']['status']}
            if m.get('evidence_run_override'):
                result['evidence_run_override'] = m['evidence_run_override']
        elif args.cmd == 'upload':
            result = upload(Path(args.manifest), make_storage(args, required=True), dry_run=args.dry_run)
        elif args.cmd == 'delete':
            storage = None if args.draft else make_storage(args, required=True)
            result = delete(Path(args.manifest), scope, storage=storage, confirm=args.confirm, draft=args.draft,
                            batch_size=args.batch_size, d1=None if args.no_explain else make_d1(args))
        elif args.cmd == 'verify':
            result = verify(make_d1(args), scope, Path(args.manifest), args.date)
        else:
            result = {'rollback_sql': str(rollback_sql(Path(args.manifest), rows_per_statement=args.rows_per_statement))}
    except Abort as error:
        print(json.dumps({'ok': False, 'abort': str(error)}, ensure_ascii=False), file=sys.stderr)
        return 2
    text = json.dumps(result, ensure_ascii=False, indent=1)
    if getattr(args, 'out', None) and args.cmd in ('preflight', 'estimate'):
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text, encoding='utf-8')
    print(text if args.cmd != 'estimate' else json.dumps({k: v for k, v in result.items() if k not in ('per_date', 'queries')},
                                                          ensure_ascii=False, indent=1))
    return 0 if args.cmd != 'verify' or result['status'] == 'deleted_verified' else 3


if __name__ == '__main__':
    raise SystemExit(main())
