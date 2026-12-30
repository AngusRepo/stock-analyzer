"""D1 migration status and applier for the domain databases (Phase E-6).

`wrangler d1 migrations apply` trusts the d1_migrations table alone. Several learning-db files were
applied out of band without a row (0048-0055, 0060), so apply would rerun them, including ALTERs.
This tool checks every unrecorded file against the live schema instead:

  status  (read-only)  recorded | applied_unrecorded | partial | pending | unverifiable | not_applicable,
                       per file; overrides.json holds probes for data-only files and files whose
                       objects moved to another domain database
  record  backfill d1_migrations rows for applied_unrecorded files
  apply   run pending files in order with `d1 execute --file`, re-verify its objects, record each

record/apply print the plan and stop unless --execute is given. apply refuses while any earlier
unrecorded file is partial or unverifiable. Run from anywhere; wrangler runs in worker/.

  python scripts/d1/migrations.py status [--db learning]
  python scripts/d1/migrations.py apply --db learning [--execute]
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from types import MappingProxyType

ROOT = Path(__file__).resolve().parents[2]
OVERRIDES = Path(__file__).with_name('overrides.json')
RETIRED_DOMAINS = Path(__file__).with_name('retired_domains.json')
WORKER = ROOT / 'worker'
DOMAIN_DBS = frozenset({'market', 'learning', 'ops', 'core', 'execution', 'paper', 'research'})
DATABASES = {
    'legacy': ('stockvision-db', 'migrations'),
    'market': ('stockvision-market-db', 'domain-migrations/market'),
    'learning': ('stockvision-learning-db', 'domain-migrations/learning'),
    'ops': ('stockvision-ops-db', 'domain-migrations/ops'),
    'core': ('stockvision-core-db', 'domain-migrations/core'),
    'execution': ('stockvision-execution-db', 'domain-migrations/execution'),
    'paper': ('stockvision-paper-db', 'domain-migrations/paper'),
    'research': ('stockvision-research-db', 'domain-migrations/research'),
}
NAME = r'["`\[]?(\w+)["`\]]?'
CREATE = re.compile(r'\bCREATE\s+(?:UNIQUE\s+|TEMP\s+|TEMPORARY\s+)?(TABLE|INDEX|TRIGGER|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?' + NAME, re.I)
DROP = re.compile(r'\bDROP\s+(TABLE|INDEX|TRIGGER|VIEW)\s+(?:IF\s+EXISTS\s+)?' + NAME, re.I)
ADD_COLUMN = re.compile(r'\bALTER\s+TABLE\s+' + NAME + r'\s+ADD\s+(?:COLUMN\s+)?' + NAME, re.I)
RENAME_TABLE = re.compile(r'\bALTER\s+TABLE\s+' + NAME + r'\s+RENAME\s+TO\s+' + NAME, re.I)
RENAME_COLUMN = re.compile(r'\bALTER\s+TABLE\s+' + NAME + r'\s+RENAME\s+(?:COLUMN\s+)?' + NAME + r'\s+TO\s+' + NAME, re.I)


@dataclass
class Migration:
    name: str
    path: Path
    # (kind, object, present): kind is table/index/trigger/view, or 'column' with object 'table.column'.
    effects: list[tuple[str, str, bool]] = field(default_factory=list)


def strip_comments(sql: str) -> str:
    sql = re.sub(r'/\*.*?\*/', ' ', sql, flags=re.S)
    return re.sub(r'--[^\n]*', ' ', sql)


def parse(path: Path) -> Migration:
    sql = strip_comments(path.read_text(encoding='utf-8'))
    events = []
    for m in CREATE.finditer(sql):
        events.append((m.start(), m.group(1).lower(), m.group(2).lower(), True))
    for m in DROP.finditer(sql):
        events.append((m.start(), m.group(1).lower(), m.group(2).lower(), False))
    for m in ADD_COLUMN.finditer(sql):
        events.append((m.start(), 'column', f'{m.group(1).lower()}.{m.group(2).lower()}', True))
    for m in RENAME_COLUMN.finditer(sql):
        table = m.group(1).lower()
        events += [(m.start(), 'column', f'{table}.{m.group(2).lower()}', False),
                   (m.start() + 1, 'column', f'{table}.{m.group(3).lower()}', True)]
    for m in RENAME_TABLE.finditer(sql):
        events += [(m.start(), 'table', m.group(1).lower(), False), (m.start() + 1, 'table', m.group(2).lower(), True)]
    final: dict[tuple[str, str], bool] = {}
    for _, kind, obj, present in sorted(events):
        final[(kind, obj)] = present
    return Migration(path.name, path, [(k, o, p) for (k, o), p in final.items()])


def migrations(db: str) -> list[Migration]:
    return [parse(p) for p in sorted((WORKER / DATABASES[db][1]).glob('*.sql'))]


D1_READ_RETRY = MappingProxyType({
    'attempts': 4,
    'delays_s': (5, 10, 20),
    'budget_s': 60,
})
_D1_CODE_PATTERNS = (
    re.compile(r'\[code:\s*(\d+)\]'),
    re.compile(r'"code"\s*:\s*(\d+)'),
)
_D1_RETRY_BUDGET: dict[str, float] = {'remaining_s': float(D1_READ_RETRY['budget_s'])}


def create_d1_retry_budget(policy: MappingProxyType = D1_READ_RETRY) -> dict[str, float]:
    return {'remaining_s': float(policy['budget_s'])}


def reset_d1_retry_budget(policy: MappingProxyType = D1_READ_RETRY) -> dict[str, float]:
    _D1_RETRY_BUDGET['remaining_s'] = float(policy['budget_s'])
    return _D1_RETRY_BUDGET


def _d1_error_codes(stdout: str, stderr: str) -> list[int]:
    combined = f'{stdout or ""}\n{stderr or ""}'
    codes: list[int] = []
    for pattern in _D1_CODE_PATTERNS:
        codes.extend(int(m.group(1)) for m in pattern.finditer(combined))
    return codes


def _is_only_7403(stdout: str, stderr: str) -> bool:
    codes = _d1_error_codes(stdout, stderr)
    return bool(codes) and all(code == 7403 for code in codes)


def _split_sql_statements(sql: str) -> list[str] | None:
    """Strip SQL comments and split on top-level ';' while respecting quoted literals/identifiers.
    Returns None on unterminated quotes or block comments (fail-closed)."""
    statements: list[str] = []
    buf: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ''
        if ch == '-' and nxt == '-':
            i += 2
            while i < n and sql[i] != '\n':
                i += 1
            buf.append(' ')
        elif ch == '/' and nxt == '*':
            end = sql.find('*/', i + 2)
            if end == -1:
                return None
            i = end + 2
            buf.append(' ')
        elif ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            i += 1
            closed = False
            while i < n:
                buf.append(sql[i])
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        buf.append(sql[i + 1])
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                i += 1
            if not closed:
                return None
        elif ch == ';':
            stmt = ''.join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    tail = ''.join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def _is_read_only_select(sql: str) -> bool:
    if not isinstance(sql, str):
        return False
    statements = _split_sql_statements(sql)
    if not statements:
        return False
    return all(re.match(r'^SELECT\b', stmt, re.I) is not None for stmt in statements)


def _is_retryable_command(args: tuple[str, ...]) -> bool:
    if any(a == '--file' or a.startswith('--file=') for a in args):
        return False
    sqls: list[str] = []
    i = 0
    while i < len(args):
        if args[i] == '--command':
            if i + 1 >= len(args):
                return False
            sqls.append(args[i + 1])
            i += 2
        elif args[i].startswith('--command='):
            sqls.append(args[i].split('=', 1)[1])
            i += 1
        else:
            i += 1
    return len(sqls) == 1 and _is_read_only_select(sqls[0])


def _wrangler_detail(stdout: str, stderr: str) -> str:
    err_tail = (stderr or '').strip()[-600:]
    out_tail = (stdout or '').strip()[-600:]
    if err_tail and out_tail:
        return f'{err_tail} | stdout={out_tail}'
    return err_tail or out_tail


def wrangler(db: str, *args: str, sleep=None, budget: dict[str, float] | None = None) -> str:
    npx = shutil.which('npx')
    if not npx:
        raise RuntimeError('npx_not_found')
    retryable = _is_retryable_command(args)
    attempts = D1_READ_RETRY['attempts'] if retryable else 1
    delays_s = D1_READ_RETRY['delays_s']
    active_budget = _D1_RETRY_BUDGET if budget is None else budget
    sleep_fn = time.sleep if sleep is None else sleep
    cmd = [npx, 'wrangler@4', 'd1', 'execute', DATABASES[db][0], '--remote', '--json', *args]
    for attempt in range(1, attempts + 1):
        # --json also keeps wrangler from prompting before a --file import.
        out = subprocess.run(cmd, cwd=WORKER, capture_output=True, text=True, encoding='utf-8', timeout=600)
        if out.returncode == 0:
            return out.stdout
        detail = _wrangler_detail(out.stdout, out.stderr)
        if not retryable or not _is_only_7403(out.stdout, out.stderr):
            raise RuntimeError(f'wrangler_failed:{db}:{detail}')
        if attempt >= attempts:
            raise RuntimeError(
                f'wrangler_failed:{db}:still failed with 7403 after {attempts} attempts '
                f'(7403 also indicates a token without D1 permission or wrong account — check token scope): {detail}'
            )
        delay = delays_s[min(attempt - 1, len(delays_s) - 1)]
        if delay > active_budget['remaining_s']:
            raise RuntimeError(
                f"D1 read retry budget ({D1_READ_RETRY['budget_s']} s) exhausted: wrangler_failed:{db}:{detail}"
            )
        active_budget['remaining_s'] -= delay
        print(f'wrangler_retry:{db}:transient 7403 (attempt {attempt}/{attempts}); retrying in {delay}s', file=sys.stderr)
        sleep_fn(delay)
    raise AssertionError('unreachable')


def query(db: str, sql: str) -> list[dict]:
    return json.loads(wrangler(db, '--command', sql))[0]['results']


def execute_file(db: str, path: Path) -> None:
    # A --file import writes its upload/poll spinner lines to stdout even under --json, so stdout is
    # not JSON. Exit 0 means the import completed (wrangler throws otherwise); apply re-verifies the
    # live schema itself instead of trusting the summary.
    wrangler(db, '--file', str(path))


def live_schema(db: str) -> tuple[set[str], dict[tuple[str, str], str]]:
    has_table = query(db, "SELECT COUNT(*) AS n FROM sqlite_master WHERE type='table' AND name='d1_migrations'")[0]['n']
    recorded = {r['name'] for r in query(db, 'SELECT name FROM d1_migrations')} if has_table else set()
    objects = {(r['type'], r['name'].lower()): r['sql'] or ''
               for r in query(db, "SELECT type, name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")}
    return recorded, objects


def has_column(objects: dict, table: str, column: str) -> bool:
    sql = objects.get(('table', table))
    return sql is not None and re.search(r'[\s(,"`\[]' + re.escape(column) + r'[\s"`\],)]', sql, re.I) is not None


def classify(items: list[Migration], recorded: set[str], objects: dict, probed: dict[str, bool] | None = None) -> list[dict]:
    rows = []
    for i, m in enumerate(items):
        if m.name in recorded:
            rows.append({'name': m.name, 'status': 'recorded'})
            continue
        if probed and m.name in probed:
            value = probed[m.name]
            rows.append({'name': m.name, 'checked': 'probe',
                         **({'status': 'unverifiable', 'error': value} if isinstance(value, str)
                            else {'status': 'applied_unrecorded' if value else 'pending'})})
            continue
        # Expect only what no later file changes again: a later DROP or rename owns that object.
        later = {(k, o) for n in items[i + 1:] for k, o, _ in n.effects}
        checks = [(k, o, p) for k, o, p in m.effects if (k, o) not in later]
        seen = [(has_column(objects, *o.split('.', 1)) if k == 'column' else (k, o) in objects) == p for k, o, p in checks]
        status = ('unverifiable' if not checks else 'applied_unrecorded' if all(seen)
                  else 'pending' if not any(seen) else 'partial')
        missing = [f'{k}:{o}' for (k, o, _), ok in zip(checks, seen) if not ok]
        rows.append({'name': m.name, 'status': status, 'checked': len(checks), 'missing': missing})
    return rows


def overrides(section: str, db: str) -> dict[str, str]:
    return json.loads(OVERRIDES.read_text(encoding='utf-8'))[section].get(db, {})


def probe(db: str, names: list[str]) -> dict[str, bool | str]:
    found: dict[str, bool | str] = {}
    for name, sql in overrides('probes', db).items():
        if name in names:
            try:
                found[name] = query(db, sql)[0]['ok'] == 1
            except RuntimeError as error:  # e.g. the probed table is not in this database
                found[name] = str(error)[-300:]
    return found


def status(db: str) -> list[dict]:
    recorded, objects = live_schema(db)
    skip = overrides('not_applicable', db)
    files = {m.name for m in migrations(db)}
    unknown = sorted((skip.keys() | overrides('probes', db).keys()) - files)
    if unknown:  # a typo in overrides.json must not silently drop a check
        raise SystemExit(f'overrides_name_not_a_file:{db}:' + ','.join(unknown))
    items = [m for m in migrations(db) if m.name not in skip]
    rows = [{'name': n, 'status': 'not_applicable', 'reason': r} for n, r in skip.items()]
    rows += classify(items, recorded, objects, probe(db, [m.name for m in items if m.name not in recorded]))
    rows += [{'name': n, 'status': 'recorded_without_file'} for n in sorted(recorded - {m.name for m in migrations(db)})]
    return rows


def sql_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def record(db: str, names: list[str], execute: bool) -> None:
    for name in names:
        print(f'record {db} {name}' + ('' if execute else '  (dry-run)'))
        if execute:
            query(db, f'INSERT OR IGNORE INTO d1_migrations (name) VALUES ({sql_text(name)})')
            if query(db, f'SELECT COUNT(*) AS n FROM d1_migrations WHERE name = {sql_text(name)}')[0]['n'] != 1:
                raise RuntimeError(f'record_not_visible:{db}:{name}')


def apply(db: str, execute: bool) -> None:
    rows = [r for r in status(db) if r['status'] not in ('not_applicable', 'recorded_without_file')]
    pending = [r for r in rows if r['status'] == 'pending']
    if not pending:
        print(f'{db}: nothing pending')
        return
    first = rows.index(pending[0])
    blocking = [r for r in rows[:first] if r['status'] in ('partial', 'unverifiable')]
    blocking += [r for r in rows[first:] if r['status'] in ('partial', 'unverifiable', 'applied_unrecorded')]
    if blocking:
        raise SystemExit('apply_refused_unresolved:' + json.dumps(blocking))
    by_name = {m.name: m for m in migrations(db)}
    for row in pending:
        name = row['name']
        print(f'apply {db} {name}' + ('' if execute else '  (dry-run)'))
        if not execute:
            continue
        try:
            execute_file(db, by_name[name].path)
        except RuntimeError as error:  # D1 rolls a failed import back; status shows what is live
            raise SystemExit(f'apply_failed:{db}:{name}:{error} (run status before retrying)') from error
        except subprocess.TimeoutExpired as error:  # the import may still complete server-side
            raise SystemExit(f'apply_outcome_unknown:{db}:{name}:wrangler timed out after {error.timeout}s '
                             '(run status: applied_unrecorded means record, pending means retry)') from error
        # The SQL ran: from here on every failure must say the file is executed but not confirmed recorded.
        unrecorded = (f'apply_executed_not_recorded:{db}:{name}: the file ran but its d1_migrations row is not confirmed; '
                      f'run `python scripts/d1/migrations.py status --db {db}`, then `record --db {db} --execute` '
                      'once it reports applied_unrecorded')
        try:
            after = classify([by_name[name]], set(), live_schema(db)[1], probe(db, [name]))[0]
        except Exception as error:
            raise SystemExit(f'{unrecorded}:verify_error:{error!r}') from error
        if after['status'] != 'applied_unrecorded':
            raise SystemExit(f'{unrecorded}:apply_verification_failed:' + json.dumps(after))
        try:
            record(db, [name], True)
        except Exception as error:
            raise SystemExit(f'{unrecorded}:record_error:{error!r}') from error


def load_retired_domains(path: Path | None = None) -> set[str]:
    """Load retired D1 domain names from scripts/d1/retired_domains.json (SPEC §9, fail-closed)."""
    target = RETIRED_DOMAINS if path is None else path
    if not target.is_file():
        raise RuntimeError(f'retired_domains_missing:{target}')
    try:
        raw = json.loads(target.read_text(encoding='utf-8'))
    except Exception as exc:
        raise RuntimeError(f'retired_domains_invalid_json:{target}:{exc}') from exc
    if not isinstance(raw, list):
        raise RuntimeError(f'retired_domains_must_be_list:{target}')
    retired: set[str] = set()
    for item in raw:
        if not isinstance(item, str) or item not in DOMAIN_DBS:
            raise RuntimeError(f'retired_domains_unknown_domain:{item!r}')
        retired.add(item)
    return retired


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('action', choices=['status', 'record', 'apply'])
    parser.add_argument('--db', choices=sorted(DATABASES), action='append')
    parser.add_argument('--execute', action='store_true', help='perform the writes (record/apply); default prints the plan')
    args = parser.parse_args()
    retired = load_retired_domains()
    if args.db:
        dbs = args.db
    else:
        dbs = [d for d in sorted(DATABASES) if d not in retired]
    if args.action != 'status' and len(dbs) != 1:
        parser.error('record/apply take exactly one --db')
    for db in dbs:
        if db in retired:
            if args.action == 'status':
                print(json.dumps({'db': db, 'retired': True, 'files': 0, 'not_recorded': []}, ensure_ascii=False))
                continue
            raise SystemExit(f'domain_retired:{db}: D1 domain is retired in scripts/d1/retired_domains.json')
        if args.action == 'status':
            rows = status(db)
            print(json.dumps({'db': db, 'files': len(rows),
                              'not_recorded': [r for r in rows if r['status'] != 'recorded']}, ensure_ascii=False))
        elif args.action == 'record':
            record(db, [r['name'] for r in status(db) if r['status'] == 'applied_unrecorded'], args.execute)
        else:
            apply(db, args.execute)


if __name__ == '__main__':
    sys.exit(main())
