"""Backfill us_market_signals.us_session_date / available_at (US-DATE-ALIGN, market migration 0014).

`date` means the US trading date up to 2026-03-26 (2026-04-10 backfill) and the TW pre-open date from
2026-03-28 (usLeading.ts), with stale (2026-08-31) and unfinalized (2026-11-19) captures in between.
Each row's session is therefore derived from its values, not its key: the US session whose Yahoo
^GSPC (and ^SOX when present) close equals the row's close, within seven days on or before `date`.
A row matching no final close is placed by its own gspc_return: the session after the one whose final
close equals gspc_close / (1 + gspc_return). It is kept ('unfinalized_close', 2026-11-19) only when
that session had closed before created_at and the close is within UNFINALIZED_TOLERANCE; otherwise
it stays NULL and readers exclude it (2026-03-27, captured before its session closed).
available_at = created_at (when this system had the values). source_times stays NULL: the original
per-symbol observation times were never stored.

Only rows whose us_session_date IS NULL are written, so producer-written rows are never touched and
a rerun is idempotent. Prod write: dry-run by default (writes the plan and SQL to --out); --execute
needs Wei's go and runs through wrangler like scripts/d1/migrations.py.

Rollout order (controller CD has no migration gate; payload_builder selects us_session_date, so a
controller release before 0014 fails every load_market_env with `no such column`):
  1. apply market migration 0014       python scripts/d1/migrations.py apply --db market --execute
  2. run this backfill                 (dry-run, then --execute)
  3. merge PR-A and approve controller CD (payload_builder as-of join)
  4. after PR-B (usLeading.ts writes the columns, 12/7 re-pin) is live, run this backfill again for
     the rows the old Worker wrote with NULL us_session_date in between.

  python tools/d1/backfill_us_session_date.py --out DIR [--yahoo-dir DIR] [--execute]
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'ml-controller'))
from scripts.d1.migrations import execute_file, query, sql_text  # noqa: E402
# The sealed training capture owns the staleness bound; payload_builder imports the same constant.
from services.training_us_capture import US_QUOTE_MAX_STALE_DAYS as MAX_STALE_DAYS  # noqa: E402

DB = 'market'
METHOD_VERSION = 'us-session-date-backfill-v1'
MATCH_TOLERANCE = 1e-5          # relative close difference that counts as the same print
UNFINALIZED_TOLERANCE = 0.01    # an unmatched capture within 1% of the last closed session
US_CLOSE_UTC_HOUR = 21          # 16:00 ET is 20:00Z (EDT) or 21:00Z (EST); 21 is the conservative bound
SYMBOLS = {'gspc': '^GSPC', 'sox': '^SOX'}


def yahoo_closes(body: dict) -> dict[str, float]:
    result = body['chart']['result'][0] if 'chart' in body else body
    closes = result['indicators']['quote'][0]['close']
    if len(closes) != len(result['timestamp']):
        raise ValueError('yahoo_chart_shape_invalid')
    return {datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(): float(c)
            for t, c in zip(result['timestamp'], closes) if c is not None}


def fetch_yahoo(symbol: str, start: str, end: str) -> dict:
    params = urlencode({'period1': int(datetime.fromisoformat(start + 'T00:00:00+00:00').timestamp()),
                        'period2': int(datetime.fromisoformat(end + 'T00:00:00+00:00').timestamp()),
                        'interval': '1d'})
    url = 'https://query1.finance.yahoo.com/v8/finance/chart/' + symbol.replace('^', '%5E') + '?' + params
    with urlopen(Request(url, headers={'User-Agent': 'Mozilla/5.0'}), timeout=60) as response:
        return json.load(response)


def _same(a, b, tolerance) -> bool:
    return a is not None and b is not None and abs(float(a) / float(b) - 1) < tolerance


def iso_utc(created_at: str) -> str:
    """D1 CURRENT_TIMESTAMP 'YYYY-MM-DD HH:MM:SS' (UTC) -> 'YYYY-MM-DDTHH:MM:SSZ'."""
    parsed = datetime.fromisoformat(str(created_at).replace('Z', '').replace(' ', 'T'))
    return parsed.strftime('%Y-%m-%dT%H:%M:%SZ')


def derive(row: dict, closes: dict[str, dict[str, float]]) -> dict:
    """The US session one row holds: {us_session_date, method, rel_diff}."""
    key = date.fromisoformat(row['date'])
    window = [(key - timedelta(days=n)).isoformat() for n in range(MAX_STALE_DAYS + 1)]  # newest first
    gspc, sox = closes['gspc'], closes['sox']
    for day in window:
        if day in gspc and _same(row.get('gspc_close'), gspc[day], MATCH_TOLERANCE) and (
                row.get('sox_close') is None or _same(row.get('sox_close'), sox.get(day), MATCH_TOLERANCE)):
            return {'us_session_date': day, 'method': 'close_match', 'rel_diff': 0.0}
    # No final close matches: the capture is an unfinalized or in-session print. Its return names the
    # session it was measured against (the previous final close), which fixes the session it belongs to.
    created = datetime.fromisoformat(iso_utc(row['created_at']).replace('Z', '+00:00'))
    close, ret = row.get('gspc_close'), row.get('gspc_return')
    if close is None or ret is None or ret <= -1:
        return {'us_session_date': None, 'method': 'unverifiable', 'rel_diff': None}
    sessions = sorted(gspc)
    prior = [d for d in sessions if d < row['date'] and _same(float(close) / (1 + float(ret)), gspc[d], MATCH_TOLERANCE)]
    following = [d for d in sessions if prior and d > prior[-1]]
    if not following:
        return {'us_session_date': None, 'method': 'unverifiable', 'rel_diff': None}
    session = following[0]
    diff = float(close) / gspc[session] - 1
    closed_before_capture = datetime.fromisoformat(session + 'T00:00:00+00:00') + timedelta(hours=US_CLOSE_UTC_HOUR) <= created
    if session in window and closed_before_capture and abs(diff) < UNFINALIZED_TOLERANCE:
        return {'us_session_date': session, 'method': 'unfinalized_close', 'rel_diff': diff}
    # e.g. 2026-03-27: measured against US 03-26 but captured before US 03-27 had closed.
    return {'us_session_date': None, 'method': 'unverifiable', 'rel_diff': diff, 'implied_session': session}


def plan(rows: list[dict], closes: dict[str, dict[str, float]]) -> list[dict]:
    out = []
    for row in rows:
        if row.get('us_session_date'):
            continue  # written by the producer; never overwritten
        out.append({'date': row['date'], 'available_at': iso_utc(row['created_at']), **derive(row, closes)})
    return out


def update_sql(items: list[dict]) -> str:
    lines = [f'-- {METHOD_VERSION}: {len(items)} rows; only rows still NULL are touched']
    for item in items:
        session = 'NULL' if item['us_session_date'] is None else sql_text(item['us_session_date'])
        lines.append(f"UPDATE us_market_signals SET us_session_date={session}, available_at={sql_text(item['available_at'])} "
                     f"WHERE date={sql_text(item['date'])} AND us_session_date IS NULL;")
    return '\n'.join(lines) + '\n'


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--out', required=True, type=Path, help='directory for plan.json and backfill.sql')
    parser.add_argument('--yahoo-dir', type=Path, help='saved Yahoo chart JSON (^GSPC.json, ^SOX.json) instead of fetching')
    parser.add_argument('--execute', action='store_true', help='perform the prod write (Wei go); default is the plan only')
    args = parser.parse_args()
    columns = {c['name'] for c in query(DB, 'PRAGMA table_info(us_market_signals)')}
    migrated = {'us_session_date', 'available_at'} <= columns
    if args.execute and not migrated:
        raise SystemExit('market_migration_0014_not_applied')
    # Before 0014 a dry-run still plans every row (all count as NULL).
    rows = query(DB, 'SELECT date, gspc_close, gspc_return, sox_close, created_at'
                 + (', us_session_date' if migrated else '') + ' FROM us_market_signals ORDER BY date')
    if not rows:
        raise SystemExit('us_market_signals_empty')
    start = (date.fromisoformat(rows[0]['date']) - timedelta(days=MAX_STALE_DAYS + 3)).isoformat()
    end = (date.fromisoformat(rows[-1]['date']) + timedelta(days=1)).isoformat()
    closes = {}
    for field, symbol in SYMBOLS.items():
        body = (json.loads((args.yahoo_dir / f'{symbol}.json').read_text()) if args.yahoo_dir
                else fetch_yahoo(symbol, start, end))
        closes[field] = yahoo_closes(body)
    items = plan(rows, closes)
    args.out.mkdir(parents=True, exist_ok=True)
    summary = {'method_version': METHOD_VERSION, 'migration_0014_applied': migrated, 'table_rows': len(rows), 'rows_to_write': len(items),
               'by_method': dict(Counter(i['method'] for i in items)),
               'key_is_session': sum(1 for i in items if i['us_session_date'] == i['date']),
               'key_after_session': sum(1 for i in items if i['us_session_date'] and i['us_session_date'] < i['date']),
               'exceptions': [i for i in items if i['method'] != 'close_match'],
               'generated_at': datetime.now(timezone.utc).isoformat()}
    (args.out / 'plan.json').write_text(json.dumps({'summary': summary, 'items': items}, indent=1))
    (args.out / 'backfill.sql').write_text(update_sql(items))
    print(json.dumps({k: v for k, v in summary.items() if k != 'exceptions'}),
          json.dumps(summary['exceptions']), sep='\n')
    if not args.execute:
        print('dry-run: nothing written')
        return
    execute_file(DB, args.out / 'backfill.sql')
    left = query(DB, 'SELECT COUNT(*) AS n FROM us_market_signals WHERE available_at IS NULL')[0]['n']
    nulls = query(DB, 'SELECT COUNT(*) AS n FROM us_market_signals WHERE us_session_date IS NULL')[0]['n']
    print(json.dumps({'executed': True, 'available_at_null': left, 'us_session_date_null': nulls}))
    if left:
        raise SystemExit('backfill_incomplete:available_at_null=' + str(left))


if __name__ == '__main__':
    main()
