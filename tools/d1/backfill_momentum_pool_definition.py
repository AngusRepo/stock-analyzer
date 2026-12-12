"""One-time backfill of screener_momentum_snapshots.pool_definition (MOMENTUM-POOL-DEF, market migration 0015).

The momentum-zone percentile only compares snapshots of one candidate pool (Wei 10/29 Q3). Rows
written before 0015 are NULL and never read, so the zone stays GREEN until MIN_HISTORY (60) rows of
the current definition exist. This tool labels the rows that already belong to the current pool,
from --since on, so the percentile has its history at once.

The dry-run proposes the start of the newest run of rows whose candidate_count stays within
SIZE_FACTOR of the recent median; that is only a hint. The pool definition is set by screener code,
so --since must be chosen from the code history (2026-08-28, aa1ceab3, replaced the L0 share-volume
gate with median ADTV: 421 -> 632 names that day) and passed explicitly.

Only rows still NULL from --since on are written, so producer-written rows are never touched and a
rerun is idempotent. Prod write: dry-run by default (writes plan.json and backfill.sql to --out);
--execute needs Wei's go, runs through wrangler like scripts/d1/migrations.py, and reads the rows back.

Rollout order:
  1. apply market migration 0015       python scripts/d1/migrations.py apply --db market --execute
  2. run this backfill                 (dry-run, then --execute --since YYYY-MM-DD)
  3. deploy the Worker whose momentumZone.ts reads pool_definition (new-grant)
     Steps 2 and 3 may swap; until 2 runs, the new Worker keeps the zone GREEN.

  python tools/d1/backfill_momentum_pool_definition.py --out DIR [--since YYYY-MM-DD] [--execute]

Rollback of the labels: UPDATE screener_momentum_snapshots SET pool_definition = NULL
  WHERE pool_definition = '<POOL_DEFINITION>' AND date >= '<since>' AND date < '<first Worker-written date>';
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import statistics
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.d1.migrations import execute_file, query, sql_text  # noqa: E402

DB = 'market'
# Must equal MOMENTUM_POOL_DEFINITION in worker/src/lib/momentumZone.ts (pinned by a test).
POOL_DEFINITION = 'screener-v2.final-candidates.v1'
MIN_HISTORY = 60   # momentumZone.ts MIN_HISTORY (pinned by a test)
SIZE_FACTOR = 2.0  # a pool that changed by more than this factor either way is a different pool
REFERENCE_ROWS = 20
DATE = re.compile(r'\d{4}-\d{2}-\d{2}')


def propose(rows: list[dict]) -> dict:
    """Summary plus the earliest date of the newest same-size run of rows (a hint only)."""
    sized = [r for r in rows if isinstance(r.get('candidate_count'), int) and r['candidate_count'] > 0]
    summary = {'rows': len(rows), 'null_rows': sum(r.get('pool_definition') is None for r in rows),
               'labelled_rows': sum(r.get('pool_definition') == POOL_DEFINITION for r in rows),
               'other_pool_rows': sum(r.get('pool_definition') not in (None, POOL_DEFINITION) for r in rows)}
    if not sized:
        return {**summary, 'proposed_since': None, 'reason': 'no rows with a candidate_count'}
    reference = statistics.median(r['candidate_count'] for r in sized[-REFERENCE_ROWS:])
    run = []
    for row in reversed(sized):
        if not reference / SIZE_FACTOR <= row['candidate_count'] <= reference * SIZE_FACTOR:
            break
        run.append(row)
    since = run[-1]['date']
    return {**summary, 'reference_candidate_count': reference, 'proposed_since': since, 'run_rows': len(run),
            'first_excluded': next((r['date'] for r in reversed(sized) if r['date'] < since), None)}


def plan(rows: list[dict], since: str) -> dict:
    """What labelling NULL rows from `since` on would do, and when the percentile would have history."""
    targets = [r for r in rows if r['date'] >= since and r.get('pool_definition') is None]
    comparable = sorted(r['date'] for r in rows if r['date'] >= since and r.get('pct_oversold') is not None
                        and r.get('pool_definition') in (None, POOL_DEFINITION))
    return {'since': since, 'rows_to_label': len(targets),
            'first_label': targets[0]['date'] if targets else None, 'last_label': targets[-1]['date'] if targets else None,
            'candidate_count_range': [min(r['candidate_count'] for r in targets), max(r['candidate_count'] for r in targets)]
            if targets else None,
            'comparable_history_rows': len(comparable),
            # assessZone needs MIN_HISTORY rows strictly before the day it scores.
            'first_scored_date': comparable[MIN_HISTORY] if len(comparable) > MIN_HISTORY else None}


def update_sql(since: str) -> str:
    return (f'-- {POOL_DEFINITION} from {since}; only rows still NULL are touched\n'
            f'UPDATE screener_momentum_snapshots SET pool_definition = {sql_text(POOL_DEFINITION)} '
            f'WHERE pool_definition IS NULL AND date >= {sql_text(since)};\n')


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--out', required=True, type=Path, help='directory for plan.json and backfill.sql')
    parser.add_argument('--since', help='first date to label (YYYY-MM-DD); required with --execute')
    parser.add_argument('--execute', action='store_true', help='perform the prod write (Wei go); default is the plan only')
    args = parser.parse_args(argv)
    if args.since is not None and not DATE.fullmatch(args.since):
        raise SystemExit('--since must be YYYY-MM-DD')
    if args.execute and not args.since:
        raise SystemExit('--execute needs an explicit --since YYYY-MM-DD (take it from the dry run and the code history)')
    columns = {c['name'] for c in query(DB, "SELECT name FROM pragma_table_info('screener_momentum_snapshots')")}
    migrated = 'pool_definition' in columns
    if args.execute and not migrated:
        raise SystemExit('market_migration_0015_not_applied')
    # Before 0015 a dry-run still plans every row (all count as NULL).
    rows = query(DB, 'SELECT date, candidate_count, pct_oversold'
                 + (', pool_definition' if migrated else '') + ' FROM screener_momentum_snapshots ORDER BY date')
    proposal = propose(rows)
    since = args.since or proposal.get('proposed_since')
    result = {'migration_0015_applied': migrated, **proposal, 'plan': plan(rows, since) if since else None}
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / 'plan.json').write_text(json.dumps(result, indent=1))
    if since:
        (args.out / 'backfill.sql').write_text(update_sql(since))
    print(json.dumps(result))
    if not args.execute:
        print('dry-run: nothing written')
        return result
    execute_file(DB, args.out / 'backfill.sql')
    after = query(DB, 'SELECT date, candidate_count, pct_oversold, pool_definition FROM screener_momentum_snapshots ORDER BY date')
    unlabelled = [r['date'] for r in after if r['date'] >= args.since and r.get('pool_definition') is None]
    if unlabelled:
        raise SystemExit(f'readback: {len(unlabelled)} rows since {args.since} are still NULL')
    result = {**result, 'executed_since': args.since, 'after': {**propose(after), 'plan': plan(after, args.since)}}
    print(json.dumps({'executed': True, 'after': result['after']}))
    return result


if __name__ == '__main__':
    main()
