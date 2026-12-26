#!/usr/bin/env python3
"""OPB v3 cutover warm start (F-B) runner. Dry-run by default: reads prod, writes nothing.

Run once per cutover, after the R33 switch packet is sealed and before the first
post-cutover premarket plan. It replays the newest pre-cutover formal-plan days
under the NEW context with the new bundle's walk-forward OOF scores and a
past-only hinge (services/l4_opb_cutover_warm_start.py), as
`cutover_warm_start` rows. Selection reads them only when KV
`l4Distribution.opb.cutover_warm_start.enabled` is true.

--write inserts the rows into LEARNING_DB l4_opb_arm_replay_v2 (insert-or-verify).
That is a prod write: it needs Wei's go and runs under the single executor (M1-c).

Order (fixed): the rows are keyed by the OPB context, which hashes the allocator
sources (paired_nav_collection.allocator_runtime_source_identity) through the
allocator_source_equivalence.json certificate (both are guarded below). A source
change deployed after the warm start moves every later plan to a new context
and the warm rows are never read again (the nightly replay re-solves live days
under a new context, but it cannot rebuild warm days: they need the bundle's
fold-OOF scores). So, in the cutover release:
  1. merge and deploy every allocator-source change of the release (e.g. the
     dead-code deletions that touch recommendation_service.py), then re-pin;
  2. seal the R33 switch packet;
  3. dry-run this tool on the deployed commit; note `context_identity`;
  4. --write --deployed-sha <live sha> --expect-context <that context>
     [--ack-open-source-prs N,...], before the first post-cutover plan.
--write refuses while origin/main carries allocator-source changes the deployed
commit lacks, or while an open PR touches those sources and is not listed in
--ack-open-source-prs (listing one says it will not merge before the evidence
has rebuilt). A source deploy after step 4 needs steps 3-4 again (new go).

The nightly OPB replay job does the same without a packet once KV
`cutover_warm_start.enabled` is true (l4_opb_cutover_warm_start.auto_warm_start, run by
l4_opb_replay_dispatch.independent_replay): it reads the inputs from live state, warms
every new context (L3 re-pin or allocator-source deploy) and books each day through the
same book_warm_day step, so a day booked by both paths is the same rows (insert-or-verify).
This tool stays for the dry run (what would be booked, under which context) and a manual go.

--cutover-signal-date is the signal date of the first formal plan under the new L3, the
same date the nightly owner derives (l4_opb_cutover_warm_start.cutover_plan): a pre-cutover
day is warmed only when its hold's five sessions closed on or before it.

Usage:
  python tools/opb_cutover_warm_start.py --switch-packet packet.json --bundle bundle.json \
      --cutover-signal-date 2026-12-05 [--policy-config live_trading_config.json] [--days 20] \
      [--write --deployed-sha SHA --expect-context HEX]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'ml-controller'))


class DryRunLearning:
    """Reads go to prod; l4_opb_arm_replay_v2 writes land in memory and are read back from there."""

    def __init__(self, inner):
        self.inner, self.rows = inner, {}

    def query(self, sql, params):
        real = self.inner.query(sql, params)
        if 'FROM l4_opb_arm_replay_v2' not in sql:
            return real
        context, day = params[:2]
        extra = [r for k, r in self.rows.items() if k[:2] == (context, day)]
        return real + extra

    def batch_execute(self, statements):
        from services.l4_opb_arm_replay import COLUMNS_V2
        for _, values in statements:
            record = dict(zip(COLUMNS_V2, values))
            key = (record['context_identity'], record['signal_date'], record['arm_digest'], record['session_offset'])
            self.rows.setdefault(key, record)


# Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constant (not wired into live flow).
PG_OPB_WARM_START_SIGNAL_DATES_SQL = (
    "SELECT DISTINCT signal_date FROM paper.l4_portfolio_plans_v1 "
    "WHERE account_id = 1 AND activated = 1 AND signal_date <= $1 AND signal_date >= $2 "
    "ORDER BY signal_date DESC LIMIT $3"
)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--switch-packet', required=True, help='sealed r33_switch packet (JSON)')
    parser.add_argument('--bundle', required=True, help='the new sealed monthly bundle (JSON)')
    parser.add_argument('--cutover-signal-date', required=True,
                        help='signal date of the first formal plan under the new L3 (the nightly owner\'s '
                             'cutover); only holds whose five sessions closed on or before it are warmed')
    parser.add_argument('--days', type=int, default=None, help='default: KV cutover_warm_start.max_observations')
    parser.add_argument('--dates', default=None,
                        help='comma-separated YYYY-MM-DD signal dates to dry-run (dry-run only; never with --write)')
    parser.add_argument('--write', action='store_true')
    parser.add_argument('--deployed-sha', help='required with --write: the live controller commit')
    parser.add_argument('--expect-context', help='required with --write: context_identity printed by the dry run')
    parser.add_argument('--policy-config',
                        help='raw trading:config JSON to warm under instead of the packet\'s kv-config `after` '
                             '(OPB v3 activated by activate_l4_policy after the switch: pass the live raw value '
                             'read back after that step); its l4Distribution must be OPB v3')
    parser.add_argument('--ack-open-source-prs', default='',
                        help='comma-separated open PR numbers touching allocator sources that will not merge first')
    args = parser.parse_args(argv)
    if args.write:
        if args.dates:
            raise SystemExit('--dates is for dry-run inspection only and cannot be combined with --write')
        # The context hashes the allocator sources; rows written from any other
        # checkout land in a context the deployed controller never reads.
        import subprocess
        head = subprocess.run(['git', '-C', str(ROOT), 'rev-parse', 'HEAD'], capture_output=True, text=True).stdout.strip()
        dirty = subprocess.run(['git', '-C', str(ROOT), 'status', '--porcelain', '--untracked-files=no'],
                               capture_output=True, text=True).stdout.strip()
        if not args.deployed_sha or head != args.deployed_sha or dirty:
            raise SystemExit('--write needs a clean checkout at --deployed-sha (the live controller commit)')
        if not args.expect_context:
            raise SystemExit('--write needs --expect-context (the context_identity of the dry run)')
        source_batch_guard(ack_prs=args.ack_open_source_prs)
    from google.cloud import storage
    from services.d1_domain_client import client_proxy_for_domain
    from services.l4_opb_cutover_warm_start import admission_inputs, book_warm_day, load_warm_inputs
    from services.l4_opb_selection import context_identity, is_v3, validate_arms

    packet = json.loads(Path(args.switch_packet).read_text())
    bundle = json.loads(Path(args.bundle).read_text())
    policy_config = json.loads(Path(args.policy_config).read_text()) if args.policy_config else None
    after = warm_config(packet, policy_config, is_v3=is_v3)
    live = after['l4Distribution']
    # Extreme-vol skips are re-decided under the new L3's E* gate with the switched config.
    admission = admission_inputs(after)
    ensemble = packet['ensemble']
    validate_arms(live)
    context = context_identity(live, live['artifact']['l3_identity'])
    if args.write and context != args.expect_context:
        raise SystemExit(f'context_identity {context} != --expect-context: sources or policy moved since the dry run')
    days_wanted = args.days if args.days is not None else live['opb']['cutover_warm_start']['max_observations']
    clients = {name: client_proxy_for_domain(name) for name in ('paper', 'learning', 'market', 'ops')}
    if not args.write:
        clients['learning'] = DryRunLearning(clients['learning'])
    bucket = storage.Client().bucket(os.environ.get('GCS_BUCKET_NAME', 'stockvision-models'))
    inputs = load_warm_inputs(bundle, bucket=bucket, ops_query=clients['ops'].query)
    oof_days = inputs['oof_days']
    if args.dates:
        plans = [d.strip() for d in str(args.dates).split(',') if d.strip()]
        days_wanted = len(plans)
    else:
        plans = [str(r['signal_date']) for r in clients['paper'].query(
            'SELECT DISTINCT signal_date FROM l4_portfolio_plans_v1 WHERE account_id=1 AND activated=1 '
            'AND signal_date<=? AND signal_date>=? ORDER BY signal_date DESC LIMIT ?',
            [args.cutover_signal_date, oof_days[0], 4 * days_wanted])]
    report, booked = {}, 0
    for day in plans:
        if booked >= days_wanted:
            break
        try:
            # The same per-day step as the nightly owner (auto_warm_start): same rows for a day.
            report[day] = book_warm_day(live=live, day=day, cutover_signal_date=args.cutover_signal_date,
                                        inputs=inputs, ensemble=ensemble, clients=clients, admission=admission)
        except Exception as exc:  # report every day; never guess
            report[day] = {'status': 'failed', 'error': f'{type(exc).__name__}:{str(exc)[:200]}'}
        # A day booked by an earlier run (this tool or the nightly owner) counts: a rerun
        # does not reach further back than the first run did.
        if report[day].get('status') == 'already_materialized' or (
                report[day].get('status') == 'materialized' and 'missing_price' not in report[day]):
            booked += 1
    print(json.dumps({'write': args.write, 'context_identity': context, 'days_booked': booked, 'days': report,
                      'dry_run_rows': len(getattr(clients['learning'], 'rows', {}))}, indent=1, default=str))


def _raw_config(value, what):
    """A raw trading:config as the switch packet seals it (dict, r33_switch.prepare) or as JSON text."""
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict) or not isinstance(value.get('l4Distribution'), dict):
        raise SystemExit(f'{what} is not a raw trading:config with l4Distribution')
    return value


def warm_config(packet, policy_config=None, *, is_v3):
    """The raw trading:config the warm days are booked under.

    Default: the switch packet's kv-config `after` (r33_switch.prepare seals it as a dict).
    --policy-config: OPB v3 is activated by activate_l4_policy after the switch, so the packet's
    `after` still carries v2; the live raw value read back after that activation is passed instead.
    It must keep the packet's L3 (the warm rows are keyed by the switched L3's context)."""
    after = _raw_config(packet['writes']['kv-config']['after'], 'switch packet kv-config after')
    if policy_config is not None:
        config = _raw_config(policy_config, '--policy-config')
        switched = after['l4Distribution'].get('artifact', {}).get('l3_identity')
        if config['l4Distribution'].get('artifact', {}).get('l3_identity') != switched:
            raise SystemExit('--policy-config l3_identity differs from the switch packet: not the switched config')
        after = config
    if not is_v3(after['l4Distribution']):
        raise SystemExit('policy after the switch is not OPB v3' + (
            '' if policy_config is not None else ': activate OPB v3, then pass the live raw '
            'trading:config with --policy-config'))
    return after


# Release certificates that allocator_source_identity() reads besides the hashed sources:
# changing one moves the OPB context exactly like a source change does.
ALLOCATOR_IDENTITY_CERTIFICATES = ('allocator_source_equivalence.json',)


def allocator_source_paths():
    from services.paired_nav_collection import allocator_runtime_source_identity
    names = set(allocator_runtime_source_identity()) | set(ALLOCATOR_IDENTITY_CERTIFICATES)
    return sorted('ml-controller/services/' + name for name in names)


def source_batch_guard(*, ack_prs, run=None):
    """Refuse a warm start that a pending allocator-source change would orphan (see module doc)."""
    import subprocess
    run = run or (lambda cmd: subprocess.run(cmd, capture_output=True, text=True, check=True).stdout)
    paths = allocator_source_paths()
    run(['git', '-C', str(ROOT), 'fetch', '--quiet', 'origin', 'main'])
    pending = run(['git', '-C', str(ROOT), 'diff', '--name-only', 'HEAD', 'origin/main', '--', *paths]).split()
    if pending:
        raise SystemExit('allocator sources on origin/main differ from the deployed commit; deploy them, '
                         'then warm start: ' + ','.join(pending))
    prs = json.loads(run(['gh', 'pr', 'list', '--repo', 'AngusRepo/stock-analyzer', '--state', 'open',
                          '--limit', '500', '--json', 'number,files']))
    touching = sorted(pr['number'] for pr in prs if any(f['path'] in set(paths) for f in pr.get('files') or ()))
    acked = sorted(int(n) for n in str(ack_prs).split(',') if n.strip())
    if touching != acked:
        raise SystemExit(f'open PRs touching allocator sources {touching} != --ack-open-source-prs {acked}')
    return {'pending_on_main': [], 'open_source_prs': touching}


if __name__ == '__main__':
    main()
