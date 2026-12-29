#!/usr/bin/env python3
"""Single-command bit-for-bit parity verifier for Card #1038 PR 2 (OPB v3 shared day context).

Runs official `l4_opb_arm_replay.replay_day_v3()` on local read-only snapshots under both:
  1. Baseline unshared path (4 independent `l4_distribution_runtime.run()` calls per day)
  2. PR 2 shared-day-context path (`prepare_replay_day_context` + `shared_day_context` + `plan_only=True`)

Does NOT modify BLAS/OpenMP thread settings so Linux container verification exercises exact
runtime defaults. Output JSON contains ONLY parity verdicts, row counts, stage call counts,
timing, and runtime versions — NEVER stock symbols, weights, or monetary amounts.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timezone
from functools import lru_cache
import gzip
import json
import os
from pathlib import Path
import platform
import sqlite3
import sys
import time
import warnings

REPO_ROOT = Path(__file__).resolve().parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / 'ml-controller'
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

FIXED_NOW = datetime(2026, 12, 29, 15, 0, 0, tzinfo=timezone.utc)
COMPARE_COLUMNS = (
    'context_identity', 'signal_date', 'arm_digest', 'session_offset', 'arm_id', 'schema_version',
    'reward_semantic', 'row_kind', 'status', 'known_date', 'arm_piece', 'base_piece', 'market_piece',
    'arm_exposure', 'base_exposure', 'delta', 'effective_digest', 'weights_json', 'current_json',
    'score_source', 'snapshot_id', 'plan_id', 'replay_plan_id', 'consistency', 'payload_checksum',
)


class _SQLiteClient:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def query(self, sql: str, params=()):
        cur = self.conn.execute(sql, list(params))
        cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def batch_execute(self, statements):
        with self.conn:
            for sql, params in statements:
                self.conn.execute(sql, list(params))


def _build_market_db(prices_path: Path) -> _SQLiteClient:
    conn = sqlite3.connect(':memory:')
    conn.execute(
        'CREATE TABLE canonical_market_daily '
        '(stock_id TEXT, date TEXT, source TEXT, adj_open REAL, adj_close REAL)'
    )
    conn.execute('CREATE INDEX idx_cmd ON canonical_market_daily(stock_id, source, date)')
    doc = json.loads(gzip.decompress(prices_path.read_bytes()))
    with conn:
        conn.executemany(
            'INSERT INTO canonical_market_daily VALUES (?,?,?,?,?)',
            [(r['stock_id'], r['date'], r['source'], r['adj_open'], r['adj_close']) for r in doc['rows']],
        )
    return _SQLiteClient(conn)


def _build_learning_db(columns_v2: tuple[str, ...], verdict_columns: tuple[str, ...]) -> _SQLiteClient:
    conn = sqlite3.connect(':memory:')
    cols_v2 = ', '.join(f'{c} TEXT' for c in columns_v2)
    conn.execute(
        f'CREATE TABLE l4_opb_arm_replay_v2 ({cols_v2}, '
        'PRIMARY KEY(context_identity, signal_date, arm_digest, session_offset))'
    )
    cols_vd = ', '.join(f'{c} TEXT' for c in verdict_columns)
    conn.execute(
        f'CREATE TABLE l4_opb_arm_replay_verdicts_v1 ({cols_vd}, '
        'PRIMARY KEY(context_identity, signal_date))'
    )
    return _SQLiteClient(conn)


def _build_paper_db(cache_dir: Path, dates: list[str]) -> _SQLiteClient:
    from services.l4_opb_selection import decision_inputs_digest

    conn = sqlite3.connect(':memory:')
    conn.execute(
        'CREATE TABLE l4_portfolio_plans_v1 '
        '(account_id INTEGER, signal_date TEXT, activated INTEGER, plan_id TEXT, '
        'allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)'
    )
    for dt in dates:
        raw_doc = json.loads(gzip.decompress((cache_dir / f'{dt}.json.gz').read_bytes()))
        inp = raw_doc['inputs']
        inp_digest = decision_inputs_digest(
            inp['recommendations'], inp['l4Distribution'], inp['return_history'], inp.get('opb_reward_ledger')
        )
        plan_payload = {
            'execution_scope': 'paper',
            'l3_identity': inp['l4Distribution']['runtime']['l3_identity'],
            'opb': {'arm_id': 'base', 'decision_inputs_digest': inp_digest},
            'weights': {},
        }
        conn.execute(
            'INSERT INTO l4_portfolio_plans_v1 VALUES (1, ?, 1, ?, ?, ?, ?)',
            [dt, f'plan-{dt}', dt, f'{dt}T13:35:00+00:00', json.dumps(plan_payload)],
        )
    conn.commit()
    return _SQLiteClient(conn)


def _load_live_policy(cache_dir: Path, release_json: Path, template_date: str) -> dict:
    from services.l4_distribution_runtime import distribution_policy_identity

    sample_doc = json.loads(gzip.decompress((cache_dir / f'{template_date}.json.gz').read_bytes()))
    live = deepcopy(sample_doc['inputs']['l4Distribution'])
    live.pop('runtime', None)
    live['opb'] = json.loads(release_json.read_bytes())
    live['opb']['approved_policy_identity'] = distribution_policy_identity(live, live['artifact']['l3_identity'])
    return live


def verify_parity(*, cache_dir: Path, release_json: Path, dates: list[str], business_date: str) -> dict:
    prev_bucket = os.environ.get('GCS_BUCKET_NAME')
    if prev_bucket is None:
        os.environ['GCS_BUCKET_NAME'] = 'stockvision-models'

    import numpy as np
    import scipy
    import sklearn
    import threadpoolctl
    from services import (
        l4_allocation_contract,
        l4_dated_risk,
        l4_distribution_runtime,
        l4_execution_evidence,
        l4_opb_arm_replay,
        l4_position_constraints,
        l4_sealed_execution,
        l4_tabpack_weights as official_tp,
        paired_nav_journal,
    )

    tabpack_dir = cache_dir / 'tabpack'
    orig_tp_load = official_tp._load
    orig_read_snapshot = paired_nav_journal.read_snapshot

    @lru_cache(maxsize=8)
    def _local_tp(_bucket, path, sha, size):
        return official_tp.decode(
            (tabpack_dir / f'{sha}.npz').read_bytes(),
            {'path': path, 'sha256': sha, 'bytes': size},
        )

    def _local_read_snapshot(_query, snapshot_id: str):
        doc = json.loads(gzip.decompress((cache_dir / f'{snapshot_id}.json.gz').read_bytes()))
        inputs = doc['inputs']
        return {
            'manifest': {'frozen_at': f'{snapshot_id}T13:30:00+00:00'},
            'payload': {
                'content': {
                    'inputs': {
                        'recommendations': inputs['recommendations'],
                        'return_history': inputs['return_history'],
                        'alpha_policy': {'l4Distribution': inputs['l4Distribution']},
                        'opb_reward_ledger': inputs.get('opb_reward_ledger') or [],
                    },
                    'allocator_source_identity': {},
                }
            },
        }

    def _unshared_run(recommendations, policy, *, return_history, forced_arm):
        return l4_distribution_runtime.run(
            recommendations, policy, return_history=return_history, forced_arm=forced_arm
        )

    def _run_pass(use_shared: bool, market: _SQLiteClient, paper: _SQLiteClient, live: dict):
        counts: dict[str, int] = {}
        originals = []

        def hook(mod, attr, key):
            orig = getattr(mod, attr)
            originals.append((mod, attr, orig))

            def wrapped(*args, **kwargs):
                counts[key] = counts.get(key, 0) + 1
                return orig(*args, **kwargs)

            setattr(mod, attr, wrapped)

        hook(l4_distribution_runtime, 'predict', 'predict')
        hook(l4_dated_risk, 'estimate_risk', 'estimate_risk')
        hook(l4_allocation_contract, 'similarity_components', 'similarity_components')
        hook(l4_position_constraints, 'position_constraints', 'position_constraints')
        hook(l4_execution_evidence, 'measured_five_session_covariance', 'measured_5s_cov')
        hook(l4_sealed_execution, 'aligned_covariance', 'aligned_cov')
        hook(l4_allocation_contract, 'full_l3_attribution', 'full_l3_attribution')

        learning = _build_learning_db(l4_opb_arm_replay.COLUMNS_V2, l4_opb_arm_replay.VERDICT_COLUMNS)
        results = {}
        try:
            t0 = time.perf_counter()
            for dt in dates:
                receipt = l4_opb_arm_replay.replay_day_v3(
                    live=live,
                    signal_date=dt,
                    business_date=business_date,
                    paper=paper,
                    learning=learning,
                    market=market,
                    now=FIXED_NOW,
                    run=None if use_shared else _unshared_run,
                )
                rows = learning.query(
                    f"SELECT {','.join(COMPARE_COLUMNS)} FROM l4_opb_arm_replay_v2 "
                    'WHERE signal_date=? ORDER BY arm_digest,session_offset',
                    [dt],
                )
                results[dt] = {'receipt': receipt, 'rows': rows}
            wall_s = round(time.perf_counter() - t0, 3)
        finally:
            for mod, attr, orig in originals:
                setattr(mod, attr, orig)
        return results, wall_s, counts

    official_tp._load = _local_tp
    paired_nav_journal.read_snapshot = _local_read_snapshot
    try:
        market = _build_market_db(cache_dir / 'prices.json.gz')
        paper = _build_paper_db(cache_dir, dates)
        live = _load_live_policy(cache_dir, release_json, template_date=dates[-1])
        n_arms = len(live['opb']['arms'])
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', message='Unrecognized options detected.*mip_feasibility_tolerance')
            res_old, old_wall_s, counts_old = _run_pass(False, market, paper, live)
            res_new, new_wall_s, counts_new = _run_pass(True, market, paper, live)
    finally:
        official_tp._load = orig_tp_load
        paired_nav_journal.read_snapshot = orig_read_snapshot
        if prev_bucket is None:
            os.environ.pop('GCS_BUCKET_NAME', None)
        else:
            os.environ['GCS_BUCKET_NAME'] = prev_bucket

    per_day = []
    total_rows = 0
    total_mismatches = 0
    receipt_mismatches = 0
    for dt in dates:
        r0 = res_old[dt]['rows']
        r1 = res_new[dt]['rows']
        day_mismatches = abs(len(r0) - len(r1))
        for row0, row1 in zip(r0, r1):
            if row0 != row1:
                day_mismatches += 1
        rec_match = res_old[dt]['receipt'] == res_new[dt]['receipt']
        if not rec_match:
            receipt_mismatches += 1
        total_rows += len(r1)
        total_mismatches += day_mismatches
        per_day.append({
            'signal_date': dt,
            'rows': len(r1),
            'bit_identical': day_mismatches == 0 and rec_match,
            'mismatches': day_mismatches,
            'receipt_match': rec_match,
        })

    bit_identical = total_mismatches == 0 and receipt_mismatches == 0 and total_rows > 0
    speedup_x = round(old_wall_s / new_wall_s, 2) if new_wall_s > 0 else 0.0
    pct_faster = round((1.0 - new_wall_s / old_wall_s) * 100.0, 1) if old_wall_s > 0 else 0.0
    return {
        'verdict': 'IDENTICAL' if bit_identical else 'MISMATCH',
        'bit_identical': bit_identical,
        'days_checked': len(dates),
        'arms_per_day': n_arms,
        'rows_checked': total_rows,
        'mismatches': total_mismatches,
        'receipt_mismatches': receipt_mismatches,
        'per_day': per_day,
        'old_wall_s': old_wall_s,
        'new_wall_s': new_wall_s,
        'speedup_x': speedup_x,
        'pct_faster': pct_faster,
        'shared_stage_calls_old': counts_old,
        'shared_stage_calls_new': counts_new,
        'environment': {
            'platform': platform.platform(),
            'python': platform.python_version(),
            'numpy': np.__version__,
            'scipy': scipy.__version__,
            'scikit_learn': sklearn.__version__,
            'threadpoolctl': threadpoolctl.__version__,
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Verify bit-for-bit parity of Card #1038 OPB v3 shared day context.')
    parser.add_argument('--cache-dir', type=Path, required=True, help='Read-only snapshot cache directory.')
    parser.add_argument('--release-json', type=Path, required=True, help='Path to opb-v3-release.json.')
    parser.add_argument('--dates', default='2026-11-05,2026-11-10,2026-11-16', help='Comma-separated signal dates.')
    parser.add_argument('--business-date', default='2026-12-29', help='Business date after hold windows.')
    args = parser.parse_args(argv)
    dates = [d.strip() for d in args.dates.split(',') if d.strip()]
    if not dates:
        raise SystemExit('at least one date is required')
    report = verify_parity(
        cache_dir=args.cache_dir,
        release_json=args.release_json,
        dates=dates,
        business_date=args.business_date,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report['bit_identical'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
