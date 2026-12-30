#!/usr/bin/env python3
"""Single-command bit-for-bit parity verifier for Card #1038 PR 2 (OPB v3 shared day context).

Runs official `l4_opb_arm_replay.replay_day_v3()` on local read-only snapshots under both:
  1. Baseline unshared path (4 independent `l4_distribution_runtime.run()` calls per day)
  2. PR 2 shared-day-context path (`prepare_replay_day_context` + `shared_day_context` + `plan_only=True`)

Uses pure-Python in-memory domain stubs (zero SQL queries, zero DB writes) and does NOT
modify BLAS/OpenMP thread settings so Linux container verification exercises exact runtime
defaults. Output JSON contains ONLY parity verdicts, row counts, stage call counts, timing,
and runtime versions — NEVER stock symbols, weights, or monetary amounts.
"""
from __future__ import annotations

import argparse
from bisect import bisect_right
from copy import deepcopy
from datetime import datetime, timezone
from functools import lru_cache
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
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


class _MarketStub:
    """In-memory market price reader matching `replay_day_v3` and `load_session_prices`."""

    def __init__(self, prices_path: Path):
        doc = json.loads(gzip.decompress(prices_path.read_bytes()))
        self._calendar_by_proxy: dict[str, list[str]] = {}
        self._rows_by_symbol: dict[str, list[dict]] = {}
        cal_sets: dict[str, set[str]] = {}
        for row in doc['rows']:
            sym = str(row['stock_id'])
            day = str(row['date'])[:10]
            src = str(row['source'])
            entry = {
                'stock_id': sym,
                'date': day,
                'source': src,
                'adj_open': row.get('adj_open'),
                'adj_close': row.get('adj_close'),
            }
            self._rows_by_symbol.setdefault(sym, []).append(entry)
            if src == 'finlab.price':
                cal_sets.setdefault(sym, set()).add(day)
        for sym, days in cal_sets.items():
            self._calendar_by_proxy[sym] = sorted(days)

    def query(self, sql: str, params=()):
        params = list(params)
        if 'ORDER BY date LIMIT' in sql:
            proxy, after_date, limit = str(params[0]), str(params[1]), int(params[2])
            days = self._calendar_by_proxy.get(proxy) or []
            idx = bisect_right(days, after_date)
            return [{'date': d} for d in days[idx:idx + limit]]
        symbols = [str(s) for s in params[:-2]]
        start_d, end_d = str(params[-2]), str(params[-1])
        out = []
        for sym in symbols:
            for row in self._rows_by_symbol.get(sym, ()):
                if start_d <= row['date'] <= end_d and row['source'] in ('finlab.price', 'finlab.rotc_price'):
                    out.append(row)
        return out


class _PaperStub:
    """In-memory formal-plan reader for local snapshot dates."""

    def __init__(self, cache_dir: Path, dates: list[str]):
        from services.l4_opb_selection import decision_inputs_digest

        self._plans: dict[str, list[dict]] = {}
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
            self._plans[dt] = [{
                'plan_id': f'plan-{dt}',
                'allocation_snapshot_id': dt,
                'created_at': f'{dt}T13:35:00+00:00',
                'payload_json': json.dumps(plan_payload),
            }]

    def query(self, _sql: str, params=()):
        signal_date = str(list(params)[0])
        return list(self._plans.get(signal_date, ()))


class _LearningStub:
    """In-memory OPB v3 ledger/verdict store matching `_insert_v2` and `_record_verdict`."""

    def __init__(self, columns_v2: tuple[str, ...], verdict_columns: tuple[str, ...]):
        self._columns_v2 = columns_v2
        self._verdict_columns = verdict_columns
        self._v2_rows: dict[tuple[str, str, str, int], dict] = {}
        self._verdicts: dict[tuple[str, str], dict] = {}

    def query(self, sql: str, params=()):
        params = list(params)
        ctx, signal_date = str(params[0]), str(params[1])
        if 'l4_opb_arm_replay_verdicts_v1' in sql:
            row = self._verdicts.get((ctx, signal_date))
            return [dict(row)] if row is not None else []
        return [
            dict(row)
            for (c, d, _, _), row in self._v2_rows.items()
            if c == ctx and d == signal_date
        ]

    def batch_execute(self, statements):
        for sql, values in statements:
            if 'l4_opb_arm_replay_verdicts_v1' in sql:
                rec = dict(zip(self._verdict_columns, values))
                self._verdicts.setdefault((str(rec['context_identity']), str(rec['signal_date'])), rec)
            else:
                rec = dict(zip(self._columns_v2, values))
                key = (
                    str(rec['context_identity']),
                    str(rec['signal_date']),
                    str(rec['arm_digest']),
                    int(rec['session_offset']),
                )
                self._v2_rows.setdefault(key, rec)

    def rows_for_day(self, signal_date: str) -> list[dict]:
        matched = [
            {c: row[c] for c in COMPARE_COLUMNS}
            for (_, d, _, _), row in self._v2_rows.items()
            if d == signal_date
        ]
        matched.sort(key=lambda r: (str(r['arm_digest']), int(r['session_offset'])))
        return matched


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

    def _run_pass(use_shared: bool, market: _MarketStub, paper: _PaperStub, live_by_date: dict[str, dict]):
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

        learning = _LearningStub(l4_opb_arm_replay.COLUMNS_V2, l4_opb_arm_replay.VERDICT_COLUMNS)
        results = {}
        try:
            t0 = time.perf_counter()
            for dt in dates:
                receipt = l4_opb_arm_replay.replay_day_v3(
                    live=live_by_date[dt],
                    signal_date=dt,
                    business_date=business_date,
                    paper=paper,
                    learning=learning,
                    market=market,
                    now=FIXED_NOW,
                    run=None if use_shared else _unshared_run,
                )
                results[dt] = {'receipt': receipt, 'rows': learning.rows_for_day(dt)}
            wall_s = round(time.perf_counter() - t0, 3)
        finally:
            for mod, attr, orig in originals:
                setattr(mod, attr, orig)
        return results, wall_s, counts

    def _verify_formal_daily_parity() -> dict:
        mismatches = 0
        for dt in dates:
            doc = json.loads(gzip.decompress((cache_dir / f'{dt}.json.gz').read_bytes()))
            inp = doc['inputs']
            recs = inp['recommendations']
            frozen_policy = inp['l4Distribution']
            history = inp['return_history']
            ledger = inp.get('opb_reward_ledger') or []
            out_a = l4_distribution_runtime.run(
                deepcopy(recs), deepcopy(frozen_policy), return_history=history, reward_ledger=ledger, forced_arm=None
            )
            out_b = l4_distribution_runtime.run(
                deepcopy(recs), deepcopy(frozen_policy), return_history=history, reward_ledger=ledger, forced_arm=None
            )
            digest_a = hashlib.sha256(
                json.dumps(out_a, sort_keys=True, separators=(',', ':')).encode('utf-8')
            ).hexdigest()
            digest_b = hashlib.sha256(
                json.dumps(out_b, sort_keys=True, separators=(',', ':')).encode('utf-8')
            ).hexdigest()
            if not out_a or digest_a != digest_b:
                mismatches += 1
        return {
            'days_checked': len(dates),
            'bit_identical': mismatches == 0 and len(dates) > 0,
            'mismatches': mismatches,
        }

    official_tp._load = _local_tp
    paired_nav_journal.read_snapshot = _local_read_snapshot
    try:
        market = _MarketStub(cache_dir / 'prices.json.gz')
        paper = _PaperStub(cache_dir, dates)
        live_by_date = {dt: _load_live_policy(cache_dir, release_json, template_date=dt) for dt in dates}
        n_arms = len(live_by_date[dates[0]]['opb']['arms'])
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', message='Unrecognized options detected.*mip_feasibility_tolerance')
            res_old, old_wall_s, counts_old = _run_pass(False, market, paper, live_by_date)
            res_new, new_wall_s, counts_new = _run_pass(True, market, paper, live_by_date)
            formal_daily_parity = _verify_formal_daily_parity()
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
        day_ok = day_mismatches == 0 and rec_match and len(r1) > 0
        per_day.append({
            'signal_date': dt,
            'status': res_new[dt]['receipt'].get('status'),
            'rows': len(r1),
            'bit_identical': day_ok,
            'mismatches': day_mismatches,
            'receipt_match': rec_match,
        })

    bit_identical = (
        all(d['bit_identical'] for d in per_day)
        and total_mismatches == 0
        and receipt_mismatches == 0
        and total_rows > 0
        and formal_daily_parity['bit_identical']
    )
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
        'formal_daily_parity': formal_daily_parity,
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
    parser.add_argument(
        '--dates',
        default='2026-11-05,2026-11-10,2026-11-16,2026-11-24,2026-11-26',
        help='Comma-separated signal dates.',
    )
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
