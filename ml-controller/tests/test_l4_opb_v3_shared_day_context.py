"""Card #1038 PR 2: shared read-only day context across OPB replay arms.

Verifies bit-for-bit output identity (weights, plan_id, effective_digest,
payload_checksum, receipts) across 3 trading days x 4 arms (including
max_cluster_weight, sector_concentration_cap, and beta_exposure_floor arm
overrides), 1x/day invocation counts, input immutability, fail-closed guards,
and zero BLAS/OpenMP thread-pool side effects. Zero real stock symbols.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import sqlite3

import numpy as np
import pytest

from services import (
    l4_allocation_contract,
    l4_dated_risk,
    l4_distribution as dist,
    l4_distribution_runtime as runtime_mod,
    l4_execution_evidence,
    l4_opb_arm_replay as replay,
    l4_position_constraints,
    l4_sealed_execution,
    paired_nav_journal,
)
from services.l4_distribution_lifecycle import ACCEPTANCE_CHECKS, prepare_paper_release
from services.l4_distribution_runtime import distribution_policy_identity, prepare_replay_day_context, run
from services.l4_opb_selection import MARKET_PROXY_DEFAULT, OPB_SCHEMA_V3, POLICY_SCHEMA, REWARD_EXPOSURE_NORMALIZED, decision_inputs_digest
from test_l4_distribution import constant_model

IDENTITY = {
    'schema_version': 'paired-nav-formal-ml-baseline-v1',
    'artifact_id': 'native-shared-ctx',
    'cohort_id': 'cohort-shared-ctx',
    'payload_checksum': '1' * 64,
    'base_artifact_set_checksum': '2' * 64,
}
PROXY = MARKET_PROXY_DEFAULT
SYN_SYMBOLS = ('SYN_A', 'SYN_B', 'SYN_C', 'SYN_D', 'SYN_E', 'SYN_F')
SECTORS = {'SYN_A': 'TECH', 'SYN_B': 'TECH', 'SYN_C': 'FIN', 'SYN_D': 'FIN', 'SYN_E': 'IND', 'SYN_F': 'IND'}
SIGNAL_DAYS = ('2026-10-01', '2026-10-02', '2026-10-05')
CALENDAR = [
    '2026-10-01', '2026-10-02', '2026-10-05', '2026-10-06', '2026-10-07',
    '2026-10-08', '2026-10-09', '2026-10-12', '2026-10-13', '2026-10-14',
]
FIXED_NOW = datetime(2026, 12, 29, 15, 0, 0, tzinfo=timezone.utc)


def _prediction(rank: float) -> dict:
    return {
        'rank_scores': {name: rank for name in dist.MODELS},
        'model_score_lineage': {'raw_scores': {name: rank for name in dist.MODELS}},
        'ensemble_v2': {
            'artifact_id': IDENTITY['artifact_id'],
            'cohort_id': IDENTITY['cohort_id'],
            'artifact_checksum': IDENTITY['payload_checksum'],
            'base_artifact_set_checksum': IDENTITY['base_artifact_set_checksum'],
            'avg_rank': rank,
            'probability_positive_net_return': rank,
            'avg_rank_semantic': 'compatibility_alias_probability_positive_net_return',
            'lineage_status': 'complete',
            'validation': {'decision': 'PASS'},
            'signal': 'HOLD',
            'target_semantic_version': 'next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4',
            'forecast_horizon_bars': 5,
            'forecast_return_5bar_source': 'active8_ensemble_expected_net_return',
            'forecast_return_5bar_owner': 'active8_ensemble_artifact',
            'forecast_return_5bar': 0.01 + 0.02 * rank,
            'ml_expected_net_return': 0.01 + 0.02 * rank,
        },
    }


def _bundle() -> dict:
    model = constant_model()
    model['heads']['gain']['intercept'] = 0.09
    model['heads']['loss']['intercept'] = 0.015
    candidate = {
        'schema_version': dist.SCHEMA,
        'feature_schema': dist.FEATURE_SCHEMA,
        'label_schema': dist.LABEL_SCHEMA,
        'horizon_sessions': 5,
        'l3_identity': IDENTITY,
        'model': model,
        'model_checksum': dist.digest(model),
        'training_label_known_max': '2026-08-01',
    }
    receipt = {
        'schema_version': 'l4-paper-acceptance-v1',
        'model_checksum': candidate['model_checksum'],
        'l3_identity_checksum': dist.digest(IDENTITY),
        'feature_schema': dist.FEATURE_SCHEMA,
        'checks': dict.fromkeys(ACCEPTANCE_CHECKS, True),
        'source_evidence_checksum': 'c' * 64,
        'paired_account_comparison': __import__('l4_comparison_fixture').comparison(candidate),
    }
    return prepare_paper_release(candidate, receipt, signal_date='2026-10-01')


def _dated_return_history(signal_date: str, seed: int) -> dict:
    from datetime import date as _date, timedelta

    rng = np.random.default_rng(seed)
    n_days = 65
    end = _date.fromisoformat(signal_date)
    dates = []
    cur = end
    while len(dates) < n_days:
        if cur.weekday() < 5:
            dates.append(cur.isoformat())
        cur -= timedelta(days=1)
    dates.reverse()
    market_r = rng.normal(0.0005, 0.01, size=n_days)
    payloads = []
    m_prices = 100.0 * np.cumprod(1.0 + market_r)
    payloads.append({'symbol': PROXY, 'prices': [{'date': d, 'adj_close': round(float(p), 4)} for d, p in zip(dates, m_prices)]})
    for idx, sym in enumerate(SYN_SYMBOLS):
        beta = 0.8 + 0.1 * idx
        idio = rng.normal(0.0003 * (idx + 1), 0.012, size=n_days)
        prices = (50.0 + 10.0 * idx) * np.cumprod(1.0 + beta * market_r + idio)
        payloads.append({'symbol': sym, 'prices': [{'date': d, 'adj_close': round(float(p), 4)} for d, p in zip(dates, prices)]})
    return l4_dated_risk.build_dated_risk(payloads, signal_date=signal_date, lookback=60)


def _live_policy(with_beta_arm: bool = True) -> dict:
    arms = [
        {'id': 'base'},
        {'id': 'risk_tilt', 'risk_aversion': 3.5, 'max_cluster_weight': 0.45},
        {'id': 'ridge', 'l2_penalty': 0.08, 'sector_concentration_cap': 0.35, 'turnover_penalty': 0.01},
        {'id': 'beta_tilt', 'risk_aversion': 1.5, **({'beta_exposure_floor': 0.4} if with_beta_arm else {'l2_penalty': 0.02})},
    ]
    live = {
        'policy_schema': POLICY_SCHEMA,
        'scope': 'paper',
        'artifact': _bundle(),
        'constraints': {
            'risk_aversion': 2.0,
            'alpha_strength': 1.0,
            'turnover_penalty': 0.0,
            'l2_penalty': 0.0,
            'max_cluster_weight': 0.6,
            'sector_concentration_cap': 0.55,
            'covariance_horizon_sessions': 5,
            'return_history_lookback_sessions': 60,
            'beta_window_sessions': 40,
            'cost_objective': 'entry_round_trip_v1',
        },
        'sealedExecution': {
            'schema_version': 'l4-sealed-execution-v1',
            'rotation_mode': 'selected_ready_or_filled',
            'expiry': 'retain_until_next_seal',
            'require_matched_risk_horizon': True,
            'minimum_covariance_windows': 6,
        },
        'opb': {
            'schema_version': OPB_SCHEMA_V3,
            'enabled': True,
            'reward': REWARD_EXPOSURE_NORMALIZED,
            'market_proxy': PROXY,
            'reward_window_observations': 20,
            'reward_half_life_observations': 10.0,
            'family_error_rate': 0.05,
            'hac_lag_sessions': 4,
            'critical_value_simulations': 1000,
            'min_exposure_ratio': 0.5,
            'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
            'cutover_warm_start': {'enabled': False, 'max_observations': 0},
            'arms': arms,
        },
    }
    live['opb']['approved_policy_identity'] = distribution_policy_identity(live, IDENTITY)
    return live


def _day_snapshot(live: dict, signal_date: str, seed: int) -> tuple[dict, dict, list[dict]]:
    from services.recommendation_service import _rescale_score, calculate_ml_score

    ranks = {sym: round(0.45 + 0.08 * ((i + seed) % len(SYN_SYMBOLS)), 4) for i, sym in enumerate(SYN_SYMBOLS)}
    preds = {sym: _prediction(ranks[sym]) for sym in SYN_SYMBOLS}
    recs = [
        {
            'symbol': sym,
            'signal': 'BUY',
            'confidence': ranks[sym],
            'sector': SECTORS[sym],
            'eligible_for_pending_buy': 1 if sym != 'SYN_F' else 0,
            'turnover_pressure': 0.02 * (i + 1),
            'score_components': {'components': {'mlEdge': _rescale_score(calculate_ml_score(preds[sym]['ensemble_v2'], preds[sym]), 30, 25)}},
        }
        for i, sym in enumerate(SYN_SYMBOLS)
    ]
    history = _dated_return_history(signal_date, seed=seed)
    runtime = {
        'signal_date': signal_date,
        'l3_identity': deepcopy(IDENTITY),
        'predictions': preds,
        'account': {
            'schema_version': 'l4-account-context-v1',
            'account_id': 1,
            'signal_date': signal_date,
            'active_plan_id': None,
            'observed_at': f'{signal_date}T13:00:00+00:00',
            'nav': 1_000_000.0,
            'available_cash': 900_000.0,
            'complete': True,
            'holdings': [{'symbol': 'SYN_A', 'market_value': 100_000.0, 'sector': 'TECH'}],
            'forbidden_buys': ['SYN_E'],
            'forbidden_buy_reasons': {'SYN_E': 'post_exit_cooldown'},
            'risk_limits': {
                'exposure_cap': 0.8,
                'name_cap': 0.35,
                'max_positions': 4,
                'min_trade_value': 30_000.0,
                'max_per_sector': 2,
                'correlation_threshold': 0.95,
                'correlation_window': 40,
                'min_correlation_overlap': 20,
            },
            'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        },
    }
    frozen_policy = {**deepcopy(live), 'runtime': runtime}
    saved = {
        'manifest': {'frozen_at': f'{signal_date}T13:30:00+00:00'},
        'payload': {
            'content': {
                'inputs': {
                    'recommendations': recs,
                    'return_history': history,
                    'alpha_policy': {'l4Distribution': frozen_policy},
                    'opb_reward_ledger': [],
                },
                'allocator_source_identity': {},
            }
        },
    }
    return saved, frozen_policy, recs


class _SqliteDB:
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


def _make_dbs(live: dict, snapshots: dict[str, dict]):
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, adj_open REAL, adj_close REAL)')
    price_rows = []
    for i, day in enumerate(CALENDAR):
        price_rows.append((PROXY, day, 'finlab.price', 100.0 + i, 100.5 + i))
        for j, sym in enumerate(SYN_SYMBOLS):
            base = 50.0 + 10.0 * j + 0.4 * i * (1 if j % 2 == 0 else -0.5)
            price_rows.append((sym, day, 'finlab.price', base, base + 0.3))
    market_conn.executemany('INSERT INTO canonical_market_daily VALUES (?,?,?,?,?)', price_rows)
    market_conn.commit()

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute(
        'CREATE TABLE l4_portfolio_plans_v1 '
        '(account_id INTEGER, signal_date TEXT, activated INTEGER, plan_id TEXT, '
        'allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)'
    )
    for dt, saved in snapshots.items():
        inp = saved['payload']['content']['inputs']
        inp_digest = decision_inputs_digest(
            inp['recommendations'], inp['alpha_policy']['l4Distribution'], inp['return_history'], inp['opb_reward_ledger']
        )
        payload = {'execution_scope': 'paper', 'l3_identity': IDENTITY, 'opb': {'arm_id': 'base', 'decision_inputs_digest': inp_digest}, 'weights': {}}
        paper_conn.execute(
            'INSERT INTO l4_portfolio_plans_v1 VALUES (1, ?, 1, ?, ?, ?, ?)',
            [dt, f'plan-{dt}', dt, f'{dt}T13:35:00+00:00', json.dumps(payload)],
        )
    paper_conn.commit()

    def make_learning():
        conn = sqlite3.connect(':memory:')
        cols_v2 = ', '.join(f'{c} TEXT' for c in replay.COLUMNS_V2)
        conn.execute(f'CREATE TABLE l4_opb_arm_replay_v2 ({cols_v2}, PRIMARY KEY(context_identity, signal_date, arm_digest, session_offset))')
        cols_vd = ', '.join(f'{c} TEXT' for c in replay.VERDICT_COLUMNS)
        conn.execute(f'CREATE TABLE l4_opb_arm_replay_verdicts_v1 ({cols_vd}, PRIMARY KEY(context_identity, signal_date))')
        return _SqliteDB(conn)

    return _SqliteDB(market_conn), _SqliteDB(paper_conn), make_learning


def test_shared_day_context_bit_for_bit_identical_across_3_days_x_4_arms_and_all_v3_overrides(monkeypatch):
    live = _live_policy(with_beta_arm=True)
    snapshots = {dt: _day_snapshot(live, dt, seed=100 + i)[0] for i, dt in enumerate(SIGNAL_DAYS)}
    snapshots_before = hashlib.sha256(json.dumps(snapshots, sort_keys=True).encode()).hexdigest()
    live_before = hashlib.sha256(json.dumps(live, sort_keys=True).encode()).hexdigest()
    market, paper, make_learning = _make_dbs(live, snapshots)
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, sid: snapshots[sid])

    def _unshared_run(recommendations, policy, *, return_history, forced_arm):
        return run(recommendations, policy, return_history=return_history, forced_arm=forced_arm)

    def _run_all(use_shared: bool):
        counts: dict[str, int] = {}
        with monkeypatch.context() as mp:
            def wrap(mod, attr, key):
                orig = getattr(mod, attr)

                def wrapped(*args, **kwargs):
                    counts[key] = counts.get(key, 0) + 1
                    return orig(*args, **kwargs)

                mp.setattr(mod, attr, wrapped)

            wrap(runtime_mod, 'predict', 'predict')
            wrap(l4_dated_risk, 'estimate_risk', 'estimate_risk')
            wrap(l4_dated_risk, 'estimate_beta', 'estimate_beta')
            wrap(l4_allocation_contract, 'similarity_components', 'similarity_components')
            wrap(l4_position_constraints, 'position_constraints', 'position_constraints')
            wrap(l4_execution_evidence, 'measured_five_session_covariance', 'measured_5s_cov')
            wrap(l4_sealed_execution, 'aligned_covariance', 'aligned_cov')
            wrap(l4_allocation_contract, 'full_l3_attribution', 'full_l3_attribution')

            learning = make_learning()
            receipts = {}
            for dt in SIGNAL_DAYS:
                receipts[dt] = replay.replay_day_v3(
                    live=live, signal_date=dt, business_date='2026-10-20',
                    paper=paper, learning=learning, market=market, now=FIXED_NOW,
                    run=None if use_shared else _unshared_run,
                )
            rows = learning.query(
                'SELECT * FROM l4_opb_arm_replay_v2 ORDER BY signal_date, arm_digest, session_offset', []
            )
            return receipts, rows, counts

    old_receipts, old_rows, old_counts = _run_all(False)
    new_receipts, new_rows, new_counts = _run_all(True)

    assert len(old_rows) == len(new_rows) == 3 * 4 * 5
    assert old_receipts == new_receipts
    assert old_rows == new_rows
    # Each day runs shared stages 1x instead of 4x
    for key in ('predict', 'estimate_risk', 'similarity_components', 'position_constraints',
                'measured_5s_cov', 'aligned_cov', 'full_l3_attribution'):
        assert old_counts[key] == 12, (key, old_counts[key])
        assert new_counts[key] == 3, (key, new_counts[key])
    # Only the beta_tilt arm declares beta_exposure_floor (1x/day in both)
    assert new_counts['estimate_beta'] == 3
    # Inputs never mutated by shared read-only replay path
    assert hashlib.sha256(json.dumps(snapshots, sort_keys=True).encode()).hexdigest() == snapshots_before
    assert hashlib.sha256(json.dumps(live, sort_keys=True).encode()).hexdigest() == live_before


def test_shared_day_context_caches_beta_across_multiple_beta_arms(monkeypatch):
    live = _live_policy(with_beta_arm=True)
    live['opb']['arms'][1] = {'id': 'risk_tilt', 'risk_aversion': 3.5, 'beta_exposure_floor': 0.35}
    live['opb']['approved_policy_identity'] = distribution_policy_identity(live, IDENTITY)
    saved, _, _ = _day_snapshot(live, '2026-10-01', seed=201)
    market, paper, make_learning = _make_dbs(live, {'2026-10-01': saved})
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, _sid: saved)

    beta_calls = []
    orig_beta = l4_dated_risk.estimate_beta
    monkeypatch.setattr(l4_dated_risk, 'estimate_beta', lambda *a, **kw: beta_calls.append(1) or orig_beta(*a, **kw))

    learning_new = make_learning()
    rec_new = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_new, market=market, now=FIXED_NOW,
    )
    assert len(beta_calls) == 1

    learning_old = make_learning()
    rec_old = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_old, market=market, now=FIXED_NOW,
        run=lambda recs, pol, *, return_history, forced_arm: run(recs, pol, return_history=return_history, forced_arm=forced_arm),
    )
    assert rec_new == rec_old
    assert learning_new.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', []) == \
        learning_old.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', [])


def test_shared_day_context_guards_immutability_and_threadpool_unchanged():
    from threadpoolctl import threadpool_info

    live = _live_policy(with_beta_arm=False)
    saved, frozen_policy, recs = _day_snapshot(live, '2026-10-01', seed=301)
    history = saved['payload']['content']['inputs']['return_history']
    policy = {**live, 'runtime': frozen_policy['runtime']}

    threads_before = [(x['internal_api'], x['num_threads']) for x in threadpool_info()]
    ctx = prepare_replay_day_context(recs, policy, return_history=history)
    # Shared arrays must be read-only
    for key in ('covariance', 'trade_uncertainty', 'buy_extra', 'sell_extra'):
        assert ctx[key].flags.writeable is False
        with pytest.raises(ValueError):
            ctx[key][0] = 0.0

    # Formal path (forced_arm=None) must reject shared_day_context and plan_only
    with pytest.raises(ValueError, match='shared_context_not_admitted'):
        run(recs, policy, return_history=history, shared_day_context=ctx)
    with pytest.raises(ValueError, match='plan_only_not_admitted'):
        run(recs, policy, return_history=history, plan_only=True)
    with pytest.raises(ValueError, match='shared_context_mismatch'):
        run(recs[:-1], policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)
    altered_policy = deepcopy(policy)
    altered_policy['constraints']['risk_aversion'] = 9.0
    with pytest.raises(ValueError, match='shared_context_mismatch'):
        run(recs, altered_policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)

    # Full annotated output (plan_only=False) with shared_day_context equals baseline run()
    out_shared = run(recs, policy, return_history=history, forced_arm='ridge', shared_day_context=ctx, plan_only=False)
    out_base = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='ridge')
    assert out_shared == out_base

    # plan_only=True produces identical _l4_portfolio_plan
    out_plan_only = run(recs, policy, return_history=history, forced_arm='ridge', shared_day_context=ctx, plan_only=True)
    assert out_plan_only[0]['_l4_portfolio_plan'] == out_base[0]['_l4_portfolio_plan']

    # Threadpool limits are never modified by PR 2
    threads_after = [(x['internal_api'], x['num_threads']) for x in threadpool_info()]
    assert threads_before == threads_after


def test_monkeypatched_runtime_run_falls_back_without_shared_context(monkeypatch):
    live = _live_policy(with_beta_arm=False)
    saved, _, _ = _day_snapshot(live, '2026-10-01', seed=401)
    market, paper, make_learning = _make_dbs(live, {'2026-10-01': saved})
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, _sid: saved)

    seen_arms = []

    def stub_run(recommendations, policy, *, return_history, forced_arm):
        seen_arms.append(forced_arm)
        return [{
            '_l4_portfolio_plan': {
                'plan_id': f'stub-{forced_arm}',
                'weights': {'SYN_A': 0.2},
                'targets': {'SYN_A': {'current_weight': 0.1}},
                'opb': {'arm_id': forced_arm, 'effective_digest': f'eff-{forced_arm}', 'arm_inert': False},
            }
        }]

    monkeypatch.setattr(runtime_mod, 'run', stub_run)
    learning = make_learning()
    receipt = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning, market=market, now=FIXED_NOW,
    )
    assert receipt['status'] == 'materialized'
    assert seen_arms == ['base', 'risk_tilt', 'ridge', 'beta_tilt']


def test_shared_day_context_preserves_challenger_solve_failed_handling(monkeypatch):
    live = _live_policy(with_beta_arm=False)
    saved, _, _ = _day_snapshot(live, '2026-10-01', seed=501)
    market, paper, make_learning = _make_dbs(live, {'2026-10-01': saved})
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, _sid: saved)

    orig_allocate = runtime_mod.allocate
    call_idx = {'n': 0}

    def flaky_allocate(*args, **kwargs):
        call_idx['n'] += 1
        # Second arm (risk_tilt) fails certification; base and other arms succeed.
        if call_idx['n'] == 2:
            raise ValueError('l4_portfolio_optimality_not_certified')
        return orig_allocate(*args, **kwargs)

    monkeypatch.setattr(runtime_mod, 'allocate', flaky_allocate)
    learning_new = make_learning()
    rec_new = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_new, market=market, now=FIXED_NOW,
    )

    call_idx['n'] = 0
    learning_old = make_learning()
    rec_old = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_old, market=market, now=FIXED_NOW,
        run=lambda recs, pol, *, return_history, forced_arm: run(recs, pol, return_history=return_history, forced_arm=forced_arm),
    )
    assert rec_new == rec_old
    assert rec_new['solve_failed'] == {'risk_tilt': 'l4_portfolio_optimality_not_certified'}
    assert learning_new.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', []) == \
        learning_old.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', [])


def test_b2_six_stage_timing_logs_emit_all_fields_without_symbols_weights_or_amounts(monkeypatch, caplog):
    import logging

    live = _live_policy(with_beta_arm=False)
    snapshots = {dt: _day_snapshot(live, dt, seed=600 + i)[0] for i, dt in enumerate(SIGNAL_DAYS[:2])}
    market, paper, make_learning = _make_dbs(live, snapshots)
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, sid: snapshots[sid])

    learning = make_learning()
    config = {'l4Distribution': live}
    with caplog.at_level(logging.INFO, logger='services.l4_opb_replay_timing'):
        out = replay.attach_daily_replay(
            config, '2026-10-20', clients={'paper': paper, 'learning': learning, 'market': market}
        )
    assert out['status'] == 'ok'
    day_logs = [
        json.loads(rec.getMessage().split('[L4 OPB replay timing] ', 1)[1])
        for rec in caplog.records
        if rec.getMessage().startswith('[L4 OPB replay timing] ')
    ]
    summary_logs = [
        json.loads(rec.getMessage().split('[L4 OPB replay summary] ', 1)[1])
        for rec in caplog.records
        if rec.getMessage().startswith('[L4 OPB replay summary] ')
    ]
    assert len(day_logs) == 2
    assert len(summary_logs) == 1

    expected_day_keys = {
        'signal_date', 'status', 'rows_written', 'sessions', 'n_arms', 'n_recs',
        'snapshot_gz_bytes', 'openblas_num_threads',
        'read_plan_ms', 'read_snapshot_d1_ms', 'read_snapshot_gcs_ms', 'read_snapshot_parse_ms',
        'input_digest_ms', 'read_prices_ms', 'build_model_ms', 'highs_milp_ms', 'milp_calls',
        'post_calc_ms', 'write_insert_v2_ms',
        'day_wall_ms', 'day_cpu_ms', 'peak_rss_mb',
    }
    for payload in day_logs:
        assert set(payload) == expected_day_keys
        assert payload['status'] == 'materialized'
        assert payload['rows_written'] == 20
        assert payload['sessions'] == 5
        assert payload['n_arms'] == 4
        assert payload['n_recs'] == len(SYN_SYMBOLS)
        assert payload['milp_calls'] >= 4
        assert payload['build_model_ms'] >= 0.0
        assert payload['highs_milp_ms'] >= 0.0
        assert payload['post_calc_ms'] >= 0.0
        assert payload['day_wall_ms'] > 0.0
        assert payload['peak_rss_mb'] > 0.0
        raw_text = json.dumps(payload)
        for forbidden_token in (*SYN_SYMBOLS, 'weights', 'nav', 'available_cash', 'market_value'):
            assert forbidden_token not in raw_text

    summary = summary_logs[0]
    assert set(summary) == {'run_wall_ms', 'days_solved', 'days_cached', 'days_failed', 'days_total', 'openblas_num_threads', 'peak_rss_mb'}
    assert summary['days_solved'] == 2 and summary['days_cached'] == 0 and summary['days_failed'] == 0 and summary['days_total'] == 2

    # Second run hits cached rows: days_cached == 2, days_solved == 0, days_failed == 0
    caplog.clear()
    with caplog.at_level(logging.INFO, logger='services.l4_opb_replay_timing'):
        out2 = replay.attach_daily_replay(
            config, '2026-10-20', clients={'paper': paper, 'learning': learning, 'market': market}
        )
    assert out2['status'] == 'ok'
    summary2 = [
        json.loads(rec.getMessage().split('[L4 OPB replay summary] ', 1)[1])
        for rec in caplog.records
        if rec.getMessage().startswith('[L4 OPB replay summary] ')
    ][0]
    assert summary2['days_solved'] == 0 and summary2['days_cached'] == 2 and summary2['days_failed'] == 0 and summary2['days_total'] == 2

    # A failing day must count in days_failed, never days_cached
    caplog.clear()
    learning_fail = make_learning()
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, _sid: (_ for _ in ()).throw(RuntimeError('boom')))
    with caplog.at_level(logging.INFO, logger='services.l4_opb_replay_timing'):
        out3 = replay.attach_daily_replay(
            config, '2026-10-20', clients={'paper': paper, 'learning': learning_fail, 'market': market}, budget=1, dates_limit=1
        )
    assert out3['status'] == 'failed'
    summary3 = [
        json.loads(rec.getMessage().split('[L4 OPB replay summary] ', 1)[1])
        for rec in caplog.records
        if rec.getMessage().startswith('[L4 OPB replay summary] ')
    ][0]
    assert summary3['days_solved'] == 0 and summary3['days_cached'] == 0 and summary3['days_failed'] == 1 and summary3['days_total'] == 1


def test_parity_cli_emits_only_verdict_and_counts_without_symbols_or_weights(tmp_path):
    import gzip
    import importlib.util
    from pathlib import Path

    live = _live_policy(with_beta_arm=False)
    cache_dir = tmp_path / 'cache'
    (cache_dir / 'tabpack').mkdir(parents=True)
    for i, dt in enumerate(SIGNAL_DAYS):
        saved, frozen_policy, recs = _day_snapshot(live, dt, seed=700 + i)
        doc = {
            'inputs': {
                'recommendations': recs,
                'return_history': saved['payload']['content']['inputs']['return_history'],
                'l4Distribution': frozen_policy,
                'opb_reward_ledger': [],
            }
        }
        (cache_dir / f'{dt}.json.gz').write_bytes(gzip.compress(json.dumps(doc).encode('utf-8')))

    price_rows = []
    for i, day in enumerate(CALENDAR):
        price_rows.append({'stock_id': PROXY, 'date': day, 'source': 'finlab.price', 'adj_open': 100.0 + i, 'adj_close': 100.5 + i})
        for j, sym in enumerate(SYN_SYMBOLS):
            base = 50.0 + 10.0 * j + 0.4 * i * (1 if j % 2 == 0 else -0.5)
            price_rows.append({'stock_id': sym, 'date': day, 'source': 'finlab.price', 'adj_open': base, 'adj_close': base + 0.3})
    (cache_dir / 'prices.json.gz').write_bytes(gzip.compress(json.dumps({'rows': price_rows}).encode('utf-8')))
    release_json = tmp_path / 'opb-v3-release.json'
    release_json.write_text(json.dumps(live['opb']), encoding='utf-8')

    tool_path = Path(__file__).resolve().parents[2] / 'tools' / 'verify_opb_v3_shared_day_parity.py'
    spec = importlib.util.spec_from_file_location('verify_opb_v3_shared_day_parity', tool_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    report = mod.verify_parity(
        cache_dir=cache_dir,
        release_json=release_json,
        dates=list(SIGNAL_DAYS),
        business_date='2026-10-20',
    )
    assert report['verdict'] == 'IDENTICAL'
    assert report['bit_identical'] is True
    assert report['days_checked'] == 3
    assert report['arms_per_day'] == 4
    assert report['rows_checked'] == 60
    assert report['mismatches'] == 0
    assert report['receipt_mismatches'] == 0
    assert all(day['status'] == 'materialized' and day['rows'] == 20 and day['bit_identical'] is True for day in report['per_day'])
    assert report['formal_daily_parity'] == {'days_checked': 3, 'bit_identical': True, 'mismatches': 0}
    raw = json.dumps(report)
    for forbidden_token in (*SYN_SYMBOLS, 'weights', 'nav', 'market_value'):
        assert forbidden_token not in raw


def test_shared_day_context_with_r1_covariance_estimator_switch_on(monkeypatch):
    live = _live_policy(with_beta_arm=True)
    live['sealedExecution']['covariance_estimator'] = l4_execution_evidence.COVARIANCE_ESTIMATOR_R1
    live['opb']['approved_policy_identity'] = distribution_policy_identity(live, IDENTITY)
    saved, frozen_policy, recs = _day_snapshot(live, '2026-10-01', seed=801)
    history = saved['payload']['content']['inputs']['return_history']
    market, paper, make_learning = _make_dbs(live, {'2026-10-01': saved})
    monkeypatch.setattr(paired_nav_journal, 'read_snapshot', lambda _q, _sid: saved)

    cov_calls = []
    orig_cov = l4_execution_evidence.measured_five_session_covariance

    def wrapped_cov(*args, **kwargs):
        cov_calls.append(kwargs.get('estimator'))
        return orig_cov(*args, **kwargs)

    monkeypatch.setattr(l4_execution_evidence, 'measured_five_session_covariance', wrapped_cov)

    learning_new = make_learning()
    rec_new = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_new, market=market, now=FIXED_NOW,
    )
    assert len(cov_calls) == 1
    assert cov_calls[0] == l4_execution_evidence.COVARIANCE_ESTIMATOR_R1

    cov_calls.clear()
    learning_old = make_learning()
    rec_old = replay.replay_day_v3(
        live=live, signal_date='2026-10-01', business_date='2026-10-20',
        paper=paper, learning=learning_old, market=market, now=FIXED_NOW,
        run=lambda r, p, *, return_history, forced_arm: run(r, p, return_history=return_history, forced_arm=forced_arm),
    )
    assert len(cov_calls) == 4
    assert rec_new == rec_old
    assert learning_new.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', []) == \
        learning_old.query('SELECT * FROM l4_opb_arm_replay_v2 ORDER BY arm_digest, session_offset', [])

    # Verify plan risk_evidence records the R1 estimator name identically in shared and unshared runs
    policy = {**live, 'runtime': frozen_policy['runtime']}
    ctx = prepare_replay_day_context(recs, policy, return_history=history)
    plan_shared = run(recs, policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']
    plan_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='base')[0]['_l4_portfolio_plan']
    assert plan_shared == plan_unshared
    assert plan_shared['risk_evidence']['measured_covariance_horizon']['estimator'] == l4_execution_evidence.R1_ESTIMATOR_NAME


def _dated_return_history_with_partial_symbol(signal_date: str, seed: int, *, symbol: str, keep_indices) -> dict:
    from datetime import date as _date, timedelta

    rng = np.random.default_rng(seed)
    n_days = 65
    end = _date.fromisoformat(signal_date)
    dates = []
    cur = end
    while len(dates) < n_days:
        if cur.weekday() < 5:
            dates.append(cur.isoformat())
        cur -= timedelta(days=1)
    dates.reverse()
    market_r = rng.normal(0.0005, 0.01, size=n_days)
    payloads = []
    m_prices = 100.0 * np.cumprod(1.0 + market_r)
    payloads.append({'symbol': PROXY, 'prices': [{'date': d, 'adj_close': round(float(p), 4)} for d, p in zip(dates, m_prices)]})
    for idx, sym in enumerate(SYN_SYMBOLS):
        beta = 0.8 + 0.1 * idx
        idio = rng.normal(0.0003 * (idx + 1), 0.012, size=n_days)
        prices = (50.0 + 10.0 * idx) * np.cumprod(1.0 + beta * market_r + idio)
        rows = [{'date': d, 'adj_close': round(float(p), 4)} for d, p in zip(dates, prices)]
        if sym == symbol:
            rows = keep_indices(rows)
        payloads.append({'symbol': sym, 'prices': rows})
    return l4_dated_risk.build_dated_risk(payloads, signal_date=signal_date, lookback=60)


def test_shared_day_context_beta_unavailable_and_forbidden_set_isolation_across_arms():
    # Mutation gaps #1 & #2: SYN_D has first 36 + last 2 prices (has latest price & >=35 daily obs
    # & >=6 five-session windows, so base/risk_tilt allow it, while last-40d beta overlap < 20).
    # Run beta_tilt FIRST, then risk_tilt and base on the same shared_day_context to prove
    # beta_unavailable applies to beta_tilt and never leaks into subsequent arms.
    live = _live_policy(with_beta_arm=True)
    saved, frozen_policy, recs = _day_snapshot(live, '2026-10-01', seed=811)
    history = _dated_return_history_with_partial_symbol(
        '2026-10-01', seed=811, symbol='SYN_D', keep_indices=lambda rows: rows[:36] + rows[-2:]
    )
    policy = {**live, 'runtime': frozen_policy['runtime']}

    ctx = prepare_replay_day_context(recs, policy, return_history=history)
    assert 'SYN_D' not in ctx['base_forbidden']

    beta_shared = run(recs, policy, return_history=history, forced_arm='beta_tilt', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']
    risk_shared = run(recs, policy, return_history=history, forced_arm='risk_tilt', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']
    base_shared = run(recs, policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']

    beta_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='beta_tilt')[0]['_l4_portfolio_plan']
    risk_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='risk_tilt')[0]['_l4_portfolio_plan']
    base_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='base')[0]['_l4_portfolio_plan']

    assert beta_shared == beta_unshared
    assert risk_shared == risk_unshared
    assert base_shared == base_unshared
    assert 'SYN_D' in beta_shared['forbidden_buys']
    assert beta_shared['forbidden_buy_reasons']['SYN_D'] == 'beta_unavailable'
    assert beta_shared['weights']['SYN_D'] == 0.0
    assert 'SYN_D' not in risk_shared['forbidden_buys']
    assert 'SYN_D' not in base_shared['forbidden_buys']


def test_shared_day_context_five_session_horizon_forbidden_marks_risk_history_insufficient():
    # Mutation gap #3: SYN_D has 24 recent prices (>=20 daily obs for estimate_risk,
    # <30 obs for 6 five-session windows -> horizon_forbidden -> risk_history_insufficient).
    live = _live_policy(with_beta_arm=False)
    saved, frozen_policy, recs = _day_snapshot(live, '2026-10-01', seed=821)
    history = _dated_return_history_with_partial_symbol(
        '2026-10-01', seed=821, symbol='SYN_D', keep_indices=lambda rows: rows[-24:]
    )
    policy = {**live, 'runtime': frozen_policy['runtime']}

    ctx = prepare_replay_day_context(recs, policy, return_history=history)
    assert 'SYN_D' in ctx['horizon_evidence']['forbidden_buys']
    plan_shared = run(recs, policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']
    plan_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='base')[0]['_l4_portfolio_plan']

    assert plan_shared == plan_unshared
    assert 'SYN_D' in plan_shared['forbidden_buys']
    assert plan_shared['forbidden_buy_reasons']['SYN_D'] == 'risk_history_insufficient'
    assert plan_shared['weights']['SYN_D'] == 0.0


def test_shared_day_context_scales_base_covariance_by_horizon_without_sealed_execution(monkeypatch):
    # Mutation gap #4: without sealedExecution, shared base_covariance must scale by * horizon.
    live_h5 = _live_policy(with_beta_arm=False)
    live_h5.pop('sealedExecution')
    live_h5['opb']['approved_policy_identity'] = distribution_policy_identity(live_h5, IDENTITY)
    saved, frozen_h5, recs = _day_snapshot(live_h5, '2026-10-01', seed=831)
    history = saved['payload']['content']['inputs']['return_history']
    policy_h5 = {**live_h5, 'runtime': frozen_h5['runtime']}

    live_h1 = deepcopy(live_h5)
    live_h1['constraints']['covariance_horizon_sessions'] = 1
    live_h1['opb']['approved_policy_identity'] = distribution_policy_identity(live_h1, IDENTITY)
    policy_h1 = {**live_h1, 'runtime': deepcopy(frozen_h5['runtime'])}

    captured = {}
    orig_allocate = runtime_mod.allocate

    def spy_allocate(*args, **kwargs):
        captured['last_cov'] = np.array(kwargs['covariance'], copy=True)
        return orig_allocate(*args, **kwargs)

    monkeypatch.setattr(runtime_mod, 'allocate', spy_allocate)

    ctx_h5 = prepare_replay_day_context(recs, policy_h5, return_history=history)
    plan_h5_shared = run(recs, policy_h5, return_history=history, forced_arm='base', shared_day_context=ctx_h5, plan_only=True)[0]['_l4_portfolio_plan']
    cov_h5_shared = captured['last_cov']
    plan_h5_unshared = run(deepcopy(recs), deepcopy(policy_h5), return_history=history, forced_arm='base')[0]['_l4_portfolio_plan']
    cov_h5_unshared = captured['last_cov']

    ctx_h1 = prepare_replay_day_context(recs, policy_h1, return_history=history)
    run(recs, policy_h1, return_history=history, forced_arm='base', shared_day_context=ctx_h1, plan_only=True)
    cov_h1_shared = captured['last_cov']

    assert plan_h5_shared == plan_h5_unshared
    assert np.array_equal(cov_h5_shared, cov_h5_unshared)
    assert np.allclose(cov_h5_shared, 5.0 * cov_h1_shared, rtol=0.0, atol=1e-15)


def test_shared_day_context_locks_unavailable_held_symbol():
    # Mutation gap #5: unavailable held symbol (set(unavailable) & set(holdings)) must stay locked at current weight.
    live = _live_policy(with_beta_arm=False)
    saved, frozen_policy, recs = _day_snapshot(live, '2026-10-01', seed=841)
    history = saved['payload']['content']['inputs']['return_history']
    frozen_policy = deepcopy(frozen_policy)
    frozen_policy['runtime']['predictions']['SYN_A']['model_score_lineage'] = {
        'complete': False,
        'blockers': ['selected_model_evidence_missing'],
        'coverage_policy': 'validated-bundle-selected-core-sequence-missingness-v1',
        'ensemble_payload_checksum': IDENTITY['payload_checksum'],
        'run_date': '2026-10-01',
    }
    policy = {**live, 'runtime': frozen_policy['runtime']}

    ctx = prepare_replay_day_context(recs, policy, return_history=history)
    assert 'SYN_A' in ctx['unavailable']
    assert 'SYN_A' in ctx['locked']
    plan_shared = run(recs, policy, return_history=history, forced_arm='base', shared_day_context=ctx, plan_only=True)[0]['_l4_portfolio_plan']
    plan_unshared = run(deepcopy(recs), deepcopy(policy), return_history=history, forced_arm='base')[0]['_l4_portfolio_plan']

    assert plan_shared == plan_unshared
    assert plan_shared['targets']['SYN_A']['locked'] is True
    assert plan_shared['weights']['SYN_A'] == pytest.approx(0.1)
    assert 'SYN_A' in plan_shared['forbidden_buys']


def test_parity_cli_detects_single_row_mutation_and_rejects_zero_row_day(tmp_path, monkeypatch):
    # Mutation gap #6: CLI must fail on 1-row/1-ULP mismatch AND on any 0-row day.
    import gzip
    import importlib.util
    from pathlib import Path

    live = _live_policy(with_beta_arm=False)
    cache_dir = tmp_path / 'cache'
    (cache_dir / 'tabpack').mkdir(parents=True)
    for i, dt in enumerate(SIGNAL_DAYS[:2]):
        saved, frozen_policy, recs = _day_snapshot(live, dt, seed=850 + i)
        doc = {
            'inputs': {
                'recommendations': recs,
                'return_history': saved['payload']['content']['inputs']['return_history'],
                'l4Distribution': frozen_policy,
                'opb_reward_ledger': [],
            }
        }
        (cache_dir / f'{dt}.json.gz').write_bytes(gzip.compress(json.dumps(doc).encode('utf-8')))

    price_rows = []
    for i, day in enumerate(CALENDAR):
        price_rows.append({'stock_id': PROXY, 'date': day, 'source': 'finlab.price', 'adj_open': 100.0 + i, 'adj_close': 100.5 + i})
        for j, sym in enumerate(SYN_SYMBOLS):
            base = 50.0 + 10.0 * j + 0.4 * i * (1 if j % 2 == 0 else -0.5)
            price_rows.append({'stock_id': sym, 'date': day, 'source': 'finlab.price', 'adj_open': base, 'adj_close': base + 0.3})
    (cache_dir / 'prices.json.gz').write_bytes(gzip.compress(json.dumps({'rows': price_rows}).encode('utf-8')))
    release_json = tmp_path / 'opb-v3-release.json'
    release_json.write_text(json.dumps(live['opb']), encoding='utf-8')

    tool_path = Path(__file__).resolve().parents[2] / 'tools' / 'verify_opb_v3_shared_day_parity.py'
    spec = importlib.util.spec_from_file_location('verify_opb_v3_shared_day_parity_mut', tool_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Case A: 0-row day (business_date makes days immature) -> must FAIL with status recorded
    zero_report = mod.verify_parity(
        cache_dir=cache_dir,
        release_json=release_json,
        dates=list(SIGNAL_DAYS[:2]),
        business_date='2026-10-01',
    )
    assert zero_report['verdict'] == 'MISMATCH'
    assert zero_report['bit_identical'] is False
    assert all(day['status'] == 'immature' and day['rows'] == 0 and day['bit_identical'] is False for day in zero_report['per_day'])

    # Case B: 1-row 1-ULP shift on shared pass -> must FAIL with mismatches >= 1
    orig_rows_for_day = mod._LearningStub.rows_for_day
    pass_calls = {'n': 0}

    def mutated_rows_for_day(self, signal_date: str):
        rows = orig_rows_for_day(self, signal_date)
        pass_calls['n'] += 1
        # Second pass (shared) calls 3 & 4 for 2 dates
        if pass_calls['n'] == 3 and rows:
            rows = deepcopy(rows)
            rows[0]['arm_piece'] = float(rows[0]['arm_piece']) + 1e-15
        return rows

    monkeypatch.setattr(mod._LearningStub, 'rows_for_day', mutated_rows_for_day)
    mut_report = mod.verify_parity(
        cache_dir=cache_dir,
        release_json=release_json,
        dates=list(SIGNAL_DAYS[:2]),
        business_date='2026-10-20',
    )
    assert mut_report['verdict'] == 'MISMATCH'
    assert mut_report['bit_identical'] is False
    assert mut_report['mismatches'] >= 1



