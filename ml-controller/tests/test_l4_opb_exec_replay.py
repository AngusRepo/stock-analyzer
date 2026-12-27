"""Comprehensive tests for Card #765: Execution-Aware OPB v3 Reward (O4) & O5(a) Arm."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import sys

import numpy as np
import pytest

from services.l4_distribution import digest
from services.l4_opb_arm_replay import (
    BACKFILL_DATES_PER_RUN,
    BACKFILL_DATES_PER_RUN_V3,
    attach_daily_replay,
    session_pieces,
)
from services.l4_opb_cutover_warm_start import auto_warm_start, hold_status
from services.l4_opb_exec_replay import (
    COLUMNS_V3,
    ESTIMATED_BYTES_PER_SYMBOL_SESSION,
    EXEC_RETRY_MAX_NIGHTS,
    GCS_BARS_PREFIX,
    MAX_SYMBOL_SESSIONS_PER_EXECUTION,
    RESEARCH_QUOTA_SAFETY_BUFFER_BYTES,
    STATUS_EXEC_UNAVAILABLE,
    ExecQuotaExceeded,
    ExecUnavailableError,
    _build_v3_record,
    _insert_v3,
    compute_exec_session_piece,
    execution_path_signature,
    fetch_bars_cached,
    is_exec_path_identical,
    load_pit_execution_params,
    load_portfolio_risk_events,
    replay_day_exec_v3,
    resolve_tranche_next_plan,
)
from services.l4_opb_selection import (
    HORIZON_SESSIONS,
    LEDGER_SCHEMA_V3,
    MAX_EXIT_WINDOW,
    OPB_SCHEMA_V3,
    POLICY_SCHEMA,
    REWARD_EXECUTION_AWARE,
    REWARD_EXPOSURE_NORMALIZED,
    ROW_CUTOVER_WARM_START,
    ROW_LIVE,
    _decay_shares,
    _intercept_statistics,
    _same_book,
    _v3_series,
    arm_policies,
    context_identity,
    critical_value,
    is_exec_aware_reward,
    risk_envelope,
    select_arm,
    validate_arms,
    validate_v3_config,
)
from services.paired_nav_collection import allocator_runtime_source_identity

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATION_V2 = REPO_ROOT / 'worker/domain-migrations/learning/0075_l4_opb_arm_replay_v2.sql'
MIGRATION_V3 = REPO_ROOT / 'worker/domain-migrations/learning/0085_l4_opb_arm_replay_v3.sql'
PAPER_SCHEMA = REPO_ROOT / 'worker/domain-schemas/paper.sql'
SCRATCH_CACHE = Path('/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/why-1218/opb/cache')
SCRATCH_EXIT_RULES = Path('/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/opb-exec-1218/raw/exit_rules.json')


class SQLiteProxy:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def query(self, sql: str, params=()):
        cur = self.conn.execute(sql, list(params))
        cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def batch_execute(self, statements):
        for sql, params in statements:
            self.conn.execute(sql, list(params))
        self.conn.commit()


class FakeBlob:
    def __init__(self, store: dict[str, bytes], path: str):
        self._store = store
        self._path = path

    def exists(self) -> bool:
        return self._path in self._store

    def download_as_bytes(self) -> bytes:
        if self._path not in self._store:
            raise FileNotFoundError(self._path)
        return self._store[self._path]

    def upload_from_string(self, data: bytes | str, content_type: str = 'application/json') -> None:
        self._store[self._path] = data.encode('utf-8') if isinstance(data, str) else bytes(data)


class FakeBucket:
    def __init__(self):
        self.store: dict[str, bytes] = {}

    def blob(self, path: str) -> FakeBlob:
        return FakeBlob(self.store, path)


def _exec_policy(*, arms=None, reward=REWARD_EXECUTION_AWARE, hac_lag=10, e_ref=0.45):
    l3_id = {'artifact_id': 'r33-test', 'cohort_id': 'c1', 'payload_checksum': 'a' * 64,
             'base_artifact_set_checksum': 'b' * 64}
    policy = {
        'policy_schema': POLICY_SCHEMA,
        'scope': 'paper',
        'artifact': {'model_checksum': 'c' * 64, 'l3_identity': l3_id},
        'constraints': {
            'alpha_strength': 1.0,
            'risk_aversion': 2.0,
            'turnover_penalty': 0.1,
            'l2_penalty': 0.01,
            'max_cluster_weight': 0.6,
            'cluster_edge_threshold': 0.6,
            'cluster_threshold_quantile': 0.75,
            'sector_concentration_cap': 0.5,
            'covariance_horizon_sessions': 5,
            'return_history_lookback_sessions': 60,
            'cost_objective': 'entry_round_trip_v1',
        },
        'opb': {
            'schema_version': OPB_SCHEMA_V3,
            'enabled': True,
            'reward': reward,
            'reward_window_observations': 60,
            'reward_half_life_observations': 20,
            'family_error_rate': 0.10,
            'hac_lag_sessions': hac_lag,
            'critical_value_simulations': 2000,
            'min_exposure_ratio': 0.5,
            'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
            'cutover_warm_start': {'enabled': False, 'max_observations': 0},
            'arms': arms if arms is not None else [
                {'id': 'base'},
                {'id': 'ra_3p5', 'risk_aversion': 3.5},
                {'id': 'ra2_eref', 'risk_aversion': 2.0},
            ],
            'approved_policy_identity': 'approved-id',
        },
    }
    if e_ref is not None:
        policy['opb']['arm_reference_exposure_cap'] = e_ref
    return policy


def _make_learning_db() -> SQLiteProxy:
    conn = sqlite3.connect(':memory:')
    conn.executescript(MIGRATION_V2.read_text(encoding='utf-8'))
    conn.executescript(MIGRATION_V3.read_text(encoding='utf-8'))
    return SQLiteProxy(conn)


def _sample_v3_row(*, ctx='a' * 64, signal_date='2026-12-01', known_date='2026-12-02',
                   arm_digest='b' * 64, arm_id='ra2_eref', offset=1, exit_window=11,
                   exec_identical=0, delta=0.01, arm_piece=0.02, base_piece=0.01,
                   market_piece=0.005, arm_exposure=0.45, base_exposure=0.45,
                   arm_exec_exposure=0.30, base_exec_exposure=0.45,
                   status='complete', row_kind=ROW_LIVE, params_source='worker_daily_snapshot'):
    body = {
        'context_identity': ctx,
        'signal_date': signal_date,
        'arm_digest': arm_digest,
        'session_offset': offset,
        'arm_id': arm_id,
        'schema_version': LEDGER_SCHEMA_V3,
        'reward_semantic': REWARD_EXECUTION_AWARE,
        'row_kind': row_kind,
        'status': status,
        'known_date': known_date,
        'arm_piece': arm_piece,
        'base_piece': base_piece,
        'market_piece': market_piece,
        'arm_exposure': arm_exposure,
        'base_exposure': base_exposure,
        'arm_exec_exposure': arm_exec_exposure,
        'base_exec_exposure': base_exec_exposure,
        'exit_window': exit_window,
        'exec_identical': exec_identical,
        'delta': delta,
        'effective_digest': 'e' * 64,
        'weights_json': '{"2330":0.45}',
        'current_json': '{}',
        'execution_json': '{"entries":{},"exits":[],"limits":[],"resolve_plan_digest":"' + 'f' * 64 + '"}',
        'bars_digest': '1' * 64,
        'gate_params_digest': '2' * 64,
        'gate_source_digest': '3' * 64,
        'exit_params_digest': '4' * 64,
        'exit_source_digest': '5' * 64,
        'params_source': params_source,
        'score_source': 'serving',
        'snapshot_id': 'snap-1',
        'plan_id': 'plan-1',
        'replay_plan_id': 'rplan-1',
        'consistency': 'verified',
    }
    return _build_v3_record(body, '2026-12-03T01:55:00+00:00')


# ===========================================================================
# 1. CR Mandatory Fix (§0): H-lag Bartlett HAC + H-period MA(H-1) Null Sim
# ===========================================================================

def _simulate_false_exit_rate(*, H: int, lag: int, crit: float, observations: int = 60,
                              arms: int = 5, half_life: float = 20.0, trials: int = 3000,
                              seed: int = 20261218) -> float:
    """Independent out-of-sample Monte Carlo under MA(H-1) zero-edge null."""
    rng = np.random.Generator(np.random.PCG64(seed))
    shares = _decay_shares(observations, half_life)
    span = observations + H - 1
    scale = 1.0 / math.sqrt(H)
    innov = rng.standard_normal((trials, arms, span))
    cs = np.concatenate([np.zeros((trials, arms, 1)), np.cumsum(innov, axis=-1)], axis=-1)
    series = (cs[..., H:] - cs[..., :-H]) * scale
    market = rng.standard_normal((trials, 1, observations))
    alpha, _, error = _intercept_statistics(series, market, shares, lag)
    max_t = (alpha / error).max(axis=1)
    return float((max_t > crit).mean())


def test_cr_mandatory_h_lag_hac_and_overlap_null_controls_fwer():
    """SPEC §0 CR mandatory acceptance test: H=11 and H=5 false-exit rate <= alpha (0.10),
    and prove old lag=2, overlap=1 inflates false-exit rate on H=11 overlapping null."""
    obs, arms, alpha, window, half_life, sims = 60, 5, 0.10, 60, 20, 10000

    # H=11 calibrated (lag=10, overlap=11)
    c_h11 = critical_value(obs, arms, alpha, window, half_life, 10, sims, overlap_sessions=11)
    assert c_h11 is not None
    rate_h11 = _simulate_false_exit_rate(H=11, lag=10, crit=c_h11, observations=obs, arms=arms,
                                         half_life=half_life, trials=3000, seed=20261218)

    # H=5 calibrated comparison (lag=4, overlap=5)
    c_h5 = critical_value(obs, arms, alpha, window, half_life, 4, sims, overlap_sessions=5)
    assert c_h5 is not None
    rate_h5 = _simulate_false_exit_rate(H=5, lag=4, crit=c_h5, observations=obs, arms=arms,
                                        half_life=half_life, trials=3000, seed=20261219)

    # Old miscalibrated v2 setting (lag=2, overlap=1) evaluated on H=11 overlapping null
    c_old = critical_value(obs, arms, alpha, window, half_life, 2, sims)
    assert c_old is not None
    rate_old_on_h11 = _simulate_false_exit_rate(H=11, lag=2, crit=c_old, observations=obs, arms=arms,
                                                half_life=half_life, trials=3000, seed=20261218)

    print(f'\n[CR §0 FWER] H=11(lag=10,c={c_h11:.4f})={rate_h11:.4f} | '
          f'H=5(lag=4,c={c_h5:.4f})={rate_h5:.4f} | '
          f'OLD(lag=2,c={c_old:.4f}) on H=11={rate_old_on_h11:.4f}')

    # CR r1 必修-7: strict SPEC §0 bound <= family_error_rate (alpha=0.10) for both H=11 and H=5.
    assert rate_h11 <= alpha, f'H=11 false-exit rate {rate_h11:.4f} exceeded FWER bound {alpha}'
    assert rate_h5 <= alpha, f'H=5 false-exit rate {rate_h5:.4f} exceeded FWER bound {alpha}'
    assert c_h11 > c_old
    assert rate_old_on_h11 > 0.25, f'Expected old lag=2 on H=11 to inflate FWER, got {rate_old_on_h11:.4f}'


def test_select_arm_exec_aware_derives_hac_lag_and_overlap_from_pit_exit_window():
    policy = _exec_policy(hac_lag=2)  # Intentionally low KV lag; PIT H=11 must override to lag=10!
    validate_v3_config(policy['opb'])
    assert is_exec_aware_reward(policy)

    envelope = {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
                'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
    arms = arm_policies(policy, envelope)
    ctx = context_identity(policy, policy['artifact']['l3_identity'])
    by_id = {a['id']: a['definition_digest'] for a in arms}

    # Build 20 distinct sessions with PIT exit_window=11.
    ledger = []
    for day_idx in range(1, 21):
        sig = f'2026-10-{day_idx:02d}'
        known = f'2026-11-{day_idx:02d}'
        for aid, dig in by_id.items():
            ledger.append(_sample_v3_row(
                ctx=ctx, signal_date=sig, known_date=known, arm_digest=dig, arm_id=aid,
                offset=1, exit_window=11, exec_identical=1 if aid == 'base' else 0,
                delta=0.0 if aid == 'base' else (0.001 if day_idx % 2 == 0 else -0.0005),
                market_piece=0.002 * ((day_idx % 5) - 2),
            ))

    _, ev = select_arm(
        policy, arms, ledger, identity='approved-id', context=ctx,
        signal_date='2026-12-01', envelope=envelope,
    )
    assert ev['exit_window'] == 11
    assert ev['overlap_sessions'] == 11
    assert ev['hac_lag'] == 10
    assert ev['hac_lag_sessions'] == 10
    assert ev['rows_counted']['max_exit_window'] == 11
    expected_c = critical_value(20, 2, 0.10, 60, 20, 10, 2000, overlap_sessions=11)
    assert ev['arm_statistics']['ra_3p5']['critical_value'] == expected_c


def test_validate_v3_config_lag_bounds_by_reward_semantic():
    p_exec = _exec_policy(reward=REWARD_EXECUTION_AWARE, hac_lag=19)
    validate_v3_config(p_exec['opb'])
    p_exec_bad = _exec_policy(reward=REWARD_EXECUTION_AWARE, hac_lag=20)
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_hac_lag_invalid'):
        validate_v3_config(p_exec_bad['opb'])

    p_v2 = _exec_policy(reward=REWARD_EXPOSURE_NORMALIZED, hac_lag=10)
    validate_v3_config(p_v2['opb'])
    p_v2_bad = _exec_policy(reward=REWARD_EXPOSURE_NORMALIZED, hac_lag=11)
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_hac_lag_invalid'):
        validate_v3_config(p_v2_bad['opb'])


# ===========================================================================
# 2. O5(a) Arm (`ra2_eref`) + D1b Symmetric Scaling (M7) + Bifurcation (M14)
# ===========================================================================

def test_o5a_arm_distinct_digest_and_d1b_symmetric_scaling_m7():
    policy = _exec_policy(e_ref=0.45)
    validated = validate_arms(policy)
    digests = {aid: dig for aid, _, dig in validated}
    assert digests['ra2_eref'] != digests['base']

    for exposure, expected_ra in [(0.14, 2.0 * 0.45 / 0.14), (0.20, 4.5), (0.45, 2.0), (0.70, 2.0 * 0.45 / 0.70)]:
        env = {'exposure_cap': exposure, 'name_cap': min(0.20, exposure), 'max_positions': 5,
               'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
        resolved = {a['id']: a for a in arm_policies(policy, env)}
        # M7: base MUST stay raw 2.0 regardless of exposure cap!
        assert resolved['base']['constraints']['risk_aversion'] == pytest.approx(2.0)
        assert resolved['ra2_eref']['constraints']['risk_aversion'] == pytest.approx(expected_ra)


def test_exec_identical_bifurcation_preserved_in_v3_series_m14():
    """M14: S-day books identical (E=0.45), offset 2 re-solve diverges -> exec_identical=0 -> delta NOT zeroed."""
    policy = _exec_policy(e_ref=0.45)
    env = {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
           'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
    arms = arm_policies(policy, env)
    ctx = context_identity(policy, policy['artifact']['l3_identity'])
    by_id = {a['id']: a['definition_digest'] for a in arms}

    # Verify helper detects bifurcation even when S-day books are identical.
    s_book = ({'2330': 0.45}, {})
    assert _same_book(s_book, s_book)
    sig_o1 = execution_path_signature({'2330': {'dw': 0.45, 'filled': True, 'fill_ms': 1000, 'fill_price': 100.0, 'reason': 'ok'}}, [])
    sig_o2_base = execution_path_signature(
        {'2330': {'dw': 0.45, 'filled': True, 'fill_ms': 1000, 'fill_price': 100.0, 'reason': 'ok'}},
        [{'offset': 2, 'symbol': '2330', 'minute': '09:00', 'shares': 100, 'price': 102.0, 'reason': 'l4_unconditional'}],
    )
    sig_o2_arm = execution_path_signature(
        {'2330': {'dw': 0.45, 'filled': True, 'fill_ms': 1000, 'fill_price': 100.0, 'reason': 'ok'}},
        [],  # ra2_eref held on offset 2 because E changed!
    )
    assert is_exec_path_identical(s_book, s_book, sig_o1, sig_o1) is True
    assert is_exec_path_identical(s_book, s_book, sig_o2_arm, sig_o2_base) is False

    # Same weights_json/current_json as base on BOTH offsets, but exec_identical=0 on offset 2.
    ledger = [
        _sample_v3_row(ctx=ctx, signal_date='2026-12-01', known_date='2026-12-02', arm_digest=by_id['base'],
                       arm_id='base', offset=1, exit_window=11, exec_identical=1, delta=0.0),
        _sample_v3_row(ctx=ctx, signal_date='2026-12-01', known_date='2026-12-02', arm_digest=by_id['ra2_eref'],
                       arm_id='ra2_eref', offset=1, exit_window=11, exec_identical=1, delta=0.015),
        _sample_v3_row(ctx=ctx, signal_date='2026-12-01', known_date='2026-12-03', arm_digest=by_id['base'],
                       arm_id='base', offset=2, exit_window=11, exec_identical=1, delta=0.0),
        _sample_v3_row(ctx=ctx, signal_date='2026-12-01', known_date='2026-12-03', arm_digest=by_id['ra2_eref'],
                       arm_id='ra2_eref', offset=2, exit_window=11, exec_identical=0, delta=0.025),
    ]
    series, any_rows, _ = _v3_series(policy['opb'], arms, ledger, context=ctx, signal_date='2026-12-10')
    assert any_rows is True
    deltas, _, dates, flags = series['ra2_eref']
    assert dates == ['2026-12-02', '2026-12-03']
    assert deltas[0] == 0.0 and flags[0] is True
    assert deltas[1] == pytest.approx(0.025) and flags[1] is False

    # Missing exec_identical MUST fail closed (never fall back to _same_book!).
    bad_row = dict(ledger[3])
    del bad_row['exec_identical']
    with pytest.raises(ValueError, match='l4_distribution_opb_reward_contract_invalid'):
        _v3_series(policy['opb'], arms, [ledger[0], ledger[1], ledger[2], bad_row], context=ctx, signal_date='2026-12-10')


# ===========================================================================
# 3. Piece Formula, Unfilled Cash Drag, Exposure Normalization, Terminal Mark
#    (M3, M4, M12)
# ===========================================================================

def test_unfilled_buy_zero_return_and_zero_cost_m3():
    """M3: Unfilled buy is cash (0 return, 0 cost), strictly differing from v2 open-fill."""
    nav = 1_000_000.0
    buy_cost, sell_cost = 0.001425, 0.004425
    # Stock A planned weight 0.20, open=100, close=90 (-10%), but entry gate UNFILLED.
    v2_pieces = session_pieces(
        {'A': 0.20}, {}, sessions=['2026-12-02'], prices={('A', '2026-12-02'): (100.0, 90.0)},
        buy_cost=buy_cost, sell_cost=sell_cost,
    )
    exec_piece, closing = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={}, entry_fills={}, exit_events=[],
        session_close_adj={'A': 90.0}, is_terminal_session=False,
    )
    assert exec_piece == 0.0
    assert closing == {}
    assert exec_piece != v2_pieces[0]
    assert v2_pieces[0] == pytest.approx(0.20 * (-0.10) - 0.20 * buy_cost)


def test_planned_exposure_normalization_preserves_cash_drag_m4():
    """M4: Normalizing by S-day planned exposure preserves cash drag; exec_exposure would erase it."""
    arm_exposure = 0.40
    base_exposure = 0.40
    arm_exec_exposure = 0.20  # Half of arm's buys went unfilled (50% cash drag)
    # Filled half gained +4% -> arm_piece = +0.008; base fully filled gained +4% -> base_piece = +0.016.
    arm_piece = 0.008
    base_piece = 0.016
    delta_planned = arm_piece * base_exposure / arm_exposure - base_piece
    delta_wrong_exec = arm_piece * base_exposure / arm_exec_exposure - base_piece
    assert delta_planned == pytest.approx(-0.008)  # Cash drag preserved!
    assert delta_wrong_exec == pytest.approx(0.0)  # Buggy normalization would erase cash drag!


def test_replay_day_exec_v3_m3_unfilled_and_m4_planned_exposure_normalization(monkeypatch):
    """End-to-end replay_day_exec_v3 test killing real-code M3 (unfilled=cash) and M4 (planned exposure norm)."""
    import services.l4_opb_arm_replay as arm_replay_mod

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'chal', 'risk_aversion': 3.5}])
    arms = arm_replay_mod._arms(policy)
    base_d = dict(arms)['base']
    chal_d = dict(arms)['chal']

    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute(
        'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
    )
    for sym, rows_px in [
        ('0050', [('2026-12-01', 100, 100, 100, 100), ('2026-12-02', 100, 100, 100, 100)]),
        ('2330', [('2026-12-01', 100, 100, 100, 100), ('2026-12-02', 100, 104, 100, 104)]),
        ('2412', [('2026-12-01', 100, 100, 100, 100), ('2026-12-02', 100, 90, 100, 90)]),
    ]:
        for d, o, c, ao, ac in rows_px:
            market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,?,'finlab.price',?,?,?,?)", (sym, d, o, c, ao, ac))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute('CREATE TABLE l4_portfolio_plans_v1 (account_id INT, signal_date TEXT, activated INT, plan_id TEXT, allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)')
    paper_conn.execute('CREATE TABLE paper_orders (account_id INT, side TEXT, created_at TEXT, symbol TEXT, shares INT, price REAL, note TEXT)')
    paper_conn.execute('CREATE TABLE paper_execution_events (account_id INT, event_type TEXT, trade_date TEXT, symbol TEXT, side TEXT, status TEXT, reason TEXT)')
    paper_conn.execute(
        'INSERT INTO l4_portfolio_plans_v1 VALUES (?,?,?,?,?,?,?)',
        (1, '2026-12-01', 1, 'p1', 'snap-m34', '2026-12-01 23:00:00', json.dumps({'execution_scope': 'paper', 'opb': {'arm_id': 'base'}})),
    )
    paper = SQLiteProxy(paper_conn)

    fake_solved = {
        'snapshot_id': 'snap-m34',
        'plan_id': 'p1',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0,
        'solve_failed': {},
        'consistency': 'verified',
        'row_kind': ROW_LIVE,
        'targets': {
            # Base buys 2330 (0.40) -> FILLED; Chal plans 2330 (0.20 FILLED) + 2412 (0.20 UNFILLED)
            base_d: {'weights': {'2330': 0.40}, 'current': {}, 'replay_plan_id': 'rp-b', 'effective_digest': 'a' * 64, 'inert': False},
            chal_d: {'weights': {'2330': 0.20, '2412': 0.20}, 'current': {}, 'replay_plan_id': 'rp-c', 'effective_digest': 'b' * 64, 'inert': False},
        },
        'plans': {
            base_d: {'signal_date': '2026-12-01', 'weights': {'2330': 0.40}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
            chal_d: {'signal_date': '2026-12-01', 'weights': {'2330': 0.20, '2412': 0.20}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
        },
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    def cli_m34(payload):
        meta = {'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
                'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
                'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003}}
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        if payload['mode'] == 'entry':
            res = {}
            for tgt in payload['targets']:
                sym = tgt['symbol']
                if sym == '2330':
                    res[sym] = {'symbol': sym, 'status': 'filled', 'filled': True, 'fillMs': 1764637800000,
                                'fillMinute': '09:10', 'fillPrice': 100.0, 'orLow': 99.0, 'reason': 'second_breakout', 'flatOpenMinutes': 0}
                else:
                    res[sym] = {'symbol': sym, 'status': 'unfilled', 'filled': False, 'fillMs': None,
                                'fillMinute': None, 'fillPrice': None, 'reason': 'no_breakout', 'flatOpenMinutes': 0}
            return {'ok': True, 'meta': meta, 'results': res}
        return {'ok': True, 'meta': meta, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}

    fake_fetch = lambda syms, s, e: ({sym: [{'ts': f'{s} 09:01:00', 'open': 100, 'high': 104, 'low': 90, 'close': 100, 'volume': 1}] for sym in syms}, len(syms) * 1000)
    ok_usage = lambda: {'remaining_bytes': 500_000_000}

    res = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-03',
        paper=paper, learning=learning, market=market, raw_config={'l4Distribution': policy},
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_m34,
    )
    assert res['status'] == 'materialized'
    rows = {r['arm_id']: r for r in learning.query('SELECT * FROM l4_opb_arm_replay_v3')}
    # Base: 0.40 * (+0.04) - 0.40 * 0.001425 = 0.01543
    expected_base = 0.40 * 0.04 - 0.40 * 0.001425
    # Chal: only 2330 (0.20) filled; 2412 (0.20) UNFILLED = 0 return, 0 cost -> half of base
    expected_chal = 0.20 * 0.04 - 0.20 * 0.001425
    assert rows['base']['arm_piece'] == pytest.approx(expected_base)
    assert rows['chal']['arm_piece'] == pytest.approx(expected_chal)
    assert rows['chal']['arm_exposure'] == pytest.approx(0.40)
    assert rows['chal']['arm_exec_exposure'] == pytest.approx(0.20)
    # M4: delta uses planned exposure (0.40/0.40=1.0), NOT exec_exposure (0.40/0.20=2.0 -> 0.0)!
    assert rows['chal']['delta'] == pytest.approx(expected_chal - expected_base)
    assert rows['chal']['delta'] < -0.005


def test_terminal_mark_deducts_sell_cost_symmetrically_m12():
    """M12: Holding to s_H pays the exact same sell_cost as exiting intraday at the same price."""
    nav = 1_000_000.0
    buy_cost, sell_cost = 0.001425, 0.004425
    shares = 2000.0  # bought at 100 -> 200k = 20% NAV

    # Path A: Enter on s1 at 100, close s1=105, exit intraday on s2 at 110.
    p1_a, end1_a = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={}, entry_fills={'A': {'shares': shares, 'fill_price_adj': 100.0}},
        exit_events=[], session_close_adj={'A': 105.0}, is_terminal_session=False,
    )
    p2_a, end2_a = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={'A': {'shares': end1_a['A'], 'ref_price_adj': 105.0}},
        entry_fills={}, exit_events=[{'symbol': 'A', 'shares': shares, 'adj_price': 110.0}],
        session_close_adj={'A': 110.0}, is_terminal_session=True,
    )
    assert end2_a == {}

    # Path B: Enter on s1 at 100, close s1=105, NO intraday exit on s2 (terminal mark at close=110).
    p1_b, end1_b = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={}, entry_fills={'A': {'shares': shares, 'fill_price_adj': 100.0}},
        exit_events=[], session_close_adj={'A': 105.0}, is_terminal_session=False,
    )
    p2_b, end2_b = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={'A': {'shares': end1_b['A'], 'ref_price_adj': 105.0}},
        entry_fills={}, exit_events=[], session_close_adj={'A': 110.0},
        is_terminal_session=True,
    )
    # Without terminal mark sell_cost (mutation M12), Path B would overstate return by sell_cost * 220k / 1M.
    p2_b_no_term, _ = compute_exec_session_piece(
        nav=nav, buy_cost=buy_cost, sell_cost=sell_cost,
        lots_start={'A': {'shares': end1_b['A'], 'ref_price_adj': 105.0}},
        entry_fills={}, exit_events=[], session_close_adj={'A': 110.0},
        is_terminal_session=False,
    )

    expected_total = (shares * (110.0 - 100.0) - buy_cost * shares * 100.0 - sell_cost * shares * 110.0) / nav
    assert (p1_a + p2_a) == pytest.approx(expected_total)
    assert (p1_b + p2_b) == pytest.approx(expected_total)
    assert (p1_b + p2_b_no_term) - (p1_b + p2_b) == pytest.approx(sell_cost * shares * 110.0 / nav)


# ===========================================================================
# 4. Digest & Insert-or-Verify Integrity (M6) & Immutability Trigger
# ===========================================================================

@pytest.mark.parametrize('field,tampered_value', [
    ('bars_digest', '9' * 64),
    ('gate_params_digest', '9' * 64),
    ('gate_source_digest', '9' * 64),
    ('exit_params_digest', '9' * 64),
    ('exit_source_digest', '9' * 64),
    ('params_source', 'booking_time_kv'),
    ('exit_window', 10),
    ('exec_identical', 1),
    ('arm_exec_exposure', 0.15),
    ('base_exec_exposure', 0.25),
])
def test_insert_v3_detects_any_digest_or_metadata_tampering_m6(field, tampered_value):
    db = _make_learning_db()
    row = _sample_v3_row()
    _insert_v3(db, [row])
    # Exact rerun passes insert-or-verify.
    _insert_v3(db, [row])

    # Tampering with any digest/metadata field changes payload_checksum -> conflict!
    body = {k: v for k, v in row.items() if k not in ('payload_checksum', 'materialized_at')}
    body[field] = tampered_value
    tampered = _build_v3_record(body, row['materialized_at'])
    assert tampered['payload_checksum'] != row['payload_checksum']
    with pytest.raises(ValueError, match='l4_opb_arm_replay_conflict'):
        _insert_v3(db, [tampered])


def test_v3_table_no_update_trigger_and_pit_params_loader():
    db = _make_learning_db()
    row = _sample_v3_row()
    _insert_v3(db, [row])
    with pytest.raises(sqlite3.IntegrityError, match='l4_opb_arm_replay_v3_immutable'):
        db.conn.execute("UPDATE l4_opb_arm_replay_v3 SET delta=0.99 WHERE signal_date='2026-12-01'")

    # PIT params snapshot loader: worker_daily_snapshot vs booking_time_kv + digest check.
    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute('''
        CREATE TABLE paper_execution_params_daily_v1 (
            trade_date TEXT PRIMARY KEY,
            raw_config_json TEXT NOT NULL,
            risk_params_json TEXT,
            gate_params_digest TEXT NOT NULL,
            gate_source_digest TEXT NOT NULL,
            exit_params_digest TEXT NOT NULL,
            exit_source_digest TEXT NOT NULL,
            payload_checksum TEXT NOT NULL
        )
    ''')
    paper = SQLiteProxy(paper_conn)

    def fake_cli(payload):
        assert payload['mode'] == 'params'
        ew = int(payload['rawTradingConfig']['exit']['swingMaxHoldSessions']) + 1
        return {
            'ok': True,
            'meta': {
                'gateParamsDigest': 'g' * 64,
                'gateSourceDigest': 's' * 64,
                'exitParamsDigest': 'e' * 64,
                'exitSourceDigest': 'x' * 64,
                'exitWindow': ew,
                'exitParams': {'commission': 0.001425, 'tax': 0.003},
            },
        }

    # Missing row -> booking_time_kv, derives exit_window dynamically from CLI meta (NOT hardcoded 11).
    fallback = load_pit_execution_params(
        paper, '2026-12-10',
        raw_trading_config={'exit': {'swingMaxHoldSessions': 7}},
        cli_runner=fake_cli,
    )
    assert fallback['params_source'] == 'booking_time_kv'
    assert fallback['exit_window'] == 8

    # Present row with matching digests -> worker_daily_snapshot.
    paper_conn.execute(
        'INSERT INTO paper_execution_params_daily_v1 VALUES (?,?,?,?,?,?,?,?)',
        ('2026-12-11', json.dumps({'exit': {'swingMaxHoldSessions': 10}}), None,
         'g' * 64, 's' * 64, 'e' * 64, 'x' * 64, 'p' * 64),
    )
    snap = load_pit_execution_params(
        paper, '2026-12-11',
        raw_trading_config={'exit': {'swingMaxHoldSessions': 5}},
        cli_runner=fake_cli,
    )
    assert snap['params_source'] == 'worker_daily_snapshot'
    assert snap['exit_window'] == 11

    # Digest mismatch -> fail closed!
    paper_conn.execute(
        'INSERT INTO paper_execution_params_daily_v1 VALUES (?,?,?,?,?,?,?,?)',
        ('2026-12-12', json.dumps({'exit': {'swingMaxHoldSessions': 10}}), None,
         'bad' + '0' * 61, 's' * 64, 'e' * 64, 'x' * 64, 'p' * 64),
    )
    with pytest.raises(ValueError, match='opb_exec_pit_params_digest_mismatch'):
        load_pit_execution_params(
            paper, '2026-12-12',
            raw_trading_config={'exit': {'swingMaxHoldSessions': 10}},
            cli_runner=fake_cli,
        )


# ===========================================================================
# 5. Quota Safety Buffer, 600 Symbol-Session Cap, GCS Cache, 3-Night Retry
# ===========================================================================

def test_fetch_bars_cached_quota_buffer_cap_and_gcs_hit():
    bucket = FakeBucket()
    calls = []

    def fake_fetch(syms, start, end):
        calls.append((list(syms), start, end))
        return ({s: [{'ts': f'{start} 09:01:00', 'open': 100, 'high': 101, 'low': 99, 'close': 100.5, 'volume': 10}]
                 for s in syms}, len(syms) * 14_200)

    # 1) Low quota -> stops BEFORE fetching!
    low_usage = lambda: {'remaining_bytes': RESEARCH_QUOTA_SAFETY_BUFFER_BYTES + 1000}
    counter = {'count': 0, 'research_bytes': 0}
    with pytest.raises(ExecQuotaExceeded, match='opb_exec_research_quota_low'):
        fetch_bars_cached(
            [('2330', '2026-12-16'), ('2412', '2026-12-16')],
            bucket=bucket, research_fetch=fake_fetch, usage_fetch=low_usage, session_counter=counter,
        )
    assert calls == []
    assert counter == {'count': 0, 'research_bytes': 0}

    # 2) Healthy quota -> fetches, caches to GCS, updates research_bytes.
    ok_usage = lambda: {'remaining_bytes': 500_000_000}
    bars, d1 = fetch_bars_cached(
        [('2330', '2026-12-16'), ('2412', '2026-12-16')],
        bucket=bucket, research_fetch=fake_fetch, usage_fetch=ok_usage, session_counter=counter,
    )
    assert len(calls) == 1
    assert counter['count'] == 2
    assert counter['research_bytes'] == 28_400
    assert f'{GCS_BARS_PREFIX}/2026-12-16/2330.json' in bucket.store

    # 3) Second call hits GCS cache -> zero research calls, identical digest!
    bars2, d2 = fetch_bars_cached(
        [('2330', '2026-12-16'), ('2412', '2026-12-16')],
        bucket=bucket, research_fetch=fake_fetch, usage_fetch=low_usage, session_counter=counter,
    )
    assert len(calls) == 1
    assert d1 == d2
    assert bars2 == bars

    # 4) Exceeding MAX_SYMBOL_SESSIONS_PER_EXECUTION (600) -> stops BEFORE fetching!
    counter_near_cap = {'count': MAX_SYMBOL_SESSIONS_PER_EXECUTION - 1, 'research_bytes': 0}
    with pytest.raises(ExecQuotaExceeded, match='opb_exec_symbol_session_cap'):
        fetch_bars_cached(
            [('2317', '2026-12-17'), ('2454', '2026-12-17')],
            bucket=bucket, research_fetch=fake_fetch, usage_fetch=ok_usage, session_counter=counter_near_cap,
        )
    assert len(calls) == 1


def test_backfill_budget_v3_and_three_night_retry_terminal_booking(monkeypatch):
    """SPEC §3.3, §4.3, §5.3: BACKFILL_DATES_PER_RUN_V3==8, research_bytes in receipt,
    and 3-night retry books terminal exec_unavailable for challenger or verdict for base."""
    assert BACKFILL_DATES_PER_RUN == 10
    assert BACKFILL_DATES_PER_RUN_V3 == 8
    assert EXEC_RETRY_MAX_NIGHTS == 3

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'challenger', 'risk_aversion': 3.5}])
    ctx = context_identity(policy, policy['artifact']['l3_identity'])
    arms_list = [(a['id'], a['definition_digest']) for a in arm_policies(
        policy, {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
                 'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
    )]
    base_d = dict(arms_list)['base']
    chal_d = dict(arms_list)['challenger']

    # Setup in-memory learning, paper, market DBs.
    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('''
        CREATE TABLE canonical_market_daily (
            stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL
        )
    ''')
    for sym, px in [('0050', 195.0), ('2330', 1000.0), ('2412', 120.0)]:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-01','finlab.price',?,?,?,?)", (sym, px, px, px, px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-02','finlab.price',?,?,?,?)", (sym, px, px * 1.02, px, px * 1.02))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute('CREATE TABLE l4_portfolio_plans_v1 (account_id INT, signal_date TEXT, activated INT, plan_id TEXT, allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)')
    paper_conn.execute('CREATE TABLE paper_orders (account_id INT, side TEXT, created_at TEXT, symbol TEXT, shares INT, price REAL, note TEXT)')
    paper_conn.execute("INSERT INTO l4_portfolio_plans_v1 VALUES (1,'2026-12-01',1,'p1','s1','2026-12-01T16:00:00Z','{}')")
    paper = SQLiteProxy(paper_conn)

    # Stub _solve_arms so replay_day_exec_v3 focuses cleanly on execution + retry semantics.
    import services.l4_opb_arm_replay as arm_replay_mod
    fake_solved = {
        'snapshot_id': 's1', 'plan_id': 'p1', 'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0, 'row_kind': ROW_LIVE, 'consistency': 'verified', 'solve_failed': {},
        'targets': {
            base_d: {'weights': {'2330': 0.45}, 'current': {}, 'replay_plan_id': 'rp-base',
                     'effective_digest': '1' * 64, 'inert': False},
            chal_d: {'weights': {'2412': 0.45}, 'current': {}, 'replay_plan_id': 'rp-chal',
                     'effective_digest': '2' * 64, 'inert': False},
        },
        'plans': {
            base_d: {'signal_date': '2026-12-01', 'weights': {'2330': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
            chal_d: {'signal_date': '2026-12-01', 'weights': {'2412': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
        },
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    def cli_chal_fails(payload):
        meta = {'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
                'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
                'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003}}
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        if payload['mode'] == 'entry':
            res = {}
            for tgt in payload['targets']:
                sym = tgt['symbol']
                if sym == '2412':
                    res[sym] = {'symbol': sym, 'status': 'execution_unknown', 'filled': False}
                else:
                    res[sym] = {'symbol': sym, 'status': 'filled', 'filled': True, 'fillMs': 1764637800000,
                                'fillMinute': '09:10', 'fillPrice': 1000.0, 'orLow': 990.0, 'reason': 'second_breakout',
                                'flatOpenMinutes': 0}
            return {'ok': True, 'meta': meta, 'results': res}
        return {'ok': True, 'meta': meta, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}

    fake_fetch = lambda syms, s, e: ({sym: [{'ts': f'{s} 09:01:00', 'open': 100, 'high': 101, 'low': 99, 'close': 100, 'volume': 1}] for sym in syms}, len(syms) * 1000)
    ok_usage = lambda: {'remaining_bytes': 500_000_000}

    # Night 1 & Night 2 via attach_daily_replay: challenger fails -> retry queued, NOT booked terminal yet.
    cfg = {'l4Distribution': policy}
    r1 = attach_daily_replay(cfg, '2026-12-03', clients={'paper': paper, 'learning': learning, 'market': market},
                             research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_chal_fails)
    assert r1['status'] == 'failed'
    assert r1['research_bytes'] > 0
    assert learning.query('SELECT * FROM l4_opb_arm_replay_v3') == []
    assert learning.query('SELECT attempts FROM l4_opb_arm_replay_retry_v1')[0]['attempts'] == 1

    r2 = attach_daily_replay(cfg, '2026-12-03', clients={'paper': paper, 'learning': learning, 'market': market},
                             research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_chal_fails)
    assert r2['status'] == 'failed'
    assert learning.query('SELECT * FROM l4_opb_arm_replay_v3') == []
    assert learning.query('SELECT attempts FROM l4_opb_arm_replay_retry_v1')[0]['attempts'] == 2

    # Night 3: challenger books terminal exec_unavailable, base books complete!
    r3 = attach_daily_replay(cfg, '2026-12-03', clients={'paper': paper, 'learning': learning, 'market': market},
                             research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_chal_fails)
    assert r3['status'] == 'ok'
    rows = {r['arm_id']: r for r in learning.query('SELECT arm_id,status,delta,exec_identical FROM l4_opb_arm_replay_v3')}
    assert rows['base']['status'] == 'complete'
    assert rows['challenger']['status'] == STATUS_EXEC_UNAVAILABLE
    assert rows['challenger']['delta'] == 0.0

    # Now verify Night 3 when BASE fails -> terminal verdict not_applicable:exec_unavailable!
    learning2 = _make_learning_db()
    learning2.batch_execute([(
        'INSERT INTO l4_opb_arm_replay_retry_v1 VALUES (?,?,?,?,?,?)',
        [ctx, '2026-12-01', 'failed', '{}', 2, '2026-12-02T00:00:00+00:00'],
    )])

    def cli_base_fails(payload):
        meta = {'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
                'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
                'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003}}
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        return {'ok': True, 'meta': meta, 'results': {t['symbol']: {'symbol': t['symbol'], 'status': 'execution_unknown', 'filled': False} for t in payload['targets']}}

    res_base = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-03',
        paper=paper, learning=learning2, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_base_fails,
    )
    assert res_base['status'] == 'not_applicable'
    assert res_base['reason'] == 'exec_unavailable'
    verdicts = learning2.query('SELECT status,reason FROM l4_opb_arm_replay_verdicts_v1')
    assert verdicts == [{'status': 'not_applicable', 'reason': 'exec_unavailable'}]


# ===========================================================================
# 6. Own-Book Tranche Re-Solve (M11) & Seal Parity (SPEC §6.2)
# ===========================================================================

def test_own_book_resolve_handles_arm_unique_and_missing_history_m11():
    """M11: Own-book tranche re-solve passes tranche holdings (not prod holdings) to run(),
    and gracefully reserves arm-unique holdings that dropped out of return_history."""
    captured = {}

    def fake_run(recs, pol, *, return_history, forced_arm):
        captured['holdings'] = deepcopy(pol['runtime']['account']['holdings'])
        captured['available_cash'] = pol['runtime']['account']['available_cash']
        captured['risk_limits'] = deepcopy(pol['runtime']['account']['risk_limits'])
        captured['forced_arm'] = forced_arm
        return [{'_l4_portfolio_plan': {
            'plan_id': 'resolved-plan',
            'weights': {h['symbol']: h['market_value'] / pol['runtime']['account']['nav'] for h in captured['holdings']},
            'targets': {h['symbol']: {'expected_return_gross': 0.01} for h in captured['holdings']},
            'sealed_execution': {'exit_rules': {}},
        }}]

    policy = _exec_policy()
    snapshot_content = {
        'inputs': {
            'recommendations': [{'symbol': '2330'}, {'symbol': '4958'}],
            'return_history': {
                '2330': [0.01] * 60,
                '4958': [0.01] * 60,
                # '9999' intentionally absent (arm-unique holding dropped out of pool)
            },
            'alpha_policy': {
                'l4Distribution': {
                    'runtime': {
                        'signal_date': '2026-12-16',
                        'l3_identity': policy['artifact']['l3_identity'],
                        'account': {
                            'nav': 1_000_000.0,
                            'available_cash': 800_000.0,
                            'holdings': [{'symbol': '2330', 'shares': 200, 'price': 1000.0, 'market_value': 200_000.0}],
                            'risk_limits': {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5, 'buys_halted': False},
                            'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
                        },
                    }
                }
            },
        }
    }

    plan = resolve_tranche_next_plan(
        snapshot_content=snapshot_content,
        live_policy=policy,
        arm_id='ra_3p5',
        tranche_holdings={
            '4958': {'shares': 500, 'price': 100.0, 'market_value': 50_000.0},
            '9999': {'shares': 1000, 'price': 100.0, 'market_value': 100_000.0},
        },
        tranche_nav=1_000_000.0,
        run=fake_run,
    )
    assert captured['forced_arm'] == 'ra_3p5'
    # Own-book replaced prod holding '2330' with arm-unique '4958'!
    assert [h['symbol'] for h in captured['holdings']] == ['4958']
    # '9999' (absent from return_history) had its 100k cash & 1 slot & 0.10 exposure reserved cleanly!
    assert captured['available_cash'] == pytest.approx(850_000.0)
    assert captured['risk_limits']['exposure_cap'] == pytest.approx(0.35)
    assert captured['risk_limits']['max_positions'] == 4
    # '9999' is absent from plan['targets'] -> TS swingDecayEvidence returns ehat_target_missing (skip).
    assert '9999' not in plan['targets']


@pytest.mark.skipif(
    not (SCRATCH_CACHE.is_dir() and SCRATCH_EXIT_RULES.is_file()),
    reason='Local frozen snapshots from m1c scratch not present',
)
def test_seal_parity_2_of_2_post_1212_and_documented_pre_1212_diffs(monkeypatch):
    """SPEC §6.2: Re-running l4_distribution_runtime.run on 2026-12-15 & 2026-12-16
    reproduces prod sealed exit_rules 2/2 EQUAL; pre-12/12 diffs are documented upgrade diffs (49dc95403)."""
    import os
    prior_bucket = os.environ.get('GCS_BUCKET_NAME')
    tools_dir = str(REPO_ROOT / 'tools')
    monkeypatch.syspath_prepend(tools_dir)
    try:
        import opb_v3_offline_replay as R
    finally:
        if prior_bucket is None:
            os.environ.pop('GCS_BUCKET_NAME', None)
        else:
            os.environ['GCS_BUCKET_NAME'] = prior_bucket
    from services.l4_distribution_runtime import run

    recs = {r['signal_date']: r for r in R.load_records(str(SCRATCH_CACHE))}
    refs = R.reference_policies(list(recs.values()))
    prod_raw = json.loads(SCRATCH_EXIT_RULES.read_text(encoding='utf-8'))[0]['results']
    prod = {x['signal_date']: json.loads(x['er'] or '{}') for x in prod_raw}

    def _project_rules(rules: dict) -> dict:
        return {
            sym: {
                'mode': rule.get('mode'),
                'reason': rule.get('reason'),
                'forced_weight': rule.get('forced_weight'),
                'credits': [c['symbol'] for c in (rule.get('credits') or [])],
            }
            for sym, rule in (rules or {}).items()
        }

    # Post-12/12 (current seal code 49dc95403): MUST be 2/2 EQUAL!
    for day in ('2026-12-15', '2026-12-16'):
        rec = recs[day]
        key = json.dumps(rec['inputs']['l4Distribution']['runtime']['l3_identity'], sort_keys=True)
        policy, _, _ = R.emulated_policy(refs[key], rec['inputs']['l4Distribution']['runtime'], {'id': 'base'})
        out = run(deepcopy(rec['inputs']['recommendations']), policy, return_history=rec['inputs']['return_history'])
        se = out[0]['_l4_portfolio_plan'].get('sealed_execution') or {}
        assert _project_rules(se.get('exit_rules') or {}) == _project_rules(prod[day]), f'Seal parity failed on {day}'

    # Pre-12/12: explicitly document expected diffs from commit 49dc95403 (cash_or_risk_preferred -> per-name reasons).
    for day in ('2026-12-03', '2026-12-04', '2026-12-08', '2026-12-09'):
        rec = recs[day]
        key = json.dumps(rec['inputs']['l4Distribution']['runtime']['l3_identity'], sort_keys=True)
        policy, _, _ = R.emulated_policy(refs[key], rec['inputs']['l4Distribution']['runtime'], {'id': 'base'})
        out = run(deepcopy(rec['inputs']['recommendations']), policy, return_history=rec['inputs']['return_history'])
        se = out[0]['_l4_portfolio_plan'].get('sealed_execution') or {}
        mine = _project_rules(se.get('exit_rules') or {})
        theirs = _project_rules(prod[day])
        assert mine != theirs
        assert all(v['reason'] == 'cash_or_risk_preferred' for v in theirs.values())

    # M11 real snapshot check on 2026-12-16 with arm-unique holding 4958:
    rec16 = deepcopy(recs['2026-12-16'])
    rt16 = rec16['inputs']['l4Distribution']['runtime']
    key16 = json.dumps(rt16['l3_identity'], sort_keys=True)
    ref16 = refs[key16]
    pol16_base, _, _ = R.emulated_policy(ref16, rt16, {'id': 'ra_3p5', 'constraints': {'risk_aversion': 3.5}})
    px_4958 = next(float(r['current_price']) for r in rec16['inputs']['recommendations']
                   if str(r.get('symbol') or r.get('stock_id')) == '4958')
    nav16 = float(rt16['account']['nav'])
    prod_holdings = {str(h['symbol']): {'shares': float(h['shares']), 'price': float(h['price']),
                                        'market_value': float(h['market_value'])}
                     for h in rt16['account']['holdings']}
    own_holdings = dict(prod_holdings)
    q4958 = int(0.0346 * nav16 / px_4958)
    own_holdings['4958'] = {'shares': q4958, 'price': px_4958, 'market_value': q4958 * px_4958}

    # Build a v3 policy wrapper matching resolve_tranche_next_plan's live_policy contract.
    live16 = deepcopy(pol16_base)
    live16.pop('runtime', None)
    live16['opb']['arms'] = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    from services.l4_distribution_runtime import distribution_policy_identity
    live16['opb']['approved_policy_identity'] = distribution_policy_identity(live16, rt16['l3_identity'])

    snap16_content = {
        'inputs': {
            'recommendations': rec16['inputs']['recommendations'],
            'return_history': rec16['inputs']['return_history'],
            'alpha_policy': {'l4Distribution': rec16['inputs']['l4Distribution']},
        }
    }
    plan_prod = resolve_tranche_next_plan(
        snapshot_content=snap16_content, live_policy=live16, arm_id='ra_3p5',
        tranche_holdings=prod_holdings, tranche_nav=nav16,
    )
    plan_own = resolve_tranche_next_plan(
        snapshot_content=snap16_content, live_policy=live16, arm_id='ra_3p5',
        tranche_holdings=own_holdings, tranche_nav=nav16,
    )
    assert plan_own['targets']['4958']['current_weight'] > 0
    assert plan_prod['targets']['4958']['current_weight'] == 0
    assert plan_own['weights'] != plan_prod['weights']


# ===========================================================================
# 7. E7 Prod Events, Warm Start v3 Table Switch, Allocator Source Identity
# ===========================================================================

def test_load_portfolio_risk_events_and_warm_start_v3_and_source_identity():
    # Allocator source identity includes l4_opb_exec_replay.py.
    assert 'l4_opb_exec_replay.py' in allocator_runtime_source_identity()

    # E7 PortfolioRisk event parsing.
    p_conn = sqlite3.connect(':memory:')
    p_conn.executescript('''
        CREATE TABLE paper_orders (
            account_id INTEGER, side TEXT, created_at TEXT, symbol TEXT, shares INTEGER, price REAL, note TEXT
        );
        CREATE INDEX idx_paper_orders_account_side_created ON paper_orders(account_id, side, created_at DESC);
    ''')
    p_conn.execute(
        "INSERT INTO paper_orders VALUES (1,'sell','2026-12-09 01:20:15','2330',100,1000.0,?)",
        (json.dumps({'reason': '[PortfolioRisk] market_risk_red', 'targetExposure': 0.20}),),
    )
    p_conn.execute(
        "INSERT INTO paper_orders VALUES (1,'sell','2026-12-09 01:02:00','2412',347,164.5,?)",
        (json.dumps({'reason': '[intraday] [L4Target] plan=abc'}),),
    )
    events = load_portfolio_risk_events(SQLiteProxy(p_conn), '2026-12-09')
    assert len(events) == 1
    assert events[0]['minute'] == '09:20'
    assert events[0]['targetExposure'] == pytest.approx(0.20)
    assert '[PortfolioRisk]' in events[0]['reason']

    # Warm start hold_status respects PIT horizon=11 (not hardcoded 5).
    m_conn = sqlite3.connect(':memory:')
    m_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT)')
    for d in range(2, 13):
        m_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050', ?, 'finlab.price')", (f'2026-11-{d:02d}',))
    m_proxy = SQLiteProxy(m_conn)
    pol = _exec_policy()
    # 11 sessions (Nov 2..Nov 12): business_date=Nov 13 closes the 11-session hold; Nov 10 does not.
    assert hold_status(m_proxy.query, pol, '2026-11-01', '2026-11-13', horizon=11) is None
    assert hold_status(m_proxy.query, pol, '2026-11-01', '2026-11-10', horizon=11) == {
        'status': 'skipped', 'reason': 'hold_not_closed_before_cutover'
    }

    # auto_warm_start reads l4_opb_arm_replay_v3 and verifies COUNT(*) == MAX(exit_window).
    learning = _make_learning_db()
    pol['opb']['cutover_warm_start'] = {'enabled': True, 'max_observations': 1}
    ctx = context_identity(pol, pol['artifact']['l3_identity'])
    arms = arm_policies(pol, {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
                              'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425})
    for a in arms:
        for off in range(1, 4):
            _insert_v3(learning, [_sample_v3_row(
                ctx=ctx, signal_date='2026-11-01', known_date=f'2026-11-{off + 1:02d}',
                arm_digest=a['definition_digest'], arm_id=a['id'],
                offset=off, exit_window=3, row_kind=ROW_CUTOVER_WARM_START,
            )])
    p_conn.execute(
        'CREATE TABLE l4_portfolio_plans_v1 '
        '(plan_id TEXT, account_id INT, signal_date TEXT, activated INT, allocation_snapshot_id TEXT, payload_json TEXT, created_at TEXT)'
    )
    p_conn.execute(
        "INSERT INTO l4_portfolio_plans_v1 VALUES ('p1',1,'2026-11-01',1,'s1',?,'2026-11-01 23:00:00')",
        (json.dumps({'l3_identity': {'artifact_id': 'old'}}),),
    )
    p_conn.execute(
        "INSERT INTO l4_portfolio_plans_v1 VALUES ('p2',1,'2026-12-01',1,'s2',?,'2026-12-01 23:00:00')",
        (json.dumps({'l3_identity': pol['artifact']['l3_identity']}),),
    )
    warm_res = auto_warm_start(
        {'l4Distribution': pol, 'exit': {'swingMaxHoldSessions': 2}},
        '2026-12-01',
        clients={'paper': SQLiteProxy(p_conn), 'learning': learning, 'market': m_proxy},
    )
    assert warm_res['status'] == 'ok'
    assert warm_res['booked_days'] == 1


# ===========================================================================
# 8. Local SQLite EXPLAIN QUERY PLAN (SPEC §6.4 — ZERO SCAN)
# ===========================================================================

def test_sqlite_explain_query_plan_zero_scan():
    """SPEC §6.4: Every v3 ledger, context, warm-start, PIT params, and E7 query uses SEARCH (zero SCAN)."""
    conn = sqlite3.connect(':memory:')
    conn.executescript(MIGRATION_V3.read_text(encoding='utf-8'))
    conn.executescript(PAPER_SCHEMA.read_text(encoding='utf-8'))
    # Ensure paper_execution_params_daily_v1 exists even before TS migration is merged into paper.sql.
    conn.execute('''
        CREATE TABLE IF NOT EXISTS paper_execution_params_daily_v1 (
            trade_date TEXT PRIMARY KEY,
            raw_config_json TEXT NOT NULL,
            risk_params_json TEXT,
            gate_params_digest TEXT NOT NULL,
            gate_source_digest TEXT NOT NULL,
            exit_params_digest TEXT NOT NULL,
            exit_source_digest TEXT NOT NULL,
            payload_checksum TEXT NOT NULL
        )
    ''')

    queries = [
        (
            'v3_write_read',
            'SELECT arm_digest,session_offset,payload_checksum FROM l4_opb_arm_replay_v3 '
            'WHERE context_identity=? AND signal_date=?',
            ['a' * 64, '2026-12-16'],
        ),
        (
            'plan_context_read',
            'SELECT context_identity,signal_date,arm_digest,session_offset,exit_window,exec_identical '
            'FROM l4_opb_arm_replay_v3 WHERE context_identity=? AND known_date<=? '
            'ORDER BY known_date DESC,signal_date DESC,arm_digest,session_offset LIMIT ?',
            ['a' * 64, '2026-12-17', 5000],
        ),
        (
            'warm_start_count',
            'SELECT signal_date,row_kind,arm_digest,COUNT(*) AS n,MAX(exit_window) AS ew '
            'FROM l4_opb_arm_replay_v3 WHERE context_identity=? AND signal_date>=? AND signal_date<=? '
            'GROUP BY signal_date,row_kind,arm_digest',
            ['a' * 64, '2026-11-01', '2026-12-01'],
        ),
        (
            'e7_prod_orders_read',
            "SELECT created_at, symbol, shares, price, note FROM paper_orders "
            "WHERE account_id=1 AND side='sell' AND created_at>=? AND created_at<? ORDER BY created_at",
            ['2026-12-09', '2026-12-10'],
        ),
        (
            'pit_params_pk_read',
            'SELECT raw_config_json,risk_params_json,gate_params_digest,exit_params_digest '
            'FROM paper_execution_params_daily_v1 WHERE trade_date=?',
            ['2026-12-16'],
        ),
    ]

    for label, sql, params in queries:
        plan_rows = [row[3] for row in conn.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()]
        joined = ' | '.join(plan_rows)
        print(f'[EXPLAIN {label}] {joined}')
        assert any('SEARCH' in line for line in plan_rows), f'{label} missing SEARCH: {joined}'
        assert not any(line.startswith('SCAN') or ' SCAN ' in line for line in plan_rows), f'{label} has SCAN: {joined}'


def test_self_check_prod_execution_and_explain():
    """SPEC §6.2: nightly self-check compares chosen arm entries/exits vs prod paper_orders & events (SEARCH only)."""
    from services.l4_opb_exec_replay import self_check_prod_execution

    conn = sqlite3.connect(':memory:')
    conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))

    for label, sql, params in [
        (
            'self_check_orders_buy',
            "SELECT symbol, shares, price, created_at, note FROM paper_orders "
            "WHERE account_id=1 AND side='buy' AND created_at>=? AND created_at<=? ORDER BY created_at",
            ['2026-12-17 00:00:00', '2026-12-17 23:59:59'],
        ),
        (
            'self_check_events',
            "SELECT symbol, side, status, reason FROM paper_execution_events "
            "WHERE account_id=1 AND event_type='intraday_technical_decision' AND trade_date=?",
            ['2026-12-17'],
        ),
        (
            'pit_params_min_date_post_launch_guard',
            'SELECT MIN(trade_date) AS first_date FROM paper_execution_params_daily_v1',
            [],
        ),
        (
            'incumbent_pit_orders_by_symbol',
            'SELECT side, shares, price, created_at, note FROM paper_orders '
            'WHERE symbol=? AND created_at<=? AND account_id=1 ORDER BY created_at DESC LIMIT 64',
            ['2330', '2026-12-16 15:59:59'],
        ),
        (
            'incumbent_pit_or_range_pk',
            'SELECT or_low FROM paper_or_range_v1 WHERE account_id=1 AND trade_date=? AND symbol=?',
            ['2026-12-04', '2330'],
        ),
    ]:
        plan_rows = [row[3] for row in conn.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()]
        joined = ' | '.join(plan_rows)
        assert any('SEARCH' in line for line in plan_rows), f'{label} missing SEARCH: {joined}'
        assert not any(line.startswith('SCAN') or ' SCAN ' in line for line in plan_rows), f'{label} has SCAN: {joined}'

    class FakePaper:
        def __init__(self, buys, sells, events):
            self._buys, self._sells, self._events = buys, sells, events

        def query(self, sql, params):
            if "side='buy'" in sql:
                return self._buys
            if "side='sell'" in sql:
                return self._sells
            if 'paper_execution_events' in sql:
                return self._events
            return []

    rec = {
        'row_kind': ROW_LIVE,
        'status': 'complete',
        'known_date': '2026-12-17',
        'session_offset': 1,
        'weights_json': json.dumps({'2376': 0.2}),
        'current_json': json.dumps({'9958': 0.1}),
        'execution_json': json.dumps({
            'entries': {'2376': {'dw': 0.2, 'filled': True, 'fill_price': 230.0}},
            'exits': [{'symbol': '9958', 'minute': '09:00', 'shares': 1000, 'price': 59.9, 'reason': 'l4_unconditional'}],
        }),
    }
    matched = self_check_prod_execution(
        FakePaper(
            buys=[{'symbol': '2376', 'shares': 500, 'price': 230.0, 'created_at': '2026-12-17 09:25:00', 'note': json.dumps({'l4_plan_id': 'p1'})}],
            sells=[{'symbol': '9958', 'shares': 1000, 'price': 59.8, 'created_at': '2026-12-17 09:02:00', 'note': '{}'}],
            events=[{'symbol': '2376', 'side': 'buy', 'status': 'pass', 'reason': 'second_breakout'}],
        ),
        plan_id='p1', chosen_arm_id='base', chosen_records=[rec],
    )
    assert matched['mismatches'] == 0 and matched['checked_sessions'] == 1

    mismatched = self_check_prod_execution(
        FakePaper(buys=[], sells=[], events=[{'symbol': '2376', 'side': 'buy', 'status': 'wait', 'reason': 'waiting'}]),
        plan_id='p1', chosen_arm_id='base', chosen_records=[rec],
    )
    assert mismatched['mismatches'] == 2
    assert {d['kind'] for d in mismatched['details']} == {'entry', 'exit'}


@pytest.fixture(scope='module')
def compiled_exec_cli(tmp_path_factory):
    """Compile worker/src/lib/opbExecutionReplayCli.ts into a standalone Node CJS bundle (never skips on CI)."""
    import os
    import shutil
    import subprocess

    cli_env = os.environ.get('OPB_EXEC_REPLAY_CLI')
    if cli_env and Path(cli_env).exists():
        return Path(cli_env)
    node = shutil.which('node')
    assert node, 'Node runtime is required for real CLI e2e verification; do not skip'
    outfile = tmp_path_factory.mktemp('opb-exec-cli') / 'opbExecutionReplayCli.cjs'
    script = "require('esbuild').buildSync(" + json.dumps({
        'entryPoints': ['src/lib/opbExecutionReplayCli.ts'],
        'outfile': str(outfile),
        'bundle': True,
        'platform': 'node',
        'format': 'cjs',
    }) + ')'
    subprocess.run([node, '-e', script], cwd=REPO_ROOT / 'worker', check=True, capture_output=True, text=True)
    assert outfile.exists()
    return outfile


def test_real_node_cli_params_entry_exit_roundtrip(compiled_exec_cli):
    """End-to-end Python -> real compiled Node CLI contract test (never skips)."""
    from services.l4_opb_exec_replay import invoke_exec_cli

    raw_cfg = {
        'position': {'strongBreakoutMaxEntryChasePct': 0.018, 'minPositionValue': 30000, 'maxPositions': 5},
        'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
        'l4Distribution': {'operating_mode': 'r33_roster_isotonic_v1'},
        'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
    }
    resp = invoke_exec_cli({'mode': 'params', 'rawTradingConfig': raw_cfg}, cli_path=compiled_exec_cli)
    assert resp['ok'] is True
    assert resp['meta']['exitWindow'] == 11
    assert len(resp['meta']['gateParamsDigest']) == 64
    assert len(resp['meta']['exitParamsDigest']) == 64

    # Dynamic H: swingMaxHoldSessions=7 -> exitWindow=8 (not hardcoded 11)
    raw_cfg_7 = {**raw_cfg, 'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 7}}
    resp7 = invoke_exec_cli({'mode': 'params', 'rawTradingConfig': raw_cfg_7}, cli_path=compiled_exec_cli)
    assert resp7['meta']['exitWindow'] == 8

    # Fail-closed on invalid exit config
    bad_cfg = {**raw_cfg, 'exit': {'swingHardStopPct': 0.5, 'swingMaxHoldSessions': 10}}
    with pytest.raises(RuntimeError):
        invoke_exec_cli({'mode': 'params', 'rawTradingConfig': bad_cfg}, cli_path=compiled_exec_cli)


def _synth_kbars_for_date(trade_date: str, px: float = 100.0):
    from datetime import datetime, timedelta, timezone
    open_utc = datetime.fromisoformat(f'{trade_date}T01:00:00+00:00')  # 09:00 TW
    rows = []
    for i in range(270):
        if 265 <= i < 269:
            continue
        end_tw = open_utc + timedelta(minutes=i + 1, hours=8)
        rows.append({
            'ts': end_tw.strftime('%Y-%m-%dT%H:%M:%S+08:00'),
            'open': px, 'high': px + 0.5, 'low': px - 0.5, 'close': px, 'volume': 100,
        })
    return rows


def test_replay_day_exec_v3_real_cli_e2e_incumbent_pit_nondefault_risk_and_offset2(compiled_exec_cli, monkeypatch):
    """CR r1 必修-1 + Wei AQ Q1(a) + 必修-2 + 必修-4 real-CLI E2E:
    - Real compiled Node CLI invoked for params, entry, and exit across offset=1 AND offset=2.
    - Non-default risk config {order:{maxDailyBuyOrders:3}, position:{maxPerSector:3}} stored in
      paper_execution_params_daily_v1 and verified via load_pit_execution_params -> real CLI.
    - Prod PIT incumbent (2330) already held 8 sessions by S -> hits E5 time_stop (age=10) at offset=2!
    """
    import services.l4_opb_arm_replay as arm_replay_mod
    from services.l4_opb_exec_replay import invoke_exec_cli

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'chal', 'risk_aversion': 3.5}])
    arms = arm_replay_mod._arms(policy)
    base_d = dict(arms)['base']
    chal_d = dict(arms)['chal']

    # Build 12 trading days: d0..d8 (9 sessions up to S=d8), entry=d9 (offset 1, age 9), d10 (offset 2, age 10 -> E5 time_stop!)
    all_days = [
        '2026-11-18', '2026-11-19', '2026-11-20', '2026-11-23', '2026-11-24',
        '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-30',  # S = 2026-11-30 (entry on 2026-11-18 = 8 prior closes -> age 8 after S)
        '2026-12-01', '2026-12-02', '2026-12-03',
    ]
    signal_date = '2026-11-30'
    entry_day = '2026-12-01'
    offset2_day = '2026-12-02'

    raw_cfg = {
        'position': {'strongBreakoutMaxEntryChasePct': 0.018, 'minPositionValue': 30000, 'maxPositions': 5},
        'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
        'l4Distribution': {**policy, 'operating_mode': 'r33_roster_isotonic_v1'},
        'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
    }
    non_default_risk = {'order': {'maxDailyBuyOrders': 3}, 'position': {'maxPerSector': 3}}
    real_cli = lambda payload: invoke_exec_cli(payload, cli_path=compiled_exec_cli)
    params_meta = real_cli({'mode': 'params', 'rawTradingConfig': raw_cfg, 'rawRiskConfig': non_default_risk})['meta']
    assert params_meta['exitParams']['maxDailyBuyOrders'] == 3
    assert params_meta['exitParams']['maxPerSector'] == 3

    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute(
        'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
    )
    for d in all_days:
        for sym, px in [('0050', 195.0), ('2330', 100.0), ('2412', 50.0)]:
            market_conn.execute(
                "INSERT INTO canonical_market_daily VALUES (?,?,'finlab.price',?,?,?,?)",
                (sym, d, px, px, px, px),
            )
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    # Insert non-default PIT params snapshots for BOTH offset 1 (12-01) and offset 2 (12-02) in exact Worker nested format.
    for td in (entry_day, offset2_day):
        paper_conn.execute(
            'INSERT INTO paper_execution_params_daily_v1 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
            (
                td, 'paper-execution-params-daily-v1',
                json.dumps(params_meta['gateParams']), json.dumps(params_meta['exitParams']),
                params_meta['gateParamsDigest'], params_meta['gateSourceDigest'],
                params_meta['exitParamsDigest'], params_meta['exitSourceDigest'],
                json.dumps(raw_cfg), json.dumps(non_default_risk), 'p' * 64, f'{td}T01:01:00Z',
            ),
        )
    # Prod PIT incumbent 2330 entered on 2026-11-18 (09:20 TW = 01:20 UTC) at 100.0 with paper_or_range_v1 or_low = 98.5.
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',2000,100.0,285,0,200285,'{}','2026-11-18 01:20:00')"
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-11-18','2330',101.0,98.5,'shioaji',1763428500000)"
    )
    paper_conn.execute(
        'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) '
        'VALUES (?,?,?,?,?,?,?,?)',
        ('p-e2e', 1, signal_date, 'b' * 64, 1, 'snap-e2e', json.dumps({'execution_scope': 'paper', 'opb': {'arm_id': 'base'}}), f'{signal_date} 23:00:00'),
    )
    paper = SQLiteProxy(paper_conn)

    def make_plan(sig_d, w_map):
        return {
            'schema_version': 'l4-portfolio-plan-v1',
            'owner': 'l4_distribution',
            'account_id': 1,
            'signal_date': sig_d,
            'parent_plan_id': None,
            'plan_id': 'a' * 64,
            'policy_identity': 'b' * 64,
            'model_checksum': 'c' * 64,
            'nav_at_decision': 1_000_000.0,
            'execution_scope': 'paper',
            'account_anchor': {'order_watermark': 1, 'cash': 800_000.0, 'positions': [{'symbol': '2330', 'shares': 2000}], 'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0}},
            'weights': w_map,
            'targets': {s: {'weight': w, 'current_weight': 0.20 if s == '2330' else 0.0, 'locked': False, 'expected_return_gross': 0.02} for s, w in w_map.items()},
            'constraints': {'exposure_cap': 0.45, 'name_cap': 0.25, 'min_weight': 0.03, 'max_positions': 5},
            'proof': {'within_tolerance': True, 'absolute_objective_gap': 0, 'tolerance': 1e-8, 'evaluated_candidate_count': len(w_map), 'preselection': False},
            'opb': {'enabled': True, 'status': 'learned_policy', 'arm_id': 'base'},
            'sealed_execution': {'schema_version': 'l4-sealed-execution-v1', 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal', 'exit_rules': {}},
            'r33_projection': {},
        }

    fake_solved = {
        'snapshot_id': 'snap-e2e',
        'plan_id': 'p-e2e',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0,
        'solve_failed': {},
        'consistency': 'verified',
        'row_kind': ROW_LIVE,
        'targets': {
            base_d: {'weights': {'2330': 0.20, '2412': 0.20}, 'current': {'2330': 0.20}, 'replay_plan_id': 'rp-b', 'effective_digest': '1' * 64, 'inert': False},
            chal_d: {'weights': {'2330': 0.20, '2412': 0.15}, 'current': {'2330': 0.20}, 'replay_plan_id': 'rp-c', 'effective_digest': '2' * 64, 'inert': False},
        },
        'plans': {
            base_d: make_plan(signal_date, {'2330': 0.20, '2412': 0.20}),
            chal_d: make_plan(signal_date, {'2330': 0.20, '2412': 0.15}),
        },
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    # Fake s_{k-1} snapshot + fake run() for offset=2 re-solve.
    fake_snap = {
        'inputs': {
            'recommendations': [{'symbol': '2330', 'sector': 'Tech'}, {'symbol': '2412', 'sector': 'Telecom'}],
            'return_history': {'2330': [0.01] * 60, '2412': [0.01] * 60},
            'alpha_policy': {'l4Distribution': {'runtime': {
                'signal_date': entry_day,
                'l3_identity': policy['artifact']['l3_identity'],
                'account': {'nav': 1_000_000.0, 'available_cash': 800_000.0,
                            'holdings': [{'symbol': '2330', 'shares': 2000, 'price': 100.0, 'market_value': 200_000.0, 'sector': 'Tech'}],
                            'risk_limits': {'exposure_cap': 0.45, 'name_cap': 0.25, 'max_positions': 5, 'buys_halted': False},
                            'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425}},
            }}},
        }
    }
    fake_run = lambda recs, pol, *, return_history, forced_arm: [{'_l4_portfolio_plan': make_plan(entry_day, {'2330': 0.20})}]
    fake_fetch = lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 195.0 if sym == '0050' else (100.0 if sym == '2330' else 50.0)) for sym in syms}, len(syms) * 14_000)
    ok_usage = lambda: {'remaining_bytes': 500_000_000}

    # Run replay_day_exec_v3 through business_date='2026-12-03' -> books BOTH offset=1 (12-01) AND offset=2 (12-02) via REAL Node CLI!
    res = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-03',
        paper=paper, learning=learning, market=market,
        raw_config=raw_cfg, raw_risk_config=non_default_risk,
        run=fake_run, research_fetch=fake_fetch, usage_fetch=ok_usage,
        cli_runner=real_cli, snapshot_loader=lambda prev_d, td: deepcopy(fake_snap),
    )
    assert res['status'] == 'materialized', res
    assert res['rows'] == 4  # 2 arms x 2 offsets
    rows = learning.query('SELECT arm_id, session_offset, status, params_source, execution_json FROM l4_opb_arm_replay_v3 ORDER BY arm_id, session_offset')
    assert len(rows) == 4
    assert all(r['status'] == 'complete' for r in rows)
    assert all(r['params_source'] == 'worker_daily_snapshot' for r in rows)

    # Verify Wei AQ Q1(a): incumbent 2330 (entered 2026-11-18) held 9 sessions on offset 1 (no exit),
    # then hit age=10 -> E5 time_stop at 13:24 on offset 2!
    base_o1 = json.loads([r['execution_json'] for r in rows if r['arm_id'] == 'base' and r['session_offset'] == 1][0])
    base_o2 = json.loads([r['execution_json'] for r in rows if r['arm_id'] == 'base' and r['session_offset'] == 2][0])
    assert base_o1['exits'] == []
    assert len(base_o2['exits']) == 1
    assert base_o2['exits'][0]['symbol'] == '2330'
    assert base_o2['exits'][0]['reason'] == 'time_stop'
    assert base_o2['exits'][0]['minute'] == '13:24'
    assert base_o2['exits'][0]['shares'] == 2000


def test_incumbent_missing_pit_state_fails_closed():
    """CR r1 必修-1 + Wei AQ Q1(a): missing PIT order or OR low fails closed (ExecUnavailableError), never resets to open1."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper = SQLiteProxy(paper_conn)

    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-01','finlab.price',100,100,100,100)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-01','finlab.price',195,195,195,195)")
    market = SQLiteProxy(market_conn)

    # 1) No paper_orders row -> fail closed
    with pytest.raises(ExecUnavailableError, match='incumbent_pit_orders_missing'):
        load_incumbent_pit_states(paper, market, signal_date='2026-12-01', symbols=['2330'], proxy='0050')

    # 2) Pre-2026-12-04 buy missing paper_or_range_v1 and missing kbar loader -> fail closed (kbar_missing)
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',1000,100.0,142,0,100142,'{}','2026-12-01 01:20:00')"
    )
    with pytest.raises(ExecUnavailableError, match='incumbent_pit_or_low_kbar_missing'):
        load_incumbent_pit_states(paper, market, signal_date='2026-12-01', symbols=['2330'], proxy='0050')

    # 3) Post-2026-12-04 buy missing paper_or_range_v1 -> ALWAYS fail closed (never falls back to kbars or note)
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,100,100)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-04','finlab.price',195,195,195,195)")
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',1000,105.0,150,0,105150,'{\"entry_authorization\":{\"orLow\":99.0}}','2026-12-04 01:20:00')"
    )
    with pytest.raises(ExecUnavailableError, match='incumbent_pit_or_low_missing'):
        load_incumbent_pit_states(
            paper, market, signal_date='2026-12-04', symbols=['2330'], proxy='0050',
            or15_bar_loader=lambda s, d: _synth_kbars_for_date(d, 105.0),
            cli_runner=lambda payload: {'ok': True, 'results': {'2330': {'orLow': 104.0, 'orHigh': 106.0}}},
        )


def test_refresh_before_plan_skips_exec_aware_with_zero_io():
    """CR r1 必修-3: refresh_before_plan skips exec-aware v3 immediately with zero DB/snapshot/run/research/CLI calls."""
    from services.l4_opb_arm_replay import refresh_before_plan

    class ExplodingProxy:
        def query(self, *a, **kw):
            raise AssertionError('DB must not be queried by refresh_before_plan under exec-aware v3')
        def batch_execute(self, *a, **kw):
            raise AssertionError('DB must not be written by refresh_before_plan under exec-aware v3')

    policy = _exec_policy()
    out = refresh_before_plan(
        {'l4Distribution': policy},
        '2026-12-17',
        clients={'paper': ExplodingProxy(), 'learning': ExplodingProxy(), 'market': ExplodingProxy()},
    )
    assert out == {'status': 'skipped', 'reason': 'exec_aware_nightly_owner'}


def test_fees_single_owner_no_hardcode_defaults_fail_closed():
    """CR r1 必修-5: missing or invalid commission/tax fails closed without hardcoded 0.001425/0.003 defaults."""
    from services.l4_opb_exec_replay import _fees_from_pit_meta

    assert _fees_from_pit_meta({'exitParams': {'commission': 0.001, 'tax': 0.002}}) == {
        'buy_cost': 0.001, 'sell_cost': 0.003,
    }
    for bad in ({}, {'exitParams': {}}, {'exitParams': {'commission': 0.001}}, {'exitParams': {'tax': 0.003}},
                {'exitParams': {'commission': -0.01, 'tax': 0.003}}):
        with pytest.raises(ValueError, match='opb_exec_fees_missing'):
            _fees_from_pit_meta(bad)


def test_pit_params_post_launch_missing_snapshot_fails_closed_not_booking_kv():
    """CR r1 必修-6: pre-launch days (< first_snapshot_date) allow booking_time_kv;
    post-launch days (>= first_snapshot_date) with missing snapshot MUST fail closed (ExecUnavailableError)."""
    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper_conn.execute(
        'INSERT INTO paper_execution_params_daily_v1 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
        ('2026-12-10', 'paper-execution-params-daily-v1', '{}', '{}',
         'g' * 64, 's' * 64, 'e' * 64, 'x' * 64,
         json.dumps({'exit': {'swingMaxHoldSessions': 10}}), json.dumps({'order': {'maxDailyBuyOrders': 5}}),
         'p' * 64, '2026-12-10T01:01:00Z'),
    )
    paper = SQLiteProxy(paper_conn)
    fake_cli = lambda payload: {'ok': True, 'meta': {
        'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
        'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
        'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003},
    }}

    # Pre-launch date (< 2026-12-10): booking_time_kv allowed
    pre = load_pit_execution_params(paper, '2026-12-09', raw_trading_config={}, cli_runner=fake_cli)
    assert pre['params_source'] == 'booking_time_kv'

    # Post-launch date (>= 2026-12-10) missing snapshot: MUST fail closed!
    with pytest.raises(ExecUnavailableError, match='opb_exec_pit_snapshot_missing_post_launch'):
        load_pit_execution_params(paper, '2026-12-11', raw_trading_config={}, cli_runner=fake_cli)


def test_resolve_tranche_arm_unique_holding_does_not_borrow_other_sector():
    """CR r1 建議-3 & 建議-1: arm-unique holding keeps its own sector (not orig_holdings[0].sector),
    and v3 distribution context SQL omits unused weights_json/current_json."""
    captured = {}

    def fake_run(recs, pol, *, return_history, forced_arm):
        captured['holdings'] = deepcopy(pol['runtime']['account']['holdings'])
        return [{'_l4_portfolio_plan': {'plan_id': 'p', 'weights': {}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}}}]

    policy = _exec_policy()
    snap = {'inputs': {
        'recommendations': [{'symbol': '2330', 'sector': 'Semiconductors'}, {'symbol': '4958', 'sector': 'PCB'}],
        'return_history': {'2330': [0.01] * 60, '4958': [0.01] * 60},
        'alpha_policy': {'l4Distribution': {'runtime': {
            'signal_date': '2026-12-16', 'l3_identity': policy['artifact']['l3_identity'],
            'account': {
                'nav': 1_000_000.0, 'available_cash': 800_000.0,
                'holdings': [{'symbol': '2330', 'shares': 200, 'price': 1000.0, 'market_value': 200_000.0, 'sector': 'Semiconductors'}],
                'risk_limits': {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5, 'buys_halted': False},
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
        }}},
    }}
    resolve_tranche_next_plan(
        snapshot_content=snap, live_policy=policy, arm_id='ra_3p5',
        tranche_holdings={'4958': {'shares': 500, 'price': 100.0, 'market_value': 50_000.0}},
        tranche_nav=1_000_000.0, run=fake_run,
    )
    assert captured['holdings'][0]['symbol'] == '4958'
    assert captured['holdings'][0]['sector'] == 'PCB'

    # 建議-1: l4_distribution_context v3 query omits weights_json/current_json
    ctx_src = (REPO_ROOT / 'ml-controller/services/l4_distribution_context.py').read_text(encoding='utf-8')
    v3_section = ctx_src.split('FROM l4_opb_arm_replay_v3')[0].split('is_exec_aware_reward(frozen)')[-1]
    assert 'weights_json' not in v3_section and 'current_json' not in v3_section


def test_incumbent_same_day_split_fills_uses_first_fill_price_not_vwap():
    """CR r2 必修-9 (case 1): same-day continuation split fills keep first fill price (NOT VWAP), matching prod paperEntryTasks.ts:2487."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    auth_note = json.dumps({'entry_authorization': {'id': 'plan1:rev1:2026-12-04:2330'}})
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) VALUES "
        "(1,'2330','TSMC','buy',1000,100.0,142,0,100142,?,'2026-12-04 01:20:00'),"
        "(1,'2330','TSMC','buy',1000,102.0,145,0,102145,?,'2026-12-04 01:21:00'),"
        "(1,'2330','TSMC','buy',1000,104.0,148,0,104148,?,'2026-12-04 01:22:00')",
        (auth_note, auth_note, auth_note),
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-12-04','2330',101.0,98.5,'shioaji',1764810900000)"
    )
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,103,100,103)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-04','finlab.price',195,196,195,196)")

    states, _ = load_incumbent_pit_states(
        SQLiteProxy(paper_conn), SQLiteProxy(market_conn),
        signal_date='2026-12-04', symbols=['2330'], proxy='0050',
    )
    assert states['2330']['entryDate'] == '2026-12-04'
    assert states['2330']['entryPrice'] == pytest.approx(100.0)  # first fill, NOT VWAP 102.0
    assert states['2330']['entryOrLow'] == pytest.approx(98.5)
    assert states['2330']['orLowSource'] == 'paper_or_range_v1'


def test_incumbent_cross_day_add_overwrites_entry_date_and_price():
    """CR r2 必修-9 (case 2): cross-day non-continuation add overwrites entryDate/entryPrice/entryOrLow to the add day's first fill."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) VALUES "
        "(1,'2330','TSMC','buy',1000,100.0,142,0,100142,'{}','2026-12-04 01:20:00'),"
        "(1,'2330','TSMC','buy',1000,110.0,156,0,110156,'{}','2026-12-08 01:25:00'),"
        "(1,'2330','TSMC','buy',500,112.0,79,0,56079,'{}','2026-12-08 01:26:00')"
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) VALUES "
        "(1,'2026-12-04','2330',101.0,98.0,'shioaji',1764810900000),"
        "(1,'2026-12-08','2330',111.0,107.5,'shioaji',1765156500000)"
    )
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    for d, px in [('2026-12-04', 100.0), ('2026-12-07', 105.0), ('2026-12-08', 111.0)]:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330',?,'finlab.price',?,?,?,?)", (d, px, px, px, px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))

    states, cal = load_incumbent_pit_states(
        SQLiteProxy(paper_conn), SQLiteProxy(market_conn),
        signal_date='2026-12-08', symbols=['2330'], proxy='0050',
    )
    assert states['2330']['entryDate'] == '2026-12-08'
    assert states['2330']['entryPrice'] == pytest.approx(110.0)  # add day's first fill (not 100.0, not VWAP)
    assert states['2330']['entryOrLow'] == pytest.approx(107.5)
    assert cal == ['2026-12-08']


def test_incumbent_corporate_action_reconstructs_price_adjustments_and_real_cli_no_false_stop(compiled_exec_cli):
    """CR r2 必修-10: reconstruct corporate action priceAdjustments from canonical_market_daily adj_close/close,
    verify real compiled Node CLI does not false-trigger hard_stop/ORL post-split and triggers real stop at -10%."""
    from services.l4_opb_exec_replay import invoke_exec_cli, load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',1000,100.0,142,0,100142,'{}','2026-12-04 01:20:00')"
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-12-04','2330',101.0,98.0,'shioaji',1764810900000)"
    )
    # 2-for-1 split effective 2026-12-07: raw close 100 -> 50, adj_close stays 50 -> ratio jumps 0.5 -> 1.0 (factor=0.5).
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,50,50)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-07','finlab.price',50,50,50,50)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-04','finlab.price',195,195,195,195)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-07','finlab.price',195,195,195,195)")

    states, prior_cal = load_incumbent_pit_states(
        SQLiteProxy(paper_conn), SQLiteProxy(market_conn),
        signal_date='2026-12-07', symbols=['2330'], proxy='0050',
    )
    st = states['2330']
    assert st['entryPrice'] == pytest.approx(50.0)
    assert st['entryOrLow'] == pytest.approx(49.0)
    assert st['priceAdjustments'] == [{'effectiveDate': '2026-12-07', 'factor': pytest.approx(0.5)}]

    raw_cfg = {
        'position': {'strongBreakoutMaxEntryChasePct': 0.018, 'minPositionValue': 30000, 'maxPositions': 5},
        'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
        'l4Distribution': {**_exec_policy(), 'operating_mode': 'r33_roster_isotonic_v1'},
        'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
    }
    # At post-split price 48.0 (> 50*0.90=45.0): real Node CLI must HOLD (0 false exits).
    hold_resp = invoke_exec_cli({
        'mode': 'exit',
        'tradeDate': '2026-12-08',
        'signalDate': '2026-12-07',
        'calendar': [*prior_cal, '2026-12-08'],
        'rawTradingConfig': raw_cfg,
        'trancheNav': 1_000_000.0,
        'plan': None,
        'positions': [{
            'symbol': '2330', 'shares': 1000, 'originalShares': 1000,
            'entryDate': st['entryDate'], 'entryPrice': st['entryPrice'], 'entryOrLow': st['entryOrLow'],
            'entryFillMs': None, 'swingState': None, 'priceAdjustments': st['priceAdjustments'],
            'priorCloses': st['priorCloses'], 'rawKbars': _synth_kbars_for_date('2026-12-08', 48.0),
            'adjFactor': 1.0, 'weakness': 0.0,
        }],
    }, cli_path=compiled_exec_cli)
    assert hold_resp['ok'] is True
    assert hold_resp['events'] == []

    # At post-split price 44.5 (<= 50*0.90=45.0): real Node CLI triggers hard_stop cleanly.
    stop_resp = invoke_exec_cli({
        'mode': 'exit',
        'tradeDate': '2026-12-08',
        'signalDate': '2026-12-07',
        'calendar': [*prior_cal, '2026-12-08'],
        'rawTradingConfig': raw_cfg,
        'trancheNav': 1_000_000.0,
        'plan': None,
        'positions': [{
            'symbol': '2330', 'shares': 1000, 'originalShares': 1000,
            'entryDate': st['entryDate'], 'entryPrice': st['entryPrice'], 'entryOrLow': st['entryOrLow'],
            'entryFillMs': None, 'swingState': None, 'priceAdjustments': st['priceAdjustments'],
            'priorCloses': st['priorCloses'], 'rawKbars': _synth_kbars_for_date('2026-12-08', 44.5),
            'adjFactor': 1.0, 'weakness': 0.0,
        }],
    }, cli_path=compiled_exec_cli)
    assert stop_resp['ok'] is True
    assert len(stop_resp['events']) == 1
    assert stop_resp['events'][0]['reason'] == 'hard_stop'


def test_incumbent_pre_1204_or15_from_research_kbars_and_per_day_cache(compiled_exec_cli, monkeypatch):
    """Wei 12/18 AQ Q2(b) + CR r2 建議-2:
    - Pre-2026-12-04 incumbent missing paper_or_range_v1 recomputes OR15 via real TS CLI mode='or15'
      and tags execution_json with or_low_source='research_kbar_or15' + limits entry.
    - Same-day cross-source OR15 parity on real b0_entry_parity.json.gz (2026-12-04:2412) via real Node CLI.
    - Per-signal-day incumbent cache queries paper_orders ONCE across 3 arms (not 3x)."""
    import gzip
    import services.l4_opb_arm_replay as arm_replay_mod
    from services.l4_opb_exec_replay import invoke_exec_cli

    real_cli = lambda payload: invoke_exec_cli(payload, cli_path=compiled_exec_cli)
    raw_cfg = {
        'position': {'strongBreakoutMaxEntryChasePct': 0.018, 'minPositionValue': 30000, 'maxPositions': 5},
        'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
        'l4Distribution': {**_exec_policy(), 'operating_mode': 'r33_roster_isotonic_v1'},
        'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
    }

    # 1) Cross-source same-day OR15 parity via real compiled Node CLI on real 2026-12-04:2412 fixture.
    b0 = json.loads(gzip.decompress((REPO_ROOT / 'worker/src/lib/fixtures/opbExecReplay/b0_entry_parity.json.gz').read_bytes()))
    latch_2412 = b0['orLatch']['2026-12-04:2412']
    cli_or = real_cli({
        'mode': 'or15',
        'tradeDate': '2026-12-04',
        'rawTradingConfig': raw_cfg,
        'targets': [{'symbol': '2412', 'rawKbars': b0['kbars']['2412_2026-12-04']}],
    })
    assert cli_or['ok'] is True
    assert cli_or['results']['2412']['orLow'] == pytest.approx(float(latch_2412['low']))
    assert cli_or['results']['2412']['orHigh'] == pytest.approx(float(latch_2412['high']))

    # 2) Full replay_day_exec_v3 with 3 arms & pre-12/04 incumbent (2026-12-02) missing paper_or_range_v1.
    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'c1', 'risk_aversion': 3.5}, {'id': 'c2', 'risk_aversion': 5.0}])
    arms = arm_replay_mod._arms(policy)
    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    for d in ('2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07'):
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330',?,'finlab.price',100,100,100,100)", (d,))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    # Buy on 2026-12-02 (< 2026-12-04), NO row in paper_or_range_v1!
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',2000,100.0,285,0,200285,'{}','2026-12-02 01:20:00')"
    )
    paper_conn.execute(
        'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) '
        'VALUES (?,?,?,?,?,?,?,?)',
        ('p-q2', 1, '2026-12-03', 'b' * 64, 1, 'snap-q2', json.dumps({'execution_scope': 'paper', 'opb': {'arm_id': 'base'}}), '2026-12-03 23:00:00'),
    )
    order_query_count = {'n': 0}
    base_paper = SQLiteProxy(paper_conn)

    class CountingPaperProxy:
        def query(self, sql, params=()):
            if 'FROM paper_orders' in sql and 'WHERE symbol=?' in sql:
                order_query_count['n'] += 1
            return base_paper.query(sql, params)
        def batch_execute(self, stmts):
            return base_paper.batch_execute(stmts)

    def make_plan():
        return {
            'schema_version': 'l4-portfolio-plan-v1', 'owner': 'l4_distribution', 'account_id': 1,
            'signal_date': '2026-12-03', 'parent_plan_id': None, 'plan_id': 'a' * 64,
            'policy_identity': 'b' * 64, 'model_checksum': 'c' * 64, 'nav_at_decision': 1_000_000.0,
            'execution_scope': 'paper',
            'account_anchor': {'order_watermark': 1, 'cash': 800_000.0, 'positions': [{'symbol': '2330', 'shares': 2000}], 'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0}},
            'weights': {'2330': 0.20}, 'targets': {'2330': {'weight': 0.20, 'current_weight': 0.20, 'locked': False, 'expected_return_gross': 0.02}},
            'constraints': {'exposure_cap': 0.45, 'name_cap': 0.25, 'min_weight': 0.03, 'max_positions': 5},
            'proof': {'within_tolerance': True, 'absolute_objective_gap': 0, 'tolerance': 1e-8, 'evaluated_candidate_count': 1, 'preselection': False},
            'opb': {'enabled': True, 'status': 'learned_policy', 'arm_id': 'base'},
            'sealed_execution': {'schema_version': 'l4-sealed-execution-v1', 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal', 'exit_rules': {}},
            'r33_projection': {},
        }

    fake_solved = {
        'snapshot_id': 'snap-q2', 'plan_id': 'p-q2',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425}, 'nav': 1_000_000.0,
        'solve_failed': {}, 'consistency': 'verified', 'row_kind': ROW_LIVE,
        'targets': {
            ad: {'weights': {'2330': 0.20}, 'current': {'2330': 0.20}, 'replay_plan_id': f'rp-{aid}', 'effective_digest': f'{i}' * 64, 'inert': False}
            for i, (aid, ad) in enumerate(arms, 1)
        },
        'plans': {ad: make_plan() for _, ad in arms},
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    res = replay_day_exec_v3(
        live=policy, signal_date='2026-12-03', business_date='2026-12-07',
        paper=CountingPaperProxy(), learning=learning, market=market,
        raw_config=raw_cfg, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 100.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=real_cli,
    )
    assert res['status'] == 'materialized', res
    assert res['rows'] == 3  # 3 arms x offset 1
    # 建議-2: paper_orders queried ONCE for 2330 across all 3 arms!
    assert order_query_count['n'] == 1
    rows = learning.query('SELECT execution_json FROM l4_opb_arm_replay_v3')
    assert len(rows) == 3
    for r in rows:
        ej = json.loads(r['execution_json'])
        assert ej['or_low_source'] == 'research_kbar_or15'
        assert ej['incumbent_or_low_sources'] == {'2330': 'research_kbar_or15'}
        assert 'incumbent_pre_1204_or_low_from_research_kbar_or15' in ej['limits']
        assert 'incumbent_s_day_pending_exit_not_reconstructed' in ej['limits']


def test_incumbent_orders_limit_64_truncation_fails_closed():
    """CR r2 建議-1: hitting LIMIT 64 without an earlier full reset fails closed (incumbent_pit_orders_truncated)."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    for i in range(64):
        hh = 1 + (i // 60)
        mm = i % 60
        paper_conn.execute(
            "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
            "VALUES (1,'2330','TSMC','buy',10,100.0,1,0,1001,'{}',?)",
            (f'2026-12-04 {hh:02d}:{mm:02d}:00',),
        )
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,100,100)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-04','finlab.price',195,195,195,195)")

    with pytest.raises(ExecUnavailableError, match='incumbent_pit_orders_truncated'):
        load_incumbent_pit_states(
            SQLiteProxy(paper_conn), SQLiteProxy(market_conn),
            signal_date='2026-12-04', symbols=['2330'], proxy='0050',
        )


def test_incumbent_same_day_distinct_auth_id_overwrites_entry_price():
    """CR r3 建議-1 (kills P3): two buys on the same day with distinct entry_authorization.id overwrite entryPrice."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    note1 = json.dumps({'entry_authorization': {'id': 'plan1:rev1:2026-12-04:2330'}})
    note2 = json.dumps({'entry_authorization': {'id': 'plan2:rev2:2026-12-04:2330'}})
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) VALUES "
        "(1,'2330','TSMC','buy',1000,100.0,142,0,100142,?,'2026-12-04 01:20:00'),"
        "(1,'2330','TSMC','buy',1000,106.0,151,0,106151,?,'2026-12-04 02:10:00')",
        (note1, note2),
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-12-04','2330',107.0,99.0,'shioaji',1764810900000)"
    )
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,105,100,105)")
    market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050','2026-12-04','finlab.price',195,195,195,195)")

    states, _ = load_incumbent_pit_states(
        SQLiteProxy(paper_conn), SQLiteProxy(market_conn),
        signal_date='2026-12-04', symbols=['2330'], proxy='0050',
    )
    assert states['2330']['entryDate'] == '2026-12-04'
    assert states['2330']['entryPrice'] == pytest.approx(106.0)


def test_session_corporate_action_on_s1_and_offset2_real_cli_and_fail_closed(compiled_exec_cli, monkeypatch):
    """CR r3 必修-11 (kills P7 + fail-closed checks):
    (a) Incumbent corporate action effective on S+1 (offset=1) scales entryPrice/entryOrLow, populates priceAdjustments,
        and real compiled Node CLI does not false-trigger hard_stop/ORL at post-split intraday price.
    (b) Held position corporate action effective on offset=2 accumulates priceAdjustments and scales swingState.entryPrice
        so real compiled Node CLI does not false-trigger hard_stop at post-second-split intraday price.
    (c) Invalid adj_factor or missing signal_date daily price fails closed (ExecUnavailableError)."""
    import services.l4_opb_arm_replay as arm_replay_mod
    from services.l4_opb_exec_replay import _apply_session_corporate_action, invoke_exec_cli

    # Fail-closed check on invalid factor
    with pytest.raises(ExecUnavailableError, match='corporate_action_factor_invalid'):
        _apply_session_corporate_action(
            {'symbol': '2330', 'entryPrice': 100.0, 'entryOrLow': 98.0},
            prev_adj_factor=0.0, cur_adj_factor=1.0, trade_day='2026-12-08',
        )

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'chal', 'risk_aversion': 3.5}])
    arms = arm_replay_mod._arms(policy)
    base_d = dict(arms)['base']
    chal_d = dict(arms)['chal']

    # Timeline: entry=12-04 (raw=100, adj=25 -> r=0.25), S=12-07 (raw=100, adj=25 -> r=0.25),
    # S+1=12-08 (first 2-for-1 split: raw=50, adj=25 -> r=0.50, step_f=0.5; intraday 48.0),
    # offset2=12-09 (second 2-for-1 split: raw=25, adj=25 -> r=1.00, step_f=0.5; intraday 24.0).
    signal_date = '2026-12-07'
    s1_day = '2026-12-08'
    s2_day = '2026-12-09'
    raw_cfg = {
        'position': {'strongBreakoutMaxEntryChasePct': 0.018, 'minPositionValue': 30000, 'maxPositions': 5},
        'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
        'l4Distribution': {**policy, 'operating_mode': 'r33_roster_isotonic_v1'},
        'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
    }

    captured_exit_reqs: list[dict] = []

    def tracking_real_cli(payload: dict) -> dict:
        if payload.get('mode') == 'exit':
            captured_exit_reqs.append(deepcopy(payload))
        return invoke_exec_cli(payload, cli_path=compiled_exec_cli)

    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    price_schedule = [
        ('2026-12-04', 100.0, 25.0),
        ('2026-12-07', 100.0, 25.0),
        ('2026-12-08', 50.0, 25.0),
        ('2026-12-09', 25.0, 25.0),
        ('2026-12-10', 25.0, 25.0),
    ]
    for d, raw_px, adj_px in price_schedule:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330',?,'finlab.price',?,?,?,?)", (d, raw_px, raw_px, adj_px, adj_px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',2000,100.0,285,0,200285,'{}','2026-12-04 01:20:00')"
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-12-04','2330',101.0,98.0,'shioaji',1764810900000)"
    )
    paper_conn.execute(
        'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) '
        'VALUES (?,?,?,?,?,?,?,?)',
        ('p-ca', 1, signal_date, 'b' * 64, 1, 'snap-ca', json.dumps({'execution_scope': 'paper', 'opb': {'arm_id': 'base'}}), f'{signal_date} 23:00:00'),
    )
    paper = SQLiteProxy(paper_conn)

    def make_plan(sig_d: str):
        return {
            'schema_version': 'l4-portfolio-plan-v1', 'owner': 'l4_distribution', 'account_id': 1,
            'signal_date': sig_d, 'parent_plan_id': None, 'plan_id': 'a' * 64,
            'policy_identity': 'b' * 64, 'model_checksum': 'c' * 64, 'nav_at_decision': 1_000_000.0,
            'execution_scope': 'paper',
            'account_anchor': {'order_watermark': 1, 'cash': 800_000.0, 'positions': [{'symbol': '2330', 'shares': 2000}], 'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0}},
            'weights': {'2330': 0.20}, 'targets': {'2330': {'weight': 0.20, 'current_weight': 0.20, 'locked': False, 'expected_return_gross': 0.02}},
            'constraints': {'exposure_cap': 0.45, 'name_cap': 0.25, 'min_weight': 0.03, 'max_positions': 5},
            'proof': {'within_tolerance': True, 'absolute_objective_gap': 0, 'tolerance': 1e-8, 'evaluated_candidate_count': 1, 'preselection': False},
            'opb': {'enabled': True, 'status': 'learned_policy', 'arm_id': 'base'},
            'sealed_execution': {'schema_version': 'l4-sealed-execution-v1', 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal', 'exit_rules': {}},
            'r33_projection': {},
        }

    fake_solved = {
        'snapshot_id': 'snap-ca', 'plan_id': 'p-ca',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425}, 'nav': 1_000_000.0,
        'solve_failed': {}, 'consistency': 'verified', 'row_kind': ROW_LIVE,
        'targets': {
            base_d: {'weights': {'2330': 0.20}, 'current': {'2330': 0.20}, 'replay_plan_id': 'rp-b', 'effective_digest': '1' * 64, 'inert': False},
            chal_d: {'weights': {'2330': 0.20}, 'current': {'2330': 0.20}, 'replay_plan_id': 'rp-c', 'effective_digest': '2' * 64, 'inert': False},
        },
        'plans': {base_d: make_plan(signal_date), chal_d: make_plan(signal_date)},
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    fake_snap = {'inputs': {
        'recommendations': [{'symbol': '2330', 'sector': 'Tech'}],
        'return_history': {'2330': [0.01] * 60},
        'alpha_policy': {'l4Distribution': {'runtime': {
            'signal_date': s1_day, 'l3_identity': policy['artifact']['l3_identity'],
            'account': {'nav': 1_000_000.0, 'available_cash': 800_000.0,
                        'holdings': [{'symbol': '2330', 'shares': 2000, 'price': 50.0, 'market_value': 100_000.0, 'sector': 'Tech'}],
                        'risk_limits': {'exposure_cap': 0.45, 'name_cap': 0.25, 'max_positions': 5, 'buys_halted': False},
                        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425}},
        }}},
    }}
    kbar_px = {s1_day: 48.0, s2_day: 24.0}
    res = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-10',
        paper=paper, learning=learning, market=market,
        raw_config=raw_cfg, raw_risk_config={},
        run=lambda recs, pol, *, return_history, forced_arm: [{'_l4_portfolio_plan': make_plan(s1_day)}],
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 195.0 if sym == '0050' else kbar_px[s]) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=tracking_real_cli,
        snapshot_loader=lambda prev_d, td: deepcopy(fake_snap),
    )
    assert res['status'] == 'materialized', res
    assert res['rows'] == 4

    # (a) offset=1 (S+1 split): entryPrice=50.0, priceAdjustments=[{12-08, 0.5}], 0 false exits at 48.0!
    o1_reqs = [r for r in captured_exit_reqs if r['tradeDate'] == s1_day]
    assert len(o1_reqs) == 2
    o1_pos = o1_reqs[0]['positions'][0]
    assert o1_pos['entryPrice'] == pytest.approx(50.0)
    assert o1_pos['entryOrLow'] == pytest.approx(49.0)
    assert o1_pos['priceAdjustments'] == [{'effectiveDate': s1_day, 'factor': pytest.approx(0.5)}]

    # (b) offset=2 (second split): swingState.entryPrice=25.0, accumulated BOTH priceAdjustments, 0 false exits at 24.0!
    o2_reqs = [r for r in captured_exit_reqs if r['tradeDate'] == s2_day]
    assert len(o2_reqs) == 2
    o2_pos = o2_reqs[0]['positions'][0]
    assert o2_pos['swingState']['entryPrice'] == pytest.approx(25.0)
    assert o2_pos['swingState']['entryOrLow'] == pytest.approx(24.5)
    assert o2_pos['swingState']['priceAdjustments'] == [
        {'effectiveDate': s1_day, 'factor': pytest.approx(0.5)},
        {'effectiveDate': s2_day, 'factor': pytest.approx(0.5)},
    ]

    rows = learning.query('SELECT session_offset, execution_json FROM l4_opb_arm_replay_v3 ORDER BY session_offset')
    for r in rows:
        ej = json.loads(r['execution_json'])
        assert ej['exits'] == [], f'unexpected false exit on offset {r["session_offset"]}: {ej["exits"]}'
        if r['session_offset'] == 2:
            sw = ej['tranche_state']['positions']['2330']['swingState']
            assert sw['entryPrice'] == pytest.approx(25.0)
            assert len(sw['priceAdjustments']) == 2

    # (c) Missing signal_date daily price for incumbent must fail closed (not silently skip CA check).
    market_conn2 = sqlite3.connect(':memory:')
    market_conn2.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn2.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,100,100)")
    market_conn2.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-08','finlab.price',100,100,100,100)")
    for d in ('2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09'):
        market_conn2.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    res_miss = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-09',
        paper=paper, learning=_make_learning_db(), market=SQLiteProxy(market_conn2),
        raw_config=raw_cfg, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 100.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=tracking_real_cli,
    )
    assert res_miss['status'] == 'failed'
    assert 'incumbent_signal_day_price_missing' in str(res_miss.get('reason'))

    # (c2) CR r4 必修-15: signal_date row EXISTS in canonical_market_daily with ALL NULL prices (e.g. halted session)
    # while S+1 has adj_close/close=0.95 -> MUST fail closed (never synthesize a fake factor=1/0.95=1.0526!).
    market_conn3 = sqlite3.connect(':memory:')
    market_conn3.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn3.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,95,95)")
    market_conn3.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-07','finlab.price',NULL,NULL,NULL,NULL)")
    market_conn3.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-08','finlab.price',100,100,95,95)")
    for d in ('2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09'):
        market_conn3.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    res_null = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-09',
        paper=paper, learning=_make_learning_db(), market=SQLiteProxy(market_conn3),
        raw_config=raw_cfg, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 100.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=tracking_real_cli,
    )
    assert res_null['status'] == 'failed'
    assert 'incumbent_signal_day_price_missing' in str(res_null.get('reason'))

    # (c3) CR r5 必修-17: half-NULL S-day row (close=NULL, adj_close=95) MUST NOT cross-fill close=95 or
    # fabricate adj_factor=1.0 -> must fail closed with incumbent_signal_day_price_missing (kills F_NULL_close_only).
    from services.l4_opb_exec_replay import load_exec_daily_prices

    market_conn4 = sqlite3.connect(':memory:')
    market_conn4.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn4.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,95,95)")
    market_conn4.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-07','finlab.price',NULL,NULL,95,95)")
    market_conn4.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-08','finlab.price',100,100,95,95)")
    for d in ('2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09'):
        market_conn4.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    loaded_half = load_exec_daily_prices({'2330'}, '2026-12-07', '2026-12-07', query=SQLiteProxy(market_conn4).query)
    assert loaded_half[('2330', '2026-12-07')]['open'] is None
    assert loaded_half[('2330', '2026-12-07')]['close'] is None
    assert loaded_half[('2330', '2026-12-07')]['adj_close'] == pytest.approx(95.0)
    assert loaded_half[('2330', '2026-12-07')]['adj_factor'] is None
    res_half_close = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-09',
        paper=paper, learning=_make_learning_db(), market=SQLiteProxy(market_conn4),
        raw_config=raw_cfg, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 100.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=tracking_real_cli,
    )
    assert res_half_close['status'] == 'failed'
    assert 'incumbent_signal_day_price_missing' in str(res_half_close.get('reason'))

    # (c4) Companion half-NULL (close=100, adj_close=NULL) -> also fails closed (kills F_NULL_adjclose_only).
    market_conn5 = sqlite3.connect(':memory:')
    market_conn5.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    market_conn5.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-04','finlab.price',100,100,95,95)")
    market_conn5.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-07','finlab.price',100,100,NULL,NULL)")
    market_conn5.execute("INSERT INTO canonical_market_daily VALUES ('2330','2026-12-08','finlab.price',100,100,95,95)")
    for d in ('2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09'):
        market_conn5.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    res_half_adj = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-09',
        paper=paper, learning=_make_learning_db(), market=SQLiteProxy(market_conn5),
        raw_config=raw_cfg, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 100.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=tracking_real_cli,
    )
    assert res_half_adj['status'] == 'failed'
    assert 'incumbent_signal_day_price_missing' in str(res_half_adj.get('reason'))


def test_replay_cross_day_add_on_s1_overwrites_swing_state_and_keeps_original_shares(monkeypatch):
    """CR r3 必修-12 (kills P12): when an incumbent is added on S+1 (offset=1) in replay_day_exec_v3,
    the exit CLI position must have entryDate=S+1, entryPrice=add fill price, entryOrLow=S+1 OR low,
    shares=inc+buy, and originalShares unchanged (matching prod paperEntryTasks.ts:2472-2538)."""
    import services.l4_opb_arm_replay as arm_replay_mod

    policy = _exec_policy(arms=[{'id': 'base'}])
    base_d = dict(arm_replay_mod._arms(policy))['base']
    signal_date = '2026-12-07'
    s1_day = '2026-12-08'

    learning = _make_learning_db()
    market_conn = sqlite3.connect(':memory:')
    market_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)')
    for d, px in [('2026-12-04', 100.0), ('2026-12-07', 105.0), ('2026-12-08', 110.0), ('2026-12-09', 110.0)]:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('2330',?,'finlab.price',?,?,?,?)", (d, px, px, px, px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES ('0050',?,'finlab.price',195,195,195,195)", (d,))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript((REPO_ROOT / 'worker/domain-schemas/paper.sql').read_text(encoding='utf-8'))
    paper_conn.execute(
        "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,note,created_at) "
        "VALUES (1,'2330','TSMC','buy',1000,100.0,142,0,100142,'{}','2026-12-04 01:20:00')"
    )
    paper_conn.execute(
        "INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) "
        "VALUES (1,'2026-12-04','2330',101.0,98.0,'shioaji',1764810900000)"
    )
    paper_conn.execute(
        'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json,created_at) '
        'VALUES (?,?,?,?,?,?,?,?)',
        ('p-add', 1, signal_date, 'b' * 64, 1, 'snap-add', json.dumps({'execution_scope': 'paper', 'opb': {'arm_id': 'base'}}), f'{signal_date} 23:00:00'),
    )
    paper = SQLiteProxy(paper_conn)

    # Current weight 0.11 (at open 110 -> q_inc = 1000 sh), target weight 0.22 (dw=0.11 filled at 112.0 -> q_buy=982 sh).
    fake_solved = {
        'snapshot_id': 'snap-add', 'plan_id': 'p-add',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425}, 'nav': 1_000_000.0,
        'solve_failed': {}, 'consistency': 'verified', 'row_kind': ROW_LIVE,
        'targets': {
            base_d: {'weights': {'2330': 0.22}, 'current': {'2330': 0.11}, 'replay_plan_id': 'rp-b', 'effective_digest': '1' * 64, 'inert': False},
        },
        'plans': {base_d: {'plan_id': 'p-add', 'weights': {'2330': 0.22}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}}},
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    captured_exit_positions: list[dict] = []

    def stub_cli(payload: dict) -> dict:
        m = payload.get('mode')
        if m == 'params':
            return {'ok': True, 'meta': {
                'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
                'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
                'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003},
            }}
        if m == 'entry':
            return {'ok': True, 'results': {'2330': {
                'status': 'filled', 'filled': True, 'fillMs': 1765156800000, 'fillMinute': '09:20',
                'fillPrice': 112.0, 'orHigh': 111.5, 'orLow': 108.5, 'reason': 'first', 'flatOpenMinutes': 0,
            }}}
        if m == 'exit':
            captured_exit_positions.extend(deepcopy(payload['positions']))
            return {'ok': True, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}
        raise AssertionError(f'unexpected mode {m}')

    res = replay_day_exec_v3(
        live=policy, signal_date=signal_date, business_date='2026-12-09',
        paper=paper, learning=learning, market=market,
        raw_config={}, raw_risk_config={},
        research_fetch=lambda syms, s, e: ({sym: _synth_kbars_for_date(s, 110.0) for sym in syms}, len(syms) * 14_000),
        usage_fetch=lambda: {'remaining_bytes': 500_000_000},
        cli_runner=stub_cli,
    )
    assert res['status'] == 'materialized', res
    assert len(captured_exit_positions) == 1
    pos = captured_exit_positions[0]
    expected_q_inc = max(1, int(round((0.11 * 1_000_000.0) / 110.0)))
    expected_q_buy = max(1, int(round((0.11 * 1_000_000.0) / 112.0)))
    assert pos['entryDate'] == s1_day  # overwritten to S+1 (not 2026-12-04)
    assert pos['entryPrice'] == pytest.approx(112.0)  # add fill price (not 100.0)
    assert pos['entryOrLow'] == pytest.approx(108.5)  # S+1 OR low (not 98.0)
    assert pos['originalShares'] == expected_q_inc  # NOT accumulated on cross-day add
    assert pos['shares'] == expected_q_inc + expected_q_buy
    assert pos['swingState'] is None
    assert pos['priceAdjustments'] == []


def test_warm_day_resolve_override_factory_matches_s_day_override_exact(monkeypatch):
    """CR r3 必修-13 & 必修-14 (kills W1 & W2):
    `resolve_override_factory(d)` and `replay_warm_day(day=d)` share single helper `_warm_override`,
    producing identical `training_label_known_max` (attested fold date > hinge receipt date) AND
    identical rebuilt five-session `risk_evidence_checksum` / `five_session_risk_evidence`."""
    from services import l4_opb_cutover_warm_start as warm
    from services import l4_opb_exec_replay as exec_mod
    from services.r33_calibration_job import POOL_SOURCE
    from test_r33_rank_pool import IDENTITY, _book, _ensemble

    rng = np.random.default_rng(7)
    n_days, n_names, horizon = 45, 12, 5
    cal = [f'2026-{9 + i // 28:02d}-{1 + i % 28:02d}' for i in range(n_days + horizon + 12)]
    score, excess, weight, day_rows = [], [], [], {}
    for d in cal[:28]:
        s = rng.normal(size=n_names)
        e = 0.004 * np.maximum(s, 0) + rng.normal(scale=0.01, size=n_names)
        day_rows[d] = np.arange(len(score), len(score) + n_names)
        score += list(s)
        excess += list(e - e.mean())
        weight += [1.0 / n_names] * n_names
    table = {
        'score': np.asarray(score), 'excess': np.asarray(excess), 'weight': np.asarray(weight),
        'day_rows': day_rows, 'horizon': horizon, 'calendar_index': {d: i for i, d in enumerate(cal)},
    }
    day = cal[35]
    # Make attested fold train_label_known_max strictly AFTER past_only_curve's label_known_date (still < day),
    # so dropping attested fold logic (W1) changes training_label_known_max!
    _, curve_rcpt = warm.past_only_curve(table, day)
    attested_known = cal[34]
    assert curve_rcpt['label_known_date'] < attested_known < day

    symbols, raws = _book()
    ensemble = _ensemble()
    models = tuple(ensemble['model_order'])
    windows = {
        'w2': {
            'train_end': cal[25],
            'test_start': cal[30],
            'test_end': cal[40],
            'train_label_known_max': attested_known,
            'purge_method': 'actual_label_known_date',
            'label_known_attested': True,
        },
    }
    oof_rows = [
        {'prediction_date': day, 'symbol': sym, 'model_name': m, 'raw_score': raws[sym][m], 'fold_id': 'w2'}
        for sym in symbols for m in models
    ]
    pool = (symbols, {'source': POOL_SOURCE, 'signal_date': day, 'screener_run_id': 'run-1', 'membership_sha256': 'p' * 64})

    # Build SQLite market DB with 40 prior sessions of prices & volumes for rebuild_five_session_risk_evidence + hold_status.
    m_conn = sqlite3.connect(':memory:')
    m_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL, volume REAL)')
    price_rng = np.random.default_rng(11)
    for sym in ['0050', *symbols]:
        px = 100.0
        for d in cal:
            px = max(10.0, px * (1.0 + float(price_rng.normal(0.001, 0.01))))
            m_conn.execute("INSERT INTO canonical_market_daily VALUES (?,?,'finlab.price',?,?,?,?,1000000)", (sym, d, px, px, px, px))
    market = SQLiteProxy(m_conn)

    live = {
        **_exec_policy(),
        'artifact': {'l3_identity': dict(IDENTITY), 'model_checksum': 'm' * 64},
        'constraints': {'return_history_lookback_sessions': 30},
        'sealedExecution': {'require_matched_risk_horizon': True, 'minimum_covariance_windows': 5},
    }
    captured = {}

    def fake_replay_day_exec_v3(**kwargs):
        captured['override'] = kwargs['frozen_override']
        captured['artifact'] = kwargs['artifact']
        captured['factory'] = kwargs['resolve_override_factory']
        return {'status': 'materialized', 'rows': 1}

    monkeypatch.setattr(exec_mod, 'replay_day_exec_v3', fake_replay_day_exec_v3)

    res = warm.replay_warm_day(
        live=live, day=day, cutover_business_date=cal[-1],
        oof_rows=oof_rows, windows=windows, table=table, ensemble=ensemble,
        clients={'paper': None, 'learning': None, 'market': market},
        pool=pool, raw_config={'exit': {'swingMaxHoldSessions': 4}}, exit_window=5,
    )
    assert res['status'] == 'materialized'

    s_ov = captured['override']
    s_art = captured['artifact']
    f_ov, f_art = captured['factory'](day)

    # W1: both S-day artifact and resolve_override_factory artifact MUST carry attested_known (> curve receipt date).
    assert s_art['training_label_known_max'] == attested_known
    assert f_art['training_label_known_max'] == s_art['training_label_known_max']

    # W2: applying both overrides on identical frozen runtime/recommendations produces bit-identical risk evidence & checksum!
    base_rt = {
        'signal_date': day,
        'l3_identity': {'cohort_id': 'old'},
        'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
        'account': {'holdings': [{'symbol': symbols[0]}]},
        'predictions': {},
    }
    base_recs = [{'symbol': s, 'alpha_context': {'risk_overlay': {'volatility_level': 'normal', 'liquidity_level': 'normal', 'flags': [], 'penalty': 0.0}}} for s in symbols]
    s_out_rt, _ = s_ov(deepcopy(base_rt), deepcopy(base_recs))
    f_out_rt, _ = f_ov(deepcopy(base_rt), deepcopy(base_recs))

    assert s_ov.risk_source == warm.WARM_RISK_SOURCE
    assert s_ov.risk_evidence_checksum is not None
    assert f_ov.risk_source == s_ov.risk_source
    assert f_ov.risk_evidence_checksum == s_ov.risk_evidence_checksum
    assert f_out_rt['five_session_risk_evidence'] == s_out_rt['five_session_risk_evidence']


def test_warm_day_resolve_override_factory_prev_day_ne_s_uses_prev_day_ops_pool_and_known_date(monkeypatch):
    """CR r4 必修-16 (kills W3, W4, W5):
    When `resolve_override_factory(prev_day)` is called with `prev_day != S` and an `ops` client:
      (a) artifact `training_label_known_max` equals `prev_day`'s attested date (NOT S's);
      (b) `ops` `load_serving_pool` receives `signal_date == prev_day` (NOT S's pool);
      (c) `factory(prev_day)` produces the exact same `risk_evidence_checksum` as `replay_warm_day(day=prev_day)`
          (and different from S's checksum)."""
    from services import l4_opb_cutover_warm_start as warm
    from services import l4_opb_exec_replay as exec_mod
    from services import r33_rank_pool as rank_pool_mod
    from services.r33_calibration_job import POOL_SOURCE
    from test_r33_rank_pool import IDENTITY, _book, _ensemble

    rng = np.random.default_rng(19)
    n_days, n_names, horizon = 45, 12, 5
    cal = [f'2026-{9 + i // 28:02d}-{1 + i % 28:02d}' for i in range(n_days + horizon + 12)]
    score, excess, weight, day_rows = [], [], [], {}
    for d in cal[:26]:
        s = rng.normal(size=n_names)
        e = 0.004 * np.maximum(s, 0) + rng.normal(scale=0.01, size=n_names)
        day_rows[d] = np.arange(len(score), len(score) + n_names)
        score += list(s)
        excess += list(e - e.mean())
        weight += [1.0 / n_names] * n_names
    table = {
        'score': np.asarray(score), 'excess': np.asarray(excess), 'weight': np.asarray(weight),
        'day_rows': day_rows, 'horizon': horizon, 'calendar_index': {d: i for i, d in enumerate(cal)},
    }
    prev_day = cal[34]
    s_day = cal[35]
    prev_attested = cal[33]
    s_attested = cal[34]
    _, prev_curve_rcpt = warm.past_only_curve(table, prev_day)
    _, s_curve_rcpt = warm.past_only_curve(table, s_day)
    assert prev_curve_rcpt['label_known_date'] < prev_attested < prev_day
    assert s_curve_rcpt['label_known_date'] < s_attested < s_day
    assert prev_attested != s_attested

    symbols, raws = _book()
    ensemble = _ensemble()
    models = tuple(ensemble['model_order'])
    windows = {
        'w_prev': {
            'train_end': cal[24], 'test_start': prev_day, 'test_end': prev_day,
            'train_label_known_max': prev_attested, 'purge_method': 'actual_label_known_date', 'label_known_attested': True,
        },
        'w_s': {
            'train_end': cal[25], 'test_start': s_day, 'test_end': s_day,
            'train_label_known_max': s_attested, 'purge_method': 'actual_label_known_date', 'label_known_attested': True,
        },
    }
    oof_rows = (
        [{'prediction_date': prev_day, 'symbol': sym, 'model_name': m, 'raw_score': raws[sym][m], 'fold_id': 'w_prev'}
         for sym in symbols for m in models]
        + [{'prediction_date': s_day, 'symbol': sym, 'model_name': m, 'raw_score': raws[sym][m] + 0.1, 'fold_id': 'w_s'}
           for sym in symbols for m in models]
    )

    m_conn = sqlite3.connect(':memory:')
    m_conn.execute('CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL, volume REAL)')
    price_rng = np.random.default_rng(23)
    for sym in ['0050', *symbols]:
        px = 100.0
        for d in cal:
            px = max(10.0, px * (1.0 + float(price_rng.normal(0.001, 0.015))))
            m_conn.execute("INSERT INTO canonical_market_daily VALUES (?,?,'finlab.price',?,?,?,?,1000000)", (sym, d, px, px, px, px))
    market = SQLiteProxy(m_conn)

    # Fake ops client + recording spy on load_serving_pool so W3 (skip ops loader) and W4 (pass s_day) both fail!
    ops_calls: list[tuple[str, str]] = []

    class FakeOpsClient:
        def query(self, sql, params=()):
            raise AssertionError('monkeypatched load_serving_pool should intercept ops.query')

    def spy_load_serving_pool(ops_query, *, signal_date, screener_run_id):
        ops_calls.append((signal_date, screener_run_id))
        return symbols, {'source': POOL_SOURCE, 'signal_date': signal_date, 'screener_run_id': screener_run_id, 'membership_sha256': 'p' * 64}

    monkeypatch.setattr(rank_pool_mod, 'load_serving_pool', spy_load_serving_pool)

    live = {
        **_exec_policy(),
        'artifact': {'l3_identity': dict(IDENTITY), 'model_checksum': 'm' * 64},
        'constraints': {'return_history_lookback_sessions': 30},
        'sealedExecution': {'require_matched_risk_horizon': True, 'minimum_covariance_windows': 5},
    }

    captured_calls: dict[str, dict] = {}

    def fake_replay_day_exec_v3(**kwargs):
        captured_calls[kwargs['signal_date']] = {
            'override': kwargs['frozen_override'],
            'artifact': kwargs['artifact'],
            'factory': kwargs['resolve_override_factory'],
        }
        return {'status': 'materialized', 'rows': 1}

    monkeypatch.setattr(exec_mod, 'replay_day_exec_v3', fake_replay_day_exec_v3)

    ops_client = FakeOpsClient()
    s_pool = (symbols, {'source': POOL_SOURCE, 'signal_date': s_day, 'screener_run_id': 'run-s', 'membership_sha256': 'p' * 64})
    prev_pool = (symbols, {'source': POOL_SOURCE, 'signal_date': prev_day, 'screener_run_id': 'run-prev', 'membership_sha256': 'p' * 64})

    # 1) Run replay_warm_day for S (captures resolve_override_factory) and for prev_day (direct reference).
    warm.replay_warm_day(
        live=live, day=s_day, cutover_business_date=cal[-1],
        oof_rows=oof_rows, windows=windows, table=table, ensemble=ensemble,
        clients={'paper': None, 'learning': None, 'market': market, 'ops': ops_client},
        pool=s_pool, raw_config={'exit': {'swingMaxHoldSessions': 4}}, exit_window=5,
    )
    warm.replay_warm_day(
        live=live, day=prev_day, cutover_business_date=cal[-1],
        oof_rows=oof_rows, windows=windows, table=table, ensemble=ensemble,
        clients={'paper': None, 'learning': None, 'market': market, 'ops': ops_client},
        pool=prev_pool, raw_config={'exit': {'swingMaxHoldSessions': 4}}, exit_window=5,
    )

    # 2) Invoke S's resolve_override_factory(prev_day) (prev_day != S!).
    f_ov, f_art = captured_calls[s_day]['factory'](prev_day)
    ref_prev_ov = captured_calls[prev_day]['override']
    ref_prev_art = captured_calls[prev_day]['artifact']
    ref_s_ov = captured_calls[s_day]['override']
    ref_s_art = captured_calls[s_day]['artifact']

    # (a) Kills W4 & W5: factory(prev_day) artifact carries prev_day's attested known date, NOT S's!
    assert f_art['training_label_known_max'] == prev_attested
    assert f_art['training_label_known_max'] == ref_prev_art['training_label_known_max']
    assert f_art['training_label_known_max'] != ref_s_art['training_label_known_max']

    base_recs = [{'symbol': s, 'alpha_context': {'risk_overlay': {'volatility_level': 'normal', 'liquidity_level': 'normal', 'flags': [], 'penalty': 0.0}}} for s in symbols]
    prev_rt = {
        'signal_date': prev_day,
        'l3_identity': {'cohort_id': 'old'},
        'r33_rank_pool': {'screener_run_id': 'run-prev', 'pool_membership_sha256': 'p' * 64},
        'account': {'holdings': [{'symbol': symbols[0]}]},
        'predictions': {},
    }
    s_rt = {
        'signal_date': s_day,
        'l3_identity': {'cohort_id': 'old'},
        'r33_rank_pool': {'screener_run_id': 'run-s', 'pool_membership_sha256': 'p' * 64},
        'account': {'holdings': [{'symbol': symbols[0]}]},
        'predictions': {},
    }

    f_out_rt, _ = f_ov(deepcopy(prev_rt), deepcopy(base_recs))
    ref_prev_out_rt, _ = ref_prev_ov(deepcopy(prev_rt), deepcopy(base_recs))
    ref_s_ov(deepcopy(s_rt), deepcopy(base_recs))

    # (b) Kills W3 & W4: ops load_serving_pool MUST be invoked with signal_date == prev_day!
    assert ops_calls == [(prev_day, 'run-prev')]

    # (c) Kills W4: factory(prev_day)'s risk_evidence_checksum matches replay_warm_day(day=prev_day), NOT S!
    assert f_ov.risk_evidence_checksum is not None
    assert f_ov.risk_evidence_checksum == ref_prev_ov.risk_evidence_checksum
    assert f_ov.risk_evidence_checksum != ref_s_ov.risk_evidence_checksum
    assert f_out_rt['five_session_risk_evidence'] == ref_prev_out_rt['five_session_risk_evidence']


# ===========================================================================
# 15. Pre-cutover Polish: Entry & Replacement `exec_unavailable` + SQLite Index Hint
# ===========================================================================

def test_exec_unavailable_on_entry_gate_fails_closed_not_zero_return(monkeypatch):
    """Card #765 pre-cutover item 2(a): When TS CLI returns status='exec_unavailable' on the entry gate
    (offset=1), controller MUST raise ExecUnavailableError / record status='exec_unavailable' (NEVER treat
    it as an unfilled 0-return 'complete' order). Mutating/removing the entry-gate check at
    l4_opb_exec_replay.py:1785 turns this test RED."""
    import services.l4_opb_arm_replay as arm_replay_mod

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'challenger', 'risk_aversion': 3.5}])
    ctx = context_identity(policy, policy['artifact']['l3_identity'])
    arms_list = [(a['id'], a['definition_digest']) for a in arm_policies(
        policy, {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
                 'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
    )]
    base_d = dict(arms_list)['base']
    chal_d = dict(arms_list)['challenger']

    market_conn = sqlite3.connect(':memory:')
    market_conn.execute(
        'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
    )
    for sym, px in [('0050', 195.0), ('2330', 1000.0), ('2412', 120.0)]:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-01','finlab.price',?,?,?,?)", (sym, px, px, px, px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-02','finlab.price',?,?,?,?)", (sym, px, px * 1.02, px, px * 1.02))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute('CREATE TABLE l4_portfolio_plans_v1 (account_id INT, signal_date TEXT, activated INT, plan_id TEXT, allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)')
    paper_conn.execute('CREATE TABLE paper_orders (account_id INT, side TEXT, created_at TEXT, symbol TEXT, shares INT, price REAL, note TEXT)')
    paper_conn.execute("INSERT INTO l4_portfolio_plans_v1 VALUES (1,'2026-12-01',1,'p1','s1','2026-12-01T16:00:00Z','{}')")
    paper = SQLiteProxy(paper_conn)

    fake_solved = {
        'snapshot_id': 's1', 'plan_id': 'p1', 'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0, 'row_kind': ROW_LIVE, 'consistency': 'verified', 'solve_failed': {},
        'targets': {
            base_d: {'weights': {'2330': 0.45}, 'current': {}, 'replay_plan_id': 'rp-base',
                     'effective_digest': '1' * 64, 'inert': False},
            chal_d: {'weights': {'2412': 0.45}, 'current': {}, 'replay_plan_id': 'rp-chal',
                     'effective_digest': '2' * 64, 'inert': False},
        },
        'plans': {
            base_d: {'signal_date': '2026-12-01', 'weights': {'2330': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
            chal_d: {'signal_date': '2026-12-01', 'weights': {'2412': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
        },
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    entry_err_reason = 'invalid_swing_entry_config:bad_entry_param'
    meta = {'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
            'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
            'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003}}

    def cli_entry_chal_unavailable(payload):
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        if payload['mode'] == 'entry':
            res = {}
            for tgt in payload['targets']:
                sym = tgt['symbol']
                if sym == '2412':
                    res[sym] = {'symbol': sym, 'status': 'exec_unavailable', 'filled': False, 'reason': entry_err_reason}
                else:
                    res[sym] = {'symbol': sym, 'status': 'filled', 'filled': True, 'fillMs': 1764637800000,
                                'fillMinute': '09:10', 'fillPrice': 1000.0, 'orLow': 990.0, 'reason': 'second_breakout',
                                'flatOpenMinutes': 0}
            return {'ok': True, 'meta': meta, 'results': res}
        return {'ok': True, 'meta': meta, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}

    fake_fetch = lambda syms, s, e: ({sym: [{'ts': f'{s} 09:01:00', 'open': 100, 'high': 101, 'low': 99, 'close': 100, 'volume': 1}] for sym in syms}, len(syms) * 1000)
    ok_usage = lambda: {'remaining_bytes': 500_000_000}
    cfg = {'l4Distribution': policy}

    # (1) Night 1: challenger entry gate returns exec_unavailable -> MUST return failed/exec_unavailable_retry (NOT materialized!).
    learning1 = _make_learning_db()
    r1 = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-03',
        paper=paper, learning=learning1, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_entry_chal_unavailable,
    )
    assert r1['status'] == 'failed'
    assert r1['reason'] == 'exec_unavailable_retry'
    assert entry_err_reason in r1['exec_failed_arms']['challenger']
    assert learning1.query('SELECT * FROM l4_opb_arm_replay_v3') == []

    # (2) Night 3 (final retry): challenger MUST book status='exec_unavailable' with reason (NOT 'complete' with 0 return!).
    learning3 = _make_learning_db()
    learning3.batch_execute([(
        'INSERT INTO l4_opb_arm_replay_retry_v1 VALUES (?,?,?,?,?,?)',
        [ctx, '2026-12-01', 'failed', '{}', 2, '2026-12-02T00:00:00+00:00'],
    )])
    r3 = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-03',
        paper=paper, learning=learning3, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_entry_chal_unavailable,
    )
    assert r3['status'] == 'materialized'
    rows3 = {r['arm_id']: r for r in learning3.query('SELECT arm_id, status, delta, execution_json FROM l4_opb_arm_replay_v3')}
    assert rows3['base']['status'] == 'complete'
    assert rows3['challenger']['status'] == STATUS_EXEC_UNAVAILABLE
    assert entry_err_reason in json.loads(rows3['challenger']['execution_json'])['error']

    # (3) Night 3 when base entry gate returns exec_unavailable -> terminal verdict not_applicable:exec_unavailable!
    learning_base = _make_learning_db()
    learning_base.batch_execute([(
        'INSERT INTO l4_opb_arm_replay_retry_v1 VALUES (?,?,?,?,?,?)',
        [ctx, '2026-12-01', 'failed', '{}', 2, '2026-12-02T00:00:00+00:00'],
    )])

    def cli_entry_base_unavailable(payload):
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        if payload['mode'] == 'entry':
            return {'ok': True, 'meta': meta, 'results': {
                t['symbol']: {'symbol': t['symbol'], 'status': 'exec_unavailable', 'filled': False, 'reason': entry_err_reason}
                for t in payload['targets']
            }}
        return {'ok': True, 'meta': meta, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}

    r_base = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-03',
        paper=paper, learning=learning_base, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_entry_base_unavailable,
    )
    assert r_base['status'] == 'not_applicable'
    assert r_base['reason'] == 'exec_unavailable'
    assert learning_base.query('SELECT status, reason FROM l4_opb_arm_replay_verdicts_v1') == [
        {'status': 'not_applicable', 'reason': 'exec_unavailable'},
    ]


def test_exec_unavailable_on_replacement_gate_fails_closed_not_zero_return(monkeypatch):
    """Card #765 pre-cutover item 2(b): When TS CLI returns status='exec_unavailable' on an offset >= 2
    E2 replacement gate, controller MUST raise ExecUnavailableError / record status='exec_unavailable'
    (NEVER silently ignore the failed replacement credit and book 'complete'). Mutating/removing the
    replacement-gate check at l4_opb_exec_replay.py:1914 turns this test RED."""
    import services.l4_opb_arm_replay as arm_replay_mod
    import services.l4_opb_exec_replay as exec_mod

    policy = _exec_policy(arms=[{'id': 'base'}, {'id': 'challenger', 'risk_aversion': 3.5}])
    ctx = context_identity(policy, policy['artifact']['l3_identity'])
    arms_list = [(a['id'], a['definition_digest']) for a in arm_policies(
        policy, {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 5,
                 'min_weight': 0.03, 'buy_cost': 0.001425, 'sell_cost': 0.004425}
    )]
    base_d = dict(arms_list)['base']
    chal_d = dict(arms_list)['challenger']

    market_conn = sqlite3.connect(':memory:')
    market_conn.execute(
        'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
    )
    for sym, px in [('0050', 195.0), ('2330', 1000.0), ('2412', 120.0), ('2454', 1200.0)]:
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-01','finlab.price',?,?,?,?)", (sym, px, px, px, px))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-02','finlab.price',?,?,?,?)", (sym, px, px * 1.01, px, px * 1.01))
        market_conn.execute("INSERT INTO canonical_market_daily VALUES (?,'2026-12-03','finlab.price',?,?,?,?)", (sym, px * 1.01, px * 1.02, px * 1.01, px * 1.02))
    market = SQLiteProxy(market_conn)

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.execute('CREATE TABLE l4_portfolio_plans_v1 (account_id INT, signal_date TEXT, activated INT, plan_id TEXT, allocation_snapshot_id TEXT, created_at TEXT, payload_json TEXT)')
    paper_conn.execute('CREATE TABLE paper_orders (account_id INT, side TEXT, created_at TEXT, symbol TEXT, shares INT, price REAL, note TEXT)')
    paper_conn.execute("INSERT INTO l4_portfolio_plans_v1 VALUES (1,'2026-12-01',1,'p1','s1','2026-12-01T16:00:00Z','{}')")
    paper = SQLiteProxy(paper_conn)

    fake_solved = {
        'snapshot_id': 's1', 'plan_id': 'p1', 'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0, 'row_kind': ROW_LIVE, 'consistency': 'verified', 'solve_failed': {},
        'targets': {
            base_d: {'weights': {'2330': 0.45}, 'current': {}, 'replay_plan_id': 'rp-base',
                     'effective_digest': '1' * 64, 'inert': False},
            chal_d: {'weights': {'2412': 0.45}, 'current': {}, 'replay_plan_id': 'rp-chal',
                     'effective_digest': '2' * 64, 'inert': False},
        },
        'plans': {
            base_d: {'signal_date': '2026-12-01', 'weights': {'2330': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
            chal_d: {'signal_date': '2026-12-01', 'weights': {'2412': 0.45}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}},
        },
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    rep_err_reason = 'invalid_swing_entry_config:bad_replacement_param'
    meta = {'gateParamsDigest': 'g' * 64, 'gateSourceDigest': 's' * 64,
            'exitParamsDigest': 'e' * 64, 'exitSourceDigest': 'x' * 64,
            'exitWindow': 11, 'exitParams': {'commission': 0.001425, 'tax': 0.003}}

    def make_resolve(arms_with_replacement: set[str]):
        def _fake_resolve(**kw):
            aid = kw['arm_id']
            if aid in arms_with_replacement:
                return {
                    'signal_date': '2026-12-02',
                    'weights': {'2454': 0.25},
                    'targets': {'2454': {'target_weight': 0.25, 'current_weight': 0.0}},
                    'sealed_execution': {
                        'exit_rules': {
                            '2412' if aid == 'challenger' else '2330': {
                                'mode': 'selected_ready_or_filled',
                                'credits': [{'symbol': '2454'}],
                            },
                        },
                    },
                }
            return {'signal_date': '2026-12-02', 'weights': {}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}}
        return _fake_resolve

    def cli_replacement_unavailable(payload):
        if payload['mode'] == 'params':
            return {'ok': True, 'meta': meta}
        if payload['mode'] == 'entry':
            res = {}
            for tgt in payload['targets']:
                sym = tgt['symbol']
                if payload['tradeDate'] == '2026-12-03' and sym == '2454':
                    res[sym] = {'symbol': sym, 'status': 'exec_unavailable', 'filled': False, 'reason': rep_err_reason}
                else:
                    px = 1000.0 if sym == '2330' else 120.0
                    res[sym] = {'symbol': sym, 'status': 'filled', 'filled': True, 'fillMs': 1764637800000,
                                'fillMinute': '09:10', 'fillPrice': px, 'orLow': px * 0.99, 'reason': 'second_breakout',
                                'flatOpenMinutes': 0}
            return {'ok': True, 'meta': meta, 'results': res}
        return {'ok': True, 'meta': meta, 'executionUnknownSymbols': [], 'events': [], 'closingPositions': {}}

    fake_fetch = lambda syms, s, e: ({sym: [{'ts': f'{s} 09:01:00', 'open': 100, 'high': 101, 'low': 99, 'close': 100, 'volume': 1}] for sym in syms}, len(syms) * 1000)
    ok_usage = lambda: {'remaining_bytes': 500_000_000}
    snap_loader = lambda prev_d, trade_d: {'snapshot': prev_d}
    cfg = {'l4Distribution': policy}

    # (1) Night 1: challenger replacement gate on offset=2 returns exec_unavailable -> retry (offset=1 booked, offset=2 NOT booked).
    monkeypatch.setattr(exec_mod, 'resolve_tranche_next_plan', make_resolve({'challenger'}))
    learning1 = _make_learning_db()
    r1 = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-04',
        paper=paper, learning=learning1, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_replacement_unavailable,
        snapshot_loader=snap_loader,
    )
    assert r1['status'] == 'failed'
    assert r1['reason'] == 'exec_unavailable_retry'
    assert rep_err_reason in r1['exec_failed_arms']['challenger']
    off2_rows1 = learning1.query('SELECT * FROM l4_opb_arm_replay_v3 WHERE session_offset=2')
    assert off2_rows1 == []

    # (2) Night 3 (final retry): challenger offset=2 MUST book status='exec_unavailable' with reason (NOT 'complete'!).
    learning3 = _make_learning_db()
    learning3.batch_execute([(
        'INSERT INTO l4_opb_arm_replay_retry_v1 VALUES (?,?,?,?,?,?)',
        [ctx, '2026-12-01', 'failed', '{}', 2, '2026-12-03T00:00:00+00:00'],
    )])
    r3 = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-04',
        paper=paper, learning=learning3, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_replacement_unavailable,
        snapshot_loader=snap_loader,
    )
    assert r3['status'] == 'materialized'
    rows_off2 = {
        r['arm_id']: r
        for r in learning3.query('SELECT arm_id, status, execution_json FROM l4_opb_arm_replay_v3 WHERE session_offset=2')
    }
    assert rows_off2['base']['status'] == 'complete'
    assert rows_off2['challenger']['status'] == STATUS_EXEC_UNAVAILABLE
    assert rep_err_reason in json.loads(rows_off2['challenger']['execution_json'])['error']

    # (3) Night 3 when base replacement gate returns exec_unavailable -> terminal verdict not_applicable:exec_unavailable!
    monkeypatch.setattr(exec_mod, 'resolve_tranche_next_plan', make_resolve({'base'}))
    learning_base = _make_learning_db()
    learning_base.batch_execute([(
        'INSERT INTO l4_opb_arm_replay_retry_v1 VALUES (?,?,?,?,?,?)',
        [ctx, '2026-12-01', 'failed', '{}', 2, '2026-12-03T00:00:00+00:00'],
    )])
    r_base = replay_day_exec_v3(
        live=policy, signal_date='2026-12-01', business_date='2026-12-04',
        paper=paper, learning=learning_base, market=market, raw_config=cfg,
        research_fetch=fake_fetch, usage_fetch=ok_usage, cli_runner=cli_replacement_unavailable,
        snapshot_loader=snap_loader,
    )
    assert r_base['status'] == 'not_applicable'
    assert r_base['reason'] == 'exec_unavailable'
    assert learning_base.query('SELECT status, reason FROM l4_opb_arm_replay_verdicts_v1') == [
        {'status': 'not_applicable', 'reason': 'exec_unavailable'},
    ]


def test_incumbent_pit_orders_query_uses_symbol_index_via_plus_account_id_hint():
    """Card #765 pre-cutover item 3(b): `+account_id=1` in load_incumbent_pit_states MUST cause SQLite
    against the real paper.sql schema to choose `idx_paper_orders_symbol` rather than `idx_paper_orders_account`."""
    from services.l4_opb_exec_replay import load_incumbent_pit_states

    paper_conn = sqlite3.connect(':memory:')
    paper_conn.executescript(PAPER_SCHEMA.read_text(encoding='utf-8'))
    captured_order_sql: list[tuple[str, list]] = []

    class _SpyPaper(SQLiteProxy):
        def query(self, sql: str, params=()):
            if 'FROM paper_orders' in sql:
                captured_order_sql.append((sql, list(params)))
            return super().query(sql, params)

    market_conn = sqlite3.connect(':memory:')
    market_conn.execute(
        'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
    )
    with pytest.raises(ExecUnavailableError):
        load_incumbent_pit_states(
            _SpyPaper(paper_conn),
            SQLiteProxy(market_conn),
            signal_date='2026-12-10',
            symbols=['2330'],
            proxy='0050',
        )

    assert len(captured_order_sql) == 1
    sql, params = captured_order_sql[0]
    assert '+account_id=1' in sql
    plan_lines = [row[3] for row in paper_conn.execute(f'EXPLAIN QUERY PLAN {sql}', params).fetchall()]
    plan_text = ' | '.join(plan_lines)
    assert 'idx_paper_orders_symbol' in plan_text, f'Expected idx_paper_orders_symbol in EXPLAIN: {plan_text}'
    assert 'idx_paper_orders_account' not in plan_text, f'Unexpected idx_paper_orders_account in EXPLAIN: {plan_text}'


def _synth_breakout_kbars(trade_date: str, breakout_end_min: int | None, fill_px: float = 101.2):
    """Synthesize research minute kbars (end-labelled TW ISO) with optional 5m breakout ending at `breakout_end_min`."""
    from datetime import datetime, timedelta
    open_utc = datetime.fromisoformat(f'{trade_date}T01:00:00+00:00')
    rows = []
    for m in range(270):
        if 265 <= m < 269:
            continue
        end_tw = open_utc + timedelta(minutes=m + 1, hours=8)
        ts = end_tw.strftime('%Y-%m-%dT%H:%M:%S+08:00')
        if m < 15:
            rows.append({'ts': ts, 'open': 100.0, 'high': 101.0, 'low': 100.0, 'close': 100.2, 'volume': 100})
        elif breakout_end_min is not None and breakout_end_min - 5 <= m < breakout_end_min:
            rows.append({'ts': ts, 'open': 100.5, 'high': 102.0, 'low': 100.5, 'close': 101.9, 'volume': 200})
        elif breakout_end_min is not None and m >= breakout_end_min:
            rows.append({'ts': ts, 'open': fill_px, 'high': fill_px + 0.1, 'low': fill_px - 0.1, 'close': fill_px, 'volume': 100})
        else:
            rows.append({'ts': ts, 'open': 100.2, 'high': 100.8, 'low': 100.1, 'close': 100.4, 'volume': 100})
    return rows


def test_opb_exec_replay_backfill_cutoff_three_cases_and_off_bit_for_bit_parity(compiled_exec_cli, monkeypatch):
    """Card #993 real-CLI Python E2E:
    - Case 4 (OFF: backfillCutoff=None): zero backup kbar fetches, no `backfills` key, bit-for-bit identical output.
    - Case 1 & Case 3 (ON: backfillCutoff='10:30', backup 2303 breaks out at 09:25, donor 2330 breaks out late at 11:00):
      * Donor 2330 cancelled (`l4_in_plan_backfilled`) and MUST NOT fill at 11:00!
      * Promoted backup 2303 fills at 10:30 (NOT 09:25), stays held during offset=1 exit replay via sealed execution_review,
        and carries into offset=2 own-book re-solve!
    - Case 2 (ON: backfillCutoff='10:30', no valid backup at 10:30 because 2303 breaks out at 10:35):
      * Donor 2330 keeps waiting and fills at 11:00 identically to OFF mode!
    """
    from datetime import datetime, timezone
    import services.l4_opb_arm_replay as arm_replay_mod
    from services.l4_opb_exec_replay import invoke_exec_cli

    policy = _exec_policy(arms=[{'id': 'base'}])
    arms = arm_replay_mod._arms(policy)
    base_d = dict(arms)['base']

    signal_date = '2026-12-02'
    entry_day = '2026-12-03'
    offset2_day = '2026-12-04'
    fixed_now = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
    real_cli = lambda payload: invoke_exec_cli(payload, cli_path=compiled_exec_cli)

    def _make_plan(sig_d: str, *, with_2303_held: bool = False):
        if with_2303_held:
            return {
                'schema_version': 'l4-portfolio-plan-v1',
                'owner': 'l4_distribution',
                'account_id': 1,
                'signal_date': sig_d,
                'parent_plan_id': None,
                'plan_id': 'a' * 64,
                'policy_identity': 'b' * 64,
                'model_checksum': 'c' * 64,
                'nav_at_decision': 1_000_000.0,
                'execution_scope': 'counterfactual',
                'account_anchor': {
                    'order_watermark': 0, 'cash': 900_000.0,
                    'positions': [{'symbol': '2303', 'shares': 988}],
                    'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0},
                },
                'weights': {'2303': 0.10},
                'targets': {'2303': {'weight': 0.10, 'current_weight': 0.10, 'locked': False, 'expected_return_gross': 0.04}},
                'constraints': {'exposure_cap': 0.45, 'name_cap': 0.12, 'min_weight': 0.03, 'max_positions': 5},
                'proof': {'within_tolerance': True, 'absolute_objective_gap': 0, 'tolerance': 1e-8, 'evaluated_candidate_count': 1, 'preselection': False},
                'opb': {'enabled': True, 'status': 'learned_policy', 'arm_id': 'base'},
                'sealed_execution': {'schema_version': 'l4-sealed-execution-v1', 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal', 'exit_rules': {}},
            }
        return {
            'schema_version': 'l4-portfolio-plan-v1',
            'owner': 'l4_distribution',
            'account_id': 1,
            'signal_date': sig_d,
            'parent_plan_id': None,
            'plan_id': 'a' * 64,
            'policy_identity': 'b' * 64,
            'model_checksum': 'c' * 64,
            'nav_at_decision': 1_000_000.0,
            'execution_scope': 'counterfactual',
            'account_anchor': {
                'order_watermark': 0, 'cash': 1_000_000.0, 'positions': [],
                'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0},
            },
            'weights': {'2330': 0.10, '2303': 0.0},
            'targets': {
                '2330': {'weight': 0.10, 'current_weight': 0.0, 'locked': False, 'expected_return_gross': 0.03},
                '2303': {'weight': 0.0, 'current_weight': 0.0, 'locked': False, 'expected_return_gross': 0.04},
            },
            'constraints': {'exposure_cap': 0.45, 'name_cap': 0.12, 'min_weight': 0.03, 'max_positions': 5},
            'proof': {'within_tolerance': True, 'absolute_objective_gap': 0, 'tolerance': 1e-8, 'evaluated_candidate_count': 2, 'preselection': False},
            'opb': {'enabled': True, 'status': 'learned_policy', 'arm_id': 'base'},
            'sealed_execution': {'schema_version': 'l4-sealed-execution-v1', 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal', 'exit_rules': {}},
        }

    fake_solved = {
        'snapshot_id': 'snap-993',
        'plan_id': 'p-993',
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        'nav': 1_000_000.0,
        'solve_failed': {},
        'consistency': 'verified',
        'row_kind': ROW_LIVE,
        'targets': {
            base_d: {'weights': {'2330': 0.10}, 'current': {}, 'replay_plan_id': 'rp-b', 'effective_digest': '1' * 64, 'inert': False},
        },
        'plans': {base_d: _make_plan(signal_date)},
    }
    monkeypatch.setattr(arm_replay_mod, '_solve_arms', lambda **kw: deepcopy(fake_solved))

    def _run_scenario(*, backfill_cutoff: str | None, backup_2303_breakout_min: int | None, business_date: str,
                      backup_2303_bars: bool = True, backup_2303_daily: bool = True,
                      offset2_plan: dict[str, Any] | None = None, payload_log: list | None = None):
        raw_cfg = {
            'position': {
                'strongBreakoutMaxEntryChasePct': 0.018,
                'minPositionValue': 30000,
                'maxPositions': 5,
                'swingEntry': {
                    'orWindowMinutes': 15,
                    'rsThreshold': 0,
                    'atrMultiplier': 1.5,
                    'firstSignalStart': '09:20',
                    'orTouchToleranceTicks': 0,
                    'rsBetaAdjusted': False,
                    'backfillCutoff': backfill_cutoff,
                    'signalRecheckMaxRetries': 1,
                    'signalRecheckMaxWaitMs': 2000,
                },
            },
            'exit': {'swingHardStopPct': -0.10, 'swingMaxHoldSessions': 10},
            'l4Distribution': {**policy, 'operating_mode': 'r33_roster_isotonic_v1'},
            'fees': {'commission': 0.001425, 'minCommission': 20, 'tax': 0.003},
        }
        market_conn = sqlite3.connect(':memory:')
        market_conn.execute(
            'CREATE TABLE canonical_market_daily (stock_id TEXT, date TEXT, source TEXT, open REAL, close REAL, adj_open REAL, adj_close REAL)'
        )
        # 2303 closes at 105.0 on entry_day (+3.75% from 101.2 fill) and 106.0 on offset2_day;
        # 2330 closes at 103.0 on entry_day (+1.48% from 101.5 fill) and 103.5 on offset2_day.
        price_table = {
            ('0050', signal_date): (100.0, 100.0), ('0050', entry_day): (100.0, 100.0), ('0050', offset2_day): (100.0, 100.0),
            ('2330', signal_date): (100.0, 100.0), ('2330', entry_day): (100.0, 103.0), ('2330', offset2_day): (103.0, 103.5),
            ('2303', signal_date): (100.0, 100.0), ('2303', entry_day): (100.0, 105.0), ('2303', offset2_day): (105.0, 106.0),
            **{(s, d): (100.0, 100.0) for s in ('2454', '2881') for d in (signal_date, entry_day, offset2_day)},
        }
        for (sym, d), (o, c) in price_table.items():
            if sym == '2303' and d == entry_day and not backup_2303_daily:
                continue
            market_conn.execute(
                "INSERT INTO canonical_market_daily VALUES (?,?,'finlab.price',?,?,?,?)",
                (sym, d, o, c, o, c),
            )
        paper_conn = sqlite3.connect(':memory:')
        paper_conn.executescript(PAPER_SCHEMA.read_text(encoding='utf-8'))
        learning = _make_learning_db()

        fetched_symbols: list[tuple[str, str]] = []
        observed_offset2_holdings: list[dict[str, Any]] = []

        def fake_fetch(syms, start_d, end_d):
            out = {}
            for sym in syms:
                fetched_symbols.append((sym, start_d))
                if sym == '0050':
                    out[sym] = _synth_kbars_for_date(start_d, 100.0)
                elif sym == '2330':
                    # Donor 2330 has NO signal by 10:30, then breaks out strongly at 11:00 (m=120)!
                    out[sym] = _synth_breakout_kbars(start_d, 120, fill_px=101.5) if start_d == entry_day else _synth_kbars_for_date(start_d, 103.0)
                elif sym == '2303' and start_d == entry_day and not backup_2303_bars:
                    out[sym] = []
                elif sym == '2303':
                    out[sym] = _synth_breakout_kbars(start_d, backup_2303_breakout_min, fill_px=101.2) if start_d == entry_day else _synth_kbars_for_date(start_d, 105.0)
                else:
                    out[sym] = _synth_kbars_for_date(start_d, 100.0)
            return out, len(syms) * 14_000

        fake_snap = {
            'inputs': {
                'recommendations': [{'symbol': '2330', 'sector': 'Tech'}, {'symbol': '2303', 'sector': 'Tech'}],
                'return_history': {'2330': [0.01] * 60, '2303': [0.01] * 60},
                'alpha_policy': {'l4Distribution': {'runtime': {
                    'signal_date': entry_day,
                    'l3_identity': policy['artifact']['l3_identity'],
                    'account': {
                        'nav': 1_000_000.0, 'available_cash': 900_000.0, 'holdings': [],
                        'risk_limits': {'exposure_cap': 0.45, 'name_cap': 0.12, 'max_positions': 5, 'buys_halted': False},
                        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
                    },
                }}},
            }
        }

        def fake_run(recs, pol, *, return_history, forced_arm):
            observed_offset2_holdings.append(deepcopy(pol['runtime']['account']['holdings']))
            return [{'_l4_portfolio_plan': deepcopy(offset2_plan) if offset2_plan else _make_plan(entry_day, with_2303_held=True)}]

        def cli(payload):
            if payload_log is not None:
                payload_log.append(deepcopy(payload))
            return real_cli(payload)

        receipt = replay_day_exec_v3(
            live=policy, signal_date=signal_date, business_date=business_date,
            paper=SQLiteProxy(paper_conn), learning=learning, market=SQLiteProxy(market_conn),
            raw_config=raw_cfg, run=fake_run, now=fixed_now,
            research_fetch=fake_fetch, usage_fetch=lambda: {'remaining_bytes': 500_000_000},
            cli_runner=cli, snapshot_loader=lambda prev_d, td: deepcopy(fake_snap),
        )
        rows = learning.query('SELECT * FROM l4_opb_arm_replay_v3 ORDER BY session_offset')
        return receipt, rows, fetched_symbols, observed_offset2_holdings

    # 1) Case 4 (OFF: backfillCutoff=None): zero backup kbars fetched, 2330 fills at 11:00, bit-for-bit deterministic.
    rec_off_a, rows_off_a, fetched_off, _ = _run_scenario(
        backfill_cutoff=None, backup_2303_breakout_min=25, business_date=offset2_day,
    )
    rec_off_b, rows_off_b, _, _ = _run_scenario(
        backfill_cutoff=None, backup_2303_breakout_min=None, business_date=offset2_day,
    )
    assert rec_off_a['status'] == 'materialized' and len(rows_off_a) == 1
    assert rows_off_a == rows_off_b, 'OFF mode rows must be bit-for-bit identical regardless of backup candidate data'
    assert all(sym != '2303' for sym, _ in fetched_off), f'OFF mode must not fetch backup kbars: {fetched_off}'
    ex_off = json.loads(rows_off_a[0]['execution_json'])
    assert 'backfills' not in ex_off
    assert ex_off['entries']['2330']['filled'] is True
    assert ex_off['entries']['2330']['fill_price'] == 101.5

    # 2) Case 1 + Case 3 (ON: backfillCutoff='10:30', backup 2303 breaks out at 09:25, donor 2330 breaks out late at 11:00):
    rec_bf, rows_bf, fetched_bf, offset2_holdings = _run_scenario(
        backfill_cutoff='10:30', backup_2303_breakout_min=25, business_date='2026-12-05',
    )
    assert rec_bf['status'] == 'materialized' and len(rows_bf) == 2
    assert any(sym == '2303' for sym, _ in fetched_bf)
    ex_o1 = json.loads(rows_bf[0]['execution_json'])
    # Donor 2330 was backfilled out at 10:30 -> MUST NOT fill on its late 11:00 breakout!
    assert ex_o1['entries']['2330']['filled'] is False
    assert ex_o1['entries']['2330']['reason'] == 'l4_in_plan_backfilled'
    # Promoted backup 2303 filled at 10:30 (NOT 09:25) and stayed held (no false l4_unconditional sell)!
    assert ex_o1['entries']['2303']['filled'] is True
    assert ex_o1['entries']['2303']['backfill_from'] == '2330'
    assert ex_o1['entries']['2303']['fill_price'] == 101.2
    assert ex_o1['entries']['2303']['fill_ms'] == int(datetime.fromisoformat(f'{entry_day}T10:30:00+08:00').timestamp() * 1000)
    assert len(ex_o1['backfills']) == 1
    assert ex_o1['backfills'][0]['fromSymbol'] == '2330'
    assert ex_o1['backfills'][0]['toSymbol'] == '2303'
    assert ex_o1['exits'] == [], f'Promoted backup 2303 must stay held on offset=1: {ex_o1["exits"]}'
    assert abs(float(rows_bf[0]['arm_exec_exposure']) - 0.10) < 1e-9
    # Exact PnL check for promoted backup 2303: q=round(100000/101.2)=988, close=105.0, buy_cost=0.001425
    q_2303 = int(round((0.10 * 1_000_000.0) / 101.2))
    expected_piece_o1 = (q_2303 * (105.0 - 101.2) - 0.001425 * q_2303 * 101.2) / 1_000_000.0
    assert abs(float(rows_bf[0]['arm_piece']) - expected_piece_o1) < 1e-9
    # Offset=2 own-book re-solve carries promoted backup 2303 (NOT cancelled donor 2330)!
    assert len(offset2_holdings) == 1
    assert [h['symbol'] for h in offset2_holdings[0]] == ['2303']
    assert offset2_holdings[0][0]['shares'] == float(q_2303)
    expected_piece_o2 = (q_2303 * (106.0 - 105.0)) / 1_000_000.0
    assert abs(float(rows_bf[1]['arm_piece']) - expected_piece_o2) < 1e-9

    # 3) Case 2 (ON: backfillCutoff='10:30', backup 2303 breaks out at 10:35 > 10:30 -> no reserve found):
    # Donor 2330 keeps waiting and fills at 11:00, matching OFF mode arm_piece & entries!
    rec_no_res, rows_no_res, _, _ = _run_scenario(
        backfill_cutoff='10:30', backup_2303_breakout_min=95, business_date=offset2_day,
    )
    assert rec_no_res['status'] == 'materialized' and len(rows_no_res) == 1
    ex_no_res = json.loads(rows_no_res[0]['execution_json'])
    assert 'backfills' not in ex_no_res
    assert ex_no_res['entries'] == ex_off['entries']
    assert abs(float(rows_no_res[0]['arm_piece']) - float(rows_off_a[0]['arm_piece'])) < 1e-12
    assert abs(float(rows_no_res[0]['arm_exec_exposure']) - float(rows_off_a[0]['arm_exec_exposure'])) < 1e-12

    # 4) Backup 2303 traded (daily close exists) but its minute bars are missing: never book a guess.
    rec_gap, rows_gap, _, _ = _run_scenario(
        backfill_cutoff='10:30', backup_2303_breakout_min=25, business_date=offset2_day, backup_2303_bars=False,
    )
    assert rec_gap['status'] == 'failed', rec_gap
    assert 'backfill_candidate_data_missing:2303' in rec_gap['reason']
    assert rows_gap == []

    # 5) Backup 2303 did not trade at all that day (no bars, no daily close): prod had no quote either, day still books.
    rec_halt, rows_halt, _, _ = _run_scenario(
        backfill_cutoff='10:30', backup_2303_breakout_min=25, business_date=offset2_day,
        backup_2303_bars=False, backup_2303_daily=False,
    )
    assert rec_halt['status'] == 'materialized', rec_halt
    assert json.loads(rows_halt[0]['execution_json'])['entries'] == ex_off['entries']

    # 6) Offset 2 rotation credit (2303 trims once 2330 fills): the entry gate sees every new buy of that day's plan as a
    #    competing donor, the plan's backups, and the names this tranche actually holds.
    held_plan = _make_plan(entry_day, with_2303_held=True)
    held_plan['weights'] = {'2303': 0.05, '2330': 0.10, '2454': 0.08, '2881': 0.0}
    held_plan['targets'] = {
        '2303': {'weight': 0.05, 'current_weight': 0.10, 'locked': False, 'expected_return_gross': 0.01},
        '2330': {'weight': 0.10, 'current_weight': 0.0, 'locked': False, 'expected_return_gross': 0.03},
        '2454': {'weight': 0.08, 'current_weight': 0.0, 'locked': False, 'expected_return_gross': 0.03},
        '2881': {'weight': 0.0, 'current_weight': 0.0, 'locked': False, 'expected_return_gross': 0.04},
    }
    held_plan['proof']['evaluated_candidate_count'] = 4
    held_plan['sealed_execution']['exit_rules'] = {'2303': {
        'mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal',
        'credits': [{'symbol': '2330', 'credit_start': 0, 'credit_end': 50_000}],
    }}
    payloads: list[dict[str, Any]] = []
    rec_rot, rows_rot, _, _ = _run_scenario(
        backfill_cutoff='10:30', backup_2303_breakout_min=25, business_date='2026-12-05',
        offset2_plan=held_plan, payload_log=payloads,
    )
    assert rec_rot['status'] == 'materialized' and len(rows_rot) == 2, rec_rot
    [gate2] = [p for p in payloads if p.get('mode') == 'entry' and p['tradeDate'] == offset2_day]
    assert sorted(t['symbol'] for t in gate2['targets']) == ['2330', '2454']
    assert [c['symbol'] for c in gate2['backfillCandidates']] == ['2881']
    assert gate2['activePositionSymbols'] == ['2303']
    assert gate2['plan']['weights'] == held_plan['weights']
