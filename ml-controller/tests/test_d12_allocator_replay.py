"""Unit & end-to-end tests for tools/d12_allocator_replay.py (Card #819 / board#199)."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import types

import pytest

from services import l4_distribution_runtime, l4_portfolio
from services.active8_paper_admission import runtime_configuration_identity
from services.l4_distribution_runtime import distribution_policy_identity
from services.l4_opb_selection import is_v2
from services.l4_policy_activation import change_document, opb_change_document, with_policy_activations
from services.paired_nav_journal import digest as journal_digest
from test_l4_opb_v2 import v2_fixture

REPO = Path(__file__).resolve().parents[2]
LIVE_FIXTURE_DIR = Path(__file__).resolve().parent / 'fixtures' / 'd12_live'
SAFE_CLOCK = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)  # 17:00 TW, outside all avoid windows
GRANT_KEY = 'ml:active8:paper_runtime_approval:v1:test-repin-20261214-p1'
OWNER_FROM = 'native-paper-v1:' + '1' * 64
OWNER_TO = 'native-paper-v1:' + '2' * 64


def _tool():
    spec = importlib.util.spec_from_file_location('d12_allocator_replay', REPO / 'tools' / 'd12_allocator_replay.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_live_consumer(tmp_path: Path):
    """Load live tools/live/d12_receipt.py + r4_gate_check.py + r4_gate_policy_v2.json.

    Tries `git show origin/live/r17-r21:...` into tmp_path when that remote ref exists
    locally; otherwise falls back to verbatim fixtures from aeaa7472 / a62e04e2 in
    ml-controller/tests/fixtures/d12_live/ so CI (which does not fetch live/r17-r21)
    still runs the full end-to-end check without skipping.
    """
    dst = tmp_path / 'live_consumer'
    dst.mkdir(parents=True, exist_ok=True)
    mapping = {
        'd12_receipt.py': 'tools/live/d12_receipt.py',
        'r4_gate_check.py': 'tools/live/r4_gate_check.py',
        'r4_gate_policy_v2.json': 'docs/live/r4_gate_policy_v2.json',
    }
    used_git = True
    for fname, git_path in mapping.items():
        try:
            content = subprocess.check_output(
                ['git', '-C', str(REPO), 'show', f'origin/live/r17-r21:{git_path}'],
                stderr=subprocess.DEVNULL,
            )
            fixture_bytes = (LIVE_FIXTURE_DIR / fname).read_bytes()
            assert content == fixture_bytes, f'live fixture drift detected for {fname}'
            (dst / fname).write_bytes(content)
        except subprocess.CalledProcessError:
            used_git = False
            break
    if not used_git:
        for fname in mapping:
            (dst / fname).write_bytes((LIVE_FIXTURE_DIR / fname).read_bytes())

    spec = importlib.util.spec_from_file_location('live_d12_receipt', dst / 'd12_receipt.py')
    receipt_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(receipt_mod)
    return receipt_mod, receipt_mod.gate, dst / 'r4_gate_policy_v2.json'


def _make_world(
    tmp_path: Path,
    *,
    to_changes: dict | None = None,
    to_opb: dict | None = None,
    from_opb: dict | None = None,
):
    """Build realistic v2/v3 policies, valid production grant chain, and release manifests."""
    tool = _tool()
    recs, base_with_runtime, history = v2_fixture()
    base_runtime = deepcopy(base_with_runtime['runtime'])
    from_policy = {k: deepcopy(v) for k, v in base_with_runtime.items() if k != 'runtime'}
    l3_obj = from_policy['artifact']['l3_identity']
    if from_opb is not None:
        from_policy['opb'] = deepcopy(from_opb)
    from_pid = distribution_policy_identity(from_policy, l3_obj)
    from_policy['opb']['approved_policy_identity'] = from_pid

    trading_before = {'l4Distribution': deepcopy(from_policy), 'fees': {'buy_cost': 0.001, 'sell_cost': 0.004}}
    risk_before = {'portfolio': {'maxPositions': 5}}

    if to_opb is not None:
        activation, trading_after = opb_change_document(
            trading_before,
            opb=to_opb,
            engineering_receipt_checksum='e' * 64,
            source_reference='test-opb-change',
        )
    else:
        changes = to_changes if to_changes is not None else {'risk_aversion': 6.0, 'l2_penalty': 0.15}
        activation, trading_after = change_document(
            trading_before,
            changes=changes,
            engineering_receipt_checksum='e' * 64,
            source_reference='test-constraints-change',
        )

    to_policy = deepcopy(trading_after['l4Distribution'])
    to_pid = distribution_policy_identity(to_policy, l3_obj)
    assert to_pid != from_pid
    l3_sha = tool.l3_identity_sha(l3_obj)

    base_config = {
        'trading_config': deepcopy(trading_before),
        'risk_config': deepcopy(risk_before),
        'allocator_source_identity': {'l4_portfolio.py': 'a' * 64},
        'l3_inference_source_identity': {'ensemble_v2.py': 'b' * 64},
        'native_execution_policy': {
            'schema_version': 'paired-nav-execution-policy-v1',
            'execution_owner_version': OWNER_FROM,
            'variables': {
                'LIVE_EXECUTION_CLIENT_ENABLED': '0',
                'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0',
            },
        },
    }
    prior_grant = {
        'schema_version': 'active8-paper-runtime-approval-v1',
        'scope': 'paper',
        'approved': True,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'approved_at': '2026-12-08T10:00:00+00:00',
        'source_reference': 'prior-test',
        'configuration': deepcopy(base_config),
    }
    prior_grant['approval_checksum'] = journal_digest(prior_grant)

    before_ident = runtime_configuration_identity(prior_grant['configuration'])
    source_manifest = {
        'schema_version': 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'production_baseline_verified': True,
        'prior_approval_checksum': prior_grant['approval_checksum'],
        'prior_configuration_checksum': journal_digest(before_ident),
        'execution_owner_version': OWNER_TO,
    }
    behavior_manifest = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': OWNER_TO,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': 'Wei test go',
        'runtime_admission': 'ml:active8:paper_runtime_approval:v1:test-repin-20261214',
    }
    source_manifest, behavior_manifest = with_policy_activations(
        source_manifest, behavior_manifest, chain=[activation], keys=[GRANT_KEY]
    )

    after_config = deepcopy(base_config)
    after_config['trading_config'] = deepcopy(trading_after)
    after_config['native_execution_policy']['execution_owner_version'] = OWNER_TO
    to_grant = {
        'schema_version': 'active8-paper-runtime-approval-v1',
        'scope': 'paper',
        'approved': True,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'approved_at': '2026-12-11T10:00:00+00:00',
        'source_reference': 'test-to-grant',
        'prior_runtime_approval': deepcopy(prior_grant),
        'approved_strategy_nav_source_change': {'release_manifest_checksum': journal_digest(source_manifest)},
        'approved_l4_execution_policy_change': {'activation_checksums': [journal_digest(activation)]},
        'configuration': after_config,
    }
    to_grant['approval_checksum'] = journal_digest(to_grant)

    from_id = {'l3_identity': l3_sha, 'allocator_identity': from_pid, 'execution_owner_version': OWNER_FROM}
    to_id = {'l3_identity': l3_sha, 'allocator_identity': to_pid, 'execution_owner_version': OWNER_TO}

    manifest_dir = tmp_path / 'services'
    manifest_dir.mkdir(parents=True, exist_ok=True)
    release_manifest_path = manifest_dir / 'native_execution_behavior_release.json'
    source_manifest_path = manifest_dir / 'strategy_nav_source_release.json'
    release_manifest_path.write_text(json.dumps(behavior_manifest, indent=2) + '\n', encoding='utf-8')
    source_manifest_path.write_text(json.dumps(source_manifest, indent=2) + '\n', encoding='utf-8')

    grants_path = tmp_path / 'policy-grants.json'
    grants_path.write_text(json.dumps([to_grant], indent=2) + '\n', encoding='utf-8')

    from_id_path = tmp_path / 'from_identity.json'
    to_id_path = tmp_path / 'to_identity.json'
    from_id_path.write_text(json.dumps(from_id, indent=2) + '\n', encoding='utf-8')
    to_id_path.write_text(json.dumps(to_id, indent=2) + '\n', encoding='utf-8')

    return {
        'recs': recs,
        'history': history,
        'base_runtime': base_runtime,
        'from_policy': from_policy,
        'to_policy': to_policy,
        'from_pid': from_pid,
        'to_pid': to_pid,
        'l3_obj': l3_obj,
        'l3_sha': l3_sha,
        'from_id': from_id,
        'to_id': to_id,
        'from_id_path': from_id_path,
        'to_id_path': to_id_path,
        'grants_path': grants_path,
        'release_manifest_path': release_manifest_path,
        'source_manifest_path': source_manifest_path,
        'to_grant': to_grant,
        'source_manifest': source_manifest,
        'behavior_manifest': behavior_manifest,
    }


def _solve_day(world, policy, signal_date: str, *, forced_arm: str | None = None, nav: float | None = None):
    """Run real l4_distribution_runtime to create a stored plan + frozen snapshot for a signal_date."""
    runtime = deepcopy(world['base_runtime'])
    runtime['signal_date'] = signal_date
    runtime['account']['signal_date'] = signal_date
    if nav is not None:
        runtime['account']['nav'] = nav
        runtime['account']['available_cash'] = nav
    frozen = {**deepcopy(policy), 'runtime': runtime}
    output = l4_distribution_runtime.run(
        deepcopy(world['recs']), deepcopy(frozen), return_history=deepcopy(world['history']), forced_arm=forced_arm
    )
    plan = output[0]['_l4_portfolio_plan']
    # Formal stored plans in paper-db have execution_scope='paper'
    stored_plan = {**plan, 'execution_scope': 'paper'}
    snapshot = {
        'manifest': {'frozen_at': f'{signal_date}T20:00:00Z'},
        'payload': {
            'content': {
                'inputs': {
                    'recommendations': deepcopy(world['recs']),
                    'return_history': deepcopy(world['history']),
                    'alpha_policy': {'l4Distribution': frozen},
                }
            }
        },
    }
    return stored_plan, snapshot


class FakePaperDb:
    def __init__(self, plans_by_date: dict[str, list[dict]]):
        self.plans_by_date = plans_by_date
        self.queries: list[tuple[str, list]] = []

    def query(self, sql: str, params=None):
        params = list(params or [])
        self.queries.append((sql, params))
        if 'DISTINCT signal_date' in sql:
            lo, hi = params[0], params[1]
            return [{'signal_date': d} for d in sorted(self.plans_by_date) if lo <= d <= hi]
        if 'FROM l4_portfolio_plans_v1' in sql and 'signal_date=?' in sql:
            return deepcopy(self.plans_by_date.get(params[0], []))
        raise AssertionError(f'Unexpected paper SQL: {sql}')

    def execute(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call execute')

    def batch(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call batch')


class FakeMarketDb:
    def __init__(self, next_session_by_date: dict[str, str | None]):
        self.next_session_by_date = next_session_by_date
        self.queries: list[tuple[str, list]] = []

    def query(self, sql: str, params=None):
        params = list(params or [])
        self.queries.append((sql, params))
        assert "stock_id='0050'" in sql and 'date>?' in sql
        return [{'entry': self.next_session_by_date.get(params[0])}]

    def execute(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call execute')

    def batch(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call batch')


class FakeLearningDb:
    def __init__(self, snapshots: dict[str, dict]):
        self.snapshots = snapshots
        self.queries: list[tuple[str, list]] = []

    def query(self, sql: str, params=None):
        params = list(params or [])
        self.queries.append((sql, params))
        return [{'snapshot_id': params[0]}]

    def execute(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call execute')

    def batch(self, *args, **kwargs):
        raise AssertionError('read-only tool must never call batch')


def _make_read_snapshot(snapshots: dict[str, dict]):
    calls: list[str] = []

    def read_snapshot(query, snapshot_id: str):
        calls.append(snapshot_id)
        query('SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?', [snapshot_id])
        return deepcopy(snapshots[snapshot_id])

    return read_snapshot, calls


def _plan_row(plan_id: str, snapshot_id: str, created_at: str, stored_plan: dict) -> dict:
    return {
        'plan_id': plan_id,
        'allocation_snapshot_id': snapshot_id,
        'created_at': created_at,
        'payload_json': json.dumps(stored_plan),
    }


def _base_argv(world: dict, out_path: Path, effective_paper_day: str = '2026-12-14', extra: list[str] | None = None):
    argv = [
        '--from-identity', str(world['from_id_path']),
        '--to-identity', str(world['to_id_path']),
        '--to-policy-grants', str(world['grants_path']),
        '--release-manifest', str(world['release_manifest_path']),
        '--effective-paper-day', effective_paper_day,
        '--out', str(out_path),
    ]
    if extra:
        argv.extend(extra)
    return argv


# ---- Core replay & accuracy tests (also cover mutations D1, D2, D4, D6) ----

def test_stored_equals_from_reproduction_zero_and_constraints_linf_matches_hand_calc(tmp_path, capsys):
    """stored==from has reproduction_error==0; to differing in constraints matches hand-calc linf;
    stored!=from day (like 12/07 in Transition B) replaces frozen with from_policy (guards D1, D2, D4, D6)."""
    tool = _tool()
    world = _make_world(tmp_path, to_changes={'risk_aversion': 25.0, 'l2_penalty': 0.5})

    # Earlier policy (same L3, different constraints) for 2026-12-07 so stored_pid != from_pid (catches D1!)
    earlier_policy = deepcopy(world['from_policy'])
    earlier_policy['constraints']['risk_aversion'] = 10.0
    earlier_policy['constraints']['l2_penalty'] = 1.5
    earlier_pid = distribution_policy_identity(earlier_policy, world['l3_obj'])
    earlier_policy['opb']['approved_policy_identity'] = earlier_pid
    assert earlier_pid not in (world['from_pid'], world['to_pid'])

    p_07, s_07 = _solve_day(world, earlier_policy, '2026-12-07', nav=1_000_000)
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08', nav=1_000_000)
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09', nav=950_000)
    # Expected weights by hand via real runtime
    expected_from_07, _ = _solve_day(world, world['from_policy'], '2026-12-07', nav=1_000_000)
    expected_to_07, _ = _solve_day(world, world['to_policy'], '2026-12-07', nav=1_000_000)
    expected_to_08, _ = _solve_day(world, world['to_policy'], '2026-12-08', nav=1_000_000)
    assert expected_from_07['weights'] != p_07['weights'], '12/07 frozen must differ from from_policy to guard D1'
    assert expected_to_08['weights'] != p_08['weights'], 'to_policy must change weights to verify weight_linf'

    paper = FakePaperDb({
        '2026-12-07': [_plan_row('plan-07', 'snap-07', '2026-12-07T22:00:00Z', p_07)],
        '2026-12-08': [_plan_row('plan-08', 'snap-08', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('plan-09', 'snap-09', '2026-12-09T22:00:00Z', p_09)],
    })
    market = FakeMarketDb({'2026-12-07': '2026-12-08', '2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10'})
    snapshots = {'snap-07': s_07, 'snap-08': s_08, 'snap-09': s_09}
    learning = FakeLearningDb(snapshots)
    read_snapshot, snap_calls = _make_read_snapshot(snapshots)

    out_path = tmp_path / 'day_pairs.json'
    rc = tool.main(
        _base_argv(world, out_path, effective_paper_day='2026-12-14'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': learning, 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    data = json.loads(out_path.read_text(encoding='utf-8'))
    assert data['schema_version'] == 'd12-allocator-day-pairs-v1'
    assert [d['signal_date'] for d in data['days']] == ['2026-12-07', '2026-12-08', '2026-12-09']  # guards D6
    assert data['policy_sources']['from']['kind'] == 'snapshot'
    assert data['policy_sources']['from']['signal_date'] == '2026-12-09'
    assert data['policy_sources']['to']['grant_key'] == GRANT_KEY

    d07, d08, d09 = data['days']
    # D1 guard: 12/07 stored!=from, yet from arm MUST run from_policy, NOT frozen earlier_policy
    assert d07['stored_policy_identity'] == earlier_pid
    assert d07['from']['weights'] == expected_from_07['weights']
    assert d07['to']['weights'] == expected_to_07['weights']
    # stored==from exact reproduction
    assert d08['stored_policy_identity'] == world['from_pid']
    assert d08['from']['weights'] == p_08['weights']
    assert d09['from']['weights'] == p_09['weights']
    hand_linf_08 = max(abs(expected_to_08['weights'].get(k, 0.0) - p_08['weights'].get(k, 0.0))
                       for k in set(expected_to_08['weights']) | set(p_08['weights']))
    actual_linf_08 = max(abs(d08['to']['weights'].get(k, 0.0) - d08['from']['weights'].get(k, 0.0))
                         for k in set(d08['to']['weights']) | set(d08['from']['weights']))
    assert actual_linf_08 == pytest.approx(hand_linf_08, abs=1e-15) and hand_linf_08 > 0

    # Memoization guard (D4): 3 days => market 3 queries, paper 1 (enum) + 3 (plans), learning 3 snapshots
    assert len(market.queries) == 3
    assert len(paper.queries) == 1 + 3
    assert len(snap_calls) == 3 and len(learning.queries) == 3
    assert data['run']['queries'] == {'paper': 4, 'market': 3, 'learning': 3}

    # Stdout: single-line JSON summary, no stock symbols
    out_lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(out_lines) == 1
    summary = json.loads(out_lines[0])
    assert summary['days'] == 3 and summary['compared'] == 3
    assert summary['from'] == {'plan': 3, 'refused': 0}
    assert summary['to'] == {'plan': 3, 'refused': 0}
    assert summary['max_from_reproduction_error'] == 0.0
    assert summary['max_to_reproduction_error'] is None
    for sym in ('A', 'B', 'C'):
        assert f'"{sym}"' not in out_lines[0]


def test_one_arm_refused_causes_plan_refusal_mismatch_and_no_plan_error(tmp_path):
    """One arm plan + other arm refused -> plan_refusal_mismatches=1 in live d12_receipt."""
    tool = _tool()
    world = _make_world(tmp_path)
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09')

    def custom_run(recommendations, policy, *, return_history, forced_arm=None):
        pid = distribution_policy_identity(policy, policy['artifact']['l3_identity'])
        if pid == world['to_pid'] and policy['runtime']['signal_date'] == '2026-12-08':
            raise ValueError('l4_portfolio_optimality_not_certified')
        if pid == world['to_pid'] and policy['runtime']['signal_date'] == '2026-12-09':
            return []  # no_plan case
        return l4_distribution_runtime.run(recommendations, policy, return_history=return_history, forced_arm=forced_arm)

    paper = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09)],
    })
    market = FakeMarketDb({'2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10'})
    snapshots = {'s8': s_08, 's9': s_09}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    out_path = tmp_path / 'day_pairs.json'
    rc = tool.main(
        _base_argv(world, out_path),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        run_fn=custom_run,
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    data = json.loads(out_path.read_text(encoding='utf-8'))
    d08, d09 = data['days']
    assert d08['from']['status'] == 'plan' and d08['to']['status'] == 'refused'
    assert d08['to']['weights'] == {} and d08['to']['error'] == 'ValueError: l4_portfolio_optimality_not_certified'
    assert d09['from']['status'] == 'plan' and d09['to']['status'] == 'refused'
    assert d09['to']['weights'] == {} and d09['to']['error'] == 'no_plan'

    receipt_mod, gate, _ = _load_live_consumer(tmp_path)
    replay = receipt_mod._build_allocator_replay(
        data, tool=tool.TOOL_PATH, tool_git_sha='a' * 40, from_allocator_id=world['from_pid'], support=1e-7
    )
    assert replay['metrics']['plan_refusal_mismatches'] == 2


def test_not_applicable_l3_mismatch_forced_arm_absent_and_context_mismatch(tmp_path):
    """l3_mismatch, forced_arm_absent:to, context_mismatch -> not_applicable, NOT compared, NOT refused (guards D3)."""
    tool = _tool()
    # Real v2 -> v3 OPB migration where v3 arms drop v2's 'tight' arm (exact 12/14 Transition B pattern!)
    to_opb = {
        'schema_version': 'l4-opb-selection-arms-v3',
        'enabled': True,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20.0,
        'reward': 'exposure_normalized_market_neutral_daily_v1',
        'family_error_rate': 0.05,
        'critical_value_simulations': 1000,
        'hac_lag_sessions': 4,
        'min_exposure_ratio': 0.5,
        'market_proxy': '0050',
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
        'arms': [{'id': 'base'}, {'id': 'v3_alt', 'l2_penalty': 0.1}],
    }
    world = _make_world(tmp_path, to_opb=to_opb)

    # 12/06: l3_mismatch (stored & snapshot share a different L3)
    other_l3 = {**world['l3_obj'], 'cohort_id': 'cohort-OLD'}
    p_06, s_06 = _solve_day(world, world['from_policy'], '2026-12-06')
    p_06['l3_identity'] = other_l3
    s_06['payload']['content']['inputs']['alpha_policy']['l4Distribution']['runtime']['l3_identity'] = other_l3

    # 12/07: context_mismatch (snapshot runtime.l3_identity != stored.l3_identity)
    p_07, s_07 = _solve_day(world, world['from_policy'], '2026-12-07')
    s_07['payload']['content']['inputs']['alpha_policy']['l4Distribution']['runtime']['l3_identity'] = other_l3

    # 12/08: valid compared day (chosen arm='base', present in both from & to)
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')
    assert p_08['opb']['arm_id'] == 'base'

    # 12/09: chosen arm='tight' (present in from_policy, ABSENT in to_policy -> forced_arm_absent:to)
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09', forced_arm='tight')
    assert p_09['opb']['arm_id'] == 'tight'

    paper = FakePaperDb({
        '2026-12-06': [_plan_row('p6', 's6', '2026-12-06T22:00:00Z', p_06)],
        '2026-12-07': [_plan_row('p7', 's7', '2026-12-07T22:00:00Z', p_07)],
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09)],
    })
    market = FakeMarketDb({
        '2026-12-06': '2026-12-07',
        '2026-12-07': '2026-12-08',
        '2026-12-08': '2026-12-09',
        '2026-12-09': '2026-12-10',
    })
    snapshots = {'s6': s_06, 's7': s_07, 's8': s_08, 's9': s_09}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    out_path = tmp_path / 'day_pairs.json'
    rc = tool.main(
        _base_argv(world, out_path, extra=['--since', '2026-12-06', '--until', '2026-12-09']),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    data = json.loads(out_path.read_text(encoding='utf-8'))
    by_day = {d['signal_date']: d for d in data['days']}
    assert by_day['2026-12-06']['not_applicable'] == 'not_applicable:l3_mismatch'
    assert by_day['2026-12-07']['not_applicable'] == 'not_applicable:context_mismatch'
    assert by_day['2026-12-09']['not_applicable'] == 'not_applicable:arm_absent_in_new_set'
    assert by_day['2026-12-09']['from_reproduction']['status'] == 'plan'
    assert by_day['2026-12-09']['from_reproduction']['reproduction_error'] == 0.0
    for na_day in ('2026-12-06', '2026-12-07', '2026-12-09'):
        assert 'from' not in by_day[na_day] and 'to' not in by_day[na_day] and 'stored_weights' not in by_day[na_day]
    assert by_day['2026-12-08']['not_applicable'] is None

    # Verify live d12_receipt excludes all 3 not_applicable days and reports 0 refusal mismatches (guards D3)
    receipt_mod, _, _ = _load_live_consumer(tmp_path)
    replay = receipt_mod._build_allocator_replay(
        data, tool=tool.TOOL_PATH, tool_git_sha='a' * 40, from_allocator_id=world['from_pid'], support=1e-7
    )
    assert replay['metrics']['days_compared'] == 1
    assert replay['metrics']['plan_refusal_mismatches'] == 0


def test_not_applicable_v1_context_frozen_after_entry_no_formal_plan_no_next_session(tmp_path):
    """r13 guards (v1_context, context_frozen_after_entry, no_formal_plan, no_next_session) map to not_applicable."""
    tool = _tool()
    world = _make_world(tmp_path)

    p_ok, s_ok = _solve_day(world, world['from_policy'], '2026-12-08')
    p_late, s_late = _solve_day(world, world['from_policy'], '2026-12-09')
    s_late['manifest']['frozen_at'] = '2026-12-10T01:00:00Z'  # at/after 09:00 TW entry deadline
    p_v1, s_v1 = _solve_day(world, world['from_policy'], '2026-12-10')
    v1_l4 = s_v1['payload']['content']['inputs']['alpha_policy']['l4Distribution']
    v1_l4.pop('policy_schema')
    p_v1['policy_identity'] = distribution_policy_identity(v1_l4, world['l3_obj'])

    paper = FakePaperDb({
        '2026-12-07': [],  # no_formal_plan
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_ok)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_late)],
        '2026-12-10': [_plan_row('p10', 's10', '2026-12-10T22:00:00Z', p_v1)],
        '2026-12-11': [_plan_row('p11', 's11', '2026-12-11T22:00:00Z', p_ok)],  # no_next_session
    })
    market = FakeMarketDb({
        '2026-12-07': '2026-12-08',
        '2026-12-08': '2026-12-09',
        '2026-12-09': '2026-12-10',
        '2026-12-10': '2026-12-11',
        '2026-12-11': None,
    })
    snapshots = {'s8': s_ok, 's9': s_late, 's10': s_v1, 's11': s_ok}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    out_path = tmp_path / 'day_pairs.json'
    rc = tool.main(
        _base_argv(world, out_path, extra=['--since', '2026-12-07', '--until', '2026-12-11']),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    by_day = {d['signal_date']: d for d in json.loads(out_path.read_text(encoding='utf-8'))['days']}
    assert by_day['2026-12-07']['not_applicable'] == 'not_applicable:no_formal_plan'
    assert by_day['2026-12-08']['not_applicable'] is None
    assert by_day['2026-12-09']['not_applicable'] == 'not_applicable:context_frozen_after_entry'
    assert by_day['2026-12-10']['not_applicable'] == 'not_applicable:v1_context'
    assert by_day['2026-12-11']['not_applicable'] == 'not_applicable:no_next_session'


# ---- All SPEC §3.3 fail-closed error codes (non-zero exit + no file written) ----

@pytest.mark.parametrize('utc_hhmm,blocked', [
    ('06:14', False), ('06:15', True), ('07:39', True), ('07:40', False),
    ('12:59', False), ('13:00', True), ('16:29', True), ('16:30', False),
    ('16:59', False), ('17:00', True), ('22:59', True), ('23:00', False),
])
def test_avoid_window_boundaries_and_fail_closed_before_start(tmp_path, capsys, utc_hhmm, blocked):
    tool = _tool()
    now = datetime.fromisoformat(f'2026-12-21T{utc_hhmm}:00+00:00')
    assert tool.in_avoid_window(now) is blocked
    if blocked:
        world = _make_world(tmp_path)
        out_path = tmp_path / 'should_not_exist.json'
        rc = tool.main(_base_argv(world, out_path), clock=lambda: now, clients={})
        assert rc == tool.EXIT_FAIL_CLOSED
        assert 'avoid_window' in capsys.readouterr().err
        assert not out_path.exists()


def test_mid_run_avoid_window_writes_partial_output_and_exits_3(tmp_path, capsys):
    tool = _tool()
    world = _make_world(tmp_path)
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09')

    paper = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09)],
    })
    market = FakeMarketDb({'2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10'})
    snapshots = {'s8': s_08, 's9': s_09}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    # Tick 1 (startup): safe; Tick 2 (before 12/08): safe; Tick 3 (before 12/09): enters 06:15Z avoid window!
    ticks = iter([
        datetime(2026, 12, 21, 6, 10, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 6, 14, tzinfo=timezone.utc),
        datetime(2026, 12, 21, 6, 15, tzinfo=timezone.utc),
    ])
    out_path = tmp_path / 'partial.json'
    rc = tool.main(
        _base_argv(world, out_path),
        clock=lambda: next(ticks),
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 3
    assert out_path.exists()
    data = json.loads(out_path.read_text(encoding='utf-8'))
    assert data['run']['aborted'] == {'reason': 'aborted_avoid_window', 'next_date': '2026-12-09'}
    assert [d['signal_date'] for d in data['days']] == ['2026-12-08']
    summary = json.loads(capsys.readouterr().out.strip())
    assert summary['aborted'] == {'reason': 'aborted_avoid_window', 'next_date': '2026-12-09'}


def test_fail_closed_identity_fields_no_allocator_change_l3_changed(tmp_path, capsys):
    tool = _tool()
    world = _make_world(tmp_path)
    out_path = tmp_path / 'out.json'

    # 1. identity_fields
    bad_id = tmp_path / 'bad_id.json'
    bad_id.write_text(json.dumps({'l3_identity': world['l3_sha'], 'allocator_identity': ''}), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(bad_id), '--to-identity', str(world['to_id_path']),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'identity_fields' in capsys.readouterr().err and not out_path.exists()

    # 2. no_allocator_change
    same_id = tmp_path / 'same_id.json'
    same_id.write_text(json.dumps(world['from_id']), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(world['from_id_path']), '--to-identity', str(same_id),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'no_allocator_change' in capsys.readouterr().err and not out_path.exists()

    # 3. l3_changed
    diff_l3 = tmp_path / 'diff_l3.json'
    diff_l3.write_text(json.dumps({**world['to_id'], 'l3_identity': 'f' * 64}), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(world['from_id_path']), '--to-identity', str(diff_l3),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'l3_changed' in capsys.readouterr().err and not out_path.exists()


def test_fail_closed_to_policy_errors(tmp_path, capsys):
    """Covers to_policy_grant_not_in_manifest, to_policy_invalid:*, to_policy_l3_mismatch, to_policy_identity_mismatch (D5)."""
    tool = _tool()
    world = _make_world(tmp_path)
    out_path = tmp_path / 'out.json'

    # 1. to_policy_grant_not_in_manifest (manifest lists 2 admissions, grants has 1)
    bad_beh = tmp_path / 'services' / 'bad_behavior.json'
    beh_copy = deepcopy(world['behavior_manifest'])
    beh_copy['policy_runtime_admissions'] = [GRANT_KEY, GRANT_KEY + '-p2']
    bad_beh.write_text(json.dumps(beh_copy), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(world['from_id_path']), '--to-identity', str(world['to_id_path']),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(bad_beh),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={}, source_manifest_path=world['source_manifest_path'],
    )
    assert rc != 0 and 'to_policy_grant_not_in_manifest' in capsys.readouterr().err and not out_path.exists()

    # 2. to_policy_invalid:<reason> (tampered trading_config fails production validate_activation_chain)
    tampered_grant = deepcopy(world['to_grant'])
    tampered_grant['configuration']['trading_config']['l4Distribution']['constraints']['risk_aversion'] = 999.0
    tampered_grant['approval_checksum'] = journal_digest({k: v for k, v in tampered_grant.items() if k != 'approval_checksum'})
    bad_grants = tmp_path / 'tampered-grants.json'
    bad_grants.write_text(json.dumps([tampered_grant]), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(world['from_id_path']), '--to-identity', str(world['to_id_path']),
         '--to-policy-grants', str(bad_grants), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'to_policy_invalid:' in capsys.readouterr().err and not out_path.exists()

    # 3. to_policy_identity_mismatch (guards D5)
    wrong_to_id = tmp_path / 'wrong_to_id.json'
    wrong_to_id.write_text(json.dumps({**world['to_id'], 'allocator_identity': '9' * 64}), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(world['from_id_path']), '--to-identity', str(wrong_to_id),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'to_policy_identity_mismatch' in capsys.readouterr().err and not out_path.exists()

    # 4. to_policy_l3_mismatch (from & to agree on an L3 sha that differs from grant's policy.artifact.l3_identity)
    other_l3_sha = 'c' * 64
    f_l3 = tmp_path / 'f_l3.json'
    t_l3 = tmp_path / 't_l3.json'
    f_l3.write_text(json.dumps({**world['from_id'], 'l3_identity': other_l3_sha}), encoding='utf-8')
    t_l3.write_text(json.dumps({**world['to_id'], 'l3_identity': other_l3_sha}), encoding='utf-8')
    rc = tool.main(
        ['--from-identity', str(f_l3), '--to-identity', str(t_l3),
         '--to-policy-grants', str(world['grants_path']), '--release-manifest', str(world['release_manifest_path']),
         '--effective-paper-day', '2026-12-14', '--out', str(out_path)],
        clock=lambda: SAFE_CLOCK, clients={},
    )
    assert rc != 0 and 'to_policy_l3_mismatch' in capsys.readouterr().err and not out_path.exists()


def test_fail_closed_from_policy_unresolved_identity_mismatch_and_no_reproduction_day(tmp_path, capsys):
    tool = _tool()
    world = _make_world(tmp_path)
    out_path = tmp_path / 'out.json'

    # 1. from_policy_unresolved (no stored==from snapshot and no --from-policy)
    paper_empty = FakePaperDb({})
    rc = tool.main(
        _base_argv(world, out_path),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper_empty, 'learning': FakeLearningDb({}), 'market': FakeMarketDb({})},
    )
    assert rc != 0 and 'from_policy_unresolved' in capsys.readouterr().err and not out_path.exists()

    # 2. from_policy_identity_mismatch via --from-policy
    bad_from_file = tmp_path / 'bad_from.json'
    bad_from_file.write_text(json.dumps(world['to_policy']), encoding='utf-8')
    rc = tool.main(
        _base_argv(world, out_path, extra=['--from-policy', str(bad_from_file)]),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper_empty, 'learning': FakeLearningDb({}), 'market': FakeMarketDb({})},
    )
    assert rc != 0 and 'from_policy_identity_mismatch' in capsys.readouterr().err and not out_path.exists()

    # 3. no_reproduction_day (valid --from-policy, but the only compared day has stored_pid != from_pid)
    from_file = tmp_path / 'good_from.json'
    from_file.write_text(json.dumps(world['from_policy']), encoding='utf-8')
    earlier_policy = deepcopy(world['from_policy'])
    earlier_policy['constraints']['risk_aversion'] = 0.25
    earlier_policy['opb']['approved_policy_identity'] = distribution_policy_identity(earlier_policy, world['l3_obj'])
    p_07, s_07 = _solve_day(world, earlier_policy, '2026-12-07')
    snapshots = {'s7': s_07}
    read_snapshot, _ = _make_read_snapshot(snapshots)
    rc = tool.main(
        _base_argv(world, out_path, extra=['--from-policy', str(from_file)]),
        clock=lambda: SAFE_CLOCK,
        clients={
            'paper': FakePaperDb({'2026-12-07': [_plan_row('p7', 's7', '2026-12-07T22:00:00Z', p_07)]}),
            'learning': FakeLearningDb(snapshots),
            'market': FakeMarketDb({'2026-12-07': '2026-12-08'}),
        },
        read_snapshot_fn=read_snapshot,
    )
    assert rc != 0 and 'no_reproduction_day' in capsys.readouterr().err and not out_path.exists()


def test_fail_closed_write_attempted_and_query_only_clients(tmp_path, capsys):
    """Any attempt to call execute/batch on a client fails closed with write_attempted and never touches client."""
    tool = _tool()
    world = _make_world(tmp_path)
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')

    paper = FakePaperDb({'2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)]})
    market = FakeMarketDb({'2026-12-08': '2026-12-09'})
    learning = FakeLearningDb({'s8': s_08})

    # Verify CountingQueryOnly blocks both execute and batch without calling underlying client
    q = tool.CountingQueryOnly(paper, 'paper', {'paper': 0}, {'paper': 0})
    assert isinstance(q, tool.r13.QueryOnly)
    with pytest.raises(tool.FailClosedError) as exc1:
        q.execute('DELETE FROM x')
    assert exc1.value.code == 'write_attempted'
    with pytest.raises(tool.FailClosedError) as exc2:
        q.batch([('INSERT INTO x VALUES (1)', [])])
    assert exc2.value.code == 'write_attempted'

    # End-to-end: a rogue first_formal_plan attempting paper.execute() fails closed with write_attempted
    out_path = tmp_path / 'out.json'
    rc = tool.main(
        _base_argv(world, out_path),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': learning, 'market': market},
        first_formal_plan_fn=lambda p, day, entry: p.execute('UPDATE x SET y=1'),
    )
    assert rc == tool.EXIT_FAIL_CLOSED
    assert 'write_attempted' in capsys.readouterr().err
    assert not out_path.exists()


# ---- --allow-post-change diagnostic mode ----

def test_allow_post_change_sets_phase_and_computes_to_reproduction_error(tmp_path, capsys):
    tool = _tool()
    world = _make_world(tmp_path)

    p_11, s_11 = _solve_day(world, world['from_policy'], '2026-12-11')  # entry 12/14 -> wait, use 12/10 -> 12/11 pre
    p_10, s_10 = _solve_day(world, world['from_policy'], '2026-12-10')  # entry 12/11 < 12/14 (pre_change)
    p_14, s_14 = _solve_day(world, world['to_policy'], '2026-12-14')    # entry 12/15 >= 12/14 (post_change, stored==to)

    paper = FakePaperDb({
        '2026-12-10': [_plan_row('p10', 's10', '2026-12-10T22:00:00Z', p_10)],
        '2026-12-14': [_plan_row('p14', 's14', '2026-12-14T22:00:00Z', p_14)],
    })
    market = FakeMarketDb({'2026-12-10': '2026-12-11', '2026-12-14': '2026-12-15'})
    snapshots = {'s10': s_10, 's14': s_14}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    # Without --allow-post-change: only 2026-12-10 is included
    out_pre = tmp_path / 'pre_only.json'
    rc = tool.main(
        _base_argv(world, out_pre, effective_paper_day='2026-12-14'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    pre_data = json.loads(out_pre.read_text(encoding='utf-8'))
    assert [d['signal_date'] for d in pre_data['days']] == ['2026-12-10']
    assert pre_data['days'][0]['phase'] == 'pre_change'
    assert pre_data['run']['allow_post_change'] is False
    capsys.readouterr()

    # With --allow-post-change: 2026-12-14 included with phase='post_change' and to_reproduction_error==0.0
    out_post = tmp_path / 'with_post.json'
    rc = tool.main(
        _base_argv(world, out_post, effective_paper_day='2026-12-14', extra=['--allow-post-change']),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert 'WARNING' in captured.err and '--allow-post-change' in captured.err
    post_data = json.loads(out_post.read_text(encoding='utf-8'))
    assert post_data['run']['allow_post_change'] is True
    assert [d['signal_date'] for d in post_data['days']] == ['2026-12-10', '2026-12-14']
    d10, d14 = post_data['days']
    assert d10['phase'] == 'pre_change' and d10['to_reproduction_error'] is None
    assert d14['phase'] == 'post_change' and d14['to_reproduction_error'] == 0.0
    summary = json.loads(captured.out.strip())
    assert summary['max_to_reproduction_error'] == 0.0


# ---- End-to-End with live d12_receipt.py build + r4_gate_check.d12_metrics ----

def test_end_to_end_with_live_d12_receipt_build_and_r4_gate_check(tmp_path):
    """Output day-pairs feeds directly into live d12_receipt.py build (aeaa7472) and matches d12_metrics."""
    tool = _tool()
    # Small constraint tweak so weight_linf stays tiny (<= 0.005) and names stay identical
    world = _make_world(tmp_path, to_changes={'risk_aversion': 2.001})

    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08', nav=1_000_000)
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09', nav=980_000)
    p_10, s_10 = _solve_day(world, world['from_policy'], '2026-12-10', nav=960_000)

    paper = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09)],
        '2026-12-10': [_plan_row('p10', 's10', '2026-12-10T22:00:00Z', p_10)],
    })
    market = FakeMarketDb({'2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10', '2026-12-10': '2026-12-11'})
    snapshots = {'s8': s_08, 's9': s_09, 's10': s_10}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    day_pairs_path = tmp_path / 'day_pairs.json'
    tool_sha = 'b' * 40
    rc = tool.main(
        _base_argv(world, day_pairs_path, effective_paper_day='2026-12-14', extra=['--tool-git-sha', tool_sha]),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0

    receipt_mod, gate, policy_path = _load_live_consumer(tmp_path)
    receipt_out = tmp_path / 'receipt.json'
    build_rc = receipt_mod.main([
        'build',
        '--day-pairs', str(day_pairs_path),
        '--tool', tool.TOOL_PATH,
        '--tool-git-sha', tool_sha,
        '--from-identity', str(world['from_id_path']),
        '--to-identity', str(world['to_id_path']),
        '--grant-key', GRANT_KEY,
        '--main-sha', 'c' * 40,
        '--effective-paper-day', '2026-12-14',
        '--policy', str(policy_path),
        '--out', str(receipt_out),
    ])
    assert build_rc == 0

    built = json.loads(receipt_out.read_text(encoding='utf-8'))
    day_pairs = json.loads(day_pairs_path.read_text(encoding='utf-8'))
    policy = gate.validate_policy(json.loads(policy_path.read_text(encoding='utf-8')))
    thresh = policy['d12_replay']['thresholds']['allocator_archive']
    replay = built['receipt']['replays'][0]

    assert replay['kind'] == 'allocator_archive'
    assert replay['day_pairs_sha256'] == gate.sha256_of(day_pairs)
    recomputed = gate.d12_metrics(
        replay['days'],
        support=float(thresh['name_support_weight']),
        from_allocator_id=world['from_pid'],
    )
    assert recomputed == replay['metrics']
    assert recomputed['days_compared'] == 3
    assert recomputed['max_reproduction_error'] == 0.0
    assert recomputed['plan_refusal_mismatches'] == 0
    assert gate._verify_allocator_replay(replay, thresh, world['from_pid']) is None


# ---- CR r1 Required Fix F1 + SA Ruling A + CR Suggestions (M2, M3, M4) ----

def test_entry_date_equals_effective_paper_day_boundary(tmp_path):
    """F1 (kills mutant M3): entry < effective_paper_day is pre_change; entry == effective_paper_day is post_change."""
    tool = _tool()
    world = _make_world(tmp_path)

    # 12/07 -> entry 12/08 (< 12/09, pre_change); 12/08 -> entry 12/09 (== 12/09, post_change!)
    p_07, s_07 = _solve_day(world, world['from_policy'], '2026-12-07')
    p_08, s_08 = _solve_day(world, world['to_policy'], '2026-12-08')

    paper = FakePaperDb({
        '2026-12-07': [_plan_row('p7', 's7', '2026-12-07T22:00:00Z', p_07)],
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
    })
    market = FakeMarketDb({'2026-12-07': '2026-12-08', '2026-12-08': '2026-12-09'})
    snapshots = {'s7': s_07, 's8': s_08}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    # Default run: entry == effective_paper_day (2026-12-09) MUST be excluded (only 12/07 emitted)
    out_pre = tmp_path / 'boundary_pre.json'
    rc = tool.main(
        _base_argv(world, out_pre, effective_paper_day='2026-12-09'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    pre_data = json.loads(out_pre.read_text(encoding='utf-8'))
    assert [d['signal_date'] for d in pre_data['days']] == ['2026-12-07']
    assert pre_data['days'][0]['phase'] == 'pre_change'

    # Diagnostic run with --allow-post-change: 12/08 included and labeled phase='post_change'
    out_post = tmp_path / 'boundary_post.json'
    rc = tool.main(
        _base_argv(world, out_post, effective_paper_day='2026-12-09', extra=['--allow-post-change']),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    post_data = json.loads(out_post.read_text(encoding='utf-8'))
    assert [d['signal_date'] for d in post_data['days']] == ['2026-12-07', '2026-12-08']
    d07, d08 = post_data['days']
    assert d07['entry_date'] == '2026-12-08' and d07['phase'] == 'pre_change'
    assert d08['entry_date'] == '2026-12-09' and d08['phase'] == 'post_change'
    assert d08['to_reproduction_error'] == 0.0


def _v3_opb_block(arms: list[dict]) -> dict:
    return {
        'schema_version': 'l4-opb-selection-arms-v3',
        'enabled': True,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20.0,
        'reward': 'exposure_normalized_market_neutral_daily_v1',
        'family_error_rate': 0.05,
        'critical_value_simulations': 1000,
        'hac_lag_sessions': 4,
        'min_exposure_ratio': 0.5,
        'market_proxy': '0050',
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
        'arms': arms,
    }


def test_all_pre_change_days_arm_absent_in_new_set_preserves_from_repro_and_builds_receipt(tmp_path, capsys):
    """SA Ruling A: all 3 pre-change days (12/08-12/10) hitting alpha_tilt NA still exit 0, preserve from-arm
    reproduction <= 1e-9 diagnostics, emit not_applicable:arm_absent_in_new_set, and build a live receipt."""
    tool = _tool()
    from_opb = {
        'schema_version': 'l4-opb-relative-arms-v2',
        'enabled': True,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20.0,
        'arms': [
            {'id': 'base'},
            {'id': 'alpha_tilt', 'exposure_fraction': 0.8, 'name_fraction': 0.8},
        ],
    }
    to_opb = _v3_opb_block([
        {'id': 'base'},
        {'id': 'ridge', 'l2_penalty': 0.1},
        {'id': 'l2_0p04', 'l2_penalty': 0.04},
    ])
    world = _make_world(tmp_path, from_opb=from_opb, to_opb=to_opb)

    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08', forced_arm='alpha_tilt', nav=1_000_000)
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09', forced_arm='alpha_tilt', nav=980_000)
    p_10, s_10 = _solve_day(world, world['from_policy'], '2026-12-10', forced_arm='alpha_tilt', nav=960_000)
    for p in (p_08, p_09, p_10):
        assert p['opb']['arm_id'] == 'alpha_tilt'

    paper = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09)],
        '2026-12-10': [_plan_row('p10', 's10', '2026-12-10T22:00:00Z', p_10)],
    })
    market = FakeMarketDb({'2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10', '2026-12-10': '2026-12-11'})
    snapshots = {'s8': s_08, 's9': s_09, 's10': s_10}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    day_pairs_path = tmp_path / 'day_pairs_b.json'
    tool_sha = 'b' * 40
    rc = tool.main(
        _base_argv(world, day_pairs_path, effective_paper_day='2026-12-14', extra=['--tool-git-sha', tool_sha]),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0, 'Must NOT exit 2 (no_reproduction_day) when all days are verified arm_absent_in_new_set'
    assert day_pairs_path.exists()

    data = json.loads(day_pairs_path.read_text(encoding='utf-8'))
    assert [d['signal_date'] for d in data['days']] == ['2026-12-08', '2026-12-09', '2026-12-10']
    for row in data['days']:
        assert row['not_applicable'] == 'not_applicable:arm_absent_in_new_set'
        assert 'from' not in row and 'to' not in row and 'stored_weights' not in row
        assert row['from_reproduction']['status'] == 'plan'
        assert row['from_reproduction']['error'] is None
        assert row['from_reproduction']['reproduction_error'] == 0.0
    assert data['run']['from_reproduction'] == {
        'days': 3,
        'compared_days': 0,
        'na_diagnostic_days': 3,
        'max_error': 0.0,
        'threshold': 1e-9,
        'within_threshold': True,
    }

    summary_line = capsys.readouterr().out.strip()
    summary = json.loads(summary_line)
    assert summary['days'] == 3 and summary['compared'] == 0
    assert summary['not_applicable'] == {'not_applicable:arm_absent_in_new_set': 3}
    assert summary['from_reproduction_days'] == 3 and summary['from_reproduction_na_days'] == 3
    assert summary['max_from_reproduction_error'] == 0.0
    for sym in ('A', 'B', 'C'):
        assert f'"{sym}"' not in summary_line

    # Live d12_receipt.py build succeeds on this day_pairs file, recording days_compared=0 + NA reason
    receipt_mod, gate, policy_path = _load_live_consumer(tmp_path)
    receipt_out = tmp_path / 'receipt_b.json'
    build_rc = receipt_mod.main([
        'build',
        '--day-pairs', str(day_pairs_path),
        '--tool', tool.TOOL_PATH,
        '--tool-git-sha', tool_sha,
        '--from-identity', str(world['from_id_path']),
        '--to-identity', str(world['to_id_path']),
        '--grant-key', GRANT_KEY,
        '--main-sha', 'c' * 40,
        '--effective-paper-day', '2026-12-14',
        '--policy', str(policy_path),
        '--out', str(receipt_out),
    ])
    assert build_rc == 0
    built = json.loads(receipt_out.read_text(encoding='utf-8'))
    replay = built['receipt']['replays'][0]
    assert replay['day_pairs_sha256'] == gate.sha256_of(data)
    assert replay['metrics']['days_compared'] == 0
    assert replay['metrics']['plan_refusal_mismatches'] == 0
    assert all(d['status'] == 'not_applicable:arm_absent_in_new_set' for d in replay['days'])


def test_arm_absent_in_new_set_from_reproduction_exceeded_fails_closed(tmp_path, capsys):
    """SA Ruling A fail-closed: if from-arm reproduction > 1e-9 or refused on an arm_absent_in_new_set day, exit 2."""
    tool = _tool()
    from_opb = {
        'schema_version': 'l4-opb-relative-arms-v2',
        'enabled': True,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20.0,
        'arms': [
            {'id': 'base'},
            {'id': 'alpha_tilt', 'exposure_fraction': 0.8, 'name_fraction': 0.8},
        ],
    }
    to_opb = _v3_opb_block([
        {'id': 'base'},
        {'id': 'ridge', 'l2_penalty': 0.1},
        {'id': 'l2_0p04', 'l2_penalty': 0.04},
    ])
    world = _make_world(tmp_path, from_opb=from_opb, to_opb=to_opb)

    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08', forced_arm='alpha_tilt')
    p_09, s_09 = _solve_day(world, world['from_policy'], '2026-12-09', forced_arm='alpha_tilt')
    # Drift stored weights on 12/09 by 1e-5 (> 1e-9 threshold)
    p_09_drifted = deepcopy(p_09)
    first_sym = next(iter(p_09_drifted['weights']))
    p_09_drifted['weights'][first_sym] = float(p_09_drifted['weights'][first_sym]) + 1e-5

    paper = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
        '2026-12-09': [_plan_row('p9', 's9', '2026-12-09T22:00:00Z', p_09_drifted)],
    })
    market = FakeMarketDb({'2026-12-08': '2026-12-09', '2026-12-09': '2026-12-10'})
    snapshots = {'s8': s_08, 's9': s_09}
    read_snapshot, _ = _make_read_snapshot(snapshots)

    # Case 1: reproduction error 1e-5 > 1e-9 -> fail-closed exit 2, no file written
    out_path = tmp_path / 'should_not_exist.json'
    rc = tool.main(
        _base_argv(world, out_path, effective_paper_day='2026-12-14'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == tool.EXIT_FAIL_CLOSED
    assert 'from_reproduction_exceeded' in capsys.readouterr().err
    assert not out_path.exists()

    # Case 2: from arm refused on an arm_absent_in_new_set day -> fail-closed exit 2, no file written
    paper_clean = FakePaperDb({
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
    })
    rc2 = tool.main(
        _base_argv(world, out_path, effective_paper_day='2026-12-14'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper_clean, 'learning': FakeLearningDb(snapshots), 'market': market},
        run_fn=lambda *a, **kw: (_ for _ in ()).throw(ValueError('solver_failed')),
        read_snapshot_fn=read_snapshot,
    )
    assert rc2 == tool.EXIT_FAIL_CLOSED
    assert 'from_reproduction_exceeded' in capsys.readouterr().err
    assert not out_path.exists()


def test_per_day_from_identity_mismatch_fails_closed(tmp_path, capsys):
    """CR Suggestion 1 (kills mutant M4): stored==from day whose frozen snapshot recomputes different identity fails closed."""
    tool = _tool()
    world = _make_world(tmp_path)

    from_file = tmp_path / 'valid_from.json'
    from_file.write_text(json.dumps(world['from_policy']), encoding='utf-8')
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')
    # Tamper frozen snapshot policy so its recomputed identity differs from stored_policy_identity (== from_pid)
    s_08['payload']['content']['inputs']['alpha_policy']['l4Distribution']['constraints']['risk_aversion'] = 77.0

    snapshots = {'s8': s_08}
    read_snapshot, _ = _make_read_snapshot(snapshots)
    out_path = tmp_path / 'out.json'
    rc = tool.main(
        _base_argv(world, out_path, extra=['--from-policy', str(from_file)]),
        clock=lambda: SAFE_CLOCK,
        clients={
            'paper': FakePaperDb({'2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)]}),
            'learning': FakeLearningDb(snapshots),
            'market': FakeMarketDb({'2026-12-08': '2026-12-09'}),
        },
        read_snapshot_fn=read_snapshot,
    )
    assert rc == tool.EXIT_FAIL_CLOSED
    assert 'from_policy_identity_mismatch' in capsys.readouterr().err
    assert not out_path.exists()


def test_default_selection_stops_on_l3_mismatch(tmp_path):
    """CR Suggestion 2 (kills mutant M2): default date selection stops scanning older days as soon as L3 differs."""
    tool = _tool()
    world = _make_world(tmp_path)

    other_l3 = {**world['l3_obj'], 'cohort_id': 'cohort-OLD'}
    p_06, s_06 = _solve_day(world, world['from_policy'], '2026-12-06')
    p_07, s_07 = _solve_day(world, world['from_policy'], '2026-12-07')
    p_07['l3_identity'] = other_l3
    s_07['payload']['content']['inputs']['alpha_policy']['l4Distribution']['runtime']['l3_identity'] = other_l3
    p_08, s_08 = _solve_day(world, world['from_policy'], '2026-12-08')

    paper = FakePaperDb({
        '2026-12-06': [_plan_row('p6', 's6', '2026-12-06T22:00:00Z', p_06)],
        '2026-12-07': [_plan_row('p7', 's7', '2026-12-07T22:00:00Z', p_07)],
        '2026-12-08': [_plan_row('p8', 's8', '2026-12-08T22:00:00Z', p_08)],
    })
    market = FakeMarketDb({'2026-12-06': '2026-12-07', '2026-12-07': '2026-12-08', '2026-12-08': '2026-12-09'})
    snapshots = {'s6': s_06, 's7': s_07, 's8': s_08}
    read_snapshot, snap_calls = _make_read_snapshot(snapshots)

    out_path = tmp_path / 'stop_l3.json'
    rc = tool.main(
        _base_argv(world, out_path, effective_paper_day='2026-12-14'),
        clock=lambda: SAFE_CLOCK,
        clients={'paper': paper, 'learning': FakeLearningDb(snapshots), 'market': market},
        read_snapshot_fn=read_snapshot,
    )
    assert rc == 0
    data = json.loads(out_path.read_text(encoding='utf-8'))
    assert [d['signal_date'] for d in data['days']] == ['2026-12-08']
    assert 's6' not in snap_calls and 's7' not in snap_calls
