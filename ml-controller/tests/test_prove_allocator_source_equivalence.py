from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / 'tools'))
sys.path.insert(0, str(REPO_ROOT / 'ci'))

import check_repo_hygiene as hygiene
import prove_allocator_source_equivalence as tool
import repin_static


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(['git', '-C', str(repo), *args], capture_output=True, text=True, check=True)
    return res.stdout.strip()


def _make_plan(
    *,
    weights: dict[str, float],
    currents: dict[str, float] | None = None,
    policy_identity: str = 'pol-old',
    plan_id: str = 'plan-old',
    arm_id: str = 'base',
    context_identity: str = 'ctx-old',
    cash_weight: float = 0.7,
    proof: dict | None = None,
    promotion_blocked_reason: str | None = None,
    expected_return_owner: str = 'l4_distribution',
) -> tuple[dict, list[dict]]:
    currents = currents or {s: 0.0 for s in weights}
    targets = {
        s: {
            'weight': weights[s],
            'current_weight': currents.get(s, 0.0),
            'locked': False,
            'expected_return_gross': 0.02,
            'ehat_missing_reason': None,
        }
        for s in sorted(weights)
    }
    plan = {
        'policy_identity': policy_identity,
        'plan_id': plan_id,
        'weights': dict(weights),
        'cash_weight': cash_weight,
        'constraints': {'exposure_cap': 0.8, 'excluded_pairs_v2': {'schema': 'pair-bitset-v1', 'symbols': sorted(weights), 'pair_count': 1, 'bits': 'AQ=='}},
        'proof': proof if proof is not None else {'mip_gap': 0.0},
        'targets': targets,
        'forbidden_buys': ['9999'],
        'forbidden_buy_reasons': {'9999': 'not_eligible'},
        'sealed_execution': {'turnover': 0.5, 'status': 'sealed'},
        'nav_at_decision': 1_000_000.0,
        'opb': {
            'arm_id': arm_id,
            'arm_inert': False,
            'effective_digest': 'a' * 64,
            'enabled': True,
            'context_identity': context_identity,
            'approved_policy_identity': policy_identity,
        },
    }
    rows = []
    for idx, sym in enumerate(sorted(weights), start=1):
        w = weights[sym]
        rows.append({
            'symbol': sym,
            'signal': 'BUY' if w > 0 else 'HOLD',
            'has_buy_signal': int(w > 0),
            'allocation_weight': w,
            'promotion_blocked_reason': promotion_blocked_reason,
            'l4_distribution': {'expected_return_gross': 0.02},
            'alpha_allocation': {
                'selected': w > 0,
                'allocation_rank': idx,
                'selection_reason': 'portfolio_target' if w > 0 else 'portfolio_cash_or_other_assets',
                'expected_return': 0.02,
                'expected_return_owner': expected_return_owner,
                'plan_id': plan_id,
                'policy_identity': policy_identity,
                'opb_controller': {
                    'arm_id': arm_id,
                    'context_identity': context_identity,
                    'approved_policy_identity': policy_identity,
                },
            },
        })
    rows[0]['_l4_portfolio_plan'] = plan
    return plan, rows


# ---------------------------------------------------------------------------
# Unit tests: Bit-exactness & Full Plan/Row Comparison (CR #3)
# ---------------------------------------------------------------------------

def test_bit_exact_diffs_catches_ulp_bool_signed_zero_and_non_finite():
    assert tool.bit_exact_diffs({'a': [1, 0.25, 'x']}, {'a': [1, 0.25, 'x']}) == []

    ulp = tool.bit_exact_diffs({'w': 0.25}, {'w': 0.25 + 1e-12})
    assert len(ulp) == 1 and ulp[0]['path'] == '$.w'

    sz = tool.bit_exact_diffs({'w': 0.0}, {'w': -0.0})
    assert len(sz) == 1 and sz[0]['path'] == '$.w'

    bi = tool.bit_exact_diffs({'flag': True}, {'flag': 1})
    assert len(bi) == 1 and bi[0]['path'] == '$.flag'

    nf = tool.bit_exact_diffs({'w': float('nan')}, {'w': float('nan')})
    assert len(nf) == 1 and nf[0]['reason'] == 'non_finite'

    kd = tool.bit_exact_diffs({'a': 1}, {'b': 1})
    assert {d['path'] for d in kd} == {'$.a', '$.b'}
    assert tool.bit_exact_diffs([1, 2], [1]) == [{'path': '$.length', 'old': 2, 'new': 1}]


def test_full_output_comparison_catches_non_allowlisted_fields_and_ignores_only_hash_metadata():
    # Identical economic & contract fields, different pre-cert hashes -> 0 diffs
    p1, r1 = _make_plan(weights={'2330': 0.2, '2317': 0.1}, policy_identity='pol-1', plan_id='plan-1', context_identity='ctx-1')
    p2, r2 = _make_plan(weights={'2330': 0.2, '2317': 0.1}, policy_identity='pol-2', plan_id='plan-2', context_identity='ctx-2')
    assert tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p2, r2)) == []

    # CR #3 repros: cash_weight, constraints, proof, l4_distribution, promotion_blocked_reason,
    # expected_return_owner, sealed_execution, forbidden_buys MUST ALL be caught!
    p_cash, r_cash = _make_plan(weights={'2330': 0.2, '2317': 0.1}, cash_weight=0.69)
    assert any('cash_weight' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_cash, r_cash)))

    p_proof, r_proof = _make_plan(weights={'2330': 0.2, '2317': 0.1}, proof={'mip_gap': 1e-4})
    assert any('proof' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_proof, r_proof)))

    p_pbr, r_pbr = _make_plan(weights={'2330': 0.2, '2317': 0.1}, promotion_blocked_reason='blocked_by_gate')
    assert any('promotion_blocked_reason' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_pbr, r_pbr)))

    p_own, r_own = _make_plan(weights={'2330': 0.2, '2317': 0.1}, expected_return_owner='r33_override')
    assert any('expected_return_owner' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_own, r_own)))

    p_con, r_con = _make_plan(weights={'2330': 0.2, '2317': 0.1})
    p_con['constraints']['exposure_cap'] = 0.75
    assert any('constraints.exposure_cap' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_con, r_con)))

    p_dist, r_dist = _make_plan(weights={'2330': 0.2, '2317': 0.1})
    r_dist[0]['l4_distribution']['expected_return_gross'] = 0.05
    assert any('l4_distribution' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_dist, r_dist)))

    # CR #7 surviving mutation #2 & #3: sealed_execution & forbidden_buys
    p_seal, r_seal = _make_plan(weights={'2330': 0.2, '2317': 0.1})
    p_seal['sealed_execution']['turnover'] = 0.99
    assert any('sealed_execution' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_seal, r_seal)))

    p_fb, r_fb = _make_plan(weights={'2330': 0.2, '2317': 0.1})
    p_fb['forbidden_buys'] = ['9999', '2317']
    assert any('forbidden_buys' in d['path'] for d in tool.bit_exact_diffs(tool.extract_full_output(p1, r1), tool.extract_full_output(p_fb, r_fb)))

    # Non-finite fails closed
    p_nan, r_nan = _make_plan(weights={'2330': float('nan')})
    with pytest.raises(tool.EquivalenceProofError, match='non_finite_economic_output'):
        tool.extract_full_output(p_nan, r_nan)


# ---------------------------------------------------------------------------
# Snapshot Loading, Date/Content Verification & Manifest (CR #6)
# ---------------------------------------------------------------------------

def test_snapshot_loading_enforces_date_match_and_both_shapes(tmp_path: Path):
    s1 = {
        'signal_date': '2026-11-10',
        'inputs': {
            'recommendations': [{'symbol': '2330', 'score': 1.0}],
            'return_history': {'2330': [0.01, -0.01]},
            'l4Distribution': {'runtime': {'signal_date': '2026-11-10', 'account': {'signal_date': '2026-11-10'}}},
        },
    }
    p1 = tmp_path / '2026-11-10.json.gz'
    p1.write_bytes(gzip.compress(json.dumps(s1).encode('utf-8')))

    s2 = {
        'manifest': {'signal_date': '2026-11-11'},
        'payload': {
            'content': {
                'inputs': {
                    'recommendations': [{'symbol': '2317', 'score': 2.0}],
                    'return_history': {'2317': [0.02, -0.02]},
                    'alpha_policy': {'l4Distribution': {'runtime': {'signal_date': '2026-11-11'}}},
                }
            }
        },
    }
    p2 = tmp_path / '2026-11-11.json'
    p2.write_text(json.dumps(s2), encoding='utf-8')
    (tmp_path / 'prices.json.gz').write_bytes(gzip.compress(b'{}'))

    found = tool.discover_snapshots(tmp_path, [])
    assert [p.name for p in found] == ['2026-11-10.json.gz', '2026-11-11.json']

    dt1, _, sha1, dsha1 = tool.load_snapshot_file(p1)
    dt2, _, sha2, dsha2 = tool.load_snapshot_file(p2)
    assert dt1 == '2026-11-10' and dt2 == '2026-11-11'
    assert len(sha1) == 64 and dsha1 != dsha2

    # CR #6 repro: top signal_date != runtime.signal_date MUST raise
    s_bad = {
        'signal_date': '2026-11-99',
        'inputs': {
            'recommendations': [{'symbol': '2330'}],
            'return_history': {'2330': [0.01]},
            'l4Distribution': {'runtime': {'signal_date': '2026-11-10'}},
        },
    }
    p_bad = tmp_path / 'mismatch.json'
    p_bad.write_text(json.dumps(s_bad), encoding='utf-8')
    with pytest.raises(tool.EquivalenceProofError, match='snapshot_signal_date_mismatch'):
        tool.load_snapshot_file(p_bad)


# ---------------------------------------------------------------------------
# Full Synthetic 8-Scenario Mini-Repo Fixture
# ---------------------------------------------------------------------------

def _create_full_mini_repo(
    tmp_path: Path,
    *,
    chained_policy_id: dict[str, str] | None = None,
    omit_scenario: str | None = None,
    all_halted: bool = False,
    non_halted_count: int = 5,
) -> tuple[Path, list[Path], Path, Path]:
    """Create a self-contained temp git repo covering ALL 8 mandatory scenarios + OPB v3 policy + tracked manifest."""
    repo = tmp_path / 'mini-repo'
    svc = repo / 'ml-controller' / 'services'
    svc.mkdir(parents=True)
    (svc / '__init__.py').write_text('', encoding='utf-8')
    (repo / 'ml-controller' / 'requirements.txt').write_text('scipy==1.17.1\nnumpy==2.0.0\n', encoding='utf-8')
    (repo / 'ml-controller' / 'constraints.txt').write_text('scipy==1.17.1\n', encoding='utf-8')
    (repo / 'Dockerfile').write_text('FROM python:3.11-slim\n', encoding='utf-8')

    (svc / 'paired_nav_collection.py').write_text(
        "import hashlib\n"
        "from pathlib import Path\n"
        "def allocator_runtime_source_identity():\n"
        "    base = Path(__file__).resolve().parent\n"
        "    names = ('paired_nav_collection.py', 'l4_portfolio.py', 'l4_opb_arm_replay.py', 'opb_nav_serving_source.json')\n"
        "    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in names}\n",
        encoding='utf-8',
    )
    (svc / 'opb_nav_serving_source.json').write_text('{"sql": "SELECT 1"}\n', encoding='utf-8')
    (svc / 'l4_portfolio.py').write_text(
        "WEIGHT_DELTA = 0.0\n"
        "FAIL_RISK_TILT = False\n"
        "FAIL_BASE = False\n"
        "UNEXPECTED_ERR = False\n"
        "DROP_ARM_IN_NEW = False\n"
        "COUNTERFACTUAL_DRIFT = 0.0\n"
        "def compute_weight(base_w, is_cf=False):\n"
        "    extra = COUNTERFACTUAL_DRIFT if is_cf else 0.0\n"
        "    return base_w + WEIGHT_DELTA + extra\n"
        "def unused_helper(x):\n"
        "    return x * 2\n",
        encoding='utf-8',
    )
    (svc / 'l4_tabpack_weights.py').write_text(
        "def decode(raw, meta): return {'loaded': True}\n"
        "def _load(*a, **kw): raise AssertionError('must never call network _load')\n",
        encoding='utf-8',
    )
    (svc / 'l4_opb_arm_replay.py').write_text(
        "ARM_SOLVE_FAILURES = frozenset({'l4_portfolio_infeasible'})\n"
        "def session_pieces(w, c, cost):\n"
        "    return w - cost\n"
        "def _counterfactual_runtime(runtime, counterfactual):\n"
        "    from copy import deepcopy\n"
        "    out = deepcopy(runtime)\n"
        "    out['account']['risk_limits'].update(\n"
        "        exposure_cap=float(counterfactual['reference_exposure_cap']),\n"
        "        name_cap=float(counterfactual['reference_name_cap']),\n"
        "        buys_halted=False,\n"
        "    )\n"
        "    out['_counterfactual_tag'] = True\n"
        "    return out\n",
        encoding='utf-8',
    )
    (svc / 'l4_opb_selection.py').write_text(
        "from services import l4_portfolio\n"
        "def is_v2(policy): return policy.get('policy_schema') == 'l4-distribution-policy-v2'\n"
        "def is_v3(policy): return is_v2(policy) and (policy.get('opb') or {}).get('schema_version') == 'l4-opb-selection-arms-v3'\n"
        "def risk_envelope(account, nav): return {'nav': nav}\n"
        "def arm_policies(policy, env):\n"
        "    arms = list((policy.get('opb') or {}).get('arms') or [])\n"
        "    if l4_portfolio.DROP_ARM_IN_NEW:\n"
        "        return [a for a in arms if a['id'] == 'base']\n"
        "    return arms\n",
        encoding='utf-8',
    )
    (svc / 'l3_equal_weight_bundle.py').write_text(
        "def is_r33_bundle(bundle): return bool(isinstance(bundle, dict) and bundle.get('r33_model'))\n",
        encoding='utf-8',
    )
    (svc / 'l4_distribution_runtime.py').write_text(
        "from services import l4_portfolio, l4_tabpack_weights\n"
        "def distribution_policy_identity(policy, l3_id): return 'p' * 64\n"
        "def run(recs, policy, return_history=None, reward_ledger=None, forced_arm=None):\n"
        "    if policy.get('artifact', {}).get('needs_tabpack_sha'):\n"
        "        sha = policy['artifact']['needs_tabpack_sha']\n"
        "        l4_tabpack_weights._load('bucket', 'path', sha, 10)\n"
        "    if forced_arm == 'base' and l4_portfolio.FAIL_BASE:\n"
        "        raise ValueError('l4_portfolio_infeasible')\n"
        "    if forced_arm == 'risk_tilt' and l4_portfolio.FAIL_RISK_TILT:\n"
        "        raise ValueError('l4_portfolio_infeasible')\n"
        "    if forced_arm == 'risk_tilt' and l4_portfolio.UNEXPECTED_ERR:\n"
        "        raise ValueError('unexpected_runtime_bug')\n"
        "    rt = policy['runtime']\n"
        "    acct = rt['account']\n"
        "    limits = acct['risk_limits']\n"
        "    halted = limits.get('exposure_cap') == 0 or bool(limits.get('buys_halted'))\n"
        "    is_cf = bool(rt.get('_counterfactual_tag'))\n"
        "    dt = rt['signal_date']\n"
        "    holdings = {h['symbol']: float(h['weight']) for h in (acct.get('holdings') or [])}\n"
        "    locked = set(acct.get('locked_symbols') or [])\n"
        "    forbidden = set(acct.get('forbidden_buys') or [])\n"
        "    weights = {}\n"
        "    targets = {}\n"
        "    for r in recs:\n"
        "        sym = r['symbol']\n"
        "        cw = holdings.get(sym, 0.0)\n"
        "        if sym in locked:\n"
        "            w = cw\n"
        "        elif halted:\n"
        "            w = 0.0\n"
        "        elif sym in forbidden:\n"
        "            w = cw\n"
        "        else:\n"
        "            base_w = 0.25 if forced_arm == 'base' else 0.20\n"
        "            w = l4_portfolio.compute_weight(base_w, is_cf=is_cf)\n"
        "            if cw > 0.0:\n"
        "                w = max(0.0, cw - 0.10) + l4_portfolio.WEIGHT_DELTA\n"
        "        weights[sym] = w\n"
        "        targets[sym] = {\n"
        "            'weight': w, 'current_weight': cw, 'locked': sym in locked,\n"
        "            'expected_return_gross': 0.02,\n"
        "        }\n"
        "    pair_count = int(rt.get('corr_pair_count', 0))\n"
        "    plan = {\n"
        "        'policy_identity': 'pol-' + str(l4_portfolio.WEIGHT_DELTA),\n"
        "        'plan_id': 'plan-' + dt + '-' + str(forced_arm),\n"
        "        'weights': weights,\n"
        "        'cash_weight': 1.0 - sum(weights.values()),\n"
        "        'constraints': {'excluded_pairs_v2': {'schema': 'pair-bitset-v1', 'symbols': sorted(weights), 'pair_count': pair_count, 'bits': 'AQ==' if pair_count else ''}},\n"
        "        'proof': {'mip_gap': 0.0},\n"
        "        'targets': targets,\n"
        "        'forbidden_buys': sorted(forbidden),\n"
        "        'forbidden_buy_reasons': {s: 'not_eligible' for s in sorted(forbidden)},\n"
        "        'sealed_execution': {'mode': 'sealed', 'arm': forced_arm},\n"
        "        'nav_at_decision': 1000000.0,\n"
        "        'opb': {'arm_id': forced_arm, 'arm_inert': False, 'effective_digest': 'e' * 64, 'enabled': True, 'context_identity': 'ctx-1', 'approved_policy_identity': 'p' * 64},\n"
        "    }\n"
        "    out = []\n"
        "    for idx, r in enumerate(recs, start=1):\n"
        "        sym = r['symbol']\n"
        "        sw = weights[sym]\n"
        "        out.append({\n"
        "            'symbol': sym, 'signal': 'BUY' if sw > 0 else 'HOLD', 'has_buy_signal': int(sw > 0),\n"
        "            'allocation_weight': sw, 'promotion_blocked_reason': None,\n"
        "            'l4_distribution': {'expected_return_gross': 0.02},\n"
        "            'alpha_allocation': {'selected': sw > 0, 'allocation_rank': idx, 'selection_reason': 'portfolio_target', 'expected_return': 0.02, 'expected_return_owner': 'l4', 'plan_id': plan['plan_id'], 'policy_identity': plan['policy_identity']},\n"
        "        })\n"
        "    out[0]['_l4_portfolio_plan'] = plan\n"
        "    return out\n",
        encoding='utf-8',
    )

    runtime_0 = {
        name: _sha256((svc / name).read_bytes())
        for name in ('paired_nav_collection.py', 'l4_portfolio.py', 'l4_opb_arm_replay.py', 'opb_nav_serving_source.json')
    }
    policy_0 = chained_policy_id if chained_policy_id is not None else dict(runtime_0)
    cert_0 = {
        'schema_version': tool.SCHEMA_VERSION,
        'scope': tool.SCOPE,
        'evidence_fixture_sha256': '0' * 64,
        'policy_source_identity': policy_0,
        'runtime_source_identity': runtime_0,
    }
    (svc / 'allocator_source_equivalence.json').write_text(json.dumps(cert_0, indent=2) + '\n', encoding='utf-8')

    # Build OPB v3 policy file
    policy_doc = {
        'policy_schema': 'l4-distribution-policy-v2',
        'scope': 'paper',
        'opb': {
            'schema_version': 'l4-opb-selection-arms-v3',
            'enabled': True,
            'inert_counterfactual': {'enabled': True, 'reference_exposure_cap': 0.8, 'reference_name_cap': 0.25},
            'arms': [{'id': 'base'}, {'id': 'risk_tilt'}],
        },
    }
    policy_path = tmp_path / 'opb_v3_policy.json'
    policy_path.write_text(json.dumps(policy_doc, indent=2) + '\n', encoding='utf-8')

    # Build 6 distinct snapshots (5 non-halted + 1 halted) covering all 8 mandatory scenarios
    snap_dir = tmp_path / 'snaps'
    snap_dir.mkdir()
    snap_paths: list[Path] = []
    manifest_entries: dict[str, str] = {}

    day_specs = []
    for idx in range(non_halted_count):
        dt = f'2026-11-{10 + idx:02d}'
        holdings = []
        locked = []
        forbidden = []
        corr = 0
        r33 = False
        if idx == 0:
            # Empty book + R33 + corr exclusion
            r33 = omit_scenario != 'has_r33_model'
            corr = 0 if omit_scenario == 'has_correlation_exclusion' else 2
            if omit_scenario == 'has_empty_book':
                holdings = [{'symbol': '2330', 'weight': 0.30}]
        elif idx == 1:
            # Holdings with reduction + locked + forbidden-buy holding
            if omit_scenario != 'has_holdings_with_reduction':
                holdings.append({'symbol': '2330', 'weight': 0.35})
            if omit_scenario != 'has_locked_holding':
                holdings.append({'symbol': '2317', 'weight': 0.20})
                locked.append('2317')
            if omit_scenario != 'has_forbidden_buy_holding':
                holdings.append({'symbol': '2454', 'weight': 0.15})
                forbidden.append('2454')
        else:
            holdings = [] if omit_scenario != 'has_empty_book' else [{'symbol': '2330', 'weight': 0.25}]

        day_specs.append((dt, all_halted, holdings, locked, forbidden, corr, r33, idx + 1))

    if omit_scenario != 'has_halted_day':
        halted_holdings = [{'symbol': '2330', 'weight': 0.10}] if omit_scenario == 'has_empty_book' else []
        day_specs.append(('2026-11-20', True, halted_holdings, [], [], 0, False, 99))

    for dt, is_halted, holdings, locked, forbidden, corr, r33, seed in day_specs:
        doc = {
            'signal_date': dt,
            'inputs': {
                'recommendations': [
                    {'symbol': '2330', 'score': 0.1 * seed},
                    {'symbol': '2317', 'score': 0.2 * seed},
                    {'symbol': '2454', 'score': 0.3 * seed},
                ],
                'return_history': {'2330': [0.001 * seed] * 10, '2317': [0.002 * seed] * 10, '2454': [0.003 * seed] * 10},
                'l4Distribution': {
                    'artifact': {'r33_model': r33},
                    'runtime': {
                        'signal_date': dt,
                        'l3_identity': 'l' * 64,
                        'corr_pair_count': corr,
                        'account': {
                            'signal_date': dt,
                            'nav': 1_000_000.0,
                            'holdings': holdings,
                            'locked_symbols': locked,
                            'forbidden_buys': forbidden,
                            'risk_limits': {'exposure_cap': 0.0 if is_halted else 0.8, 'name_cap': 0.25, 'buys_halted': is_halted},
                        },
                    },
                    'opb': {},
                },
            },
        }
        sp = snap_dir / f'{dt}.json.gz'
        raw = gzip.compress(json.dumps(doc).encode('utf-8'))
        sp.write_bytes(raw)
        snap_paths.append(sp)
        manifest_entries[dt] = _sha256(raw)

    manifest_path = repo / 'config' / 'allocator_equiv_snapshot_manifest.json'
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps({'schema_version': tool.SNAPSHOT_MANIFEST_SCHEMA, 'snapshots': manifest_entries}, indent=2) + '\n',
        encoding='utf-8',
    )

    _git(repo, 'init')
    _git(repo, 'config', 'user.email', 'test@example.com')
    _git(repo, 'config', 'user.name', 'Test')
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'base')
    return repo, snap_paths, policy_path, manifest_path


# ---------------------------------------------------------------------------
# CR #1: Executed-Line Coverage Gate + AST Comment/Docstring Pass
# ---------------------------------------------------------------------------

def test_cr1_unexecuted_change_in_session_pieces_or_helper_is_blocked(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Mutate `session_pieces` in l4_opb_arm_replay.py (change - to +; never executed by forced_arm!)
    replay_f = repo / 'ml-controller' / 'services' / 'l4_opb_arm_replay.py'
    replay_f.write_text(replay_f.read_text(encoding='utf-8').replace('return w - cost', 'return w + cost'), encoding='utf-8')
    _git(repo, 'commit', '-qam', 'flip sign in unexecuted session_pieces')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    cert_out = tmp_path / 'cert.json'
    report = tool.prove_equivalence(
        repo=repo, old_ref=old_sha, new_ref=new_sha, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path, write_cert=cert_out,
    )
    assert report['verdict'] == 'CANNOT_PROVE_UNCOVERED_CHANGES'
    assert report['gates']['coverage_gate'] is False
    assert report['coverage_gate']['l4_opb_arm_replay.py']['passed'] is False
    assert not cert_out.exists()


def test_cr1_executed_equivalent_refactor_and_comment_only_pass_with_chained_cert(tmp_path: Path):
    p0 = {
        'paired_nav_collection.py': '1' * 64,
        'l4_portfolio.py': '2' * 64,
        'l4_opb_arm_replay.py': '3' * 64,
        'opb_nav_serving_source.json': '4' * 64,
    }
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path, chained_policy_id=p0)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # 1. Executed behavior-preserving refactor in l4_portfolio.compute_weight + comment-only edit in l4_opb_arm_replay.py
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text(
        lp.read_text(encoding='utf-8').replace(
            '    return base_w + WEIGHT_DELTA + extra\n',
            '    total = base_w + WEIGHT_DELTA + extra\n    return total\n',
        ),
        encoding='utf-8',
    )
    rp = repo / 'ml-controller' / 'services' / 'l4_opb_arm_replay.py'
    rp.write_text(rp.read_text(encoding='utf-8') + '# harmless comment only\n', encoding='utf-8')
    _git(repo, 'commit', '-qam', 'executed refactor + comment edit')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    cert_out = tmp_path / 'out' / 'allocator_source_equivalence.json'
    report_out = tmp_path / 'out' / 'allocator_source_equivalence_proof.json'
    report = tool.prove_equivalence(
        repo=repo, old_ref=old_sha, new_ref=new_sha, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path,
        out_report=report_out, write_cert=cert_out,
    )
    assert report['verdict'] == 'EQUIVALENT'
    assert report['gates'] == {k: True for k in report['gates']}
    assert report['coverage_gate']['l4_portfolio.py']['passed'] is True
    assert report['coverage_gate']['l4_opb_arm_replay.py']['classification'] == 'comment_or_docstring_only'
    assert cert_out.is_file() and report_out.is_file()

    # SA Ruling #2: cert + proof report pass repin_static & hygiene verification and contain zero stock codes
    cert_bytes = cert_out.read_bytes()
    report_bytes = report_out.read_bytes()
    cert = json.loads(cert_bytes.decode('utf-8'))
    assert cert['policy_source_identity'] == p0
    ok, reason = repin_static.verify_allocator_equivalence_proof(cert, report_bytes)
    assert ok, reason
    assert repin_static._apply_allocator_equivalence(cert['runtime_source_identity'], cert_bytes, proof_bytes=report_bytes) == p0


def test_cr1_non_python_json_semantic_change_fails_closed(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')
    jf = repo / 'ml-controller' / 'services' / 'opb_nav_serving_source.json'
    jf.write_text('{"sql": "SELECT 2"}\n', encoding='utf-8')
    _git(repo, 'commit', '-qam', 'change json allocator file')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    report = tool.prove_equivalence(
        repo=repo, old_ref=old_sha, new_ref=new_sha, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path,
    )
    assert report['verdict'] == 'CANNOT_PROVE_UNCOVERED_CHANGES'
    assert report['coverage_gate']['opb_nav_serving_source.json']['classification'] == 'unprovable_non_python_change'


# ---------------------------------------------------------------------------
# CR #2: Scenario Checklist, Hard Min Dates, Per-Arm Floor & Counterfactual
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('missing_sc', [
    'has_holdings_with_reduction',
    'has_locked_holding',
    'has_forbidden_buy_holding',
    'has_halted_day',
    'has_correlation_exclusion',
    'has_empty_book',
    'has_r33_model',
])
def test_cr2_missing_any_required_scenario_refuses_cert(tmp_path: Path, missing_sc: str):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path, omit_scenario=missing_sc)
    sha = _git(repo, 'rev-parse', 'HEAD')
    cert_out = tmp_path / 'cert.json'
    report = tool.prove_equivalence(
        repo=repo, old_ref=sha, new_ref=sha, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path, write_cert=cert_out,
    )
    assert report['verdict'] == 'INSUFFICIENT_SCENARIOS'
    assert missing_sc in report['missing_scenarios']
    assert not cert_out.exists()


def test_cr2_min_dates_hard_floor_and_halted_days_excluded(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path, non_halted_count=4)
    sha = _git(repo, 'rev-parse', 'HEAD')

    # --min-dates below HARD_MIN_DATES (5) rejected
    with pytest.raises(tool.EquivalenceProofError, match='min_dates_below_minimum'):
        tool.prove_equivalence(
            repo=repo, old_ref=sha, new_ref=sha, snapshot_paths=snaps,
            policy_path=policy_path, min_dates=3,
        )

    # 4 non-halted + 1 halted = 5 files total, but halted day does NOT count -> INSUFFICIENT_SCENARIOS
    cert_out = tmp_path / 'cert.json'
    report = tool.prove_equivalence(
        repo=repo, old_ref=sha, new_ref=sha, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path, write_cert=cert_out,
    )
    assert report['verdict'] == 'INSUFFICIENT_SCENARIOS'
    assert report['gates']['non_halted_min_dates_gate'] is False
    assert not cert_out.exists()


def test_cr2_challenger_arm_always_failing_refuses_cert_and_counterfactual_drift_caught(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    # Challenger risk_tilt always fails on BOTH old & new -> per_arm_non_halted_floor_gate MUST fail!
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text(lp.read_text(encoding='utf-8').replace('FAIL_RISK_TILT = False', 'FAIL_RISK_TILT = True'), encoding='utf-8')
    _git(repo, 'commit', '-qam', 'risk_tilt always fails')
    sha_fail = _git(repo, 'rev-parse', 'HEAD')
    cert_out = tmp_path / 'cert.json'
    rep_fail = tool.prove_equivalence(
        repo=repo, old_ref=sha_fail, new_ref=sha_fail, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path, write_cert=cert_out,
    )
    assert rep_fail['verdict'] == 'INSUFFICIENT_SCENARIOS'
    assert 'risk_tilt' in rep_fail['under_covered_arms']
    assert not cert_out.exists()

    # Counterfactual inert drift on halted day MUST be caught!
    lp.write_text(
        lp.read_text(encoding='utf-8').replace('FAIL_RISK_TILT = True', 'FAIL_RISK_TILT = False'),
        encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'restore ok')
    sha_ok = _git(repo, 'rev-parse', 'HEAD')
    lp.write_text(
        lp.read_text(encoding='utf-8').replace('COUNTERFACTUAL_DRIFT = 0.0', 'COUNTERFACTUAL_DRIFT = 1e-9'),
        encoding='utf-8',
    )
    _git(repo, 'commit', '-qam', 'counterfactual only drift')
    sha_cf = _git(repo, 'rev-parse', 'HEAD')
    rep_cf = tool.prove_equivalence(
        repo=repo, old_ref=sha_ok, new_ref=sha_cf, snapshot_paths=snaps,
        policy_path=policy_path, snapshot_manifest=manifest_path,
    )
    assert rep_cf['verdict'] == 'NOT_EQUIVALENT'
    assert any('@counterfactual_inert' in d['arm_id'] for d in rep_cf['diffs'])


# ---------------------------------------------------------------------------
# CR #4: Environment/Deps Pinning, Mandatory v3 Policy, Zero-Network TabPack
# ---------------------------------------------------------------------------

def test_cr4_dependency_change_missing_policy_non_v3_and_missing_tabpack_fail_closed(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Missing policy -> raises
    with pytest.raises(tool.EquivalenceProofError, match='policy_file_required'):
        tool.prove_equivalence(repo=repo, old_ref=old_sha, new_ref=old_sha, snapshot_paths=snaps, policy_path=None)

    # Non-v3 policy -> raises
    v2_pol = tmp_path / 'v2_policy.json'
    v2_pol.write_text(json.dumps({'policy_schema': 'l4-distribution-policy-v2', 'opb': {'schema_version': 'l4-opb-relative-arms-v2', 'arms': [{'id': 'base'}]}}), encoding='utf-8')
    with pytest.raises(tool.EquivalenceProofError, match='policy_must_be_opb_v3'):
        tool.prove_equivalence(repo=repo, old_ref=old_sha, new_ref=old_sha, snapshot_paths=snaps, policy_path=v2_pol)

    # requirements.txt change between old & new -> raises
    (repo / 'ml-controller' / 'requirements.txt').write_text('scipy==1.18.0\nnumpy==2.0.0\n', encoding='utf-8')
    _git(repo, 'commit', '-qam', 'bump scipy')
    new_sha = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(tool.EquivalenceProofError, match='runtime_environment_changed:ml-controller/requirements.txt'):
        tool.prove_equivalence(
            repo=repo, old_ref=old_sha, new_ref=new_sha, snapshot_paths=snaps,
            policy_path=policy_path, snapshot_manifest=manifest_path,
        )

    # Snapshot requiring TabPack without --tabpack-dir -> fails closed (never calls network)
    tp_snap_raw = json.loads(gzip.decompress(snaps[0].read_bytes()))
    tp_snap_raw['inputs']['l4Distribution']['artifact']['needs_tabpack_sha'] = 'a' * 64
    tp_snap = tmp_path / 'tp_snap.json.gz'
    tp_snap.write_bytes(gzip.compress(json.dumps(tp_snap_raw).encode('utf-8')))
    with pytest.raises(tool.EquivalenceProofError, match='tabpack_dir_required_for_local_proof'):
        tool.prove_equivalence(
            repo=repo, old_ref=old_sha, new_ref=old_sha, snapshot_paths=[tp_snap, *snaps[1:]],
            policy_path=policy_path, tabpack_dir=None,
        )


# ---------------------------------------------------------------------------
# CR #5: Mid-Run Crash Must Still Remove Pre-Existing Stale Cert & Report
# ---------------------------------------------------------------------------

def test_cr5_crash_during_worker_import_still_deletes_stale_cert_and_report(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Break import at runtime in new revision so worker crashes mid-run
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text('import nonexistent_broken_module_xyz\n', encoding='utf-8')
    _git(repo, 'commit', '-qam', 'broken import')
    bad_sha = _git(repo, 'rev-parse', 'HEAD')

    stale_cert = tmp_path / 'stale_cert.json'
    stale_report = tmp_path / 'stale_report.json'
    stale_cert.write_text('{"stale": true}', encoding='utf-8')
    stale_report.write_text('{"stale": true}', encoding='utf-8')

    with pytest.raises(tool.EquivalenceProofError):
        tool.prove_equivalence(
            repo=repo, old_ref=old_sha, new_ref=bad_sha, snapshot_paths=snaps,
            policy_path=policy_path, snapshot_manifest=manifest_path,
            out_report=stale_report, write_cert=stale_cert,
        )
    assert not stale_cert.exists()
    assert not stale_report.exists()


# ---------------------------------------------------------------------------
# CR #6: Dir Ref Refused for Cert, Duplicate Dateless Content, Manifest Check
# ---------------------------------------------------------------------------

def test_cr6_dir_ref_refused_for_cert_and_duplicate_content_and_manifest_mismatch(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    sha = _git(repo, 'rev-parse', 'HEAD')

    # Directory ref with --write-cert -> rejected
    with pytest.raises(tool.EquivalenceProofError, match='cert_requires_git_commits'):
        tool.prove_equivalence(
            repo=repo, old_ref=sha, new_ref=str(repo), snapshot_paths=snaps,
            policy_path=policy_path, snapshot_manifest=manifest_path, write_cert=tmp_path / 'c.json',
        )

    # Same snapshot content duplicated across different dates -> rejected
    base_doc = json.loads(gzip.decompress(snaps[0].read_bytes()))
    dup_paths: list[Path] = []
    for idx in range(5):
        dt = f'2026-12-{10 + idx:02d}'
        d = json.loads(json.dumps(base_doc))
        d['signal_date'] = dt
        d['inputs']['l4Distribution']['runtime']['signal_date'] = dt
        d['inputs']['l4Distribution']['runtime']['account']['signal_date'] = dt
        p = tmp_path / f'dup-{dt}.json.gz'
        p.write_bytes(gzip.compress(json.dumps(d).encode('utf-8')))
        dup_paths.append(p)
    with pytest.raises(tool.EquivalenceProofError, match='duplicate_snapshot_content'):
        tool.prove_equivalence(
            repo=repo, old_ref=sha, new_ref=sha, snapshot_paths=dup_paths, policy_path=policy_path,
        )

    # Manifest SHA mismatch -> rejected
    bad_manifest = tmp_path / 'bad_manifest.json'
    bad_manifest.write_text(
        json.dumps({'schema_version': tool.SNAPSHOT_MANIFEST_SCHEMA, 'snapshots': {'2026-11-10': 'f' * 64}}),
        encoding='utf-8',
    )
    with pytest.raises(tool.EquivalenceProofError, match='snapshot_manifest_sha_mismatch'):
        tool.prove_equivalence(
            repo=repo, old_ref=sha, new_ref=sha, snapshot_paths=snaps,
            policy_path=policy_path, snapshot_manifest=bad_manifest,
        )


# ---------------------------------------------------------------------------
# CR #7: Remaining Surviving Mutations (Missing Arm, Base Fail, Arbitrary Error)
# ---------------------------------------------------------------------------

def test_cr7_surviving_mutations_missing_arm_base_fail_and_arbitrary_valueerror(tmp_path: Path):
    repo, snaps, policy_path, manifest_path = _create_full_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    orig_lp = lp.read_text(encoding='utf-8')

    # Mutation 1: missing arm in new revision -> arm_list_mismatch or NOT_EQUIVALENT (never EQUIVALENT)
    lp.write_text(orig_lp.replace('DROP_ARM_IN_NEW = False', 'DROP_ARM_IN_NEW = True'), encoding='utf-8')
    _git(repo, 'commit', '-qam', 'drop arm in new')
    sha_drop = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(tool.EquivalenceProofError, match='arm_list_mismatch'):
        tool.prove_equivalence(repo=repo, old_ref=old_sha, new_ref=sha_drop, snapshot_paths=snaps, policy_path=policy_path)

    # Mutation 4: base arm solve failure MUST NOT be swallowed as solve_failed
    lp.write_text(orig_lp.replace('FAIL_BASE = False', 'FAIL_BASE = True'), encoding='utf-8')
    _git(repo, 'commit', '-qam', 'base arm fails')
    sha_base_fail = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(tool.EquivalenceProofError, match='l4_portfolio_infeasible'):
        tool.prove_equivalence(repo=repo, old_ref=old_sha, new_ref=sha_base_fail, snapshot_paths=snaps, policy_path=policy_path)

    # Mutation 5: arbitrary ValueError on non-base arm MUST NOT be swallowed as solve_failed
    lp.write_text(orig_lp.replace('UNEXPECTED_ERR = False', 'UNEXPECTED_ERR = True'), encoding='utf-8')
    _git(repo, 'commit', '-qam', 'unexpected ValueError')
    sha_unexp = _git(repo, 'rev-parse', 'HEAD')
    with pytest.raises(tool.EquivalenceProofError, match='unexpected_runtime_bug'):
        tool.prove_equivalence(repo=repo, old_ref=old_sha, new_ref=sha_unexp, snapshot_paths=snaps, policy_path=policy_path)

    # Direct compare_worker_outputs test: missing arm slot caught
    p, r = _make_plan(weights={'2330': 0.25})
    full = tool.extract_full_output(p, r)
    dig = tool._canonical_digest(full)
    old_w = {'dates': {'2026-11-10': {'base': {'status': 'ok', 'arm_id': 'base', 'full': full, 'full_digest': dig}, 'risk_tilt': {'status': 'ok', 'arm_id': 'risk_tilt', 'full': full, 'full_digest': dig}}}}
    new_w = {'dates': {'2026-11-10': {'base': {'status': 'ok', 'arm_id': 'base', 'full': full, 'full_digest': dig}}}}
    diffs, _ = tool.compare_worker_outputs(old_w, new_w)
    assert any(d['arm_id'] == 'risk_tilt' and d['new'] == '<missing>' for d in diffs)


# ---------------------------------------------------------------------------
# SA Ruling #2: Hygiene CI Contract for Co-Committed Cert + Proof Report
# ---------------------------------------------------------------------------

def test_sa_ruling2_hygiene_rejects_handwritten_or_mismatched_cert_and_privacy_leak(tmp_path: Path):
    svc = tmp_path / 'ml-controller' / 'services'
    svc.mkdir(parents=True)
    cert_rel = 'ml-controller/services/allocator_source_equivalence.json'
    proof_rel = 'ml-controller/services/allocator_source_equivalence_proof.json'

    # 1. Hand-written cert without proof report -> hygiene rejects!
    (svc / 'allocator_source_equivalence.json').write_text(json.dumps({
        'schema_version': tool.SCHEMA_VERSION,
        'scope': tool.SCOPE,
        'policy_source_identity': {'a.py': '1' * 64},
        'runtime_source_identity': {'a.py': '2' * 64},
    }), encoding='utf-8')
    findings = hygiene.check_allocator_equivalence_proof_contract(tmp_path, [cert_rel], diff_mode=True)
    assert len(findings) == 1 and 'missing alongside modified certificate' in findings[0]

    # 2. Proof report leaking stock symbol key or weights -> hygiene rejects!
    policy_id = {'a.py': '1' * 64}
    runtime_id = {'a.py': '2' * 64}
    bad_rep = {
        'schema_version': tool.PROOF_SCHEMA_VERSION,
        'generated_at': '2026-12-29T00:00:00+00:00',
        'verdict': 'EQUIVALENT',
        'gates': {'bit_exact': True},
        'old_commit': 'a' * 40,
        'new_commit': 'b' * 40,
        'evidence_fixture_sha256': 'c' * 64,
        'old_effective_policy_source_identity_digest': repin_static._canonical_json_sha256(policy_id),
        'new_runtime_source_identity_digest': repin_static._canonical_json_sha256(runtime_id),
        'diffs': [],
        'weights': {'2330': 0.2},
    }
    bad_rep['proof_receipt_sha256'] = repin_static._canonical_json_sha256(
        {k: v for k, v in bad_rep.items() if k not in ('generated_at', 'certificate_written', 'proof_receipt_sha256')}
    )
    (svc / 'allocator_source_equivalence.json').write_text(json.dumps({
        'schema_version': tool.SCHEMA_VERSION,
        'scope': tool.SCOPE,
        'evidence_fixture_sha256': 'c' * 64,
        'proof_receipt_sha256': bad_rep['proof_receipt_sha256'],
        'old_commit': 'a' * 40,
        'new_commit': 'b' * 40,
        'policy_source_identity': policy_id,
        'runtime_source_identity': runtime_id,
    }), encoding='utf-8')
    (svc / 'allocator_source_equivalence_proof.json').write_text(json.dumps(bad_rep), encoding='utf-8')
    findings2 = hygiene.check_allocator_equivalence_proof_contract(tmp_path, [cert_rel, proof_rel], diff_mode=True)
    assert len(findings2) == 1 and 'proof_report_privacy_violation' in findings2[0]
