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

import prove_allocator_source_equivalence as tool
import repin_static


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _make_plan(
    *,
    weights: dict[str, float],
    currents: dict[str, float] | None = None,
    policy_identity: str = 'pol-old',
    plan_id: str = 'plan-old',
    arm_id: str = 'base',
    context_identity: str = 'ctx-old',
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
            'alpha_allocation': {
                'selected': w > 0,
                'allocation_rank': idx,
                'selection_reason': 'portfolio_target' if w > 0 else 'portfolio_cash_or_other_assets',
                'expected_return': 0.02,
                'plan_id': plan_id,
                'policy_identity': policy_identity,
            },
        })
    rows[0]['_l4_portfolio_plan'] = plan
    return plan, rows


def test_bit_exact_diffs_catches_ulp_bool_signed_zero_and_non_finite():
    assert tool.bit_exact_diffs({'a': [1, 0.25, 'x']}, {'a': [1, 0.25, 'x']}) == []

    # 1e-12 ULP drift must fail
    ulp = tool.bit_exact_diffs({'w': 0.25}, {'w': 0.25 + 1e-12})
    assert len(ulp) == 1
    assert ulp[0]['path'] == '$.w'
    assert ulp[0]['delta'] == pytest.approx(1e-12)

    # Signed zero (-0.0 vs +0.0) differs at IEEE-754 bit level
    sz = tool.bit_exact_diffs({'w': 0.0}, {'w': -0.0})
    assert len(sz) == 1
    assert sz[0]['path'] == '$.w'

    # bool vs int must never compare equal
    bi = tool.bit_exact_diffs({'flag': True}, {'flag': 1})
    assert len(bi) == 1
    assert bi[0]['path'] == '$.flag'

    # NaN / Inf fail-closed
    nf = tool.bit_exact_diffs({'w': float('nan')}, {'w': float('nan')})
    assert len(nf) == 1
    assert nf[0]['reason'] == 'non_finite'

    # Missing / extra keys and list length mismatch
    kd = tool.bit_exact_diffs({'a': 1}, {'b': 1})
    assert {d['path'] for d in kd} == {'$.a', '$.b'}
    ld = tool.bit_exact_diffs([1, 2], [1])
    assert ld == [{'path': '$.length', 'old': 2, 'new': 1}]


def test_extract_economic_output_ignores_identity_hashes_and_derives_trades():
    p1, r1 = _make_plan(
        weights={'2330': 0.20, '2317': 0.10, '2454': 0.0},
        currents={'2330': 0.10, '2317': 0.15, '2454': 0.0},
        policy_identity='pol-1',
        plan_id='plan-1',
        context_identity='ctx-1',
    )
    p2, r2 = _make_plan(
        weights={'2330': 0.20, '2317': 0.10, '2454': 0.0},
        currents={'2330': 0.10, '2317': 0.15, '2454': 0.0},
        policy_identity='pol-2',
        plan_id='plan-2',
        context_identity='ctx-2',
    )
    e1 = tool.extract_economic_output(p1, r1)
    e2 = tool.extract_economic_output(p2, r2)
    assert tool.bit_exact_diffs(e1, e2) == []
    assert e1['trades']['2330']['action'] == 'BUY'
    assert e1['trades']['2317']['action'] == 'SELL'
    assert '2454' not in e1['trades']

    bad_plan, bad_rows = _make_plan(weights={'2330': float('nan')})
    with pytest.raises(tool.EquivalenceProofError, match='non_finite_economic_output'):
        tool.extract_economic_output(bad_plan, bad_rows)


def test_load_snapshot_and_discover_handles_both_shapes(tmp_path: Path):
    # Shape 1: offline replay cache (.json.gz)
    s1_doc = {
        'signal_date': '2026-11-10',
        'inputs': {
            'recommendations': [{'symbol': '2330'}],
            'return_history': {'2330': [0.01, -0.01]},
            'l4Distribution': {'runtime': {'signal_date': '2026-11-10'}},
        },
    }
    p1 = tmp_path / '2026-11-10.json.gz'
    p1.write_bytes(gzip.compress(json.dumps(s1_doc).encode('utf-8')))

    # Shape 2: paired_nav_journal read_snapshot() (.json)
    s2_doc = {
        'payload': {
            'content': {
                'inputs': {
                    'recommendations': [{'symbol': '2317'}],
                    'return_history': {'2317': [0.02, -0.02]},
                    'alpha_policy': {'l4Distribution': {'runtime': {'signal_date': '2026-11-11'}}},
                }
            }
        }
    }
    p2 = tmp_path / '2026-11-11.json'
    p2.write_text(json.dumps(s2_doc), encoding='utf-8')

    # Auxiliary cache file must be skipped by discover_snapshots
    (tmp_path / 'prices.json.gz').write_bytes(gzip.compress(b'{}'))

    found = tool.discover_snapshots(tmp_path, [])
    assert [p.name for p in found] == ['2026-11-10.json.gz', '2026-11-11.json']

    dt1, in1, sha1 = tool.load_snapshot_file(p1)
    assert dt1 == '2026-11-10'
    assert in1['recommendations'] == [{'symbol': '2330'}]
    assert len(sha1) == 64

    dt2, in2, sha2 = tool.load_snapshot_file(p2)
    assert dt2 == '2026-11-11'
    assert in2['recommendations'] == [{'symbol': '2317'}]
    assert len(sha2) == 64

    bad = tmp_path / 'bad.json'
    bad.write_text(json.dumps({'foo': 'bar'}), encoding='utf-8')
    with pytest.raises(tool.EquivalenceProofError, match='snapshot_unrecognized_shape'):
        tool.load_snapshot_file(bad)


def test_compare_worker_outputs_solve_failed_matching_and_mismatch():
    p, r = _make_plan(weights={'2330': 0.25})
    econ = tool.extract_economic_output(p, r)
    dig = tool._canonical_digest(econ)

    old_out = {
        'dates': {
            '2026-11-10': {
                'base': {'status': 'ok', 'economic': econ, 'economic_digest': dig},
                'risk_tilt': {'status': 'solve_failed', 'error': 'l4_portfolio_infeasible'},
            }
        }
    }
    new_same = {
        'dates': {
            '2026-11-10': {
                'base': {'status': 'ok', 'economic': econ, 'economic_digest': dig},
                'risk_tilt': {'status': 'solve_failed', 'error': 'l4_portfolio_infeasible'},
            }
        }
    }
    diffs, summary = tool.compare_worker_outputs(old_out, new_same)
    assert diffs == []
    assert summary['ok_arm_runs'] == 1
    assert summary['solve_failed_arm_runs'] == 1

    new_diff = {
        'dates': {
            '2026-11-10': {
                'base': {'status': 'ok', 'economic': econ, 'economic_digest': dig},
                'risk_tilt': {'status': 'solve_failed', 'error': 'l4_portfolio_solver_timeout'},
            }
        }
    }
    diffs2, _ = tool.compare_worker_outputs(old_out, new_diff)
    assert len(diffs2) == 1
    assert diffs2[0]['path'] == '$.error'


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(['git', '-C', str(repo), *args], capture_output=True, text=True, check=True)
    return res.stdout.strip()


def _create_mini_repo(tmp_path: Path, *, chained_policy_id: dict[str, str] | None = None) -> tuple[Path, list[Path]]:
    """Build a self-contained temp git repo exercising real subprocess isolation & git worktrees."""
    repo = tmp_path / 'mini-repo'
    svc = repo / 'ml-controller' / 'services'
    svc.mkdir(parents=True)
    (svc / '__init__.py').write_text('', encoding='utf-8')

    (svc / 'paired_nav_collection.py').write_text(
        "import hashlib, json\n"
        "from pathlib import Path\n"
        "def allocator_runtime_source_identity():\n"
        "    base = Path(__file__).resolve().parent\n"
        "    names = ('paired_nav_collection.py', 'l4_portfolio.py')\n"
        "    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in names}\n",
        encoding='utf-8',
    )
    (svc / 'l4_portfolio.py').write_text(
        "WEIGHT_DELTA = 0.0\n"
        "FAIL_RISK_TILT = False\n",
        encoding='utf-8',
    )
    (svc / 'l4_tabpack_weights.py').write_text(
        "def decode(raw, meta): return {}\n"
        "def _load(*a, **kw): return {}\n",
        encoding='utf-8',
    )
    (svc / 'l4_opb_arm_replay.py').write_text(
        "ARM_SOLVE_FAILURES = frozenset({'l4_portfolio_infeasible'})\n",
        encoding='utf-8',
    )
    (svc / 'l4_opb_selection.py').write_text(
        "def is_v2(policy): return True\n"
        "def risk_envelope(account, nav): return {'nav': nav}\n"
        "def arm_policies(policy, env): return [{'id': 'base'}, {'id': 'risk_tilt'}]\n",
        encoding='utf-8',
    )
    (svc / 'l4_distribution_runtime.py').write_text(
        "from services import l4_portfolio\n"
        "def distribution_policy_identity(policy, l3_id): return 'p' * 64\n"
        "def run(recs, policy, return_history=None, reward_ledger=None, forced_arm=None):\n"
        "    if forced_arm == 'risk_tilt' and l4_portfolio.FAIL_RISK_TILT:\n"
        "        raise ValueError('l4_portfolio_infeasible')\n"
        "    dt = policy['runtime']['signal_date']\n"
        "    base_w = 0.25 if forced_arm == 'base' else 0.20\n"
        "    if dt.endswith('11'):\n"
        "        base_w += 0.05\n"
        "    w = base_w + l4_portfolio.WEIGHT_DELTA\n"
        "    plan = {\n"
        "        'policy_identity': 'pol-' + str(l4_portfolio.WEIGHT_DELTA),\n"
        "        'plan_id': 'plan-' + dt + '-' + str(forced_arm),\n"
        "        'weights': {'2330': w, '2317': 0.10},\n"
        "        'targets': {\n"
        "            '2330': {'weight': w, 'current_weight': 0.10, 'locked': False, 'expected_return_gross': 0.03},\n"
        "            '2317': {'weight': 0.10, 'current_weight': 0.10, 'locked': False, 'expected_return_gross': 0.01},\n"
        "        },\n"
        "        'forbidden_buys': [],\n"
        "        'forbidden_buy_reasons': {},\n"
        "        'sealed_execution': {'mode': 'sealed', 'arm': forced_arm},\n"
        "        'nav_at_decision': 1000000.0,\n"
        "        'opb': {'arm_id': forced_arm, 'arm_inert': False, 'effective_digest': 'e' * 64, 'enabled': True},\n"
        "    }\n"
        "    out = []\n"
        "    for idx, r in enumerate(recs, start=1):\n"
        "        sym = r['symbol']\n"
        "        sw = plan['weights'][sym]\n"
        "        out.append({\n"
        "            'symbol': sym, 'signal': 'BUY' if sw > 0 else 'HOLD', 'has_buy_signal': int(sw > 0),\n"
        "            'allocation_weight': sw,\n"
        "            'alpha_allocation': {'selected': sw > 0, 'allocation_rank': idx, 'selection_reason': 'portfolio_target', 'expected_return': 0.02},\n"
        "        })\n"
        "    out[0]['_l4_portfolio_plan'] = plan\n"
        "    return out\n",
        encoding='utf-8',
    )

    runtime_0 = {
        'paired_nav_collection.py': _sha256((svc / 'paired_nav_collection.py').read_bytes()),
        'l4_portfolio.py': _sha256((svc / 'l4_portfolio.py').read_bytes()),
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

    _git(repo, 'init')
    _git(repo, 'config', 'user.email', 'test@example.com')
    _git(repo, 'config', 'user.name', 'Test')
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'base')

    snap_dir = tmp_path / 'snaps'
    snap_dir.mkdir()
    snap_paths: list[Path] = []
    for dt in ('2026-11-10', '2026-11-11', '2026-11-12'):
        doc = {
            'signal_date': dt,
            'inputs': {
                'recommendations': [{'symbol': '2330'}, {'symbol': '2317'}],
                'return_history': {'2330': [0.01] * 10, '2317': [0.01] * 10},
                'l4Distribution': {
                    'runtime': {
                        'signal_date': dt,
                        'l3_identity': 'l' * 64,
                        'account': {'nav': 1_000_000.0},
                    },
                    'opb': {},
                },
            },
        }
        sp = snap_dir / f'{dt}.json.gz'
        sp.write_bytes(gzip.compress(json.dumps(doc).encode('utf-8')))
        snap_paths.append(sp)
    return repo, snap_paths


def test_prove_equivalence_comment_only_change_and_chained_cert(tmp_path: Path):
    # Chain from an ancestor policy identity P0 -> runtime_0 -> runtime_1
    p0 = {
        'paired_nav_collection.py': '1' * 64,
        'l4_portfolio.py': '2' * 64,
    }
    repo, snaps = _create_mini_repo(tmp_path, chained_policy_id=p0)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Comment-only change to l4_portfolio.py (no economic behavior change)
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text(lp.read_text(encoding='utf-8') + '# harmless comment\n', encoding='utf-8')
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'comment-only edit')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    cert_out = tmp_path / 'out' / 'candidate_cert.json'
    report_out = tmp_path / 'out' / 'proof_report.json'
    report = tool.prove_equivalence(
        repo=repo,
        old_ref=old_sha,
        new_ref=new_sha,
        snapshot_paths=snaps,
        min_dates=3,
        out_report=report_out,
        write_cert=cert_out,
    )

    assert report['verdict'] == 'EQUIVALENT'
    assert report['changed_allocator_files'] == ['l4_portfolio.py']
    assert report['comparison']['dates_count'] == 3
    assert report['comparison']['total_arm_runs'] == 6
    assert report['comparison']['ok_arm_runs'] == 6
    assert report['comparison']['diff_count'] == 0
    assert cert_out.is_file()
    assert report_out.is_file()

    # Generated cert must map new runtime back to chained P0 and pass repin_static + paired_nav_collection contract
    cert_bytes = cert_out.read_bytes()
    cert = json.loads(cert_bytes.decode('utf-8'))
    assert cert['policy_source_identity'] == p0
    assert cert['runtime_source_identity']['l4_portfolio.py'] == _sha256(lp.read_bytes())
    resolved = repin_static._apply_allocator_equivalence(cert['runtime_source_identity'], cert_bytes)
    assert resolved == p0


def test_prove_equivalence_rejects_ulp_drift_and_removes_stale_cert(tmp_path: Path):
    repo, snaps = _create_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Perturb weight by 1e-12 in new revision
    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text('WEIGHT_DELTA = 1e-12\nFAIL_RISK_TILT = False\n', encoding='utf-8')
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'tiny weight drift')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    cert_out = tmp_path / 'candidate_cert.json'
    cert_out.write_text('{"stale": true}', encoding='utf-8')
    report_out = tmp_path / 'proof_report.json'

    rc = tool.main([
        '--repo', str(repo),
        '--old-ref', old_sha,
        '--new-ref', new_sha,
        '--snapshots-dir', str(snaps[0].parent),
        '--min-dates', '3',
        '--out-report', str(report_out),
        '--write-cert', str(cert_out),
    ])
    assert rc == 1
    assert not cert_out.exists()
    rep = json.loads(report_out.read_text(encoding='utf-8'))
    assert rep['verdict'] == 'NOT_EQUIVALENT'
    assert rep['certificate_written'] is None
    assert rep['comparison']['diff_count'] > 0
    assert any('weights.2330' in d['path'] for d in rep['diffs'])


def test_prove_equivalence_rejects_arm_solve_failure_regression(tmp_path: Path):
    repo, snaps = _create_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    lp = repo / 'ml-controller' / 'services' / 'l4_portfolio.py'
    lp.write_text('WEIGHT_DELTA = 0.0\nFAIL_RISK_TILT = True\n', encoding='utf-8')
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'risk_tilt now infeasible')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    report = tool.prove_equivalence(
        repo=repo,
        old_ref=old_sha,
        new_ref=new_sha,
        snapshot_paths=snaps,
        min_dates=3,
    )
    assert report['verdict'] == 'NOT_EQUIVALENT'
    assert any(d['arm_id'] == 'risk_tilt' and d['path'] == '$.status' for d in report['diffs'])


def test_prove_equivalence_fail_closed_guards(tmp_path: Path):
    repo, snaps = _create_mini_repo(tmp_path)
    old_sha = _git(repo, 'rev-parse', 'HEAD')

    # Guard 1: fewer than min_dates snapshots
    with pytest.raises(tool.EquivalenceProofError, match='insufficient_snapshots'):
        tool.prove_equivalence(
            repo=repo,
            old_ref=old_sha,
            new_ref=old_sha,
            snapshot_paths=snaps[:2],
            min_dates=3,
        )

    # Guard 2: duplicate signal_date across two files
    dup = tmp_path / 'snaps' / '2026-11-10-copy.json.gz'
    dup.write_bytes(snaps[0].read_bytes())
    with pytest.raises(tool.EquivalenceProofError, match='duplicate_snapshot_date'):
        tool.prove_equivalence(
            repo=repo,
            old_ref=old_sha,
            new_ref=old_sha,
            snapshot_paths=[snaps[0], dup, snaps[1]],
            min_dates=3,
        )

    # Guard 3: allocator source key-set changed
    pnc = repo / 'ml-controller' / 'services' / 'paired_nav_collection.py'
    (repo / 'ml-controller' / 'services' / 'extra_mod.py').write_text('X = 1\n', encoding='utf-8')
    pnc.write_text(
        pnc.read_text(encoding='utf-8').replace(
            "('paired_nav_collection.py', 'l4_portfolio.py')",
            "('paired_nav_collection.py', 'l4_portfolio.py', 'extra_mod.py')",
        ),
        encoding='utf-8',
    )
    _git(repo, 'add', '.')
    _git(repo, 'commit', '-m', 'add key to allocator source set')
    new_sha = _git(repo, 'rev-parse', 'HEAD')

    with pytest.raises(tool.EquivalenceProofError, match='equivalence_source_key_set_changed'):
        tool.prove_equivalence(
            repo=repo,
            old_ref=old_sha,
            new_ref=new_sha,
            snapshot_paths=snaps,
            min_dates=3,
        )
