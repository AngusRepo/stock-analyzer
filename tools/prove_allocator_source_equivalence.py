#!/usr/bin/env python3
"""Runtime proof tool for `ml-controller/services/allocator_source_equivalence.json` (board#1038).

Proves empirically — never by static code inspection alone — that two revisions of
the 45-file allocator source set produce bit-for-bit identical portfolio weights,
targets, trade actions, and sealed execution outputs across a fixed set of frozen
historical dates and all OPB arms.

Usage (during release train assembly; read-only on prod, zero network):
  python3 tools/prove_allocator_source_equivalence.py \
      --old-ref <live-sha-or-dir> \
      --new-ref <candidate-sha-or-dir> \
      --snapshots-dir <fixed-frozen-snapshots-dir> \
      --tabpack-dir <local-tabpack-dir> \
      --policy <optional-opb-v3-policy.json> \
      --min-dates 5 \
      --out-report <proof-report.json> \
      --write-cert <candidate-cert.json>

Safety invariants (fail-closed):
- Runs `old` and `new` in separate isolated Python subprocesses (each loading ONLY
  its own revision's `ml-controller/` on sys.path, single BLAS thread, nice +19).
- Never mutates `ml-controller/services/allocator_source_equivalence.json` directly
  unless explicitly pointed there; intended workflow writes a candidate cert for
  Claude SA review before commit.
- Rejects any float ULP drift (IEEE-754 double bit comparison), NaN/Inf, action/
  target/trade mismatch, arm solve-failure mismatch, source key-set change, or
  fewer than `--min-dates` valid snapshots. On failure, exits non-zero and writes
  NO certificate.
- Preserves chained certificates: if `--old-ref` already carries a valid
  `allocator_source_equivalence.json`, the new certificate maps `new`'s runtime
  source vector back to `old`'s effective `policy_source_identity` and immediately
  self-verifies via `ci/repin_static._apply_allocator_equivalence`.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timezone
from functools import lru_cache
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile
from typing import Any
import warnings

SCHEMA_VERSION = 'allocator-source-equivalence-v1'
SCOPE = 'frozen_allocation_economics_unchanged'
PROOF_SCHEMA_VERSION = 'allocator-source-equivalence-proof-v1'
DEFAULT_MIN_DATES = 3
MAX_REPORTED_DIFFS = 50
ALLOCATOR_MODULE_REL = 'ml-controller/services/paired_nav_collection.py'
SERVICES_PREFIX = 'ml-controller/services/'
EQUIV_CERT_REL = 'ml-controller/services/allocator_source_equivalence.json'

REPO_ROOT = Path(__file__).resolve().parents[1]


class EquivalenceProofError(RuntimeError):
    """Fail-closed error during equivalence proof."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def _canonical_digest(obj: Any) -> str:
    return _sha256_bytes(_canonical_json_bytes(obj))


def _is_git_dir(path: Path) -> bool:
    return (path / '.git').exists()


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ['git', '-C', str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise EquivalenceProofError(f'git_failed:{" ".join(args[:3])}:{res.stderr.strip()[:240]}')
    return res.stdout.strip()


def _extract_allocator_file_names(repo_or_dir: Path, rev: str | None) -> tuple[str, ...]:
    """Read the exact tuple of hashed filenames from `allocator_runtime_source_identity`."""
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _extract_single_string_tuple_from_function, read_regular_git_blob

    if rev is None:
        src = (repo_or_dir / ALLOCATOR_MODULE_REL).read_bytes()
    else:
        src = read_regular_git_blob(repo_or_dir, rev, ALLOCATOR_MODULE_REL)
    return _extract_single_string_tuple_from_function(src, 'allocator_runtime_source_identity')


def compute_source_identities(repo: Path, ref: str) -> dict[str, Any]:
    """Compute runtime & effective policy source identities for a git rev or directory."""
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _apply_allocator_equivalence, read_regular_git_blob

    candidate_dir = Path(ref)
    if candidate_dir.is_dir() and (candidate_dir / ALLOCATOR_MODULE_REL).is_file():
        resolved_dir = candidate_dir.resolve()
        names = _extract_allocator_file_names(resolved_dir, None)
        runtime_id = {
            name: _sha256_bytes((resolved_dir / SERVICES_PREFIX / name).read_bytes())
            for name in names
        }
        cert_bytes = (resolved_dir / EQUIV_CERT_REL).read_bytes()
        effective_id = _apply_allocator_equivalence(runtime_id, cert_bytes)
        commit_sha = None
        if _is_git_dir(resolved_dir):
            try:
                commit_sha = _git(resolved_dir, 'rev-parse', 'HEAD')
            except EquivalenceProofError:
                commit_sha = None
        return {
            'ref': ref,
            'kind': 'dir',
            'path': str(resolved_dir),
            'commit_sha': commit_sha,
            'runtime_source_identity': runtime_id,
            'effective_policy_source_identity': effective_id,
        }

    commit_sha = _git(repo, 'rev-parse', '--verify', f'{ref}^{{commit}}')
    names = _extract_allocator_file_names(repo, commit_sha)
    runtime_id = {
        name: _sha256_bytes(read_regular_git_blob(repo, commit_sha, SERVICES_PREFIX + name))
        for name in names
    }
    cert_bytes = read_regular_git_blob(repo, commit_sha, EQUIV_CERT_REL)
    effective_id = _apply_allocator_equivalence(runtime_id, cert_bytes)
    return {
        'ref': ref,
        'kind': 'git_rev',
        'path': None,
        'commit_sha': commit_sha,
        'runtime_source_identity': runtime_id,
        'effective_policy_source_identity': effective_id,
    }


def load_snapshot_file(path: Path) -> tuple[str, dict[str, Any], str]:
    """Load either a cached offline snapshot or a raw paired_nav_journal frozen snapshot.

    Returns (signal_date, normalized_inputs_dict, raw_file_sha256).
    """
    raw = path.read_bytes()
    file_sha = _sha256_bytes(raw)
    payload_bytes = gzip.decompress(raw) if path.name.endswith('.gz') else raw
    doc = json.loads(payload_bytes.decode('utf-8'))
    if not isinstance(doc, dict):
        raise EquivalenceProofError(f'snapshot_not_object:{path.name}')

    # Shape 1: opb_v3_offline_replay cache format
    if 'inputs' in doc and isinstance(doc['inputs'], dict) and 'l4Distribution' in doc['inputs']:
        inputs = doc['inputs']
        frozen_pol = inputs['l4Distribution']
        signal_date = str(doc.get('signal_date') or (frozen_pol.get('runtime') or {}).get('signal_date') or '')
        if not signal_date:
            raise EquivalenceProofError(f'snapshot_missing_signal_date:{path.name}')
        return signal_date, {
            'recommendations': inputs['recommendations'],
            'return_history': inputs['return_history'],
            'l4Distribution': frozen_pol,
            'opb_reward_ledger': inputs.get('opb_reward_ledger') or [],
        }, file_sha

    # Shape 2: paired_nav_journal read_snapshot() format
    content = (doc.get('payload') or {}).get('content') if isinstance(doc.get('payload'), dict) else None
    if isinstance(content, dict) and isinstance(content.get('inputs'), dict):
        inputs = content['inputs']
        alpha_policy = inputs.get('alpha_policy') or {}
        frozen_pol = alpha_policy.get('l4Distribution')
        if not isinstance(frozen_pol, dict):
            raise EquivalenceProofError(f'snapshot_missing_l4Distribution:{path.name}')
        signal_date = str((frozen_pol.get('runtime') or {}).get('signal_date') or '')
        if not signal_date:
            raise EquivalenceProofError(f'snapshot_missing_signal_date:{path.name}')
        return signal_date, {
            'recommendations': inputs['recommendations'],
            'return_history': inputs['return_history'],
            'l4Distribution': frozen_pol,
            'opb_reward_ledger': inputs.get('opb_reward_ledger') or [],
        }, file_sha

    raise EquivalenceProofError(f'snapshot_unrecognized_shape:{path.name}')


def discover_snapshots(snapshots_dir: Path | None, explicit_files: list[Path]) -> list[Path]:
    paths: list[Path] = []
    if snapshots_dir is not None:
        if not snapshots_dir.is_dir():
            raise EquivalenceProofError(f'snapshots_dir_missing:{snapshots_dir}')
        for p in sorted(snapshots_dir.iterdir()):
            if not p.is_file():
                continue
            name = p.name
            if not (name.endswith('.json') or name.endswith('.json.gz')):
                continue
            # Skip non-snapshot auxiliary cache files such as prices.json.gz
            if name.startswith('prices.'):
                continue
            paths.append(p.resolve())
    for p in explicit_files:
        if not p.is_file():
            raise EquivalenceProofError(f'snapshot_file_missing:{p}')
        paths.append(p.resolve())
    # Deduplicate preserving deterministic order
    seen: set[Path] = set()
    unique: list[Path] = []
    for p in paths:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def _strict_float_bits(val: float) -> str:
    if not math.isfinite(val):
        raise EquivalenceProofError(f'non_finite_economic_output:{val!r}')
    return struct.pack('!d', float(val)).hex()


def extract_economic_output(plan: dict[str, Any], output_rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Extract every economic output (weights, targets, trades, signals, sealed execution).

    Deliberately excludes source-fingerprint hash metadata (`policy_identity`, `plan_id`,
    `opb.context_identity`) because those hashes change prior to registering the
    equivalence certificate; all economic decisions (weights, targets, deltas/trades,
    signals, ranks, forbidden_buys, sealed_execution, arm_inert, effective_digest) are
    captured verbatim for bit-for-bit verification.
    """
    raw_weights = plan.get('weights')
    if not isinstance(raw_weights, dict):
        raise EquivalenceProofError('plan_weights_missing')
    weights = {str(s): float(w) for s, w in sorted(raw_weights.items())}
    for sym, w in weights.items():
        _strict_float_bits(w)

    raw_targets = plan.get('targets') or {}
    targets: dict[str, Any] = {}
    trades: dict[str, Any] = {}
    for sym in sorted(raw_targets):
        t = raw_targets[sym]
        w = float(t['weight'])
        cw = float(t['current_weight'])
        dw = w - cw
        _strict_float_bits(w)
        _strict_float_bits(cw)
        _strict_float_bits(dw)
        targets[str(sym)] = {
            'weight': w,
            'current_weight': cw,
            'locked': bool(t.get('locked', False)),
            'expected_return_gross': (
                float(t['expected_return_gross']) if t.get('expected_return_gross') is not None else None
            ),
            'ehat_missing_reason': t.get('ehat_missing_reason'),
        }
        if abs(dw) > 0.0 or w > 0.0 or cw > 0.0:
            action = 'HOLD'
            if dw > 0.0:
                action = 'BUY'
            elif dw < 0.0:
                action = 'SELL'
            trades[str(sym)] = {
                'action': action,
                'current_weight': cw,
                'target_weight': w,
                'delta_weight': dw,
                'locked': bool(t.get('locked', False)),
            }

    row_signals = []
    for row in sorted(output_rows, key=lambda r: str(r.get('symbol', ''))):
        aa = row.get('alpha_allocation') or {}
        row_signals.append({
            'symbol': str(row.get('symbol', '')),
            'signal': row.get('signal'),
            'has_buy_signal': row.get('has_buy_signal'),
            'allocation_weight': float(row['allocation_weight']) if row.get('allocation_weight') is not None else None,
            'selected': aa.get('selected'),
            'allocation_rank': aa.get('allocation_rank'),
            'selection_reason': aa.get('selection_reason'),
            'expected_return': aa.get('expected_return'),
        })

    opb = plan.get('opb') or {}
    economic = {
        'weights': weights,
        'targets': targets,
        'trades': trades,
        'row_signals': row_signals,
        'forbidden_buys': list(plan.get('forbidden_buys') or []),
        'forbidden_buy_reasons': dict(plan.get('forbidden_buy_reasons') or {}),
        'sealed_execution': plan.get('sealed_execution'),
        'opb_arm': {
            'arm_id': opb.get('arm_id'),
            'arm_inert': opb.get('arm_inert'),
            'effective_digest': opb.get('effective_digest'),
            'enabled': opb.get('enabled'),
        },
        'nav_at_decision': float(plan['nav_at_decision']) if plan.get('nav_at_decision') is not None else None,
    }
    return economic


def bit_exact_diffs(
    old_val: Any,
    new_val: Any,
    path: str = '$',
    *,
    limit: int = MAX_REPORTED_DIFFS,
    out: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Recursive bit-for-bit comparison (IEEE-754 double bit equality; int != bool)."""
    if out is None:
        out = []
    if len(out) >= limit:
        return out

    # Distinguish bool from int strictly
    if type(old_val) is bool or type(new_val) is bool:
        if type(old_val) is not type(new_val) or old_val != new_val:
            out.append({'path': path, 'old': old_val, 'new': new_val})
        return out

    if isinstance(old_val, (int, float)) and isinstance(new_val, (int, float)):
        if type(old_val) is int and type(new_val) is int:
            if old_val != new_val:
                out.append({'path': path, 'old': old_val, 'new': new_val})
            return out
        # Float comparison: require both finite and identical IEEE-754 64-bit representation
        old_f, new_f = float(old_val), float(new_val)
        if not (math.isfinite(old_f) and math.isfinite(new_f)):
            out.append({'path': path, 'old': repr(old_val), 'new': repr(new_val), 'reason': 'non_finite'})
            return out
        if struct.pack('!d', old_f) != struct.pack('!d', new_f):
            out.append({'path': path, 'old': old_f, 'new': new_f, 'delta': new_f - old_f})
        return out

    if type(old_val) is not type(new_val):
        out.append({'path': path, 'old': old_val, 'new': new_val, 'reason': 'type_mismatch'})
        return out

    if isinstance(old_val, dict):
        all_keys = sorted(set(old_val.keys()) | set(new_val.keys()), key=str)
        for k in all_keys:
            if len(out) >= limit:
                break
            child_path = f'{path}.{k}'
            if k not in old_val:
                out.append({'path': child_path, 'old': '<missing>', 'new': new_val[k]})
            elif k not in new_val:
                out.append({'path': child_path, 'old': old_val[k], 'new': '<missing>'})
            else:
                bit_exact_diffs(old_val[k], new_val[k], child_path, limit=limit, out=out)
        return out

    if isinstance(old_val, list):
        if len(old_val) != len(new_val):
            out.append({'path': f'{path}.length', 'old': len(old_val), 'new': len(new_val)})
            return out
        for idx, (a, b) in enumerate(zip(old_val, new_val)):
            if len(out) >= limit:
                break
            bit_exact_diffs(a, b, f'{path}[{idx}]', limit=limit, out=out)
        return out

    if old_val != new_val:
        out.append({'path': path, 'old': old_val, 'new': new_val})
    return out


def _run_worker_in_process(
    *,
    code_root: Path,
    snapshot_paths: list[Path],
    policy_overlay: dict[str, Any] | None,
    tabpack_dir: Path | None,
    out_file: Path,
) -> None:
    """Subprocess entrypoint: load ONLY `code_root/ml-controller`, solve all dates x arms."""
    if hasattr(os, 'nice'):
        try:
            os.nice(19)
        except OSError:
            pass
    for _env_key in ('OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'VECLIB_MAXIMUM_THREADS'):
        os.environ.setdefault(_env_key, '1')
    os.environ.setdefault('GCS_BUCKET_NAME', 'stockvision-models')

    ml_ctrl = str((code_root / 'ml-controller').resolve())
    sys.path = [ml_ctrl, *[p for p in sys.path if Path(p or '.').resolve() != Path(ml_ctrl)]]

    from services import l4_distribution_runtime, l4_tabpack_weights as official_tp
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_arm_replay import ARM_SOLVE_FAILURES
    from services.l4_opb_selection import arm_policies, is_v2, risk_envelope

    if tabpack_dir is not None:
        tp_root = tabpack_dir.resolve()

        @lru_cache(maxsize=8)
        def _local_tp(_bucket: str, path: str, sha: str, size: int):
            return official_tp.decode(
                (tp_root / f'{sha}.npz').read_bytes(),
                {'path': path, 'sha256': sha, 'bytes': size},
            )

        official_tp._load = _local_tp

    results: dict[str, Any] = {'dates': {}, 'file_digests': {}}

    with warnings.catch_warnings():
        warnings.simplefilter('ignore', RuntimeWarning)
        for snap_path in snapshot_paths:
            signal_date, inputs, file_sha = load_snapshot_file(snap_path)
            if signal_date in results['dates']:
                raise EquivalenceProofError(f'duplicate_snapshot_date:{signal_date}')
            results['file_digests'][signal_date] = file_sha

            recs = inputs['recommendations']
            history = inputs['return_history']
            frozen_pol = inputs['l4Distribution']
            reward_ledger = inputs.get('opb_reward_ledger') or []

            policy = deepcopy(frozen_pol)
            if policy_overlay is not None:
                if 'l4Distribution' in policy_overlay and isinstance(policy_overlay['l4Distribution'], dict):
                    base_pol = deepcopy(policy_overlay['l4Distribution'])
                    policy = {
                        **base_pol,
                        'runtime': deepcopy(frozen_pol['runtime']),
                        'artifact': deepcopy(frozen_pol['artifact']),
                    }
                elif 'schema_version' in policy_overlay and 'arms' in policy_overlay:
                    # Direct OPB block overlay (e.g. opb-v3-release.json)
                    policy['opb'] = deepcopy(policy_overlay)
                else:
                    # Direct l4Distribution overlay without runtime/artifact
                    policy = {
                        **deepcopy(policy_overlay),
                        'runtime': deepcopy(frozen_pol['runtime']),
                        'artifact': deepcopy(frozen_pol['artifact']),
                    }

            if is_v2(policy):
                l3_id = policy['runtime']['l3_identity']
                policy['opb'] = {
                    **(policy.get('opb') or {}),
                    'approved_policy_identity': distribution_policy_identity(policy, l3_id),
                }
                account = policy['runtime']['account']
                arms = arm_policies(policy, risk_envelope(account, float(account['nav'])))
                arm_specs = [(a['id'], a['id']) for a in arms]
            else:
                arm_specs = [('fixed_policy', None)]

            day_out: dict[str, Any] = {}
            for arm_label, forced_arm in arm_specs:
                try:
                    out_rows = l4_distribution_runtime.run(
                        deepcopy(recs),
                        deepcopy(policy),
                        return_history=history,
                        reward_ledger=reward_ledger,
                        forced_arm=forced_arm,
                    )
                    plan = out_rows[0]['_l4_portfolio_plan']
                    econ = extract_economic_output(plan, out_rows)
                    day_out[arm_label] = {
                        'status': 'ok',
                        'economic': econ,
                        'economic_digest': _canonical_digest(econ),
                    }
                except ValueError as exc:
                    if forced_arm is not None and arm_label != 'base' and str(exc) in ARM_SOLVE_FAILURES:
                        day_out[arm_label] = {
                            'status': 'solve_failed',
                            'error': str(exc),
                        }
                    else:
                        raise
            results['dates'][signal_date] = day_out

    out_file.write_text(json.dumps(results, sort_keys=True), encoding='utf-8')


def _invoke_isolated_worker(
    *,
    code_root: Path,
    snapshot_paths: list[Path],
    policy_path: Path | None,
    tabpack_dir: Path | None,
    out_file: Path,
) -> dict[str, Any]:
    """Run one revision in a fresh isolated Python subprocess (nice +19, single BLAS thread)."""
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        '--worker-mode',
        '--worker-code-root',
        str(code_root),
        '--worker-out',
        str(out_file),
    ]
    for sp in snapshot_paths:
        cmd.extend(['--snapshot', str(sp)])
    if policy_path is not None:
        cmd.extend(['--policy', str(policy_path)])
    if tabpack_dir is not None:
        cmd.extend(['--tabpack-dir', str(tabpack_dir)])

    env = {
        **os.environ,
        'OPENBLAS_NUM_THREADS': '1',
        'OMP_NUM_THREADS': '1',
        'VECLIB_MAXIMUM_THREADS': '1',
        'GCS_BUCKET_NAME': os.environ.get('GCS_BUCKET_NAME', 'stockvision-models'),
    }
    res = subprocess.run(
        cmd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise EquivalenceProofError(
            f'worker_failed(code_root={code_root.name},rc={res.returncode}):'
            f'{(res.stderr or res.stdout).strip()[-600:]}'
        )
    return json.loads(out_file.read_text(encoding='utf-8'))


def build_certificate(
    *,
    policy_source_identity: dict[str, str],
    runtime_source_identity: dict[str, str],
    evidence_fixture_sha256: str,
    proof_receipt_sha256: str,
    old_commit: str | None,
    new_commit: str | None,
    dates_verified: list[str],
) -> dict[str, Any]:
    """Build and self-verify an `allocator-source-equivalence-v1` certificate."""
    cert: dict[str, Any] = {
        'schema_version': SCHEMA_VERSION,
        'scope': SCOPE,
        'evidence_fixture_sha256': evidence_fixture_sha256,
        'proof_receipt_sha256': proof_receipt_sha256,
        'old_commit': old_commit,
        'new_commit': new_commit,
        'dates_verified': sorted(dates_verified),
        'policy_source_identity': dict(sorted(policy_source_identity.items())),
        'runtime_source_identity': dict(sorted(runtime_source_identity.items())),
    }
    # Self-verify against ci/repin_static._apply_allocator_equivalence before returning!
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _apply_allocator_equivalence

    cert_bytes = (json.dumps(cert, indent=2, sort_keys=False) + '\n').encode('utf-8')
    resolved = _apply_allocator_equivalence(runtime_source_identity, cert_bytes)
    if resolved != policy_source_identity:
        raise EquivalenceProofError('certificate_self_verification_failed')
    return cert


def compare_worker_outputs(
    old_out: dict[str, Any],
    new_out: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Compare all (date, arm) outputs bit-for-bit."""
    old_dates = sorted(old_out.get('dates') or {})
    new_dates = sorted(new_out.get('dates') or {})
    if old_dates != new_dates:
        raise EquivalenceProofError(f'date_set_mismatch:old={old_dates}:new={new_dates}')

    diffs: list[dict[str, Any]] = []
    per_date_digests: dict[str, dict[str, str]] = {}
    total_arm_runs = 0
    ok_arm_runs = 0
    solve_failed_arm_runs = 0

    for dt in old_dates:
        o_arms = old_out['dates'][dt]
        n_arms = new_out['dates'][dt]
        all_arms = sorted(set(o_arms.keys()) | set(n_arms.keys()))
        per_date_digests[dt] = {}
        for arm_id in all_arms:
            total_arm_runs += 1
            if arm_id not in o_arms:
                diffs.append({'date': dt, 'arm_id': arm_id, 'path': '$', 'old': '<missing>', 'new': 'present'})
                continue
            if arm_id not in n_arms:
                diffs.append({'date': dt, 'arm_id': arm_id, 'path': '$', 'old': 'present', 'new': '<missing>'})
                continue
            o_entry, n_entry = o_arms[arm_id], n_arms[arm_id]
            if o_entry.get('status') != n_entry.get('status'):
                diffs.append({
                    'date': dt,
                    'arm_id': arm_id,
                    'path': '$.status',
                    'old': o_entry.get('status'),
                    'new': n_entry.get('status'),
                    'old_error': o_entry.get('error'),
                    'new_error': n_entry.get('error'),
                })
                continue
            if o_entry['status'] == 'solve_failed':
                solve_failed_arm_runs += 1
                if o_entry.get('error') != n_entry.get('error'):
                    diffs.append({
                        'date': dt,
                        'arm_id': arm_id,
                        'path': '$.error',
                        'old': o_entry.get('error'),
                        'new': n_entry.get('error'),
                    })
                else:
                    per_date_digests[dt][arm_id] = f"solve_failed:{o_entry.get('error')}"
                continue

            ok_arm_runs += 1
            arm_diffs = bit_exact_diffs(o_entry['economic'], n_entry['economic'], '$')
            for d in arm_diffs:
                if len(diffs) < MAX_REPORTED_DIFFS:
                    diffs.append({'date': dt, 'arm_id': arm_id, **d})
            if not arm_diffs:
                per_date_digests[dt][arm_id] = o_entry['economic_digest']

    summary = {
        'dates_count': len(old_dates),
        'total_arm_runs': total_arm_runs,
        'ok_arm_runs': ok_arm_runs,
        'solve_failed_arm_runs': solve_failed_arm_runs,
        'diff_count': len(diffs),
        'per_date_digests': per_date_digests,
    }
    return diffs, summary


def prove_equivalence(
    *,
    repo: Path,
    old_ref: str,
    new_ref: str,
    snapshot_paths: list[Path],
    policy_path: Path | None = None,
    tabpack_dir: Path | None = None,
    min_dates: int = DEFAULT_MIN_DATES,
    out_report: Path | None = None,
    write_cert: Path | None = None,
) -> dict[str, Any]:
    """Run full old-vs-new bit-exact equivalence proof and optionally emit a candidate cert."""
    if min_dates < 1:
        raise EquivalenceProofError(f'min_dates_invalid:{min_dates}')
    if len(snapshot_paths) < min_dates:
        raise EquivalenceProofError(f'insufficient_snapshots:got={len(snapshot_paths)},min={min_dates}')

    old_id = compute_source_identities(repo, old_ref)
    new_id = compute_source_identities(repo, new_ref)

    old_keys = set(old_id['runtime_source_identity'].keys())
    new_keys = set(new_id['runtime_source_identity'].keys())
    if old_keys != new_keys:
        raise EquivalenceProofError(
            f'equivalence_source_key_set_changed:'
            f'added={sorted(new_keys - old_keys)},removed={sorted(old_keys - new_keys)}'
        )

    changed_files = sorted(
        k for k in old_keys if old_id['runtime_source_identity'][k] != new_id['runtime_source_identity'][k]
    )

    temp_worktrees: list[Path] = []
    with tempfile.TemporaryDirectory(prefix='sv-alloc-equiv-') as tmp_str:
        tmp = Path(tmp_str)
        try:
            def _materialize(info: dict[str, Any], label: str) -> Path:
                if info['kind'] == 'dir':
                    return Path(info['path'])
                wt_path = tmp / f'wt-{label}'
                _git(repo, 'worktree', 'add', '--detach', str(wt_path), info['commit_sha'])
                temp_worktrees.append(wt_path)
                return wt_path

            old_dir = _materialize(old_id, 'old')
            new_dir = _materialize(new_id, 'new')

            # Sequential execution: never run two heavy solver subprocesses concurrently.
            old_out = _invoke_isolated_worker(
                code_root=old_dir,
                snapshot_paths=snapshot_paths,
                policy_path=policy_path,
                tabpack_dir=tabpack_dir,
                out_file=tmp / 'old_out.json',
            )
            new_out = _invoke_isolated_worker(
                code_root=new_dir,
                snapshot_paths=snapshot_paths,
                policy_path=policy_path,
                tabpack_dir=tabpack_dir,
                out_file=tmp / 'new_out.json',
            )
        finally:
            for wt_path in temp_worktrees:
                subprocess.run(
                    ['git', '-C', str(repo), 'worktree', 'remove', '--force', str(wt_path)],
                    capture_output=True,
                    check=False,
                )
                if wt_path.exists():
                    shutil.rmtree(wt_path, ignore_errors=True)

    diffs, comp_summary = compare_worker_outputs(old_out, new_out)
    dates_verified = sorted(old_out['dates'].keys())
    fixture_manifest = [
        {
            'date': dt,
            'file_sha256': old_out['file_digests'][dt],
            'arms': sorted(old_out['dates'][dt].keys()),
        }
        for dt in dates_verified
    ]
    evidence_fixture_sha256 = _canonical_digest(fixture_manifest)

    equivalent = (
        len(dates_verified) >= min_dates
        and comp_summary['total_arm_runs'] > 0
        and comp_summary['ok_arm_runs'] > 0
        and len(diffs) == 0
    )
    verdict = 'EQUIVALENT' if equivalent else 'NOT_EQUIVALENT'

    report: dict[str, Any] = {
        'schema_version': PROOF_SCHEMA_VERSION,
        'generated_at': datetime.now(timezone.utc).isoformat(),
        'verdict': verdict,
        'requires_claude_review': True,
        'old_ref': old_ref,
        'old_commit': old_id['commit_sha'],
        'new_ref': new_ref,
        'new_commit': new_id['commit_sha'],
        'changed_allocator_files': changed_files,
        'dates_verified': dates_verified,
        'min_dates_required': min_dates,
        'evidence_fixture_sha256': evidence_fixture_sha256,
        'fixture_manifest': fixture_manifest,
        'comparison': comp_summary,
        'diffs': diffs,
        'old_effective_policy_source_identity_digest': _canonical_digest(old_id['effective_policy_source_identity']),
        'old_runtime_source_identity_digest': _canonical_digest(old_id['runtime_source_identity']),
        'new_runtime_source_identity_digest': _canonical_digest(new_id['runtime_source_identity']),
        'certificate_written': None,
    }
    proof_receipt_sha256 = _canonical_digest(
        {k: v for k, v in report.items() if k not in ('generated_at', 'certificate_written')}
    )
    report['proof_receipt_sha256'] = proof_receipt_sha256

    if write_cert is not None:
        if not equivalent:
            if write_cert.exists():
                write_cert.unlink()
        else:
            cert = build_certificate(
                policy_source_identity=old_id['effective_policy_source_identity'],
                runtime_source_identity=new_id['runtime_source_identity'],
                evidence_fixture_sha256=evidence_fixture_sha256,
                proof_receipt_sha256=proof_receipt_sha256,
                old_commit=old_id['commit_sha'],
                new_commit=new_id['commit_sha'],
                dates_verified=dates_verified,
            )
            write_cert.parent.mkdir(parents=True, exist_ok=True)
            write_cert.write_text(json.dumps(cert, indent=2) + '\n', encoding='utf-8')
            report['certificate_written'] = str(write_cert)

    if out_report is not None:
        out_report.parent.mkdir(parents=True, exist_ok=True)
        out_report.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')

    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description='Bit-exact allocator source equivalence proof tool (board#1038)')
    p.add_argument('--repo', type=Path, default=REPO_ROOT, help='Git repository root')
    p.add_argument('--old-ref', help='Baseline git ref or worktree directory (e.g. live controller SHA)')
    p.add_argument('--new-ref', help='Candidate git ref or worktree directory (e.g. release train HEAD)')
    p.add_argument('--snapshots-dir', type=Path, default=None, help='Directory of fixed frozen snapshot .json/.json.gz files')
    p.add_argument('--snapshot', type=Path, action='append', default=[], help='Explicit fixed snapshot file (repeatable)')
    p.add_argument('--policy', type=Path, default=None, help='Optional live l4Distribution / OPB v3 overlay JSON')
    p.add_argument('--tabpack-dir', type=Path, default=None, help='Local checksum-verified TabPack weights directory')
    p.add_argument('--min-dates', type=int, default=DEFAULT_MIN_DATES, help='Minimum fixed dates required (default: 3)')
    p.add_argument('--out-report', type=Path, default=None, help='Write JSON proof receipt to this path')
    p.add_argument('--write-cert', type=Path, default=None, help='Write candidate allocator_source_equivalence.json ONLY on EQUIVALENT')
    # Internal isolated worker flags
    p.add_argument('--worker-mode', action='store_true', help=argparse.SUPPRESS)
    p.add_argument('--worker-code-root', type=Path, default=None, help=argparse.SUPPRESS)
    p.add_argument('--worker-out', type=Path, default=None, help=argparse.SUPPRESS)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.worker_mode:
        if args.worker_code_root is None or args.worker_out is None:
            raise EquivalenceProofError('worker_mode_requires_code_root_and_out')
        policy_overlay = (
            json.loads(args.policy.read_bytes().decode('utf-8')) if args.policy is not None else None
        )
        _run_worker_in_process(
            code_root=args.worker_code_root,
            snapshot_paths=list(args.snapshot),
            policy_overlay=policy_overlay,
            tabpack_dir=args.tabpack_dir,
            out_file=args.worker_out,
        )
        return 0

    if not args.old_ref or not args.new_ref:
        raise SystemExit('--old-ref and --new-ref are required')

    snapshots = discover_snapshots(args.snapshots_dir, list(args.snapshot))
    report = prove_equivalence(
        repo=args.repo,
        old_ref=args.old_ref,
        new_ref=args.new_ref,
        snapshot_paths=snapshots,
        policy_path=args.policy,
        tabpack_dir=args.tabpack_dir,
        min_dates=args.min_dates,
        out_report=args.out_report,
        write_cert=args.write_cert,
    )
    print(json.dumps({
        'verdict': report['verdict'],
        'changed_allocator_files': report['changed_allocator_files'],
        'dates_verified': report['dates_verified'],
        'total_arm_runs': report['comparison']['total_arm_runs'],
        'ok_arm_runs': report['comparison']['ok_arm_runs'],
        'diff_count': report['comparison']['diff_count'],
        'proof_receipt_sha256': report['proof_receipt_sha256'],
        'certificate_written': report['certificate_written'],
    }, indent=2))
    return 0 if report['verdict'] == 'EQUIVALENT' else 1


if __name__ == '__main__':
    raise SystemExit(main())
