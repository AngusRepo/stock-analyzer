#!/usr/bin/env python3
"""Build or append OPB v3 ten-year prior (l4-opb-prior-v1) for KV trading:config.l4Distribution.opb.prior.

Usage:
  # Build initial prior from per-arm daily series JSON (or replay ledger rows JSON):
  python3 tools/opb_prior.py build \
    --input replay_rows.json \
    --reward execution_aware_exposure_normalized_market_neutral_daily_v1 \
    --allocator-note "ten-year-2018-2026-ot5-exec-checked" \
    --equivalent-sessions 250 \
    --lag 19 \
    --out prior.json

  # Monthly prepare-opb: append matured daily diffs from the previous context into existing prior:
  python3 tools/opb_prior.py build \
    --input prev_context_matured_rows.json \
    --append existing_prior.json \
    --cutoff-date 2027-01-31 \
    --out next_prior.json

Pure local tool: never reads or writes prod KV/D1/GCS.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from copy import deepcopy
from datetime import date
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTROLLER_DIR = REPO_ROOT / 'ml-controller'
if str(CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(CONTROLLER_DIR))

from services.l4_opb_selection import (
    PRIOR_SCHEMA,
    REGRESSION_PARAMETERS,
    _intercept_statistics,
    _live_residual_std,
    validate_prior,
)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _sha256_canonical(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode('utf-8')).hexdigest()


def estimate_arm_prior(deltas: list[float], market: list[float], *, lag: int) -> dict[str, Any] | None:
    """Uniform-weight market-neutral intercept + Bartlett HAC SE + residual std for one arm's sessions."""
    if type(lag) is not int or lag < 0:
        raise ValueError('opb_prior_lag_invalid')
    if len(deltas) != len(market):
        raise ValueError('opb_prior_series_length_mismatch')
    n = len(deltas)
    if n <= lag + REGRESSION_PARAMETERS:
        return None
    d_arr = np.asarray(deltas, dtype=float)
    m_arr = np.asarray(market, dtype=float)
    if not (np.isfinite(d_arr).all() and np.isfinite(m_arr).all()):
        raise ValueError('opb_prior_series_nonfinite')
    shares = np.full(n, 1.0 / n, dtype=float)
    alpha, _, se = _intercept_statistics(d_arr, m_arr, shares, lag)
    resid_std = _live_residual_std(d_arr, m_arr, shares)
    se_val = float(se)
    if not math.isfinite(se_val) or se_val <= 0:
        return None
    entry: dict[str, Any] = {
        'mean': float(alpha),
        'standard_error': se_val,
        'sessions': int(n),
    }
    if math.isfinite(resid_std) and resid_std > 0:
        entry['residual_std'] = float(resid_std)
    return entry


def series_from_ledger_rows(
    rows: list[dict[str, Any]],
    *,
    reward: str,
    cutoff_date: str | None = None,
) -> dict[str, tuple[list[float], list[float], list[str]]]:
    """Aggregate matured complete replay ledger rows into per-arm (deltas, market, known_dates)."""
    if cutoff_date is not None:
        date.fromisoformat(cutoff_date)
    by_arm_session: dict[str, dict[str, list[tuple[float, float]]]] = defaultdict(lambda: defaultdict(list))
    for row in rows:
        if row.get('status') != 'complete':
            continue
        row_reward = row.get('reward_semantic')
        if row_reward is not None and row_reward != reward:
            continue
        known = row.get('known_date')
        arm_digest = row.get('arm_digest')
        if not isinstance(known, str) or not isinstance(arm_digest, str):
            raise ValueError('opb_prior_ledger_row_invalid')
        date.fromisoformat(known)
        if cutoff_date is not None and known > cutoff_date:
            continue
        delta = float(row['delta'])
        mp = float(row['market_piece'])
        if not (math.isfinite(delta) and math.isfinite(mp)):
            raise ValueError('opb_prior_ledger_row_nonfinite')
        by_arm_session[arm_digest][known].append((delta, mp))
    series: dict[str, tuple[list[float], list[float], list[str]]] = {}
    for arm_digest, by_session in sorted(by_arm_session.items()):
        ordered_dates = sorted(by_session)
        deltas = [sum(p[0] for p in by_session[d]) / len(by_session[d]) for d in ordered_dates]
        market = [sum(p[1] for p in by_session[d]) / len(by_session[d]) for d in ordered_dates]
        series[arm_digest] = (deltas, market, ordered_dates)
    return series


def parse_series_input(raw: Any, *, reward: str, cutoff_date: str | None = None) -> dict[str, tuple[list[float], list[float], list[str]]]:
    """Accept either a list of ledger rows OR `{arms: {<digest>: {deltas, market, dates?}}}`."""
    if isinstance(raw, list):
        return series_from_ledger_rows(raw, reward=reward, cutoff_date=cutoff_date)
    if isinstance(raw, dict) and isinstance(raw.get('arms'), dict):
        out: dict[str, tuple[list[float], list[float], list[str]]] = {}
        for arm_digest, payload in sorted(raw['arms'].items()):
            deltas = [float(x) for x in payload['deltas']]
            market = [float(x) for x in payload['market']]
            dates = list(payload.get('dates') or [str(i) for i in range(len(deltas))])
            if cutoff_date is not None and payload.get('dates'):
                filtered = [(d, m, dt) for d, m, dt in zip(deltas, market, dates, strict=True) if dt <= cutoff_date]
                deltas = [x[0] for x in filtered]
                market = [x[1] for x in filtered]
                dates = [x[2] for x in filtered]
            out[arm_digest] = (deltas, market, dates)
        return out
    raise ValueError('opb_prior_input_format_invalid')


def build_prior(
    *,
    arm_series: dict[str, tuple[list[float], list[float], list[str]]],
    reward: str,
    allocator_note: str,
    equivalent_sessions: int,
    lag: int = 4,
    base_digest: str | None = None,
) -> dict[str, Any]:
    """Build a new validated l4-opb-prior-v1 payload from per-arm daily series."""
    arms_out: dict[str, dict[str, Any]] = {}
    evidence_input: dict[str, Any] = {'mode': 'build', 'reward': reward, 'lag': lag, 'arms': {}}
    for arm_digest, (deltas, market, dates) in sorted(arm_series.items()):
        if base_digest is not None and arm_digest == base_digest:
            continue
        est = estimate_arm_prior(deltas, market, lag=lag)
        if est is None:
            continue
        arms_out[arm_digest] = est
        evidence_input['arms'][arm_digest] = {
            'sessions': len(deltas),
            'first_date': dates[0] if dates else None,
            'last_date': dates[-1] if dates else None,
            'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market}),
        }
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': _sha256_canonical({'evidence': evidence_input, 'arms': arms_out}),
        'reward': reward,
        'allocator_note': allocator_note,
        'equivalent_sessions': int(equivalent_sessions),
        'arms': arms_out,
    }
    return validate_prior(prior)


def append_to_prior(
    existing_prior: dict[str, Any],
    *,
    new_arm_series: dict[str, tuple[list[float], list[float], list[str]]],
    lag: int = 4,
    allocator_note: str | None = None,
    equivalent_sessions: int | None = None,
    base_digest: str | None = None,
) -> dict[str, Any]:
    """Precision-weight merge newly matured previous-context sessions into an existing prior.

    Recomputes `evidence_sha256` deterministically from the prior's previous `evidence_sha256`
    and the newly appended series checksums. Arms without sufficient new sessions keep their
    existing prior unchanged (never drops or degrades them).
    """
    prev = validate_prior(existing_prior)
    merged_arms: dict[str, dict[str, Any]] = deepcopy(prev['arms'])
    appended_meta: dict[str, Any] = {}
    for arm_digest, (deltas, market, dates) in sorted(new_arm_series.items()):
        if base_digest is not None and arm_digest == base_digest:
            continue
        est = estimate_arm_prior(deltas, market, lag=lag)
        if est is None:
            continue
        appended_meta[arm_digest] = {
            'sessions': len(deltas),
            'first_date': dates[0] if dates else None,
            'last_date': dates[-1] if dates else None,
            'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market}),
        }
        old = merged_arms.get(arm_digest)
        if old is None:
            merged_arms[arm_digest] = est
            continue
        w0 = 1.0 / (float(old['standard_error']) ** 2)
        w1 = 1.0 / (float(est['standard_error']) ** 2)
        n0 = int(old['sessions'])
        n1 = int(est['sessions'])
        combined: dict[str, Any] = {
            'mean': float((float(old['mean']) * w0 + float(est['mean']) * w1) / (w0 + w1)),
            'standard_error': float(1.0 / math.sqrt(w0 + w1)),
            'sessions': n0 + n1,
        }
        rs0 = old.get('residual_std')
        rs1 = est.get('residual_std')
        if rs0 is not None and rs1 is not None:
            combined['residual_std'] = float(math.sqrt((n0 * float(rs0) ** 2 + n1 * float(rs1) ** 2) / (n0 + n1)))
        elif rs1 is not None:
            combined['residual_std'] = float(rs1)
        elif rs0 is not None:
            combined['residual_std'] = float(rs0)
        merged_arms[arm_digest] = combined

    evidence_payload = {
        'mode': 'append',
        'previous_evidence_sha256': prev['evidence_sha256'],
        'reward': prev['reward'],
        'lag': lag,
        'appended': appended_meta,
        'arms': merged_arms,
    }
    next_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': _sha256_canonical(evidence_payload),
        'reward': prev['reward'],
        'allocator_note': allocator_note if allocator_note is not None else prev['allocator_note'],
        'equivalent_sessions': int(equivalent_sessions) if equivalent_sessions is not None else int(prev['equivalent_sessions']),
        'arms': merged_arms,
    }
    return validate_prior(next_prior)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Build or append OPB v3 prior (l4-opb-prior-v1).')
    sub = parser.add_subparsers(dest='command', required=True)
    p_build = sub.add_parser('build', help='Build a new prior or append matured sessions to an existing one.')
    p_build.add_argument('--input', required=True, help='JSON file of ledger rows or {arms: {digest: {deltas, market}}}')
    p_build.add_argument('--append', default=None, help='Existing l4-opb-prior-v1 JSON to append matured diffs into')
    p_build.add_argument('--reward', default=None, help='Reward semantic (required unless --append is given)')
    p_build.add_argument('--allocator-note', default=None, help='Allocator/run provenance note (required unless --append)')
    p_build.add_argument('--equivalent-sessions', type=int, default=None, help='Effective session cap for prior s0')
    p_build.add_argument('--lag', type=int, default=4, help='Bartlett HAC lag sessions (default 4)')
    p_build.add_argument('--cutoff-date', default=None, help='Optional YYYY-MM-DD max known_date filter')
    p_build.add_argument('--base-digest', default=None, help='Optional base arm definition_digest to exclude')
    p_build.add_argument('--out', default=None, help='Write output JSON to this path (stdout if omitted)')
    args = parser.parse_args(argv)

    raw_input = json.loads(Path(args.input).read_text(encoding='utf-8'))
    if args.append:
        existing = json.loads(Path(args.append).read_text(encoding='utf-8'))
        existing = validate_prior(existing)
        if args.reward is not None and args.reward != existing['reward']:
            raise ValueError('opb_prior_append_reward_mismatch')
        reward = existing['reward']
        series = parse_series_input(raw_input, reward=reward, cutoff_date=args.cutoff_date)
        result = append_to_prior(
            existing,
            new_arm_series=series,
            lag=args.lag,
            allocator_note=args.allocator_note,
            equivalent_sessions=args.equivalent_sessions,
            base_digest=args.base_digest,
        )
    else:
        if not args.reward or not args.allocator_note or args.equivalent_sessions is None:
            parser.error('build without --append requires --reward, --allocator-note, and --equivalent-sessions')
        series = parse_series_input(raw_input, reward=args.reward, cutoff_date=args.cutoff_date)
        result = build_prior(
            arm_series=series,
            reward=args.reward,
            allocator_note=args.allocator_note,
            equivalent_sessions=args.equivalent_sessions,
            lag=args.lag,
            base_digest=args.base_digest,
        )

    text = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + '\n'
    if args.out:
        Path(args.out).write_text(text, encoding='utf-8')
    else:
        sys.stdout.write(text)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
