#!/usr/bin/env python3
"""Build or append OPB v3 ten-year prior (l4-opb-prior-v1) for KV trading:config.l4Distribution.opb.prior.

SPEC §4.1 + §8 #1-#3 + §11 #2-#4 / CR r1 F5 / CR r3 F1:
- Reuses live `_v3_series` filters (thin-exposure exclusion, identical-to-base delta=0,
  reward/schema contract, duplicate/conflict checks), enforces a single `context_identity`,
  and explicitly excludes `cutover_warm_start` rows.
- Requires `min_exposure_ratio` from `--policy` (or explicit `--min-exposure-ratio`; NO default 0.5).
- Records required `arm_reference_exposure_cap` (in `(0, 1]`, from `--policy` or explicit
  `--arm-reference-exposure-cap`) in the prior payload and verifies it on `--append`.
- Requires `reward` field in `{arms: ...}` ten-year JSON inputs.
- Requires `--cutoff-date` (YYYY-MM-DD) and records `evidence_through` (the latest
  included `known_date` <= cutoff_date) in the prior payload.
- `--append` rejects any overlapping, duplicate, or non-increasing dates (`min_date <= existing.evidence_through`)
  and fails closed if any arm has insufficient new sessions (never silently drops short-day arms while
  advancing `evidence_through`), or if an arm is identical to base across the entire segment
  (all diffs == 0, reported distinctly as `opb_prior_append_arm_identical_to_base_zero_diff`).
- Minimum new trading days per arm before running `--append` is `lag + 3` (`lag + REGRESSION_PARAMETERS + 1`):
  - `execution_aware_exposure_normalized_market_neutral_daily_v1` (H = 20 -> lag = 19): **>= 22 trading days**
    per arm. Because a single calendar month often has only 18-21 trading days, wait until at least 22 matured
    trading days have accumulated before running `--append` (un-appended days remain counted live without loss).
  - `exposure_normalized_market_neutral_daily_v1` (H = 5 -> lag = 4): **>= 7 trading days** per arm.
- Emits exact canonical evidence bytes to `--evidence-out` whose sha256 equals `evidence_sha256`
  and whose top-level `arms`, `evidence_through`, `reward`, `arm_reference_exposure_cap`,
  `equivalent_sessions`, and `live_bleed_guard_k` match the prior for `tools/activate_l4_policy.py prepare-opb --prior-evidence`.
- Requires `--live-bleed-guard-k` in `(0, 10]` on initial `build` (SPEC §15 suggested value: 2.5;
  zero hardcoded runtime default; preserved on `--append`).
- Applies the shared overlap-aware SE floor (`overlap_floored_live_se`, SPEC §13 #1/#2) with equal
  weights and `H = holding_window`, plus the session-share floor
  `new_se >= old_se * sqrt(old_sessions / new_sessions)` on `--append` so short appended windows
  never outweigh their session share.
- Derives Bartlett HAC `lag` strictly from the reward's holding window (NO default 4):
  - `exposure_normalized_market_neutral_daily_v1`: H = 5 -> lag = 4
  - `execution_aware_exposure_normalized_market_neutral_daily_v1`: H = exit_window (e.g. 20) -> lag = H - 1 (19)
  Always reports the derived `hac_lag`, `holding_window`, and `min_sessions_per_arm`.

Usage:
  # Build initial prior from per-arm daily series JSON (or replay ledger rows JSON):
  python3 tools/opb_prior.py build \
    --input replay_rows.json \
    --policy opb_policy.json \
    --allocator-note "ten-year-2018-2026-ot5-exec-checked" \
    --equivalent-sessions 250 \
    --exit-window 20 \
    --cutoff-date 2026-04-26 \
    --out prior.json \
    --evidence-out prior-evidence.json

  # Periodic prepare-opb (once >= 22 matured trading days have accumulated for H=20 exec-aware):
  # append matured daily diffs from the previous context into existing prior:
  python3 tools/opb_prior.py build \
    --input prev_context_matured_rows.json \
    --policy opb_policy.json \
    --append existing_prior.json \
    --cutoff-date 2027-01-31 \
    --out next_prior.json \
    --evidence-out next-prior-evidence.json

Pure local tool: never reads or writes prod KV/D1/GCS.
"""
from __future__ import annotations

import argparse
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

from services.l4_distribution import digest
from services.l4_opb_selection import (
    HORIZON_SESSIONS,
    LIVE_BLEED_GUARD_K_MAX,
    MAX_EXIT_WINDOW,
    PRIOR_SCHEMA,
    REGRESSION_PARAMETERS,
    REWARD_EXECUTION_AWARE,
    REWARD_EXPOSURE_NORMALIZED,
    ROW_CUTOVER_WARM_START,
    _intercept_statistics,
    _live_residual_std,
    _v3_series,
    overlap_floored_live_se,
    validate_prior,
)

BASE_DEFINITION_DIGEST = digest({})


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _sha256_canonical(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode('utf-8')).hexdigest()


def _validate_arm_reference_exposure_cap(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 < value <= 1:
        raise ValueError('opb_prior_arm_reference_exposure_cap_invalid')
    return float(value)


def _validate_live_bleed_guard_k(value: Any) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or not 0 < value <= LIVE_BLEED_GUARD_K_MAX):
        raise ValueError('opb_prior_live_bleed_guard_k_invalid')
    return float(value)


def _extract_policy_opb(raw_policy: Any) -> dict[str, Any]:
    """Extract the OPB v3 config dict from a trading:config, l4Distribution, or bare opb JSON."""
    if not isinstance(raw_policy, dict):
        raise ValueError('opb_prior_policy_invalid')
    if isinstance(raw_policy.get('l4Distribution'), dict) and isinstance(raw_policy['l4Distribution'].get('opb'), dict):
        return raw_policy['l4Distribution']['opb']
    if isinstance(raw_policy.get('opb'), dict):
        return raw_policy['opb']
    return raw_policy


def _validate_iso_date(value: Any, *, err: str) -> str:
    if not isinstance(value, str) or len(value) != 10:
        raise ValueError(err)
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError(err)
    except ValueError:
        raise ValueError(err) from None
    return value


def _validate_strictly_increasing_dates(dates: list[str], *, cutoff_date: str | None = None) -> list[str]:
    cleaned = [_validate_iso_date(d, err='opb_prior_date_invalid') for d in dates]
    for i in range(1, len(cleaned)):
        if cleaned[i] <= cleaned[i - 1]:
            raise ValueError('opb_prior_dates_not_strictly_increasing')
    if cutoff_date is not None:
        _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
        if any(d > cutoff_date for d in cleaned):
            raise ValueError('opb_prior_date_after_cutoff')
    return cleaned


def derive_hac_lag(*, reward: str, exit_window: int | None = None) -> tuple[int, int]:
    """Derive `(hac_lag, holding_window)` strictly from the reward semantic & holding window (SPEC §8 #3).

    Never falls back to a hardcoded default lag:
    - exposure-normalized v1: holding_window = HORIZON_SESSIONS (5), lag = 4.
    - execution-aware v1: requires `exit_window` in [1, MAX_EXIT_WINDOW], lag = exit_window - 1.
    """
    if reward == REWARD_EXPOSURE_NORMALIZED:
        if exit_window is not None and (type(exit_window) is not int or exit_window != HORIZON_SESSIONS):
            raise ValueError('opb_prior_exit_window_invalid_for_reward')
        return HORIZON_SESSIONS - 1, HORIZON_SESSIONS
    if reward == REWARD_EXECUTION_AWARE:
        if exit_window is None:
            raise ValueError('opb_prior_exit_window_required')
        if type(exit_window) is not int or not 1 <= exit_window <= MAX_EXIT_WINDOW:
            raise ValueError('opb_prior_exit_window_invalid')
        return exit_window - 1, exit_window
    raise ValueError('opb_prior_reward_unknown')


def estimate_arm_prior(
    deltas: list[float],
    market: list[float],
    *,
    lag: int,
    overlap_sessions: int = 1,
) -> dict[str, Any] | None:
    """Uniform-weight market-neutral intercept + overlap-floored Bartlett HAC SE + residual std."""
    if type(lag) is not int or lag < 0:
        raise ValueError('opb_prior_lag_invalid')
    if type(overlap_sessions) is not int or overlap_sessions < 1:
        raise ValueError('opb_prior_overlap_sessions_invalid')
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
    se_val = overlap_floored_live_se(se_val, resid_std, shares, overlap_sessions)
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
    cutoff_date: str,
    min_exposure_ratio: float,
    context: str | None = None,
    include_inert_counterfactual: bool = False,
    base_digest: str | None = None,
    after_date: str | None = None,
) -> tuple[dict[str, tuple[list[float], list[float], list[str]]], dict[str, Any]]:
    """Aggregate matured complete replay ledger rows via live `_v3_series` filters (SPEC §8 #1-#3).

    Enforces:
    - Mandatory `cutoff_date` (YYYY-MM-DD); rows with `known_date > cutoff_date` are excluded.
    - Single `context_identity` across input rows (rejects mixed contexts fail-closed).
    - Explicit exclusion of `cutover_warm_start` rows (never enters prior).
    - Identical thin-exposure (`min_exposure_ratio`), identical-to-base (`delta=0`),
      reward/schema contract, duplicate, and market-conflict checks as live `_v3_series`.
    - When `after_date` is provided (`--append`), rejects any kept non-warm row with `known_date <= after_date`.
    Returns `(arm_series, meta)` where `meta` carries `context_identity`, `max_exit_window`, and `rows_counted`.
    """
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    if after_date is not None:
        _validate_iso_date(after_date, err='opb_prior_after_date_invalid')
    if isinstance(min_exposure_ratio, bool) or not isinstance(min_exposure_ratio, (int, float)) or not 0 < min_exposure_ratio <= 1:
        raise ValueError('opb_prior_min_exposure_ratio_invalid')

    contexts = {r.get('context_identity') for r in rows if isinstance(r, dict) and r.get('context_identity') is not None}
    if context is not None:
        target_ctx = str(context)
        if contexts - {target_ctx}:
            raise ValueError('opb_prior_multiple_contexts')
    else:
        if not contexts:
            raise ValueError('opb_prior_context_missing')
        if len(contexts) > 1:
            raise ValueError('opb_prior_multiple_contexts')
        target_ctx = next(iter(contexts))

    base_d = base_digest if base_digest is not None else BASE_DEFINITION_DIGEST
    # Filter to rows known on/before cutoff_date and explicitly exclude warm-start rows before
    # handing to `_v3_series` (so future rows after cutoff_date do not trip `_v3_series`'s
    # `known <= signal_date` contract check, while every row <= cutoff_date is strictly validated).
    filtered_rows: list[dict[str, Any]] = []
    warm_excluded = 0
    all_digests: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('opb_prior_ledger_row_invalid')
        if row.get('context_identity') != target_ctx or row.get('status') != 'complete':
            continue
        if row.get('row_kind') == ROW_CUTOVER_WARM_START:
            warm_excluded += 1
            continue
        known = _validate_iso_date(row.get('known_date'), err='opb_prior_ledger_row_invalid')
        if known > cutoff_date:
            continue
        if after_date is not None and known <= after_date:
            raise ValueError('opb_prior_append_date_overlap')
        arm_d = row.get('arm_digest')
        if not isinstance(arm_d, str) or not arm_d:
            raise ValueError('opb_prior_ledger_row_invalid')
        all_digests.add(arm_d)
        filtered_rows.append(row)

    arms = [{'id': 'base' if d == base_d else d, 'definition_digest': d} for d in sorted(all_digests)]
    if base_d not in all_digests:
        arms.insert(0, {'id': 'base', 'definition_digest': base_d})

    cfg = {
        'reward': reward,
        'min_exposure_ratio': float(min_exposure_ratio),
        'inert_counterfactual': {'enabled': bool(include_inert_counterfactual)},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
    }
    raw_series, _, counted = _v3_series(cfg, arms, filtered_rows, context=target_ctx, signal_date=cutoff_date)
    id_to_digest = {a['id']: a['definition_digest'] for a in arms}
    out: dict[str, tuple[list[float], list[float], list[str]]] = {}
    for arm_id, (deltas, market, dates, _flags) in sorted(raw_series.items()):
        arm_d = id_to_digest[arm_id]
        if arm_d == base_d or not dates:
            continue
        _validate_strictly_increasing_dates(dates, cutoff_date=cutoff_date)
        out[arm_d] = (deltas, market, dates)
    meta = {
        'context_identity': target_ctx,
        'warm_start_rows_excluded': warm_excluded,
        'max_exit_window': counted.get('max_exit_window'),
        'rows_counted': counted,
    }
    return out, meta


def parse_series_input(
    raw: Any,
    *,
    reward: str,
    cutoff_date: str,
    context: str | None = None,
    min_exposure_ratio: float | None = None,
    arm_reference_exposure_cap: float | None = None,
    include_inert_counterfactual: bool = False,
    base_digest: str | None = None,
    after_date: str | None = None,
) -> tuple[dict[str, tuple[list[float], list[float], list[str]]], dict[str, Any]]:
    """Accept either a list of ledger rows OR `{reward, arms: {<digest>: {deltas, market, dates}}}`."""
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    if after_date is not None:
        _validate_iso_date(after_date, err='opb_prior_after_date_invalid')
    if isinstance(raw, list):
        if min_exposure_ratio is None:
            raise ValueError('opb_prior_min_exposure_ratio_required')
        return series_from_ledger_rows(
            raw,
            reward=reward,
            cutoff_date=cutoff_date,
            context=context,
            min_exposure_ratio=min_exposure_ratio,
            include_inert_counterfactual=include_inert_counterfactual,
            base_digest=base_digest,
            after_date=after_date,
        )
    if isinstance(raw, dict) and isinstance(raw.get('arms'), dict):
        raw_reward = raw.get('reward')
        if not isinstance(raw_reward, str) or not raw_reward.strip():
            raise ValueError('opb_prior_input_reward_required')
        if raw_reward != reward:
            raise ValueError('opb_prior_input_reward_mismatch')
        raw_eref = None
        if 'arm_reference_exposure_cap' in raw:
            raw_eref = _validate_arm_reference_exposure_cap(raw['arm_reference_exposure_cap'])
            if arm_reference_exposure_cap is not None and raw_eref != float(arm_reference_exposure_cap):
                raise ValueError('opb_prior_input_arm_reference_exposure_cap_mismatch')
        out: dict[str, tuple[list[float], list[float], list[str]]] = {}
        for arm_digest, payload in sorted(raw['arms'].items()):
            if not isinstance(payload, dict):
                raise ValueError('opb_prior_input_format_invalid')
            raw_dates = payload.get('dates')
            if not isinstance(raw_dates, list) or not raw_dates:
                raise ValueError('opb_prior_dates_required')
            deltas = [float(x) for x in payload['deltas']]
            market = [float(x) for x in payload['market']]
            if not (len(deltas) == len(market) == len(raw_dates)):
                raise ValueError('opb_prior_series_length_mismatch')
            dates = _validate_strictly_increasing_dates(list(raw_dates))
            filtered = [(d, m, dt) for d, m, dt in zip(deltas, market, dates, strict=True) if dt <= cutoff_date]
            if after_date is not None and any(dt <= after_date for _, _, dt in filtered):
                raise ValueError('opb_prior_append_date_overlap')
            if filtered:
                out[arm_digest] = ([x[0] for x in filtered], [x[1] for x in filtered], [x[2] for x in filtered])
        meta = {
            'context_identity': raw.get('context_identity'),
            'warm_start_rows_excluded': 0,
            'max_exit_window': raw.get('exit_window'),
            'arm_reference_exposure_cap': raw_eref,
            'rows_counted': None,
        }
        return out, meta
    raise ValueError('opb_prior_input_format_invalid')


def build_prior(
    *,
    arm_series: dict[str, tuple[list[float], list[float], list[str]]],
    reward: str,
    arm_reference_exposure_cap: float,
    allocator_note: str,
    equivalent_sessions: int,
    live_bleed_guard_k: float,
    cutoff_date: str,
    lag: int | None = None,
    exit_window: int | None = None,
    base_digest: str | None = None,
    return_evidence: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], bytes]:
    """Build a new validated l4-opb-prior-v1 payload from per-arm daily series."""
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    eref = _validate_arm_reference_exposure_cap(arm_reference_exposure_cap)
    if type(equivalent_sessions) is not int or not 1 <= equivalent_sessions <= 10_000:
        raise ValueError('opb_prior_equivalent_sessions_invalid')
    guard_k = _validate_live_bleed_guard_k(live_bleed_guard_k)
    derived_lag, holding_window = derive_hac_lag(reward=reward, exit_window=exit_window)
    if lag is not None and lag != derived_lag:
        raise ValueError('opb_prior_lag_mismatch_holding_window')
    use_lag = derived_lag
    min_sessions = use_lag + REGRESSION_PARAMETERS + 1
    arms_out: dict[str, dict[str, Any]] = {}
    short_arms: list[str] = []
    zero_diff_arms: list[str] = []
    zero_se_arms: list[str] = []
    evidence_input: dict[str, Any] = {
        'mode': 'build',
        'reward': reward,
        'arm_reference_exposure_cap': eref,
        'equivalent_sessions': equivalent_sessions,
        'live_bleed_guard_k': guard_k,
        'lag': use_lag,
        'cutoff_date': cutoff_date,
        'arms': {},
    }
    latest_date: str | None = None
    for arm_digest, (deltas, market, dates) in sorted(arm_series.items()):
        if base_digest is not None and arm_digest == base_digest:
            continue
        clean_dates = _validate_strictly_increasing_dates(dates, cutoff_date=cutoff_date)
        if not clean_dates:
            continue
        est = estimate_arm_prior(deltas, market, lag=use_lag, overlap_sessions=holding_window)
        if est is None:
            if len(deltas) < min_sessions:
                short_arms.append(f'{arm_digest}(n={len(deltas)},min_sessions={min_sessions})')
            elif all(float(d) == 0.0 for d in deltas):
                zero_diff_arms.append(f'{arm_digest}(n={len(deltas)},all_zero_deltas)')
            else:
                zero_se_arms.append(f'{arm_digest}(n={len(deltas)},non_positive_hac_se)')
            continue
        arms_out[arm_digest] = est
        if clean_dates and (latest_date is None or clean_dates[-1] > latest_date):
            latest_date = clean_dates[-1]
        evidence_input['arms'][arm_digest] = {
            'sessions': len(deltas),
            'first_date': clean_dates[0],
            'last_date': clean_dates[-1],
            'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market, 'dates': clean_dates}),
        }
    if short_arms:
        raise ValueError('opb_prior_build_insufficient_arm_sessions:' + ','.join(short_arms))
    if zero_diff_arms:
        raise ValueError('opb_prior_build_arm_identical_to_base_zero_diff:' + ','.join(zero_diff_arms))
    if zero_se_arms:
        raise ValueError('opb_prior_build_arm_zero_se:' + ','.join(zero_se_arms))
    if latest_date is None:
        raise ValueError('opb_prior_no_evidence')
    evidence_payload = {
        'evidence': evidence_input,
        'evidence_through': latest_date,
        'reward': reward,
        'arm_reference_exposure_cap': eref,
        'equivalent_sessions': equivalent_sessions,
        'live_bleed_guard_k': guard_k,
        'arms': arms_out,
    }
    evidence_bytes = _canonical_json(evidence_payload).encode('utf-8')
    prior = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': hashlib.sha256(evidence_bytes).hexdigest(),
        'evidence_through': latest_date,
        'reward': reward,
        'arm_reference_exposure_cap': eref,
        'allocator_note': allocator_note,
        'equivalent_sessions': equivalent_sessions,
        'live_bleed_guard_k': guard_k,
        'arms': arms_out,
    })
    return (prior, evidence_bytes) if return_evidence else prior


def append_to_prior(
    existing_prior: dict[str, Any],
    *,
    new_arm_series: dict[str, tuple[list[float], list[float], list[str]]],
    cutoff_date: str,
    arm_reference_exposure_cap: float | None = None,
    lag: int | None = None,
    exit_window: int | None = None,
    allocator_note: str | None = None,
    equivalent_sessions: int | None = None,
    live_bleed_guard_k: float | None = None,
    base_digest: str | None = None,
    return_evidence: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], bytes]:
    """Precision-weight merge newly matured previous-context sessions into an existing prior.

    SPEC §8 #1-#3 + §11 #2-#3:
    - Every new session date must be strictly after `existing_prior['evidence_through']`
      and <= `cutoff_date`; overlapping, duplicate, or non-increasing dates fail closed.
    - Verifies `arm_reference_exposure_cap` matches the existing prior when provided.
    - Fails closed if any arm has non-empty new sessions that cannot be estimated (too few
      days or zero SE), preventing short-day arm evidence from being silently dropped when
      `evidence_through` advances.
    - Recomputes `evidence_sha256` and advances `evidence_through`.
    - Derives `lag` strictly from the holding window (never defaults to 4).
    - Rejects an empty append (no arms with sufficient new sessions) so repeated runs fail closed.
    """
    prev = validate_prior(existing_prior)
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    prev_eref = float(prev['arm_reference_exposure_cap'])
    if arm_reference_exposure_cap is not None:
        req_eref = _validate_arm_reference_exposure_cap(arm_reference_exposure_cap)
        if req_eref != prev_eref:
            raise ValueError('opb_prior_append_arm_reference_exposure_cap_mismatch')
    prev_through = prev['evidence_through']
    if cutoff_date <= prev_through:
        raise ValueError('opb_prior_append_cutoff_not_after_evidence_through')
    derived_lag, holding_window = derive_hac_lag(reward=prev['reward'], exit_window=exit_window)
    if lag is not None and lag != derived_lag:
        raise ValueError('opb_prior_lag_mismatch_holding_window')
    use_lag = derived_lag
    min_sessions = use_lag + REGRESSION_PARAMETERS + 1
    eff_eq_sessions = prev['equivalent_sessions'] if equivalent_sessions is None else equivalent_sessions
    if type(eff_eq_sessions) is not int or not 1 <= eff_eq_sessions <= 10_000:
        raise ValueError('opb_prior_equivalent_sessions_invalid')
    eff_guard_k = (_validate_live_bleed_guard_k(prev['live_bleed_guard_k'])
                   if live_bleed_guard_k is None else _validate_live_bleed_guard_k(live_bleed_guard_k))

    merged_arms: dict[str, dict[str, Any]] = deepcopy(prev['arms'])
    appended_meta: dict[str, Any] = {}
    short_arms: list[str] = []
    zero_diff_arms: list[str] = []
    zero_se_arms: list[str] = []
    latest_date: str | None = None
    for arm_digest, (deltas, market, dates) in sorted(new_arm_series.items()):
        if base_digest is not None and arm_digest == base_digest:
            continue
        clean_dates = _validate_strictly_increasing_dates(dates, cutoff_date=cutoff_date)
        if not clean_dates:
            continue
        if clean_dates[0] <= prev_through:
            raise ValueError('opb_prior_append_date_overlap')
        est = estimate_arm_prior(deltas, market, lag=use_lag, overlap_sessions=holding_window)
        if est is None:
            if len(deltas) < min_sessions:
                short_arms.append(f'{arm_digest}(n={len(deltas)},min_sessions={min_sessions})')
            elif all(float(d) == 0.0 for d in deltas):
                zero_diff_arms.append(f'{arm_digest}(n={len(deltas)},all_zero_deltas)')
            else:
                zero_se_arms.append(f'{arm_digest}(n={len(deltas)},non_positive_hac_se)')
            continue
        if latest_date is None or clean_dates[-1] > latest_date:
            latest_date = clean_dates[-1]
        appended_meta[arm_digest] = {
            'sessions': len(deltas),
            'first_date': clean_dates[0],
            'last_date': clean_dates[-1],
            'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market, 'dates': clean_dates}),
        }
        old = merged_arms.get(arm_digest)
        if old is None:
            merged_arms[arm_digest] = est
            continue
        old_se = float(old['standard_error'])
        n0 = int(old['sessions'])
        n1 = int(est['sessions'])
        # SPEC §13 #2: est['standard_error'] already has the F1 overlap-aware SE floor (equal weights,
        # H=holding_window); add the second session-share floor so w1 / (w0 + w1) <= n1 / (n0 + n1).
        new_se = max(float(est['standard_error']), old_se * math.sqrt(float(n0) / float(n1)))
        w0 = 1.0 / (old_se ** 2)
        w1 = 1.0 / (new_se ** 2)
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

    if short_arms:
        raise ValueError('opb_prior_append_insufficient_arm_sessions:' + ','.join(short_arms))
    if zero_diff_arms:
        raise ValueError('opb_prior_append_arm_identical_to_base_zero_diff:' + ','.join(zero_diff_arms))
    if zero_se_arms:
        raise ValueError('opb_prior_append_arm_zero_se:' + ','.join(zero_se_arms))
    if not appended_meta or latest_date is None:
        raise ValueError('opb_prior_append_empty')

    evidence_payload = {
        'mode': 'append',
        'previous_evidence_sha256': prev['evidence_sha256'],
        'previous_evidence_through': prev_through,
        'evidence_through': latest_date,
        'cutoff_date': cutoff_date,
        'reward': prev['reward'],
        'arm_reference_exposure_cap': prev_eref,
        'equivalent_sessions': eff_eq_sessions,
        'live_bleed_guard_k': eff_guard_k,
        'lag': use_lag,
        'appended': appended_meta,
        'arms': merged_arms,
    }
    evidence_bytes = _canonical_json(evidence_payload).encode('utf-8')
    next_prior = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': hashlib.sha256(evidence_bytes).hexdigest(),
        'evidence_through': latest_date,
        'reward': prev['reward'],
        'arm_reference_exposure_cap': prev_eref,
        'allocator_note': allocator_note if allocator_note is not None else prev['allocator_note'],
        'equivalent_sessions': eff_eq_sessions,
        'live_bleed_guard_k': eff_guard_k,
        'arms': merged_arms,
    })
    return (next_prior, evidence_bytes) if return_evidence else next_prior


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Build or append OPB v3 prior (l4-opb-prior-v1).')
    sub = parser.add_subparsers(dest='command', required=True)
    p_build = sub.add_parser('build', help='Build a new prior or append matured sessions to an existing one.')
    p_build.add_argument('--input', required=True, help='JSON file of ledger rows or {reward, arms: {digest: {deltas, market, dates}}}')
    p_build.add_argument('--policy', default=None, help='OPB v3 policy JSON (trading:config, l4Distribution, or opb block) providing min_exposure_ratio, arm_reference_exposure_cap, and reward')
    p_build.add_argument('--append', default=None, help='Existing l4-opb-prior-v1 JSON to append matured diffs into (wait until >= lag+3 trading days per arm, e.g. >= 22 trading days for H=20 exec-aware)')
    p_build.add_argument('--reward', default=None, help='Reward semantic (required unless --append or --policy provides it)')
    p_build.add_argument('--arm-reference-exposure-cap', type=float, default=None, help='Reference exposure cap E_ref in (0, 1] (required unless --append or --policy provides it)')
    p_build.add_argument('--allocator-note', default=None, help='Allocator/run provenance note (required unless --append)')
    p_build.add_argument('--equivalent-sessions', type=int, default=None, help='Effective session cap for prior s0')
    p_build.add_argument('--live-bleed-guard-k', type=float, default=None, help='Required live-bleed guard multiplier k in (0, 10] (SPEC §15 suggested value: 2.5; inherited on --append)')
    p_build.add_argument('--cutoff-date', required=True, help='Required YYYY-MM-DD max known_date filter')
    p_build.add_argument('--exit-window', type=int, default=None, help='Holding window H (inferred from exec-aware ledger rows if present; 5 for exposure-normalized)')
    p_build.add_argument('--lag', type=int, default=None, help='Optional explicit Bartlett HAC lag (must match derived holding_window - 1)')
    p_build.add_argument('--context', default=None, help='Optional single context_identity assertion for ledger rows')
    p_build.add_argument('--min-exposure-ratio', type=float, default=None, help='Thin-exposure filter ratio matching live _v3_series (read from --policy or required for ledger rows; NO default)')
    p_build.add_argument('--include-inert-counterfactual', action='store_true', help='Admit counterfactual_inert rows matching live inert_counterfactual.enabled')
    p_build.add_argument('--base-digest', default=None, help='Optional base arm definition_digest to exclude (defaults to digest({}))')
    p_build.add_argument('--out', default=None, help='Write output prior JSON to this path (stdout if omitted)')
    p_build.add_argument('--evidence-out', default=None, help='Write canonical evidence JSON bytes (sha256 == evidence_sha256) for prepare-opb --prior-evidence')
    p_build.add_argument('--report-out', default=None, help='Optional path to write build/append report JSON (includes derived_hac_lag)')
    args = parser.parse_args(argv)

    eff_reward: str | None = args.reward
    eff_eref: float | None = (_validate_arm_reference_exposure_cap(args.arm_reference_exposure_cap)
                              if args.arm_reference_exposure_cap is not None else None)
    eff_min_exposure: float | None = args.min_exposure_ratio
    if args.policy:
        pol_opb = _extract_policy_opb(json.loads(Path(args.policy).read_text(encoding='utf-8')))
        pol_min = pol_opb.get('min_exposure_ratio')
        if isinstance(pol_min, bool) or not isinstance(pol_min, (int, float)) or not math.isfinite(pol_min) or not 0 < pol_min <= 1:
            raise ValueError('opb_prior_policy_min_exposure_ratio_invalid')
        if eff_min_exposure is not None and float(eff_min_exposure) != float(pol_min):
            raise ValueError('opb_prior_min_exposure_ratio_policy_mismatch')
        eff_min_exposure = float(pol_min)
        if 'arm_reference_exposure_cap' not in pol_opb or pol_opb['arm_reference_exposure_cap'] is None:
            raise ValueError('opb_prior_policy_arm_reference_exposure_cap_missing')
        pol_eref = _validate_arm_reference_exposure_cap(pol_opb['arm_reference_exposure_cap'])
        if eff_eref is not None and eff_eref != pol_eref:
            raise ValueError('opb_prior_arm_reference_exposure_cap_policy_mismatch')
        eff_eref = pol_eref
        pol_reward = pol_opb.get('reward')
        if pol_reward is not None:
            if eff_reward is not None and eff_reward != pol_reward:
                raise ValueError('opb_prior_reward_policy_mismatch')
            eff_reward = str(pol_reward)

    raw_input = json.loads(Path(args.input).read_text(encoding='utf-8'))
    if args.append:
        existing = validate_prior(json.loads(Path(args.append).read_text(encoding='utf-8')))
        if eff_reward is not None and eff_reward != existing['reward']:
            raise ValueError('opb_prior_append_reward_mismatch')
        reward = existing['reward']
        if eff_eref is not None and eff_eref != float(existing['arm_reference_exposure_cap']):
            raise ValueError('opb_prior_append_arm_reference_exposure_cap_mismatch')
        series, meta = parse_series_input(
            raw_input, reward=reward, cutoff_date=args.cutoff_date, context=args.context,
            min_exposure_ratio=eff_min_exposure,
            arm_reference_exposure_cap=eff_eref if eff_eref is not None else float(existing['arm_reference_exposure_cap']),
            include_inert_counterfactual=args.include_inert_counterfactual,
            base_digest=args.base_digest, after_date=existing['evidence_through'],
        )
        eff_exit_window = args.exit_window if args.exit_window is not None else meta.get('max_exit_window')
        if eff_exit_window is not None and meta.get('max_exit_window') is not None and meta['max_exit_window'] > eff_exit_window:
            raise ValueError('opb_prior_exit_window_below_ledger_max')
        derived_lag, holding_window = derive_hac_lag(reward=reward, exit_window=eff_exit_window)
        result, evidence_bytes = append_to_prior(
            existing,
            new_arm_series=series,
            cutoff_date=args.cutoff_date,
            arm_reference_exposure_cap=eff_eref,
            lag=args.lag,
            exit_window=eff_exit_window,
            allocator_note=args.allocator_note,
            equivalent_sessions=args.equivalent_sessions,
            live_bleed_guard_k=args.live_bleed_guard_k,
            base_digest=args.base_digest,
            return_evidence=True,
        )
        mode = 'append'
    else:
        if (not eff_reward or eff_eref is None or not args.allocator_note
                or args.equivalent_sessions is None or args.live_bleed_guard_k is None):
            parser.error(
                'build without --append requires --reward (or --policy), --arm-reference-exposure-cap (or --policy), '
                '--allocator-note, --equivalent-sessions, and --live-bleed-guard-k'
            )
        reward = eff_reward
        series, meta = parse_series_input(
            raw_input, reward=reward, cutoff_date=args.cutoff_date, context=args.context,
            min_exposure_ratio=eff_min_exposure,
            arm_reference_exposure_cap=eff_eref,
            include_inert_counterfactual=args.include_inert_counterfactual,
            base_digest=args.base_digest,
        )
        eff_exit_window = args.exit_window if args.exit_window is not None else meta.get('max_exit_window')
        if eff_exit_window is not None and meta.get('max_exit_window') is not None and meta['max_exit_window'] > eff_exit_window:
            raise ValueError('opb_prior_exit_window_below_ledger_max')
        derived_lag, holding_window = derive_hac_lag(reward=reward, exit_window=eff_exit_window)
        result, evidence_bytes = build_prior(
            arm_series=series,
            reward=reward,
            arm_reference_exposure_cap=eff_eref,
            allocator_note=args.allocator_note,
            equivalent_sessions=args.equivalent_sessions,
            live_bleed_guard_k=args.live_bleed_guard_k,
            cutoff_date=args.cutoff_date,
            lag=args.lag,
            exit_window=eff_exit_window,
            base_digest=args.base_digest,
            return_evidence=True,
        )
        mode = 'build'

    if args.evidence_out:
        Path(args.evidence_out).write_bytes(evidence_bytes)

    report = {
        'mode': mode,
        'reward': reward,
        'arm_reference_exposure_cap': result['arm_reference_exposure_cap'],
        'equivalent_sessions': result['equivalent_sessions'],
        'live_bleed_guard_k': result['live_bleed_guard_k'],
        'min_exposure_ratio': eff_min_exposure,
        'holding_window': holding_window,
        'derived_hac_lag': derived_lag,
        'min_sessions_per_arm': derived_lag + REGRESSION_PARAMETERS + 1,
        'cutoff_date': args.cutoff_date,
        'evidence_through': result['evidence_through'],
        'evidence_sha256': result['evidence_sha256'],
        'arms': sorted(result['arms']),
        'context_identity': meta.get('context_identity'),
        'warm_start_rows_excluded': meta.get('warm_start_rows_excluded', 0),
    }
    if args.report_out:
        Path(args.report_out).write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + '\n', encoding='utf-8')

    text = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + '\n'
    if args.out:
        Path(args.out).write_text(text, encoding='utf-8')
        sys.stdout.write(json.dumps(report, ensure_ascii=False, sort_keys=True) + '\n')
    else:
        sys.stdout.write(text)
        sys.stderr.write(json.dumps(report, ensure_ascii=False, sort_keys=True) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
