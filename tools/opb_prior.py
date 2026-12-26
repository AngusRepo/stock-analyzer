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
- Applies the shared overlap-aware SE floor (`overlap_floored_live_se`, SPEC §13 #1/#2) by default
  (`--se-method overlap_floor`) with equal weights and `H = holding_window`, plus the session-share floor
  `new_se >= old_se * sqrt(old_sessions / new_sessions)` on `--append` so short appended windows
  never outweigh their session share.
- Opt-in non-overlapping prior SE methods (SPEC §20 + §20.1 #6, explicit only; `--append` and live
  daily new-data floor are NEVER relaxed):
  - `--se-method account_daily_bootstrap`: `max(HAC(lag), circular_block_bootstrap(L=22, B=5000, seed=870))`,
    no overlap floor; requires non-overlapping `return_basis="account_daily"` input (rejects overlapping data).
  - `--se-method execution_blocks`: 40 equal-weight disjoint execution blocks `std(block_means, ddof=1) / sqrt(40)`,
    no overlap floor.
  - `--se-method account_and_execution_blocks`: combines account-version `account_daily_bootstrap` SE with
    execution-version 40-block SE (`--execution-blocks`), taking `mean` and `residual_std` from execution
    blocks and `standard_error = max(account_se, exec_se)` with no overlap floor.
- Records `se_method` and `se_method_params` in canonical evidence bytes (`--evidence-out`) and report
  (`--report-out`), verified against prereg by `tools/activate_l4_policy.py prepare-opb`.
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
    --append-evidence existing_prior_evidence.json \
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

SE_METHOD_OVERLAP_FLOOR = 'overlap_floor'
SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP = 'account_daily_bootstrap'
SE_METHOD_EXECUTION_BLOCKS = 'execution_blocks'
SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS = 'account_and_execution_blocks'
PRIOR_SE_METHODS = frozenset({
    SE_METHOD_OVERLAP_FLOOR,
    SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
    SE_METHOD_EXECUTION_BLOCKS,
    SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
})
DEFAULT_BOOTSTRAP_BLOCK_LENGTH = 22
DEFAULT_BOOTSTRAP_REPLICATES = 5000
DEFAULT_BOOTSTRAP_SEED = 870
DEFAULT_EXECUTION_BLOCK_COUNT = 40
RETURN_BASIS_ACCOUNT_DAILY = 'account_daily'
RETURN_BASIS_EXECUTION_BLOCKS = 'execution_blocks'
RETURN_BASIS_SIGNAL_DAY_OVERLAPPING = 'signal_day_overlapping'


def _validate_se_method(se_method: Any) -> str:
    if not isinstance(se_method, str) or se_method not in PRIOR_SE_METHODS:
        raise ValueError('opb_prior_se_method_invalid')
    return se_method


def _validate_bootstrap_params(*, block_length: Any, replicates: Any, seed: Any) -> tuple[int, int, int]:
    if type(block_length) is not int or block_length < 1:
        raise ValueError('opb_prior_bootstrap_block_length_invalid')
    if type(replicates) is not int or replicates < 2:
        raise ValueError('opb_prior_bootstrap_replicates_invalid')
    if type(seed) is not int or seed < 0:
        raise ValueError('opb_prior_bootstrap_seed_invalid')
    return block_length, replicates, seed


def _validate_execution_block_count(block_count: Any) -> int:
    if type(block_count) is not int or block_count < 2:
        raise ValueError('opb_prior_execution_block_count_invalid')
    return block_count


def draw_circular_block_starts(
    n_calendar: int,
    *,
    block_length: int = DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
    replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
) -> np.ndarray:
    """Draw deterministic circular block start indices using `np.random.default_rng(seed)` (prereg §tests.bootstrap)."""
    if type(n_calendar) is not int or n_calendar < 1:
        raise ValueError('opb_prior_calendar_empty')
    block_length, replicates, seed = _validate_bootstrap_params(
        block_length=block_length, replicates=replicates, seed=seed,
    )
    n_blocks = (n_calendar + block_length - 1) // block_length
    rng = np.random.default_rng(seed)
    return rng.integers(0, n_calendar, size=(replicates, n_blocks))


_draw_circular_block_starts = draw_circular_block_starts


def _build_calendar_receipt(calendar_dates: list[str]) -> dict[str, Any]:
    """Build canonical calendar provenance summary for evidence and report receipts (CR r11 F3)."""
    return {
        'day_count': len(calendar_dates),
        'start_date': calendar_dates[0],
        'end_date': calendar_dates[-1],
        'sha256': _sha256_canonical(calendar_dates),
    }


def _extract_append_base_provenance(
    existing_prior: dict[str, Any],
    existing_evidence_bytes: bytes,
) -> dict[str, Any]:
    """Verify existing prior evidence bytes and extract original build SE provenance (CR r11 F2 #1)."""
    if not isinstance(existing_evidence_bytes, (bytes, bytearray)) or not existing_evidence_bytes:
        raise ValueError('opb_prior_append_evidence_sha256_mismatch')
    actual_sha = hashlib.sha256(existing_evidence_bytes).hexdigest()
    if actual_sha != existing_prior['evidence_sha256']:
        raise ValueError('opb_prior_append_evidence_sha256_mismatch')

    def _no_dup_pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        keys = [k for k, _ in items]
        if len(keys) != len(set(keys)):
            raise ValueError('opb_prior_append_evidence_invalid')
        return dict(items)

    def _no_nonfinite(name: str) -> Any:
        raise ValueError('opb_prior_append_evidence_invalid')

    try:
        prev_ev = json.loads(
            bytes(existing_evidence_bytes).decode('utf-8'),
            object_pairs_hook=_no_dup_pairs,
            parse_constant=_no_nonfinite,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError('opb_prior_append_evidence_invalid') from exc
    if not isinstance(prev_ev, dict):
        raise ValueError('opb_prior_append_evidence_invalid')

    nested_ev = prev_ev.get('evidence') if isinstance(prev_ev.get('evidence'), dict) else {}
    prev_mode = prev_ev.get('mode') or nested_ev.get('mode')
    if prev_mode == 'build':
        base_se_method = prev_ev.get('se_method')
        base_se_params = prev_ev.get('se_method_params')
        if (not isinstance(base_se_method, str) or base_se_method not in PRIOR_SE_METHODS
                or not isinstance(base_se_params, dict)):
            raise ValueError('opb_prior_append_evidence_invalid')
        if 'se_method' in nested_ev and nested_ev['se_method'] != base_se_method:
            raise ValueError('opb_prior_append_evidence_invalid')
        if 'se_method_params' in nested_ev and nested_ev['se_method_params'] != base_se_params:
            raise ValueError('opb_prior_append_evidence_invalid')
        out: dict[str, Any] = {
            'base_se_method': base_se_method,
            'base_se_method_params': deepcopy(base_se_params),
            'base_evidence_sha256': existing_prior['evidence_sha256'],
        }
        if 'calendar' in prev_ev:
            if not isinstance(prev_ev['calendar'], dict):
                raise ValueError('opb_prior_append_evidence_invalid')
            if 'calendar' in nested_ev and nested_ev['calendar'] != prev_ev['calendar']:
                raise ValueError('opb_prior_append_evidence_invalid')
            out['base_calendar'] = deepcopy(prev_ev['calendar'])
        return out
    if prev_mode == 'append':
        base_se_method = prev_ev.get('base_se_method')
        base_se_params = prev_ev.get('base_se_method_params')
        base_sha = prev_ev.get('base_evidence_sha256')
        if (not isinstance(base_se_method, str) or base_se_method not in PRIOR_SE_METHODS
                or not isinstance(base_se_params, dict)
                or not isinstance(base_sha, str) or len(base_sha) != 64):
            raise ValueError('opb_prior_append_evidence_missing_base_se_method')
        out = {
            'base_se_method': base_se_method,
            'base_se_method_params': deepcopy(base_se_params),
            'base_evidence_sha256': base_sha,
        }
        if 'base_calendar' in prev_ev:
            if not isinstance(prev_ev['base_calendar'], dict):
                raise ValueError('opb_prior_append_evidence_invalid')
            out['base_calendar'] = deepcopy(prev_ev['base_calendar'])
        return out
    raise ValueError('opb_prior_append_evidence_invalid')


def circular_block_bootstrap_intercepts(
    deltas: list[float],
    market: list[float],
    dates: list[str],
    *,
    calendar_dates: list[str],
    block_length: int = DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
    replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
    _starts: np.ndarray | None = None,
    arm_id: str | None = None,
) -> np.ndarray:
    """Return the 1D array of circular-block-bootstrapped market-neutral OLS intercepts `alpha*`.

    SPEC §20 + CR r11 F3 / Suggestion #1 / Suggestion #2 (`prereg/opb_ten_year_870.json` §tests.bootstrap):
    - Requires explicit `calendar_dates` (the full trading calendar) and `dates`; NEVER falls back
      to arm dates or concatenates across excised missing days.
    - Draws circular blocks of length `block_length` (default 22 trading days) on `calendar_dates`
      using `np.random.default_rng(seed)` (default seed 870, 5,000 replicates).
    - Excluded `(arm, date)` entries on the calendar are treated as missing in every replicate.
    - Recomputes the equal-weight OLS intercept of `d_t` on `[1, market_t]` per replicate and
      returns the `replicates`-length float64 array `alpha*` (shared by Card #871, #970, and #872).
    """
    block_length, replicates, seed = _validate_bootstrap_params(
        block_length=block_length, replicates=replicates, seed=seed,
    )
    if calendar_dates is None or not isinstance(calendar_dates, (list, tuple)) or not calendar_dates:
        raise ValueError('opb_prior_calendar_dates_required')
    if len(deltas) != len(market):
        raise ValueError('opb_prior_series_length_mismatch')
    n = len(deltas)
    if dates is None or len(dates) != n:
        raise ValueError('opb_prior_dates_required')
    arm_suffix = f':{arm_id}' if arm_id else ''
    if n < REGRESSION_PARAMETERS + 1:
        raise ValueError('opb_prior_bootstrap_insufficient_valid_days' + arm_suffix)
    if any(isinstance(x, bool) for x in deltas) or any(isinstance(x, bool) for x in market):
        raise ValueError('opb_prior_series_nonfinite')
    d_arr = np.asarray(deltas, dtype=float)
    m_arr = np.asarray(market, dtype=float)
    if not (np.isfinite(d_arr).all() and np.isfinite(m_arr).all()):
        raise ValueError('opb_prior_series_nonfinite')

    clean_cal = _validate_strictly_increasing_dates(list(calendar_dates))
    clean_dates = _validate_strictly_increasing_dates(list(dates))
    pos_map = {dt: idx for idx, dt in enumerate(clean_cal)}
    t_len = len(clean_cal)
    valid_mask = np.zeros(t_len, dtype=bool)
    d_cal = np.zeros(t_len, dtype=float)
    m_cal = np.zeros(t_len, dtype=float)
    for i, dt in enumerate(clean_dates):
        pos = pos_map.get(dt)
        if pos is None:
            raise ValueError('opb_prior_arm_date_not_in_calendar')
        valid_mask[pos] = True
        d_cal[pos] = d_arr[i]
        m_cal[pos] = m_arr[i]

    starts = (
        _starts if _starts is not None
        else draw_circular_block_starts(t_len, block_length=block_length, replicates=replicates, seed=seed)
    )
    if starts.shape[0] != replicates:
        raise ValueError('opb_prior_bootstrap_replicates_invalid')

    offsets = np.arange(block_length, dtype=np.int64)
    alpha_star = np.empty(replicates, dtype=float)
    chunk_size = 250
    for lo in range(0, replicates, chunk_size):
        hi = min(replicates, lo + chunk_size)
        block_starts = starts[lo:hi]
        idx = (block_starts[:, :, None] + offsets[None, None, :]) % t_len
        idx = idx.reshape(hi - lo, -1)[:, :t_len]
        w = valid_mask[idx].astype(float)
        sw = w.sum(axis=-1)
        if (sw < 1.0).any():
            raise ValueError('opb_prior_bootstrap_insufficient_valid_days' + arm_suffix)
        d_b = d_cal[idx]
        m_b = m_cal[idx]
        sw_col = sw[:, None]
        mx = (w * m_b).sum(axis=-1, keepdims=True) / sw_col
        my = (w * d_b).sum(axis=-1, keepdims=True) / sw_col
        dx = m_b - mx
        sxx = (w * dx * dx).sum(axis=-1, keepdims=True)
        slope = np.where(
            sxx > 0.0,
            (w * dx * (d_b - my)).sum(axis=-1, keepdims=True) / np.where(sxx > 0.0, sxx, 1.0),
            0.0,
        )
        alpha_star[lo:hi] = (my - slope * mx)[:, 0]

    if not np.isfinite(alpha_star).all():
        raise ValueError('opb_prior_series_nonfinite')
    return alpha_star


def circular_block_bootstrap_intercept_se(
    deltas: list[float],
    market: list[float],
    dates: list[str],
    *,
    calendar_dates: list[str],
    block_length: int = DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
    replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
    _starts: np.ndarray | None = None,
    arm_id: str | None = None,
) -> float:
    """Circular block bootstrap SE (`std(alpha*, ddof=1)`) via `circular_block_bootstrap_intercepts`."""
    alpha_star = circular_block_bootstrap_intercepts(
        deltas,
        market,
        dates,
        calendar_dates=calendar_dates,
        block_length=block_length,
        replicates=replicates,
        seed=seed,
        _starts=_starts,
        arm_id=arm_id,
    )
    return float(np.std(alpha_star, ddof=1))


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
    se_method: str = SE_METHOD_OVERLAP_FLOOR,
    dates: list[str] | None = None,
    calendar_dates: list[str] | None = None,
    bootstrap_block_length: int = DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
    bootstrap_replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    bootstrap_seed: int = DEFAULT_BOOTSTRAP_SEED,
    _bootstrap_starts: np.ndarray | None = None,
    arm_id: str | None = None,
    return_breakdown: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], dict[str, Any]] | None:
    """Uniform-weight market-neutral intercept + prior SE + residual std.

    Supported `se_method` values here:
    - `overlap_floor` (default): `overlap_floored_live_se(hac_se, resid_std, shares, overlap_sessions)`.
    - `account_daily_bootstrap` (SPEC §20 + CR r11 F3): `max(hac_se, circular_block_bootstrap_se)`
      with NO overlap floor; requires explicit full `calendar_dates` and `dates`.
    """
    method = _validate_se_method(se_method)
    if method not in (SE_METHOD_OVERLAP_FLOOR, SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP):
        raise ValueError('opb_prior_se_method_invalid')
    if method == SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP:
        if calendar_dates is None or not isinstance(calendar_dates, (list, tuple)) or not calendar_dates:
            raise ValueError('opb_prior_calendar_dates_required')
        if dates is None or len(dates) != len(deltas):
            raise ValueError('opb_prior_dates_required')
    if type(lag) is not int or lag < 0:
        raise ValueError('opb_prior_lag_invalid')
    if type(overlap_sessions) is not int or overlap_sessions < 1:
        raise ValueError('opb_prior_overlap_sessions_invalid')
    if len(deltas) != len(market):
        raise ValueError('opb_prior_series_length_mismatch')
    n = len(deltas)
    if n <= lag + REGRESSION_PARAMETERS:
        return None
    if any(isinstance(x, bool) for x in deltas) or any(isinstance(x, bool) for x in market):
        raise ValueError('opb_prior_series_nonfinite')
    d_arr = np.asarray(deltas, dtype=float)
    m_arr = np.asarray(market, dtype=float)
    if not (np.isfinite(d_arr).all() and np.isfinite(m_arr).all()):
        raise ValueError('opb_prior_series_nonfinite')
    shares = np.full(n, 1.0 / n, dtype=float)
    alpha, _, se = _intercept_statistics(d_arr, m_arr, shares, lag)
    resid_std = _live_residual_std(d_arr, m_arr, shares)
    hac_se = float(se)
    if not math.isfinite(hac_se) or hac_se <= 0:
        return None
    if not math.isfinite(resid_std) or resid_std <= 0:
        return None
    if method == SE_METHOD_OVERLAP_FLOOR:
        se_val = overlap_floored_live_se(hac_se, resid_std, shares, overlap_sessions)
        breakdown: dict[str, Any] = {
            'se_method': method,
            'hac_se': hac_se,
            'overlap_floored_se': float(se_val),
        }
    else:
        assert dates is not None and calendar_dates is not None
        boot_se = circular_block_bootstrap_intercept_se(
            deltas,
            market,
            dates,
            calendar_dates=list(calendar_dates),
            block_length=bootstrap_block_length,
            replicates=bootstrap_replicates,
            seed=bootstrap_seed,
            _starts=_bootstrap_starts,
            arm_id=arm_id,
        )
        if not math.isfinite(boot_se) or boot_se <= 0:
            return None
        se_val = max(hac_se, boot_se)
        breakdown = {
            'se_method': method,
            'hac_se': hac_se,
            'bootstrap_se': boot_se,
            'account_se': float(se_val),
            'selected_account_se_source': 'bootstrap' if boot_se > hac_se else 'hac',
        }
    if not math.isfinite(se_val) or se_val <= 0:
        return None
    est = {
        'mean': float(alpha),
        'standard_error': float(se_val),
        'sessions': int(n),
        'residual_std': float(resid_std),
    }
    return (est, breakdown) if return_breakdown else est


def _validate_execution_blocks_for_arm(
    blocks: Any,
    *,
    expected_block_count: int = DEFAULT_EXECUTION_BLOCK_COUNT,
    cutoff_date: str | None = None,
) -> list[dict[str, Any]]:
    """Validate and deterministically sort one arm's disjoint execution blocks."""
    expected_block_count = _validate_execution_block_count(expected_block_count)
    if not isinstance(blocks, list):
        raise ValueError('opb_prior_execution_blocks_invalid')
    if len(blocks) != expected_block_count:
        raise ValueError(
            f'opb_prior_execution_block_count_mismatch:got={len(blocks)},expected={expected_block_count}'
        )
    if cutoff_date is not None:
        _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')

    cleaned: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for blk in blocks:
        if not isinstance(blk, dict):
            raise ValueError('opb_prior_execution_blocks_invalid')
        bid = blk.get('block_id')
        if not isinstance(bid, str) or not bid.strip():
            raise ValueError('opb_prior_execution_block_id_invalid')
        if bid in seen_ids:
            raise ValueError('opb_prior_execution_block_duplicate_id')
        seen_ids.add(bid)

        raw_deltas = blk.get('deltas')
        raw_market = blk.get('market')
        raw_dates = blk.get('dates')
        if not isinstance(raw_deltas, list) or not raw_deltas:
            raise ValueError('opb_prior_execution_block_empty')
        if not isinstance(raw_market, list) or not isinstance(raw_dates, list):
            raise ValueError('opb_prior_execution_blocks_invalid')
        if not (len(raw_deltas) == len(raw_market) == len(raw_dates)):
            raise ValueError('opb_prior_series_length_mismatch')
        if any(isinstance(x, bool) for x in raw_deltas) or any(isinstance(x, bool) for x in raw_market):
            raise ValueError('opb_prior_series_nonfinite')
        try:
            d_list = [float(x) for x in raw_deltas]
            m_list = [float(x) for x in raw_market]
        except (TypeError, ValueError):
            raise ValueError('opb_prior_series_nonfinite') from None
        if not (all(math.isfinite(x) for x in d_list) and all(math.isfinite(x) for x in m_list)):
            raise ValueError('opb_prior_series_nonfinite')
        clean_dates = _validate_strictly_increasing_dates(list(raw_dates), cutoff_date=cutoff_date)
        cleaned.append({
            'block_id': bid,
            'deltas': d_list,
            'market': m_list,
            'dates': clean_dates,
        })

    cleaned.sort(key=lambda b: (b['dates'][0], b['block_id']))
    for i in range(1, len(cleaned)):
        if cleaned[i]['dates'][0] <= cleaned[i - 1]['dates'][-1]:
            raise ValueError('opb_prior_execution_blocks_overlap')
    return cleaned


def estimate_execution_block_prior(
    blocks: list[dict[str, Any]],
    *,
    expected_block_count: int = DEFAULT_EXECUTION_BLOCK_COUNT,
    cutoff_date: str | None = None,
    return_breakdown: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], dict[str, Any]] | None:
    """SPEC §20.1 #6 + CR r11 F1 / prereg `bridge_to_live` execution-version 40-block prior estimator.

    - Each block `b in 1..K` (default `K = 40`) is weighted equally (`1/K`), regardless of small
      per-block session count differences (`shares` gives each day in block `b` weight `1 / (K * len(deltas_b))`).
    - `mean = mn_alpha`, the equal-block-weight market-neutral OLS intercept of `d_t` on `[1, market_t]`
      (matching `reward.market_neutral`, account-version prior, and live `merge_prior_and_live`; CR r11 F1).
      Raw `mean(block_means)` is preserved in receipt metadata as `execution_raw_mean`.
    - `block_means[b] = mean(deltas_b)`
    - `standard_error = std(block_means, ddof=1) / sqrt(K)` — NO overlap floor!
    - `residual_std = _live_residual_std(all_deltas, all_market, shares)`.
    """
    cleaned = _validate_execution_blocks_for_arm(
        blocks, expected_block_count=expected_block_count, cutoff_date=cutoff_date,
    )
    k = len(cleaned)
    block_means = np.asarray([float(np.mean(np.asarray(b['deltas'], dtype=float))) for b in cleaned], dtype=float)
    all_deltas = np.concatenate([np.asarray(b['deltas'], dtype=float) for b in cleaned])
    all_market = np.concatenate([np.asarray(b['market'], dtype=float) for b in cleaned])
    shares = np.concatenate([
        np.full(len(b['deltas']), 1.0 / (float(k) * float(len(b['deltas']))), dtype=float)
        for b in cleaned
    ])
    if not (np.isfinite(block_means).all() and np.isfinite(all_deltas).all() and np.isfinite(all_market).all()):
        raise ValueError('opb_prior_series_nonfinite')

    exec_raw_mean = float(np.mean(block_means))
    exec_se = float(np.std(block_means, ddof=1) / math.sqrt(float(k)))
    resid_std = _live_residual_std(all_deltas, all_market, shares)
    mn_alpha, _, _ = _intercept_statistics(all_deltas, all_market, shares, 0)
    mn_alpha_val = float(mn_alpha)
    if not math.isfinite(mn_alpha_val) or not math.isfinite(exec_raw_mean) or not math.isfinite(exec_se) or exec_se <= 0:
        return None
    if not math.isfinite(resid_std) or resid_std <= 0:
        return None

    est = {
        'mean': mn_alpha_val,
        'standard_error': exec_se,
        'sessions': int(all_deltas.size),
        'residual_std': float(resid_std),
    }
    breakdown = {
        'se_method': SE_METHOD_EXECUTION_BLOCKS,
        'execution_mean': mn_alpha_val,
        'execution_raw_mean': exec_raw_mean,
        'execution_market_neutral_mean': mn_alpha_val,
        'execution_se': exec_se,
        'execution_residual_std': float(resid_std),
        'execution_block_count': int(k),
        'execution_sessions': int(all_deltas.size),
        'first_date': cleaned[0]['dates'][0],
        'last_date': cleaned[-1]['dates'][-1],
        'execution_blocks_sha256': _sha256_canonical(cleaned),
    }
    return (est, breakdown) if return_breakdown else est


def parse_execution_blocks_input(
    raw: Any,
    *,
    reward: str,
    cutoff_date: str,
    arm_reference_exposure_cap: float | None = None,
    expected_block_count: int = DEFAULT_EXECUTION_BLOCK_COUNT,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Parse `{reward, return_basis: "execution_blocks", arms: {<digest>: {blocks: [...]}}}`."""
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    expected_block_count = _validate_execution_block_count(expected_block_count)
    if not isinstance(raw, dict) or not isinstance(raw.get('arms'), dict):
        raise ValueError('opb_prior_execution_blocks_invalid')
    if raw.get('overlapping') is True:
        raise ValueError('opb_prior_overlapping_data_forbidden_for_se_method')
    raw_basis = raw.get('return_basis')
    if raw_basis != RETURN_BASIS_EXECUTION_BLOCKS:
        raise ValueError('opb_prior_execution_blocks_return_basis_invalid')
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

    out: dict[str, list[dict[str, Any]]] = {}
    for arm_digest, payload in sorted(raw['arms'].items()):
        if not isinstance(payload, dict) or 'blocks' not in payload:
            raise ValueError('opb_prior_execution_blocks_invalid')
        out[arm_digest] = _validate_execution_blocks_for_arm(
            payload['blocks'],
            expected_block_count=expected_block_count,
            cutoff_date=cutoff_date,
        )
    if not out:
        raise ValueError('opb_prior_no_evidence')
    meta = {
        'return_basis': RETURN_BASIS_EXECUTION_BLOCKS,
        'max_exit_window': raw.get('exit_window'),
        'arm_reference_exposure_cap': raw_eref,
        'execution_block_count': expected_block_count,
    }
    return out, meta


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
        'input_kind': 'ledger_rows',
        'return_basis': RETURN_BASIS_SIGNAL_DAY_OVERLAPPING,
        'overlapping': True,
        'calendar_dates': None,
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
        raw_calendar = raw.get('calendar_dates')
        clean_calendar: list[str] | None = None
        if raw_calendar is not None:
            if not isinstance(raw_calendar, list) or not raw_calendar:
                raise ValueError('opb_prior_calendar_invalid')
            clean_calendar = [
                dt for dt in _validate_strictly_increasing_dates(list(raw_calendar))
                if dt <= cutoff_date
            ]
            if not clean_calendar:
                raise ValueError('opb_prior_calendar_empty')
        meta = {
            'context_identity': raw.get('context_identity'),
            'warm_start_rows_excluded': 0,
            'max_exit_window': raw.get('exit_window'),
            'arm_reference_exposure_cap': raw_eref,
            'rows_counted': None,
            'input_kind': 'arms_series',
            'return_basis': raw.get('return_basis'),
            'overlapping': bool(raw.get('overlapping', False)),
            'calendar_dates': clean_calendar,
        }
        return out, meta
    raise ValueError('opb_prior_input_format_invalid')


def build_prior(
    *,
    arm_series: dict[str, tuple[list[float], list[float], list[str]]] | None = None,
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
    se_method: str = SE_METHOD_OVERLAP_FLOOR,
    return_basis: str | None = None,
    overlapping: bool = False,
    calendar_dates: list[str] | None = None,
    bootstrap_block_length: int = DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
    bootstrap_replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    bootstrap_seed: int = DEFAULT_BOOTSTRAP_SEED,
    execution_blocks: dict[str, list[dict[str, Any]]] | None = None,
    execution_block_count: int = DEFAULT_EXECUTION_BLOCK_COUNT,
) -> dict[str, Any] | tuple[dict[str, Any], bytes]:
    """Build a new validated l4-opb-prior-v1 payload from per-arm daily series and/or execution blocks."""
    _validate_iso_date(cutoff_date, err='opb_prior_cutoff_date_invalid')
    eref = _validate_arm_reference_exposure_cap(arm_reference_exposure_cap)
    if type(equivalent_sessions) is not int or not 1 <= equivalent_sessions <= 10_000:
        raise ValueError('opb_prior_equivalent_sessions_invalid')
    guard_k = _validate_live_bleed_guard_k(live_bleed_guard_k)
    method = _validate_se_method(se_method)

    # Guard non-overlapping / execution-block prerequisites fail-closed (SPEC §20 + §20.1 #6 + CR r11 F3).
    if method in (SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP, SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS):
        if overlapping or return_basis != RETURN_BASIS_ACCOUNT_DAILY:
            raise ValueError('opb_prior_overlapping_data_forbidden_for_se_method')
        if calendar_dates is None or not isinstance(calendar_dates, (list, tuple)) or not calendar_dates:
            raise ValueError('opb_prior_calendar_dates_required')
        bootstrap_block_length, bootstrap_replicates, bootstrap_seed = _validate_bootstrap_params(
            block_length=bootstrap_block_length,
            replicates=bootstrap_replicates,
            seed=bootstrap_seed,
        )
    if method in (SE_METHOD_OVERLAP_FLOOR, SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP) and execution_blocks is not None:
        raise ValueError('opb_prior_execution_blocks_requires_execution_se_method')
    if method in (SE_METHOD_EXECUTION_BLOCKS, SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS):
        if execution_blocks is None:
            raise ValueError('opb_prior_execution_blocks_required')
        execution_block_count = _validate_execution_block_count(execution_block_count)

    derived_lag, holding_window = derive_hac_lag(reward=reward, exit_window=exit_window)
    if lag is not None and lag != derived_lag:
        raise ValueError('opb_prior_lag_mismatch_holding_window')
    use_lag = derived_lag
    min_sessions = use_lag + REGRESSION_PARAMETERS + 1

    if method == SE_METHOD_OVERLAP_FLOOR:
        se_method_params: dict[str, Any] = {
            'holding_window': holding_window,
            'hac_lag': use_lag,
            'overlap_floor': True,
        }
    elif method == SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP:
        se_method_params = {
            'hac_lag': use_lag,
            'bootstrap_block_length': bootstrap_block_length,
            'bootstrap_replicates': bootstrap_replicates,
            'bootstrap_seed': bootstrap_seed,
            'return_basis': RETURN_BASIS_ACCOUNT_DAILY,
            'overlap_floor': False,
        }
    elif method == SE_METHOD_EXECUTION_BLOCKS:
        se_method_params = {
            'execution_block_count': execution_block_count,
            'execution_ddof': 1,
            'equal_block_weight': True,
            'overlap_floor': False,
        }
    else:
        se_method_params = {
            'hac_lag': use_lag,
            'bootstrap_block_length': bootstrap_block_length,
            'bootstrap_replicates': bootstrap_replicates,
            'bootstrap_seed': bootstrap_seed,
            'return_basis': RETURN_BASIS_ACCOUNT_DAILY,
            'execution_block_count': execution_block_count,
            'execution_ddof': 1,
            'equal_block_weight': True,
            'overlap_floor': False,
            'combine': 'max_se_exec_mean_and_residual_std',
        }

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
        'se_method': method,
        'se_method_params': se_method_params,
        'arms': {},
    }
    latest_date: str | None = None

    if method == SE_METHOD_EXECUTION_BLOCKS:
        assert execution_blocks is not None
        for arm_digest, raw_blocks in sorted(execution_blocks.items()):
            if base_digest is not None and arm_digest == base_digest:
                continue
            cleaned_blocks = _validate_execution_blocks_for_arm(
                raw_blocks, expected_block_count=execution_block_count, cutoff_date=cutoff_date,
            )
            res = estimate_execution_block_prior(
                cleaned_blocks,
                expected_block_count=execution_block_count,
                cutoff_date=cutoff_date,
                return_breakdown=True,
            )
            if res is None:
                all_d = [x for b in cleaned_blocks for x in b['deltas']]
                if all(float(d) == 0.0 for d in all_d):
                    zero_diff_arms.append(f'{arm_digest}(n={len(all_d)},all_zero_deltas)')
                else:
                    zero_se_arms.append(f'{arm_digest}(n={len(all_d)},non_positive_exec_block_se)')
                continue
            est, breakdown = res
            arms_out[arm_digest] = est
            last_dt = breakdown['last_date']
            if latest_date is None or last_dt > latest_date:
                latest_date = last_dt
            evidence_input['arms'][arm_digest] = {
                'sessions': est['sessions'],
                'first_date': breakdown['first_date'],
                'last_date': last_dt,
                'execution_mean': breakdown['execution_mean'],
                'execution_raw_mean': breakdown['execution_raw_mean'],
                'execution_market_neutral_mean': breakdown['execution_market_neutral_mean'],
                'execution_se': breakdown['execution_se'],
                'execution_residual_std': breakdown['execution_residual_std'],
                'execution_block_count': breakdown['execution_block_count'],
                'execution_sessions': breakdown['execution_sessions'],
                'execution_blocks_sha256': breakdown['execution_blocks_sha256'],
            }
    else:
        if not isinstance(arm_series, dict) or not arm_series:
            raise ValueError('opb_prior_no_evidence')
        filtered_series: dict[str, tuple[list[float], list[float], list[str]]] = {}
        for arm_digest, (deltas, market, dates) in sorted(arm_series.items()):
            if base_digest is not None and arm_digest == base_digest:
                continue
            clean_dates = _validate_strictly_increasing_dates(dates, cutoff_date=cutoff_date)
            if not clean_dates:
                continue
            filtered_series[arm_digest] = (deltas, market, clean_dates)

        exec_map: dict[str, list[dict[str, Any]]] | None = None
        if method == SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS:
            assert execution_blocks is not None
            exec_map = {
                k: v for k, v in sorted(execution_blocks.items())
                if base_digest is None or k != base_digest
            }
            if set(filtered_series) != set(exec_map):
                raise ValueError('opb_prior_execution_blocks_arm_set_mismatch')

        shared_calendar: list[str] | None = None
        shared_starts: np.ndarray | None = None
        calendar_receipt: dict[str, Any] | None = None
        if method in (SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP, SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS) and filtered_series:
            if calendar_dates is None or not isinstance(calendar_dates, (list, tuple)) or not calendar_dates:
                raise ValueError('opb_prior_calendar_dates_required')
            shared_calendar = _validate_strictly_increasing_dates(list(calendar_dates), cutoff_date=cutoff_date)
            if not shared_calendar:
                raise ValueError('opb_prior_calendar_dates_required')
            calendar_receipt = _build_calendar_receipt(shared_calendar)
            evidence_input['calendar'] = calendar_receipt
            shared_starts = draw_circular_block_starts(
                len(shared_calendar),
                block_length=bootstrap_block_length,
                replicates=bootstrap_replicates,
                seed=bootstrap_seed,
            )

        account_method = (
            SE_METHOD_OVERLAP_FLOOR if method == SE_METHOD_OVERLAP_FLOOR
            else SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP
        )
        for arm_digest, (deltas, market, clean_dates) in sorted(filtered_series.items()):
            res = estimate_arm_prior(
                deltas,
                market,
                lag=use_lag,
                overlap_sessions=holding_window,
                se_method=account_method,
                dates=clean_dates,
                calendar_dates=shared_calendar,
                bootstrap_block_length=bootstrap_block_length,
                bootstrap_replicates=bootstrap_replicates,
                bootstrap_seed=bootstrap_seed,
                _bootstrap_starts=shared_starts,
                arm_id=arm_digest,
                return_breakdown=True,
            )
            if res is None:
                if len(deltas) < min_sessions:
                    short_arms.append(f'{arm_digest}(n={len(deltas)},min_sessions={min_sessions})')
                elif all(float(d) == 0.0 for d in deltas):
                    zero_diff_arms.append(f'{arm_digest}(n={len(deltas)},all_zero_deltas)')
                else:
                    zero_se_arms.append(f'{arm_digest}(n={len(deltas)},non_positive_hac_se)')
                continue
            acc_est, acc_breakdown = res

            if method == SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS:
                assert exec_map is not None
                cleaned_blocks = _validate_execution_blocks_for_arm(
                    exec_map[arm_digest],
                    expected_block_count=execution_block_count,
                    cutoff_date=cutoff_date,
                )
                exec_res = estimate_execution_block_prior(
                    cleaned_blocks,
                    expected_block_count=execution_block_count,
                    cutoff_date=cutoff_date,
                    return_breakdown=True,
                )
                if exec_res is None:
                    all_d = [x for b in cleaned_blocks for x in b['deltas']]
                    if all(float(d) == 0.0 for d in all_d):
                        zero_diff_arms.append(f'{arm_digest}(n={len(all_d)},all_zero_deltas)')
                    else:
                        zero_se_arms.append(f'{arm_digest}(n={len(all_d)},non_positive_exec_block_se)')
                    continue
                exec_est, exec_breakdown = exec_res
                acc_se = float(acc_est['standard_error'])
                ex_se = float(exec_est['standard_error'])
                final_est = {
                    'mean': float(exec_est['mean']),
                    'standard_error': max(acc_se, ex_se),
                    'sessions': int(acc_est['sessions']),
                    'residual_std': float(exec_est['residual_std']),
                }
                arms_out[arm_digest] = final_est
                arm_last_date = max(clean_dates[-1], exec_breakdown['last_date'])
                if latest_date is None or arm_last_date > latest_date:
                    latest_date = arm_last_date
                evidence_input['arms'][arm_digest] = {
                    'sessions': len(deltas),
                    'first_date': clean_dates[0],
                    'last_date': clean_dates[-1],
                    'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market, 'dates': clean_dates}),
                    'account_mean': float(acc_est['mean']),
                    'account_hac_se': acc_breakdown['hac_se'],
                    'account_bootstrap_se': acc_breakdown['bootstrap_se'],
                    'account_se': acc_se,
                    'account_residual_std': float(acc_est['residual_std']),
                    'account_sessions': int(acc_est['sessions']),
                    'execution_mean': exec_breakdown['execution_mean'],
                    'execution_raw_mean': exec_breakdown['execution_raw_mean'],
                    'execution_market_neutral_mean': exec_breakdown['execution_market_neutral_mean'],
                    'execution_se': ex_se,
                    'execution_residual_std': exec_breakdown['execution_residual_std'],
                    'execution_block_count': exec_breakdown['execution_block_count'],
                    'execution_sessions': exec_breakdown['execution_sessions'],
                    'execution_first_date': exec_breakdown['first_date'],
                    'execution_last_date': exec_breakdown['last_date'],
                    'execution_blocks_sha256': exec_breakdown['execution_blocks_sha256'],
                    'selected_se_source': 'execution' if ex_se > acc_se else 'account',
                }
            else:
                arms_out[arm_digest] = acc_est
                if clean_dates and (latest_date is None or clean_dates[-1] > latest_date):
                    latest_date = clean_dates[-1]
                arm_ev: dict[str, Any] = {
                    'sessions': len(deltas),
                    'first_date': clean_dates[0],
                    'last_date': clean_dates[-1],
                    'series_sha256': _sha256_canonical({'deltas': deltas, 'market': market, 'dates': clean_dates}),
                }
                if method == SE_METHOD_OVERLAP_FLOOR:
                    arm_ev['hac_se'] = acc_breakdown['hac_se']
                    arm_ev['overlap_floored_se'] = acc_breakdown['overlap_floored_se']
                else:
                    arm_ev['hac_se'] = acc_breakdown['hac_se']
                    arm_ev['bootstrap_se'] = acc_breakdown['bootstrap_se']
                    arm_ev['account_se'] = acc_breakdown['account_se']
                    arm_ev['selected_account_se_source'] = acc_breakdown['selected_account_se_source']
                evidence_input['arms'][arm_digest] = arm_ev

    if short_arms:
        raise ValueError('opb_prior_build_insufficient_arm_sessions:' + ','.join(short_arms))
    if zero_diff_arms:
        raise ValueError('opb_prior_build_arm_identical_to_base_zero_diff:' + ','.join(zero_diff_arms))
    if zero_se_arms:
        raise ValueError('opb_prior_build_arm_zero_se:' + ','.join(zero_se_arms))
    if latest_date is None:
        raise ValueError('opb_prior_no_evidence')
    evidence_payload: dict[str, Any] = {
        'evidence': evidence_input,
        'evidence_through': latest_date,
        'reward': reward,
        'arm_reference_exposure_cap': eref,
        'equivalent_sessions': equivalent_sessions,
        'live_bleed_guard_k': guard_k,
        'se_method': method,
        'se_method_params': se_method_params,
        'arms': arms_out,
    }
    if 'calendar' in evidence_input:
        evidence_payload['calendar'] = evidence_input['calendar']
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
    se_method: str = SE_METHOD_OVERLAP_FLOOR,
    existing_evidence_bytes: bytes | None = None,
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
    if _validate_se_method(se_method) != SE_METHOD_OVERLAP_FLOOR:
        raise ValueError('opb_prior_append_requires_overlap_floor')
    base_provenance: dict[str, Any] | None = None
    if existing_evidence_bytes is not None:
        base_provenance = _extract_append_base_provenance(prev, existing_evidence_bytes)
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
        rs0 = float(old['residual_std'])
        rs1 = float(est['residual_std'])
        combined_rs = float(math.sqrt((n0 * rs0 ** 2 + n1 * rs1 ** 2) / (n0 + n1)))
        combined: dict[str, Any] = {
            'mean': float((float(old['mean']) * w0 + float(est['mean']) * w1) / (w0 + w1)),
            'standard_error': float(1.0 / math.sqrt(w0 + w1)),
            'sessions': n0 + n1,
            'residual_std': combined_rs,
        }
        merged_arms[arm_digest] = combined

    if short_arms:
        raise ValueError('opb_prior_append_insufficient_arm_sessions:' + ','.join(short_arms))
    if zero_diff_arms:
        raise ValueError('opb_prior_append_arm_identical_to_base_zero_diff:' + ','.join(zero_diff_arms))
    if zero_se_arms:
        raise ValueError('opb_prior_append_arm_zero_se:' + ','.join(zero_se_arms))
    if not appended_meta or latest_date is None:
        raise ValueError('opb_prior_append_empty')

    append_se_params = {
        'holding_window': holding_window,
        'hac_lag': use_lag,
        'overlap_floor': True,
        'session_share_floor': True,
    }
    evidence_payload: dict[str, Any] = {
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
        'se_method': SE_METHOD_OVERLAP_FLOOR,
        'se_method_params': append_se_params,
        'appended': appended_meta,
        'arms': merged_arms,
    }
    if base_provenance is not None:
        evidence_payload.update(base_provenance)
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
    p_build.add_argument('--append-evidence', default=None, help='Existing prior canonical evidence JSON whose sha256 matches --append evidence_sha256; carries original build se_method/params forward for prepare-opb prereg verification (CR r11 F2 #1)')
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
    p_build.add_argument(
        '--se-method',
        default=SE_METHOD_OVERLAP_FLOOR,
        choices=sorted(PRIOR_SE_METHODS),
        help=(
            'Prior SE estimator (SPEC §20 + §20.1 #6): default overlap_floor (unchanged); '
            'account_daily_bootstrap = max(HAC(lag), 22d circular block bootstrap) for non-overlapping account daily returns; '
            'execution_blocks = 40 equal-weight block means std / sqrt(40) without overlap floor; '
            'account_and_execution_blocks = max(account_daily_bootstrap, execution_blocks) with execution mean & residual_std.'
        ),
    )
    p_build.add_argument(
        '--execution-blocks',
        default=None,
        help='JSON file of per-arm execution blocks ({reward, return_basis: "execution_blocks", arms: {<digest>: {blocks: [...]}}}) for execution_blocks or account_and_execution_blocks',
    )
    p_build.add_argument(
        '--execution-block-count',
        type=int,
        default=DEFAULT_EXECUTION_BLOCK_COUNT,
        help=f'Required number of disjoint execution blocks per arm (default {DEFAULT_EXECUTION_BLOCK_COUNT}, SPEC §20.1 #6)',
    )
    p_build.add_argument(
        '--bootstrap-block-length',
        type=int,
        default=DEFAULT_BOOTSTRAP_BLOCK_LENGTH,
        help=f'Circular block bootstrap length in trading days for account_daily_bootstrap (default {DEFAULT_BOOTSTRAP_BLOCK_LENGTH})',
    )
    p_build.add_argument(
        '--bootstrap-replicates',
        type=int,
        default=DEFAULT_BOOTSTRAP_REPLICATES,
        help=f'Circular block bootstrap replicate count for account_daily_bootstrap (default {DEFAULT_BOOTSTRAP_REPLICATES})',
    )
    p_build.add_argument(
        '--bootstrap-seed',
        type=int,
        default=DEFAULT_BOOTSTRAP_SEED,
        help=f'Circular block bootstrap RNG seed for np.random.default_rng (default {DEFAULT_BOOTSTRAP_SEED})',
    )
    p_build.add_argument('--out', default=None, help='Write output prior JSON to this path (stdout if omitted)')
    p_build.add_argument('--evidence-out', default=None, help='Write canonical evidence JSON bytes (sha256 == evidence_sha256) for prepare-opb --prior-evidence')
    p_build.add_argument('--report-out', default=None, help='Optional path to write build/append report JSON (includes derived_hac_lag and se_method)')
    args = parser.parse_args(argv)
    se_method = _validate_se_method(args.se_method)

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
    if args.append_evidence is not None and not args.append:
        raise ValueError('opb_prior_append_evidence_requires_append')
    if args.append:
        if se_method != SE_METHOD_OVERLAP_FLOOR:
            raise ValueError('opb_prior_append_requires_overlap_floor')
        if args.execution_blocks is not None:
            raise ValueError('opb_prior_append_requires_overlap_floor')
        if args.append_evidence is None:
            raise ValueError('opb_prior_append_evidence_required')
        existing = validate_prior(json.loads(Path(args.append).read_text(encoding='utf-8')))
        existing_ev_bytes = Path(args.append_evidence).read_bytes()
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
            se_method=se_method,
            existing_evidence_bytes=existing_ev_bytes,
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
        exec_blocks_map: dict[str, list[dict[str, Any]]] | None = None
        if se_method == SE_METHOD_EXECUTION_BLOCKS:
            raw_exec = (
                json.loads(Path(args.execution_blocks).read_text(encoding='utf-8'))
                if args.execution_blocks is not None else raw_input
            )
            exec_blocks_map, meta = parse_execution_blocks_input(
                raw_exec,
                reward=reward,
                cutoff_date=args.cutoff_date,
                arm_reference_exposure_cap=eff_eref,
                expected_block_count=args.execution_block_count,
            )
            series = None
        else:
            if se_method in (SE_METHOD_OVERLAP_FLOOR, SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP) and args.execution_blocks is not None:
                raise ValueError('opb_prior_execution_blocks_requires_execution_se_method')
            if se_method in (SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP, SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS) and isinstance(raw_input, list):
                raise ValueError('opb_prior_overlapping_data_forbidden_for_se_method')
            series, meta = parse_series_input(
                raw_input, reward=reward, cutoff_date=args.cutoff_date, context=args.context,
                min_exposure_ratio=eff_min_exposure,
                arm_reference_exposure_cap=eff_eref,
                include_inert_counterfactual=args.include_inert_counterfactual,
                base_digest=args.base_digest,
            )
            if se_method == SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS:
                if args.execution_blocks is None:
                    raise ValueError('opb_prior_execution_blocks_required')
                raw_exec = json.loads(Path(args.execution_blocks).read_text(encoding='utf-8'))
                exec_blocks_map, exec_meta = parse_execution_blocks_input(
                    raw_exec,
                    reward=reward,
                    cutoff_date=args.cutoff_date,
                    arm_reference_exposure_cap=eff_eref,
                    expected_block_count=args.execution_block_count,
                )
                if meta.get('max_exit_window') is None and exec_meta.get('max_exit_window') is not None:
                    meta['max_exit_window'] = exec_meta['max_exit_window']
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
            se_method=se_method,
            return_basis=meta.get('return_basis'),
            overlapping=bool(meta.get('overlapping', False)),
            calendar_dates=meta.get('calendar_dates'),
            bootstrap_block_length=args.bootstrap_block_length,
            bootstrap_replicates=args.bootstrap_replicates,
            bootstrap_seed=args.bootstrap_seed,
            execution_blocks=exec_blocks_map,
            execution_block_count=args.execution_block_count,
        )
        mode = 'build'

    if args.evidence_out:
        Path(args.evidence_out).write_bytes(evidence_bytes)

    ev_doc = json.loads(evidence_bytes.decode('utf-8'))
    report: dict[str, Any] = {
        'mode': mode,
        'reward': reward,
        'arm_reference_exposure_cap': result['arm_reference_exposure_cap'],
        'equivalent_sessions': result['equivalent_sessions'],
        'live_bleed_guard_k': result['live_bleed_guard_k'],
        'se_method': ev_doc['se_method'],
        'se_method_params': ev_doc['se_method_params'],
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
    if 'calendar' in ev_doc:
        report['calendar'] = ev_doc['calendar']
    if 'base_se_method' in ev_doc:
        report['base_se_method'] = ev_doc['base_se_method']
        report['base_se_method_params'] = ev_doc['base_se_method_params']
        report['base_evidence_sha256'] = ev_doc['base_evidence_sha256']
        if 'base_calendar' in ev_doc:
            report['base_calendar'] = ev_doc['base_calendar']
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
