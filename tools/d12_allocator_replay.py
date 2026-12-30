#!/usr/bin/env python3
"""D-12 allocator archive replay: produce d12-allocator-day-pairs-v1 for d12_receipt.py.

For each selected signal date (same L3 identity, pre-change by default), replays the
frozen allocation snapshot on the candidate codebase under both the current (`from`)
and candidate (`to`) allocator policies by reusing `r13_allocator_archive_replay.replay_date`
with memoized read-only D1/snapshot wrappers (at most one read per domain per day).

Read-only: wraps paper, learning, and market clients in `QueryOnly` (any non-query
method call fails closed with `write_attempted`). Writes only the local `--out` JSON
file (never commit: contains stock symbols and target weights).
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(REPO / 'ml-controller'), str(REPO / 'tools' / 'release'), str(REPO / 'tools')]

import r13_allocator_archive_replay as r13  # noqa: E402

SCHEMA_VERSION = 'd12-allocator-day-pairs-v1'
TOOL_PATH = 'tools/d12_allocator_replay.py'
IDENTITY_FIELDS = ('l3_identity', 'allocator_identity', 'execution_owner_version')
EXTRA_AVOID_WINDOWS_UTC = (('06:15', '07:40'),)
TW = timezone(timedelta(hours=8))
GIT_SHA_RE = re.compile(r'^[0-9a-f]{40}$')

EXIT_OK = 0
EXIT_FAIL_CLOSED = 2
EXIT_ABORTED = 3
FROM_POLICY_LOOKBACK_DAYS = 10
MAX_REPRODUCTION_ERROR = 1e-5
ARM_ABSENT_IN_NEW_SET = 'arm_absent_in_new_set'

SIGNAL_DATES_SQL = (
    'SELECT DISTINCT signal_date FROM l4_portfolio_plans_v1 WHERE account_id=1 AND activated=1 '
    'AND signal_date BETWEEN ? AND ? ORDER BY signal_date'
)
MARKET_NEXT_SESSION_SQL = (
    "SELECT MIN(date) AS entry FROM canonical_market_daily WHERE stock_id='0050' "
    "AND source='finlab.price' AND date>?"
)


class FailClosedError(RuntimeError):
    """Fail-closed precondition or integrity failure; caller exits non-zero without writing."""

    def __init__(self, code: str, detail: str = ''):
        self.code = code
        self.detail = detail
        super().__init__(f'{code}: {detail}' if detail else code)


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def sha256_of(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode('utf-8')).hexdigest()


def l3_identity_sha(value: Any) -> str | None:
    if isinstance(value, dict) and value:
        return sha256_of(value)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def in_avoid_window(now: datetime) -> bool:
    """r13 learning-db avoid windows (13:00-16:30Z, 17:00-23:00Z) plus opb_v3 (06:15-07:40Z)."""
    if r13.in_avoid_window(now):
        return True
    clock = now.astimezone(timezone.utc).strftime('%H:%M')
    return any(start <= clock < end for start, end in EXTRA_AVOID_WINDOWS_UTC)


class CountingQueryOnly(r13.QueryOnly):
    """Read-only D1 client wrapper that counts queries/rows and fails closed on write attempts."""

    def __init__(self, client: Any, domain: str, queries: dict[str, int], rows_returned: dict[str, int]):
        super().__init__(client)
        self._domain = domain
        self._queries = queries
        self._rows_returned = rows_returned

    def query(self, *args, **kwargs):
        rows = super().query(*args, **kwargs)
        self._queries[self._domain] += 1
        if isinstance(rows, list):
            self._rows_returned[self._domain] += len(rows)
        return rows

    def __getattr__(self, name: str):
        if name.startswith('__') and name.endswith('__'):
            raise AttributeError(name)
        raise FailClosedError('write_attempted', f'{self._domain}.{name}')


class MemoizedMarketClient(r13.QueryOnly):
    """Memoize market queries per (sql, params) so both arms and selection share one read."""

    def __init__(self, client: CountingQueryOnly):
        super().__init__(client)
        self._cache: dict[tuple[str, tuple[Any, ...]], Any] = {}

    def query(self, sql: str, params=None):
        key = (sql, tuple(params or ()))
        if key not in self._cache:
            self._cache[key] = super().query(sql, params)
        return deepcopy(self._cache[key])

    def __getattr__(self, name: str):
        if name.startswith('__') and name.endswith('__'):
            raise AttributeError(name)
        return getattr(self._client, name)


class DayReadCache:
    """Per-run memoization for market next-session, first_formal_plan, and read_snapshot."""

    def __init__(self, *, market: CountingQueryOnly, first_formal_plan_fn, read_snapshot_fn):
        self.market = MemoizedMarketClient(market)
        self._first_formal_plan_fn = first_formal_plan_fn
        self._read_snapshot_fn = read_snapshot_fn
        self._plans: dict[tuple[str, str], tuple[Any, Any]] = {}
        self._snapshots: dict[str, Any] = {}

    def next_session(self, signal_date: str) -> str:
        rows = self.market.query(MARKET_NEXT_SESSION_SQL, [signal_date])
        return str((rows[0] if rows else {}).get('entry') or '')[:10]

    def first_formal_plan(self, paper, signal_date: str, entry_date: str):
        key = (signal_date, entry_date)
        if key not in self._plans:
            self._plans[key] = self._first_formal_plan_fn(paper, signal_date, entry_date)
        row, stored = self._plans[key]
        return deepcopy(row), deepcopy(stored)

    def read_snapshot(self, query, snapshot_id: str):
        if snapshot_id not in self._snapshots:
            self._snapshots[snapshot_id] = self._read_snapshot_fn(query, snapshot_id)
        return deepcopy(self._snapshots[snapshot_id])


def _load_json(path: Path, *, error_code: str) -> Any:
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except Exception as exc:
        raise FailClosedError(error_code, f'{path}: {exc}') from exc


def _parse_iso_day(value: str, label: str) -> str:
    try:
        parsed = date.fromisoformat(value)
    except Exception as exc:
        raise FailClosedError('invalid_date', f'{label}={value!r}') from exc
    if parsed.isoformat() != value:
        raise FailClosedError('invalid_date', f'{label}={value!r}')
    return value


def load_identity(path: Path, label: str) -> dict[str, str]:
    raw = _load_json(path, error_code='identity_fields')
    if not isinstance(raw, dict):
        raise FailClosedError('identity_fields', f'{label} must be a JSON object')
    out: dict[str, str] = {}
    for field in IDENTITY_FIELDS:
        val = raw.get(field)
        if not isinstance(val, str) or not val.strip():
            raise FailClosedError('identity_fields', f'{label}.{field} missing or empty')
        out[field] = val.strip()
    return out


def validate_identity_pair(from_id: dict[str, str], to_id: dict[str, str]) -> None:
    if from_id['l3_identity'] != to_id['l3_identity']:
        raise FailClosedError('l3_changed', 'l3_identity differs between from and to')
    if from_id['allocator_identity'] == to_id['allocator_identity']:
        raise FailClosedError('no_allocator_change', 'allocator_identity unchanged')


def _strip_runtime(policy: dict[str, Any]) -> dict[str, Any]:
    return {k: deepcopy(v) for k, v in policy.items() if k != 'runtime'}


def _extract_last_grant(raw_grants: Any, keys: list[str], grants_path: Path) -> tuple[str, dict[str, Any]]:
    if not keys:
        raise FailClosedError('to_policy_grant_not_in_manifest', 'release manifest has no policy_runtime_admissions')
    expected_last_key = keys[-1]

    # Check optional sibling admission-receipt.json if present in the same admission directory.
    receipt_path = grants_path.with_name('admission-receipt.json')
    if receipt_path.is_file():
        try:
            receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        except Exception:
            receipt = None
        if isinstance(receipt, dict) and isinstance(receipt.get('policy_keys'), list):
            rkeys = receipt['policy_keys']
            if not rkeys or rkeys[-1] != expected_last_key:
                raise FailClosedError(
                    'to_policy_grant_not_in_manifest',
                    f'admission-receipt last key {rkeys[-1] if rkeys else None!r} != {expected_last_key!r}',
                )

    if isinstance(raw_grants, dict):
        if not raw_grants:
            raise FailClosedError('to_policy_grant_not_in_manifest', 'policy-grants is empty')
        last_key = list(raw_grants.keys())[-1]
        if last_key != expected_last_key:
            raise FailClosedError('to_policy_grant_not_in_manifest', f'{last_key!r} != {expected_last_key!r}')
        grant = raw_grants[last_key]
        if not isinstance(grant, dict):
            raise FailClosedError('to_policy_invalid:grant_not_object', 'last grant is not a JSON object')
        return last_key, grant

    if not isinstance(raw_grants, list) or not raw_grants:
        raise FailClosedError('to_policy_grant_not_in_manifest', 'policy-grants must be a non-empty list')
    if len(raw_grants) != len(keys):
        raise FailClosedError(
            'to_policy_grant_not_in_manifest',
            f'grant count {len(raw_grants)} != manifest policy_runtime_admissions count {len(keys)}',
        )
    last_item = raw_grants[-1]
    if not isinstance(last_item, dict):
        raise FailClosedError('to_policy_invalid:grant_not_object', 'last grant is not a JSON object')
    for key_field in ('grant_key', 'key', 'runtime_admission'):
        if key_field in last_item and last_item[key_field] != expected_last_key:
            raise FailClosedError(
                'to_policy_grant_not_in_manifest',
                f'last grant {key_field}={last_item[key_field]!r} != {expected_last_key!r}',
            )
    grant = last_item['grant'] if 'grant' in last_item and isinstance(last_item['grant'], dict) else last_item
    return expected_last_key, grant


def load_and_validate_to_policy(
    grants_path: Path,
    release_manifest_path: Path,
    to_identity: dict[str, str],
    *,
    source_manifest_path: Path | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load candidate `to` policy from policy-grants.json and validate via production chain."""
    from services.active8_paper_admission import runtime_configuration_identity
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_policy_activation import (
        SCHEMAS,
        manifest_chain,
        named_chain,
        policy_keys,
        validate_activation_chain,
    )
    from services.paired_nav_journal import digest as journal_digest
    from services.strategy_nav_runtime_approval import _validate_execution_policy_change

    behavior = _load_json(release_manifest_path, error_code='to_policy_invalid:release_manifest_unreadable')
    if not isinstance(behavior, dict):
        raise FailClosedError('to_policy_invalid:release_manifest_not_object')
    keys = policy_keys(behavior)
    raw_grants = _load_json(grants_path, error_code='to_policy_invalid:grants_unreadable')
    grant_key, grant = _extract_last_grant(raw_grants, keys, grants_path)

    src_path = source_manifest_path or release_manifest_path.with_name('strategy_nav_source_release.json')
    source_manifest = _load_json(src_path, error_code='to_policy_invalid:source_manifest_unreadable')
    if (
        not isinstance(source_manifest, dict)
        or source_manifest.get('schema_version') != 'strategy-nav-source-release-v1'
        or source_manifest.get('scope') != 'paper'
        or source_manifest.get('source_equivalence') is not False
        or source_manifest.get('maturity_transfer') is not False
        or not source_manifest.get('production_baseline_verified')
    ):
        raise FailClosedError('to_policy_invalid:source_manifest_header')

    # Verify grant checksum & binding to source release manifest and prior approval
    # (offline mirror of strategy_nav_runtime_approval.validate_source_release:70-84,108-122).
    if grant.get('approval_checksum') != journal_digest({k: v for k, v in grant.items() if k != 'approval_checksum'}):
        raise FailClosedError('to_policy_invalid:approval_checksum')
    if grant.get('approved_strategy_nav_source_change') != {'release_manifest_checksum': journal_digest(source_manifest)}:
        raise FailClosedError('to_policy_invalid:release_manifest_checksum')

    prior = grant.get('prior_runtime_approval')
    if (
        not isinstance(prior, dict)
        or prior.get('scope') != 'paper'
        or prior.get('approved') is not True
        or prior.get('maturity_transfer') is not False
        or prior.get('efficacy_status') != 'unproven'
        or prior.get('approval_checksum') != journal_digest({k: v for k, v in prior.items() if k != 'approval_checksum'})
        or prior.get('approval_checksum') != source_manifest.get('prior_approval_checksum')
    ):
        raise FailClosedError('to_policy_invalid:prior_approval')

    try:
        before = runtime_configuration_identity(prior['configuration'])
        after = runtime_configuration_identity(grant['configuration'])
    except Exception as exc:
        raise FailClosedError(f'to_policy_invalid:{exc}') from exc

    if journal_digest(before) != source_manifest.get('prior_configuration_checksum'):
        raise FailClosedError('to_policy_invalid:prior_configuration_checksum')

    change = grant.get('approved_l4_execution_policy_change')
    if change is None:
        raise FailClosedError('to_policy_invalid:missing_policy_change')

    chain, named = manifest_chain(source_manifest), named_chain(change)
    if (
        not isinstance(chain, list)
        or not all(isinstance(a, dict) for a in chain)
        or not isinstance(named, list)
        or not named
        or named != [journal_digest(a) for a in chain[:len(named)]]
    ):
        raise FailClosedError('to_policy_invalid:activation_chain_mismatch')
    if len(named) != len(chain) or len(chain) != len(keys):
        raise FailClosedError(
            'to_policy_grant_not_in_manifest',
            f'named chain length {len(named)} != manifest chain length {len(chain)} / keys {len(keys)}',
        )

    prefix = chain[:len(named)]
    after_copy = deepcopy(after)
    try:
        if any(a.get('schema_version') in SCHEMAS for a in prefix):
            validate_activation_chain(before, after_copy, prefix)
        elif len(prefix) == 1:
            _validate_execution_policy_change(before, after_copy, prefix[0])
        else:
            raise RuntimeError('unsupported_activation_schema')
    except Exception as exc:
        raise FailClosedError(f'to_policy_invalid:{exc}') from exc

    raw_policy = ((grant.get('configuration') or {}).get('trading_config') or {}).get('l4Distribution')
    if not isinstance(raw_policy, dict):
        raise FailClosedError('to_policy_invalid:missing_l4_distribution')
    to_policy = _strip_runtime(raw_policy)

    l3_obj = (to_policy.get('artifact') or {}).get('l3_identity')
    if l3_identity_sha(l3_obj) != to_identity['l3_identity']:
        raise FailClosedError('to_policy_l3_mismatch', 'policy.artifact.l3_identity sha != to.l3_identity')

    try:
        recomputed = distribution_policy_identity(to_policy, l3_obj)
    except Exception as exc:
        raise FailClosedError('to_policy_identity_mismatch', str(exc)) from exc
    if recomputed != to_identity['allocator_identity']:
        raise FailClosedError(
            'to_policy_identity_mismatch',
            f'recomputed {recomputed} != to.allocator_identity {to_identity["allocator_identity"]}',
        )

    source = {
        'kind': 'policy_grants',
        'path': str(grants_path),
        'grant_key': grant_key,
        'sha256': sha256_of(to_policy),
    }
    return to_policy, source


def load_from_policy_file(path: Path, from_identity: dict[str, str]) -> tuple[dict[str, Any], dict[str, Any]]:
    from services.l4_distribution_runtime import distribution_policy_identity

    raw = _load_json(path, error_code='from_policy_identity_mismatch')
    if not isinstance(raw, dict):
        raise FailClosedError('from_policy_identity_mismatch', 'from-policy must be a JSON object')
    policy = _strip_runtime(raw)
    l3_obj = (policy.get('artifact') or {}).get('l3_identity')
    if l3_identity_sha(l3_obj) != from_identity['l3_identity']:
        raise FailClosedError('from_policy_identity_mismatch', 'from-policy l3_identity mismatch')
    try:
        recomputed = distribution_policy_identity(policy, l3_obj)
    except Exception as exc:
        raise FailClosedError('from_policy_identity_mismatch', str(exc)) from exc
    if recomputed != from_identity['allocator_identity']:
        raise FailClosedError(
            'from_policy_identity_mismatch',
            f'recomputed {recomputed} != from.allocator_identity {from_identity["allocator_identity"]}',
        )
    return policy, {'kind': 'file', 'path': str(path), 'sha256': sha256_of(policy)}


def resolve_from_policy_from_snapshots(
    candidate_days: list[str],
    *,
    cache: DayReadCache,
    paper: CountingQueryOnly,
    learning: CountingQueryOnly,
    from_identity: dict[str, str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Find the latest snapshot whose stored plan matches from.allocator_identity."""
    from services.l4_distribution_runtime import distribution_policy_identity

    want_pid = from_identity['allocator_identity']
    want_l3 = from_identity['l3_identity']
    for day in candidate_days:
        entry = cache.next_session(day)
        if not entry:
            continue
        row, stored = cache.first_formal_plan(paper, day, entry)
        if row is None or not isinstance(stored, dict):
            continue
        if stored.get('policy_identity') != want_pid:
            continue
        saved = cache.read_snapshot(learning.query, row['allocation_snapshot_id'])
        inputs = ((saved.get('payload') or {}).get('content') or {}).get('inputs') or {}
        frozen = (inputs.get('alpha_policy') or {}).get('l4Distribution')
        if not isinstance(frozen, dict):
            raise FailClosedError('from_policy_identity_mismatch', f'{day}: snapshot missing l4Distribution')
        policy = _strip_runtime(frozen)
        l3_obj = (policy.get('artifact') or {}).get('l3_identity')
        if l3_identity_sha(l3_obj) != want_l3:
            raise FailClosedError('from_policy_identity_mismatch', f'{day}: snapshot policy l3_identity mismatch')
        try:
            recomputed = distribution_policy_identity(policy, l3_obj)
        except Exception as exc:
            raise FailClosedError('from_policy_identity_mismatch', str(exc)) from exc
        if recomputed != want_pid:
            raise FailClosedError(
                'from_policy_identity_mismatch',
                f'{day}: snapshot policy recomputed {recomputed} != {want_pid}',
            )
        return policy, {
            'kind': 'snapshot',
            'snapshot_id': row['allocation_snapshot_id'],
            'signal_date': day,
            'sha256': sha256_of(policy),
        }
    raise FailClosedError('from_policy_unresolved', 'no snapshot found with stored_policy_identity == from')


def _replace_policy(arm_policy: dict[str, Any], frozen: dict[str, Any]) -> dict[str, Any]:
    """Replace frozen l4Distribution with arm_policy while preserving frozen['runtime']."""
    replaced = deepcopy(arm_policy)
    replaced['runtime'] = deepcopy(frozen['runtime'])
    return replaced


def _weights_linf(left: dict[str, float], right: dict[str, float]) -> float:
    names = set(left) | set(right)
    return max((abs(float(left.get(k, 0.0)) - float(right.get(k, 0.0))) for k in names), default=0.0)


def _format_na(reason: str) -> str:
    return reason if reason.startswith('not_applicable:') else f'not_applicable:{reason}'


def _na_day(
    signal_date: str,
    reason: str,
    *,
    entry_date: str | None = None,
    phase: str | None = None,
    row: dict[str, Any] | None = None,
    stored: dict[str, Any] | None = None,
    from_reproduction: dict[str, Any] | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        'signal_date': signal_date,
        'entry_date': entry_date,
        'phase': phase,
        'stored_plan_id': row['plan_id'] if isinstance(row, dict) else None,
        'stored_policy_identity': stored.get('policy_identity') if isinstance(stored, dict) else None,
        'stored_arm_id': (stored.get('opb') or {}).get('arm_id') if isinstance(stored, dict) else None,
        'not_applicable': _format_na(reason),
    }
    if from_reproduction is not None:
        out['from_reproduction'] = from_reproduction
    return out


def _arm_ids_of(policy: dict[str, Any]) -> set[str]:
    """Enumerate valid OPB arm IDs via services.l4_opb_selection.validate_arms."""
    from services.l4_opb_selection import validate_arms

    return {arm_id for arm_id, _, _ in validate_arms(policy)}


def replay_pair_for_date(
    signal_date: str,
    *,
    effective_paper_day: str,
    from_policy: dict[str, Any],
    to_policy: dict[str, Any],
    from_policy_identity: str,
    to_policy_identity: str,
    to_l3_identity: str,
    paper: CountingQueryOnly,
    learning: CountingQueryOnly,
    cache: DayReadCache,
    run_fn,
    allocate_module,
    runtime_module,
    is_v2_fn,
    time_limit: float = r13.PRODUCTION_TIME_LIMIT,
) -> dict[str, Any]:
    """Replay one signal_date under both `from` and `to` policies via r13.replay_date."""
    from services.l4_distribution_runtime import distribution_policy_identity

    captured_plan: dict[str, Any] = {'row': None, 'stored': None, 'entry': None}

    def wrapped_first_formal_plan(p, s_date, e_date):
        row, stored = cache.first_formal_plan(p, s_date, e_date)
        captured_plan['row'] = row
        captured_plan['stored'] = stored
        captured_plan['entry'] = e_date
        return row, stored

    def run_arm(arm_name: str, arm_policy: dict[str, Any]):
        state: dict[str, Any] = {
            'status': None,
            'weights': {},
            'error': None,
            'seconds': 0.0,
            'l3_mismatch': False,
            'v1_context': False,
            'forced_arm_absent': False,
            'from_identity_mismatch': False,
            'from_identity_detail': '',
        }

        def wrapped_run(recommendations, frozen, *, return_history, forced_arm=None):
            if not is_v2_fn(frozen):
                state['v1_context'] = True
                return []
            frozen_runtime = frozen.get('runtime') or {}
            frozen_l3 = frozen_runtime.get('l3_identity')
            if l3_identity_sha(frozen_l3) != to_l3_identity:
                state['l3_mismatch'] = True
                return []

            replaced = _replace_policy(arm_policy, frozen)

            if arm_name == 'from':
                stored_pid = (captured_plan['stored'] or {}).get('policy_identity')
                if stored_pid == from_policy_identity:
                    try:
                        replaced_id = distribution_policy_identity(replaced, frozen_l3)
                        frozen_id = distribution_policy_identity(frozen, frozen_l3)
                    except Exception as exc:
                        state['from_identity_mismatch'] = True
                        state['from_identity_detail'] = str(exc)
                        return []
                    if replaced_id != frozen_id or replaced_id != from_policy_identity:
                        state['from_identity_mismatch'] = True
                        state['from_identity_detail'] = (
                            f'{signal_date}: replaced={replaced_id} frozen={frozen_id} expected={from_policy_identity}'
                        )
                        return []

            if forced_arm is not None and is_v2_fn(replaced):
                if forced_arm not in _arm_ids_of(replaced):
                    state['forced_arm_absent'] = True
                    return []

            started = time.perf_counter()
            try:
                output = run_fn(recommendations, replaced, return_history=return_history, forced_arm=forced_arm)
            except ValueError as exc:
                state['seconds'] = time.perf_counter() - started
                if 'l4_distribution_opb_forced_arm_unknown' in str(exc):
                    state['forced_arm_absent'] = True
                    return []
                state['status'] = 'refused'
                state['weights'] = {}
                state['error'] = f'{type(exc).__name__}: {exc}'
                raise
            except Exception as exc:
                state['seconds'] = time.perf_counter() - started
                state['status'] = 'refused'
                state['weights'] = {}
                state['error'] = f'{type(exc).__name__}: {exc}'
                raise

            state['seconds'] = time.perf_counter() - started
            plan = output[0]['_l4_portfolio_plan'] if output and isinstance(output[0], dict) and '_l4_portfolio_plan' in output[0] else None
            if plan is None:
                state['status'] = 'refused'
                state['weights'] = {}
                state['error'] = 'no_plan'
            else:
                state['status'] = 'plan'
                state['weights'] = dict(plan.get('weights') or {})
                state['error'] = None
            return output

        report = r13.replay_date(
            signal_date,
            paper=paper,
            learning=learning,
            market=cache.market,
            time_limits=[time_limit],
            run=wrapped_run,
            read_snapshot=cache.read_snapshot,
            first_formal_plan=wrapped_first_formal_plan,
            allocate_module=allocate_module,
            runtime_module=runtime_module,
            is_v2=is_v2_fn,
        )
        return report, state

    from_report, from_state = run_arm('from', from_policy)
    if from_state['from_identity_mismatch']:
        raise FailClosedError('from_policy_identity_mismatch', from_state['from_identity_detail'])

    entry_date = from_report.get('entry_date') or captured_plan['entry']
    phase = ('pre_change' if entry_date < effective_paper_day else 'post_change') if entry_date else None
    row, stored = captured_plan['row'], captured_plan['stored']

    if from_report.get('status') != 'replayed':
        reason = from_report.get('reason') or from_report.get('status') or 'not_replayed'
        return _na_day(signal_date, reason, entry_date=entry_date, phase=phase, row=row, stored=stored)
    if from_state['v1_context'] or from_report.get('consistency') == 'not_applicable:v1_context':
        return _na_day(signal_date, 'v1_context', entry_date=entry_date, phase=phase, row=row, stored=stored)
    if from_state['l3_mismatch']:
        return _na_day(signal_date, 'l3_mismatch', entry_date=entry_date, phase=phase, row=row, stored=stored)
    if from_state['forced_arm_absent']:
        return _na_day(signal_date, 'forced_arm_absent:from', entry_date=entry_date, phase=phase, row=row, stored=stored)

    to_report, to_state = run_arm('to', to_policy)
    if to_report.get('status') != 'replayed':
        reason = to_report.get('reason') or to_report.get('status') or 'not_replayed'
        return _na_day(signal_date, reason, entry_date=entry_date, phase=phase, row=row, stored=stored)
    if to_state['forced_arm_absent']:
        stored_weights = dict((stored or {}).get('weights') or {})
        stored_pid = (stored or {}).get('policy_identity')
        from_repro_err: float | None = None
        if stored_pid == from_policy_identity:
            from_w = from_state['weights'] if from_state['status'] == 'plan' else {}
            from_repro_err = _weights_linf(from_w, stored_weights)
        from_repro_diag = {
            'status': from_state['status'],
            'error': from_state['error'],
            'seconds': from_state['seconds'],
            'reproduction_error': from_repro_err,
        }
        return _na_day(
            signal_date,
            ARM_ABSENT_IN_NEW_SET,
            entry_date=entry_date,
            phase=phase,
            row=row,
            stored=stored,
            from_reproduction=from_repro_diag,
        )

    stored_weights = dict((stored or {}).get('weights') or {})
    stored_pid = (stored or {}).get('policy_identity')
    to_repro_err: float | None = None
    if stored_pid == to_policy_identity:
        to_w = to_state['weights'] if to_state['status'] == 'plan' else {}
        to_repro_err = _weights_linf(to_w, stored_weights)

    return {
        'signal_date': signal_date,
        'entry_date': entry_date,
        'phase': phase,
        'stored_plan_id': row['plan_id'] if isinstance(row, dict) else from_report.get('plan_id'),
        'stored_policy_identity': stored_pid,
        'stored_arm_id': ((stored or {}).get('opb') or {}).get('arm_id'),
        'stored_weights': stored_weights,
        'from': {
            'status': from_state['status'],
            'weights': from_state['weights'],
            'error': from_state['error'],
            'seconds': from_state['seconds'],
        },
        'to': {
            'status': to_state['status'],
            'weights': to_state['weights'],
            'error': to_state['error'],
            'seconds': to_state['seconds'],
        },
        'to_reproduction_error': to_repro_err,
        'not_applicable': None,
    }


def _git_output(args: list[str]) -> str:
    try:
        out = subprocess.check_output(['git', '-C', str(REPO), *args], stderr=subprocess.DEVNULL, text=True).strip()
        return out
    except Exception:
        return ''


def _resolve_git_metadata(tool_git_sha_arg: str | None) -> tuple[str, str, str | None]:
    code_sha = _git_output(['rev-parse', 'HEAD'])
    if not GIT_SHA_RE.match(code_sha):
        code_sha = '0' * 40
    if tool_git_sha_arg:
        return code_sha, tool_git_sha_arg, 'cli'
    on_head = _git_output(['log', '-n', '1', '--format=%H', '--', TOOL_PATH])
    if GIT_SHA_RE.match(on_head):
        on_main = _git_output(['log', '-n', '1', '--format=%H', 'origin/main', '--', TOOL_PATH])
        source = 'origin_main' if on_head == on_main else 'branch_head'
        return code_sha, on_head, source
    on_main = _git_output(['log', '-n', '1', '--format=%H', 'origin/main', '--', TOOL_PATH])
    if GIT_SHA_RE.match(on_main):
        return code_sha, on_main, 'origin_main'
    return code_sha, code_sha, 'untracked_fallback_to_code_sha'


def _select_dates(
    all_dates: list[str],
    *,
    effective_paper_day: str,
    to_l3_identity: str,
    max_days: int,
    since_explicit: bool,
    allow_post_change: bool,
    cache: DayReadCache,
    paper: CountingQueryOnly,
    learning: CountingQueryOnly,
) -> tuple[list[str], list[str]]:
    """Select signal dates newest-to-oldest (up to max_days matching L3), return (selected_asc, older_desc)."""
    selected_desc: list[str] = []
    older_desc: list[str] = []
    matched_l3 = 0
    ordered_desc = list(reversed(all_dates))

    for idx, day in enumerate(ordered_desc):
        if matched_l3 >= max_days:
            older_desc.extend(ordered_desc[idx:])
            break
        entry = cache.next_session(day)
        if not entry:
            if since_explicit or allow_post_change:
                selected_desc.append(day)
            continue
        phase = 'pre_change' if entry < effective_paper_day else 'post_change'
        if phase == 'post_change' and not allow_post_change:
            continue
        row, stored = cache.first_formal_plan(paper, day, entry)
        if row is None:
            selected_desc.append(day)
            continue
        stored_l3 = l3_identity_sha((stored or {}).get('l3_identity'))
        if stored_l3 != to_l3_identity:
            if since_explicit:
                selected_desc.append(day)
                continue
            older_desc.extend(ordered_desc[idx:])
            break
        saved = cache.read_snapshot(learning.query, row['allocation_snapshot_id'])
        inputs = ((saved.get('payload') or {}).get('content') or {}).get('inputs') or {}
        frozen = (inputs.get('alpha_policy') or {}).get('l4Distribution') or {}
        runtime_l3 = l3_identity_sha((frozen.get('runtime') or {}).get('l3_identity'))
        selected_desc.append(day)
        if runtime_l3 == to_l3_identity:
            matched_l3 += 1

    return sorted(selected_desc), older_desc


def _collect_from_reproduction(
    days_out: list[dict[str, Any]],
    from_policy_identity: str,
) -> tuple[list[float], list[float], list[tuple[str, Any, float]]]:
    """Return (compared_repro_errs, na_diag_repro_errs, na_repro_failures)."""
    compared_errs: list[float] = []
    na_diag_errs: list[float] = []
    na_failures: list[tuple[str, Any, float]] = []
    for row in days_out:
        if row.get('not_applicable') is None:
            if row.get('stored_policy_identity') == from_policy_identity:
                from_w = row['from']['weights'] if row['from']['status'] == 'plan' else {}
                compared_errs.append(_weights_linf(from_w, row.get('stored_weights') or {}))
            continue
        diag = row.get('from_reproduction')
        if isinstance(diag, dict) and diag.get('reproduction_error') is not None:
            err = float(diag['reproduction_error'])
            na_diag_errs.append(err)
            if diag.get('status') != 'plan' or err > MAX_REPRODUCTION_ERROR:
                na_failures.append((str(row.get('signal_date')), diag.get('status'), err))
    return compared_errs, na_diag_errs, na_failures


def _build_summary(
    days_out: list[dict[str, Any]],
    *,
    from_policy_identity: str,
    run_meta: dict[str, Any],
    out_path: Path,
) -> dict[str, Any]:
    na_counts: dict[str, int] = {}
    compared = 0
    from_plan = from_refused = to_plan = to_refused = 0
    to_repro_errs: list[float] = []

    for row in days_out:
        na = row.get('not_applicable')
        if na is not None:
            na_counts[na] = na_counts.get(na, 0) + 1
            continue
        compared += 1
        if row['from']['status'] == 'plan':
            from_plan += 1
        else:
            from_refused += 1
        if row['to']['status'] == 'plan':
            to_plan += 1
        else:
            to_refused += 1
        if row.get('to_reproduction_error') is not None:
            to_repro_errs.append(float(row['to_reproduction_error']))

    compared_errs, na_diag_errs, _ = _collect_from_reproduction(days_out, from_policy_identity)
    from_repro_errs = compared_errs + na_diag_errs

    return {
        'days': len(days_out),
        'compared': compared,
        'not_applicable': na_counts,
        'from': {'plan': from_plan, 'refused': from_refused},
        'to': {'plan': to_plan, 'refused': to_refused},
        'from_reproduction_days': len(from_repro_errs),
        'from_reproduction_na_days': len(na_diag_errs),
        'max_from_reproduction_error': max(from_repro_errs) if from_repro_errs else None,
        'max_to_reproduction_error': max(to_repro_errs) if to_repro_errs else None,
        'seconds': run_meta['seconds'],
        'queries': run_meta['queries'],
        'rows_returned': run_meta['rows_returned'],
        'allow_post_change': run_meta['allow_post_change'],
        'aborted': run_meta['aborted'],
        'out': str(out_path),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--from-identity', required=True, type=Path, help='current decision identity JSON')
    parser.add_argument('--to-identity', required=True, type=Path, help='candidate decision identity JSON')
    parser.add_argument('--to-policy-grants', required=True, type=Path, help='candidate policy-grants.json')
    parser.add_argument('--release-manifest', required=True, type=Path,
                        help='native_execution_behavior_release.json path')
    parser.add_argument('--effective-paper-day', required=True, help='YYYY-MM-DD effective Paper day')
    parser.add_argument('--from-policy', type=Path, default=None,
                        help='optional current l4Distribution policy JSON (default: latest stored==from snapshot)')
    parser.add_argument('--since', default=None, help='optional first signal_date (YYYY-MM-DD)')
    parser.add_argument('--until', default=None, help='optional last signal_date (YYYY-MM-DD)')
    parser.add_argument('--max-days', type=int, default=10, help='max matched-L3 signal dates (default: 10)')
    parser.add_argument('--allow-post-change', action='store_true',
                        help='diagnostic only: include post_change days and compute to_reproduction_error')
    parser.add_argument('--tool-git-sha', default=None, help='optional 40-hex commit SHA override for tool_git_sha')
    parser.add_argument('--out', required=True, type=Path, help='output d12-allocator-day-pairs-v1 JSON path')
    return parser


def main(
    argv: list[str] | None = None,
    *,
    clock=None,
    clients: dict[str, Any] | None = None,
    run_fn=None,
    read_snapshot_fn=None,
    first_formal_plan_fn=None,
    allocate_module=None,
    runtime_module=None,
    is_v2_fn=None,
    source_manifest_path: Path | None = None,
) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    clock = clock or (lambda: datetime.now(timezone.utc))
    wall_started = time.perf_counter()

    try:
        start_now = clock()
        if in_avoid_window(start_now):
            raise FailClosedError(
                'avoid_window',
                'blocked by avoid windows (06:15-07:40Z, 13:00-16:30Z, 17:00-23:00Z)',
            )

        effective_paper_day = _parse_iso_day(args.effective_paper_day, '--effective-paper-day')
        since_day = _parse_iso_day(args.since, '--since') if args.since is not None else None
        until_day = _parse_iso_day(args.until, '--until') if args.until is not None else None
        if args.max_days < 1:
            raise FailClosedError('invalid_max_days', f'max_days={args.max_days}')
        if args.tool_git_sha is not None and not GIT_SHA_RE.match(args.tool_git_sha):
            raise FailClosedError('invalid_tool_git_sha', args.tool_git_sha)

        from_id = load_identity(args.from_identity, 'from_identity')
        to_id = load_identity(args.to_identity, 'to_identity')
        validate_identity_pair(from_id, to_id)

        to_policy, to_source = load_and_validate_to_policy(
            args.to_policy_grants,
            args.release_manifest,
            to_id,
            source_manifest_path=source_manifest_path,
        )

        from_policy: dict[str, Any] | None = None
        from_source: dict[str, Any] | None = None
        if args.from_policy is not None:
            from_policy, from_source = load_from_policy_file(args.from_policy, from_id)

        from services import l4_distribution_runtime, l4_portfolio
        from services.l4_opb_arm_replay import first_formal_plan as real_first_formal_plan
        from services.l4_opb_selection import is_v2 as real_is_v2
        from services.paired_nav_journal import read_snapshot as real_read_snapshot

        run_fn = run_fn or l4_distribution_runtime.run
        read_snapshot_fn = read_snapshot_fn or real_read_snapshot
        first_formal_plan_fn = first_formal_plan_fn or real_first_formal_plan
        allocate_module = allocate_module or l4_portfolio
        runtime_module = runtime_module or l4_distribution_runtime
        is_v2_fn = is_v2_fn or real_is_v2

        if clients is None:
            from services.d1_domain_client import client_for_domain

            clients = {name: client_for_domain(name) for name in ('paper', 'learning', 'market')}

        queries = {'paper': 0, 'market': 0, 'learning': 0}
        rows_returned = {'paper': 0, 'market': 0, 'learning': 0}
        paper = CountingQueryOnly(clients['paper'], 'paper', queries, rows_returned)
        learning = CountingQueryOnly(clients['learning'], 'learning', queries, rows_returned)
        market = CountingQueryOnly(clients['market'], 'market', queries, rows_returned)
        cache = DayReadCache(
            market=market,
            first_formal_plan_fn=first_formal_plan_fn,
            read_snapshot_fn=read_snapshot_fn,
        )

        since_param = since_day or '0000-01-01'
        until_param = until_day or ('9999-12-31' if args.allow_post_change else effective_paper_day)
        all_dates = [
            str(r['signal_date'])[:10]
            for r in paper.query(SIGNAL_DATES_SQL, [since_param, until_param])
        ]

        selected_days, older_desc = _select_dates(
            all_dates,
            effective_paper_day=effective_paper_day,
            to_l3_identity=to_id['l3_identity'],
            max_days=args.max_days,
            since_explicit=since_day is not None,
            allow_post_change=args.allow_post_change,
            cache=cache,
            paper=paper,
            learning=learning,
        )

        if from_policy is None:
            lookback_candidates = list(reversed(selected_days)) + older_desc[:FROM_POLICY_LOOKBACK_DAYS]
            try:
                from_policy, from_source = resolve_from_policy_from_snapshots(
                    lookback_candidates,
                    cache=cache,
                    paper=paper,
                    learning=learning,
                    from_identity=from_id,
                )
            except FailClosedError as exc:
                if exc.code != 'from_policy_unresolved' or since_day is None or len(older_desc) >= FROM_POLICY_LOOKBACK_DAYS:
                    raise
                prev_day = (date.fromisoformat(since_day) - timedelta(days=1)).isoformat()
                earlier = [
                    str(r['signal_date'])[:10]
                    for r in paper.query(SIGNAL_DATES_SQL, ['0000-01-01', prev_day])
                ]
                extra = [d for d in reversed(earlier) if d not in lookback_candidates]
                from_policy, from_source = resolve_from_policy_from_snapshots(
                    extra[: FROM_POLICY_LOOKBACK_DAYS - len(older_desc)],
                    cache=cache,
                    paper=paper,
                    learning=learning,
                    from_identity=from_id,
                )

        if args.allow_post_change:
            print(
                'WARNING: --allow-post-change is diagnostic only; DO NOT build a formal D-12 receipt from this file.',
                file=sys.stderr,
            )

        days_out: list[dict[str, Any]] = []
        aborted: dict[str, Any] | None = None
        for day in selected_days:
            if in_avoid_window(clock()):
                aborted = {'reason': 'aborted_avoid_window', 'next_date': day}
                break
            days_out.append(
                replay_pair_for_date(
                    day,
                    effective_paper_day=effective_paper_day,
                    from_policy=from_policy,
                    to_policy=to_policy,
                    from_policy_identity=from_id['allocator_identity'],
                    to_policy_identity=to_id['allocator_identity'],
                    to_l3_identity=to_id['l3_identity'],
                    paper=paper,
                    learning=learning,
                    cache=cache,
                    run_fn=run_fn,
                    allocate_module=allocate_module,
                    runtime_module=runtime_module,
                    is_v2_fn=is_v2_fn,
                    time_limit=r13.PRODUCTION_TIME_LIMIT,
                )
            )

        compared_repro, na_diag_repro, na_repro_failures = _collect_from_reproduction(
            days_out, from_id['allocator_identity']
        )
        if aborted is None and not compared_repro and not na_diag_repro:
            raise FailClosedError(
                'no_reproduction_day',
                'no compared or arm_absent_in_new_set day with stored_policy_identity == from.allocator_identity',
            )

        all_repro = compared_repro + na_diag_repro
        code_sha, tool_git_sha, tool_sha_source = _resolve_git_metadata(args.tool_git_sha)
        within_threshold = bool(all_repro) and (max(all_repro) <= MAX_REPRODUCTION_ERROR) and not na_repro_failures
        run_meta: dict[str, Any] = {
            'started_at': start_now.astimezone(TW).isoformat(timespec='seconds'),
            'seconds': round(time.perf_counter() - wall_started, 6),
            'time_limit': r13.PRODUCTION_TIME_LIMIT,
            'queries': queries,
            'rows_returned': rows_returned,
            'allow_post_change': bool(args.allow_post_change),
            'aborted': aborted,
            'from_reproduction': {
                'days': len(all_repro),
                'compared_days': len(compared_repro),
                'na_diagnostic_days': len(na_diag_repro),
                'max_error': max(all_repro) if all_repro else None,
                'threshold': MAX_REPRODUCTION_ERROR,
                'within_threshold': within_threshold,
            },
        }
        if tool_sha_source and tool_sha_source != 'origin_main':
            run_meta['tool_git_sha_source'] = tool_sha_source

        payload = {
            'schema_version': SCHEMA_VERSION,
            'code_sha': code_sha,
            'tool': TOOL_PATH,
            'tool_git_sha': tool_git_sha,
            'l3_identity': to_id['l3_identity'],
            'from_policy_identity': from_id['allocator_identity'],
            'to_policy_identity': to_id['allocator_identity'],
            'policy_sources': {'from': from_source, 'to': to_source},
            'run': run_meta,
            'days': days_out,
        }

        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
            encoding='utf-8',
        )

        summary = _build_summary(
            days_out,
            from_policy_identity=from_id['allocator_identity'],
            run_meta=run_meta,
            out_path=args.out,
        )
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        if aborted is not None:
            return EXIT_ABORTED
        if na_repro_failures:
            details = ', '.join(f'{d}(status={st},err={err:.3e})' for d, st, err in na_repro_failures)
            print(
                f'd12_allocator_replay fail-closed: from_reproduction_exceeded: '
                f'from-arm reproduction failed on arm_absent_in_new_set day(s): {details}',
                file=sys.stderr,
            )
            return EXIT_FAIL_CLOSED
        return EXIT_OK

    except FailClosedError as exc:
        print(f'd12_allocator_replay fail-closed: {exc}', file=sys.stderr)
        return EXIT_FAIL_CLOSED


# ============================================================================
# Card #955 Item B (SA Decision #4) — Additive PG-Native SQL Constants
# (0 deleted lines; D1 execution path untouched byte-for-byte)
# ============================================================================

SIGNAL_DATES_PG_SQL = (
    'SELECT DISTINCT signal_date FROM paper.l4_portfolio_plans_v1 WHERE account_id=1 AND activated=1 '
    'AND signal_date BETWEEN $1 AND $2 ORDER BY signal_date ASC'
)
MARKET_NEXT_SESSION_PG_SQL = (
    "SELECT MIN(date) AS entry FROM market.canonical_market_daily WHERE stock_id='0050' "
    "AND source='finlab.price' AND date>$1"
)


if __name__ == '__main__':
    sys.exit(main())
