"""Execution-aware OPB v3 arm replay (O4): entry gate + intraday exit rules.

Replays every arm of an execution-aware OPB v3 policy on frozen allocation
contexts using shioaji-research minute kbars and the Worker TS Node CLI
(`/app/worker-dist/src/lib/opbExecutionReplayCli.js`).

Ownership boundaries (strict single-owner):
- Entry gate & intraday exit rules (E1-E5, E7) and config parsing live ONLY in
  Worker TS (`opbExecutionReplayCli.ts`). Python passes raw KV/PIT configs and
  raw research kbars; Python never duplicates gate/exit defaults or seal rules.
- Own-book tranche re-solves on s_2..s_H call `l4_distribution_runtime.run`
  with the tranche's closing holdings from s_{k-1} and read `targets` and
  `sealed_execution.exit_rules` directly from the returned plan.
- Ledger writes go to `l4_opb_arm_replay_v3` (insert-or-verify).
"""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any, Callable

from services.l4_distribution import digest
from services.l4_numeric_contract import MIN_RETURN_OBSERVATIONS, WEIGHT_SUPPORT
from services.l4_opb_selection import (
    IDENTICAL_BOOK_TOLERANCE,
    LEDGER_SCHEMA_V3,
    MAX_EXIT_WINDOW,
    REWARD_EXECUTION_AWARE,
    ROW_COUNTERFACTUAL_INERT,
    ROW_LIVE,
    _same_book,
    context_identity,
    market_proxy,
)

logger = logging.getLogger(__name__)

STATUS_EXEC_UNAVAILABLE = 'exec_unavailable'
# Engineering bounds (SPEC §3.3, §4.3); not trading parameters.
RESEARCH_QUOTA_SAFETY_BUFFER_BYTES = 104_857_600  # 100 MiB
MAX_SYMBOL_SESSIONS_PER_EXECUTION = 600
EXEC_RETRY_MAX_NIGHTS = 3
GCS_BARS_PREFIX = 'opb-exec-bars/v1'
ESTIMATED_BYTES_PER_SYMBOL_SESSION = 15_000
RESEARCH_BATCH_CHUNK_SIZE = 64
PAPER_OR_RANGE_LAUNCH_DATE = '2026-12-04'
OR_LOW_SOURCE_TABLE = 'paper_or_range_v1'
OR_LOW_SOURCE_RESEARCH_KBAR = 'research_kbar_or15'
INCUMBENT_ORDERS_LIMIT = 64
_CORPORATE_ACTION_RATIO_TOL = 1e-4

EXECUTION_LIMITS = (
    'no_odd_lot_partial_fill',
    'no_orderbook_depth',
    'no_intraday_data_outage_sim',
    'no_cross_tranche_cash_competition',
    'incumbent_s_day_pending_exit_not_reconstructed',
)

COLUMNS_V3 = (
    'context_identity', 'signal_date', 'arm_digest', 'session_offset', 'arm_id',
    'schema_version', 'reward_semantic', 'row_kind', 'status', 'known_date',
    'arm_piece', 'base_piece', 'market_piece',
    'arm_exposure', 'base_exposure', 'arm_exec_exposure', 'base_exec_exposure',
    'exit_window', 'exec_identical', 'delta', 'effective_digest',
    'weights_json', 'current_json', 'execution_json',
    'bars_digest', 'gate_params_digest', 'gate_source_digest',
    'exit_params_digest', 'exit_source_digest', 'params_source',
    'score_source', 'snapshot_id', 'plan_id', 'replay_plan_id',
    'consistency', 'payload_checksum', 'materialized_at',
)

_TAIPEI_TZ = timezone(timedelta(hours=8))
_DEFAULT_CLI_PATH = '/app/worker-dist/src/lib/opbExecutionReplayCli.js'
_SAFE_SUBPROCESS_ENV_KEYS = ('PATH', 'HOME', 'SystemRoot', 'WINDIR', 'NODE_PATH')


class ExecQuotaExceeded(RuntimeError):
    """Raised when research quota or per-execution symbol-session cap is reached."""


class ExecUnavailableError(RuntimeError):
    """Raised when execution data, CLI, or tranche re-solve fails."""


# ---------------------------------------------------------------------------
# Node CLI Subprocess Bridge (Single Owner for Gate/Exit Rules & Digests)
# ---------------------------------------------------------------------------

def invoke_exec_cli(
    payload: dict[str, Any],
    *,
    cli_path: str | Path | None = None,
    node_bin: str | None = None,
    timeout: int = 60,
) -> dict[str, Any]:
    """Invoke Worker TS `opbExecutionReplayCli` via stdin/stdout JSON."""
    raw_path = cli_path or os.environ.get('OPB_EXEC_REPLAY_CLI') or _DEFAULT_CLI_PATH
    path = Path(raw_path)
    node = node_bin or shutil.which('node')
    if not node or not path.is_file():
        raise ValueError('opb_exec_cli_missing')
    cmd = ([node, '--import', 'tsx', str(path.resolve())]
           if path.suffix in ('.ts', '.mts') else [node, str(path.resolve())])
    clean_env = {k: os.environ[k] for k in _SAFE_SUBPROCESS_ENV_KEYS if k in os.environ}
    raw_input = json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n'
    try:
        proc = subprocess.run(
            cmd,
            input=raw_input,
            capture_output=True,
            text=True,
            encoding='utf-8',
            env=clean_env,
            timeout=timeout,
            creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
        )
    except subprocess.TimeoutExpired as exc:
        raise ExecUnavailableError('opb_exec_cli_timeout') from exc
    except OSError as exc:
        raise ExecUnavailableError(f'opb_exec_cli_os_error:{type(exc).__name__}') from exc
    stdout = (proc.stdout or '').strip()
    stderr = (proc.stderr or '').strip()
    parsed = None
    if stdout:
        try:
            parsed = json.loads(stdout)
        except json.JSONDecodeError:
            parsed = None
    if proc.returncode != 0 or not isinstance(parsed, dict) or parsed.get('ok') is not True:
        code = None
        if isinstance(parsed, dict) and parsed.get('error'):
            code = str(parsed['error'])
        elif stderr:
            try:
                err_obj = json.loads(stderr.splitlines()[-1])
                code = str(err_obj.get('error') or stderr[:200])
            except Exception:
                code = stderr[:200]
        else:
            code = f'exit_{proc.returncode}'
        raise ExecUnavailableError(f'opb_exec_cli_failed:{code}')
    return parsed


# ---------------------------------------------------------------------------
# Research Batch + Usage Quota + GCS Cache
# ---------------------------------------------------------------------------

def _default_research_url() -> str:
    url = os.environ.get('S12_RESEARCH_KBARS_URL', '').strip().rstrip('/')
    if not url:
        raise ExecUnavailableError('opb_exec_research_url_missing')
    return url


def _default_research_token() -> str:
    token = os.environ.get('PROXY_SERVICE_TOKEN', '').strip()
    if not token:
        raise ExecUnavailableError('opb_exec_research_token_missing')
    return token


def _default_usage_fetch() -> dict[str, Any]:
    import httpx
    resp = httpx.get(
        f'{_default_research_url()}/usage',
        headers={'Authorization': f'Bearer {_default_research_token()}'},
        timeout=30.0,
        follow_redirects=False,
    )
    if resp.status_code != 200:
        raise ExecUnavailableError(f'opb_exec_usage_http_{resp.status_code}')
    return resp.json()


def _default_research_batch_fetch(symbols: list[str], start: str, end: str) -> tuple[dict[str, list[dict[str, Any]]], int]:
    import httpx
    resp = httpx.post(
        f'{_default_research_url()}/kbars/batch',
        json={'symbols': list(symbols), 'start': start, 'end': end, 'limit': 5000},
        headers={'Authorization': f'Bearer {_default_research_token()}'},
        timeout=120.0,
        follow_redirects=False,
    )
    if resp.status_code != 200:
        raise ExecUnavailableError(f'opb_exec_kbars_http_{resp.status_code}')
    raw_bytes = len(resp.content)
    data = resp.json()
    return _normalize_batch_response(data, symbols), raw_bytes


def _normalize_batch_response(data: Any, symbols: list[str]) -> dict[str, list[dict[str, Any]]]:
    """Accept either `/kbars/batch` `{results: [{symbol, status, data}]}` or `{sym: [...]}`."""
    if isinstance(data, dict) and isinstance(data.get('results'), list):
        out: dict[str, list[dict[str, Any]]] = {s: [] for s in symbols}
        for item in data['results']:
            sym = str(item.get('symbol') or '')
            if sym in out and item.get('status', 'ok') == 'ok':
                out[sym] = list(item.get('data') or [])
        return out
    if isinstance(data, dict):
        return {s: list(data.get(s) or []) for s in symbols}
    raise ExecUnavailableError('opb_exec_kbars_payload_invalid')


def _bar_cache_key(symbol: str, trade_date: str) -> str:
    return f'{GCS_BARS_PREFIX}/{trade_date}/{symbol}.json'


def _read_gcs_bars(bucket: Any, symbol: str, trade_date: str) -> tuple[list[dict[str, Any]], str] | None:
    if bucket is None:
        return None
    blob = bucket.blob(_bar_cache_key(symbol, trade_date))
    try:
        if hasattr(blob, 'exists') and not blob.exists():
            return None
        raw = blob.download_as_bytes()
    except Exception:
        return None
    try:
        packet = json.loads(raw.decode('utf-8'))
        rows = packet['rows']
        expected = digest({'symbol': symbol, 'date': trade_date, 'rows': rows})
        if packet.get('bars_digest') != expected:
            return None
        return rows, expected
    except Exception:
        return None


def _write_gcs_bars(bucket: Any, symbol: str, trade_date: str, rows: list[dict[str, Any]], bars_digest: str) -> None:
    if bucket is None or not rows:
        return
    payload = json.dumps(
        {'symbol': symbol, 'date': trade_date, 'rows': rows, 'bars_digest': bars_digest},
        sort_keys=True,
        separators=(',', ':'),
        allow_nan=False,
    ).encode('utf-8')
    blob = bucket.blob(_bar_cache_key(symbol, trade_date))
    try:
        blob.upload_from_string(payload, content_type='application/json')
    except Exception:
        logger.warning('[L4 OPB exec] GCS cache write failed for %s %s', symbol, trade_date, exc_info=True)


def fetch_bars_cached(
    symbol_dates: list[tuple[str, str]] | set[tuple[str, str]],
    *,
    bucket: Any = None,
    research_fetch: Callable[[list[str], str, str], Any] | None = None,
    usage_fetch: Callable[[], dict[str, Any]] | None = None,
    session_counter: dict[str, int] | None = None,
) -> tuple[dict[tuple[str, str], list[dict[str, Any]]], str]:
    """Fetch minute kbars with GCS cache, per-execution cap (600), and usage safety buffer.

    Returns `(bars_by_key, overall_bars_digest)`. Raises `ExecQuotaExceeded` before
    sending any batch request if either the per-execution cap or remaining research
    quota threshold would be violated.
    """
    counter = session_counter if session_counter is not None else {'count': 0, 'research_bytes': 0}
    counter.setdefault('count', 0)
    counter.setdefault('research_bytes', 0)

    ordered = sorted({(str(sym), str(day)[:10]) for sym, day in symbol_dates})
    bars: dict[tuple[str, str], list[dict[str, Any]]] = {}
    digests: dict[str, str] = {}
    misses_by_date: dict[str, list[str]] = {}

    for sym, day in ordered:
        cached = _read_gcs_bars(bucket, sym, day)
        if cached is not None:
            rows, d = cached
            bars[(sym, day)] = rows
            digests[f'{day}:{sym}'] = d
        else:
            misses_by_date.setdefault(day, []).append(sym)

    total_misses = sum(len(syms) for syms in misses_by_date.values())
    if total_misses > 0:
        if counter['count'] + total_misses > MAX_SYMBOL_SESSIONS_PER_EXECUTION:
            raise ExecQuotaExceeded('opb_exec_symbol_session_cap')
        usage = (usage_fetch or _default_usage_fetch)()
        remaining = usage.get('remaining_bytes') if isinstance(usage, dict) else None
        if isinstance(remaining, bool) or not isinstance(remaining, (int, float)) or not math.isfinite(remaining):
            raise ExecUnavailableError('opb_exec_usage_remaining_invalid')
        needed_bytes = total_misses * ESTIMATED_BYTES_PER_SYMBOL_SESSION
        if remaining < needed_bytes * 2 + RESEARCH_QUOTA_SAFETY_BUFFER_BYTES:
            raise ExecQuotaExceeded('opb_exec_research_quota_low')

        fetcher = research_fetch or _default_research_batch_fetch
        for day in sorted(misses_by_date):
            syms = sorted(misses_by_date[day])
            for offset in range(0, len(syms), RESEARCH_BATCH_CHUNK_SIZE):
                chunk = syms[offset:offset + RESEARCH_BATCH_CHUNK_SIZE]
                raw_resp = fetcher(chunk, day, day)
                if isinstance(raw_resp, tuple) and len(raw_resp) == 2:
                    chunk_map, chunk_bytes = raw_resp
                    chunk_map = _normalize_batch_response(chunk_map, chunk)
                    chunk_bytes = int(chunk_bytes)
                else:
                    chunk_map = _normalize_batch_response(raw_resp, chunk)
                    chunk_bytes = len(json.dumps(chunk_map, sort_keys=True, separators=(',', ':')).encode('utf-8'))
                counter['count'] += len(chunk)
                counter['research_bytes'] += max(0, chunk_bytes)
                for sym in chunk:
                    rows = list(chunk_map.get(sym) or [])
                    d = digest({'symbol': sym, 'date': day, 'rows': rows})
                    bars[(sym, day)] = rows
                    digests[f'{day}:{sym}'] = d
                    _write_gcs_bars(bucket, sym, day, rows, d)

    return bars, digest(digests)


# ---------------------------------------------------------------------------
# PIT Execution Params Reader (paper_execution_params_daily_v1)
# ---------------------------------------------------------------------------

def _fees_from_pit_meta(meta: dict[str, Any]) -> dict[str, float]:
    """Single-owner trading fee extraction from TS CLI `meta.exitParams` (fail closed, zero defaults)."""
    exit_params = meta.get('exitParams') if isinstance(meta, dict) else None
    if not isinstance(exit_params, dict):
        raise ValueError('opb_exec_fees_missing')
    commission = exit_params.get('commission')
    tax = exit_params.get('tax')
    if (isinstance(commission, bool) or not isinstance(commission, (int, float)) or not math.isfinite(commission) or commission < 0
            or isinstance(tax, bool) or not isinstance(tax, (int, float)) or not math.isfinite(tax) or tax < 0):
        raise ValueError('opb_exec_fees_missing')
    return {'buy_cost': float(commission), 'sell_cost': float(commission) + float(tax)}


def _tw_date_of_utc_timestamp(ts: Any) -> str:
    text = str(ts or '').strip().replace(' ', 'T').replace('Z', '+00:00')
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (dt + timedelta(hours=8)).date().isoformat()


def _summarize_or_low_source(sources: dict[str, str]) -> str:
    if not sources:
        return 'none'
    unique = sorted(set(sources.values()))
    return unique[0] if len(unique) == 1 else '+'.join(unique)


def _execution_limits_for_sources(sources: dict[str, str]) -> list[str]:
    limits = list(EXECUTION_LIMITS)
    if OR_LOW_SOURCE_RESEARCH_KBAR in sources.values():
        limits.append('incumbent_pre_1204_or_low_from_research_kbar_or15')
    return limits


def _apply_session_corporate_action(
    pos: dict[str, Any],
    *,
    prev_adj_factor: float,
    cur_adj_factor: float,
    trade_day: str,
) -> None:
    """Apply corporate-action price-coordinate adjustment between `prev_day` and `trade_day`
    matching prod `adjustCanonicalCorporatePriceBasis` (price basis only, never shares)."""
    if not (math.isfinite(prev_adj_factor) and prev_adj_factor > 0 and math.isfinite(cur_adj_factor) and cur_adj_factor > 0):
        raise ExecUnavailableError(f'corporate_action_factor_invalid:{pos.get("symbol")}:{trade_day}')
    step_f = float(prev_adj_factor) / float(cur_adj_factor)
    if abs(step_f - 1.0) <= _CORPORATE_ACTION_RATIO_TOL:
        return
    adj_entry = {'effectiveDate': trade_day, 'factor': step_f}
    pos['entryPrice'] = float(pos['entryPrice']) * step_f
    if pos.get('entryOrLow') is not None:
        pos['entryOrLow'] = float(pos['entryOrLow']) * step_f
    pos['priceAdjustments'] = [*(pos.get('priceAdjustments') or []), adj_entry]
    if isinstance(pos.get('swingState'), dict):
        sw = pos['swingState']
        sw['entryPrice'] = float(sw['entryPrice']) * step_f
        if sw.get('entryOrLow') is not None:
            sw['entryOrLow'] = float(sw['entryOrLow']) * step_f
        sw['priceAdjustments'] = [*(sw.get('priceAdjustments') or []), adj_entry]


def load_incumbent_pit_states(
    paper: Any,
    market: Any,
    *,
    signal_date: str,
    symbols: list[str],
    proxy: str,
    or15_bar_loader: Callable[[str, str], list[dict[str, Any]]] | None = None,
    cli_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    raw_trading_config: dict[str, Any] | None = None,
    raw_risk_config: dict[str, Any] | None = None,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Reconstruct prod PIT swing state as of end-of-day `signal_date` for incumbent holdings
    (Wei 12/18 AQ Q1(a) & Q2(b), CR r2 必修-9 & 必修-10):
      - Swing overwrite rule (`paperEntryTasks.ts:2472-2487,2531-2538`): same-day continuation
        fills preserve first fill price & date; cross-day adds (or distinct authorization)
        overwrite entryDate/entryPrice with that day's first fill.
      - Corporate actions (`canonicalTradeLifecycle.ts:169-170`): reconstruct `priceAdjustments`
        from `canonical_market_daily` `adj_close/close` ratio steps in `(entryDate, signal_date]`.
      - `entryOrLow`: read `paper_or_range_v1` (PK); for `entryDate < 2026-12-04` when absent,
        recompute OR15 low via TS CLI `mode='or15'` (same SPEC §2.1 owner) and mark
        `orLowSource='research_kbar_or15'`; `entryDate >= 2026-12-04` always requires
        `paper_or_range_v1` (fail closed otherwise).

    Queries used (all indexed, zero SCAN):
      - `paper_orders`: `idx_paper_orders_symbol(symbol, created_at DESC)`
      - `paper_or_range_v1`: PK `(account_id, trade_date, symbol)`
      - `canonical_market_daily`: PK `(stock_id, date, source)`
    Fails closed (`ExecUnavailableError`) if any incumbent lacks PIT buy order, OR low, or prior closes.
    """
    ordered_syms = sorted(set(symbols))
    if not ordered_syms:
        return {}, []
    # End of Taiwan calendar day `signal_date` (23:59:59 TW = 15:59:59 UTC).
    end_utc = f'{signal_date} 15:59:59'
    states: dict[str, dict[str, Any]] = {}
    earliest_entry: str | None = None

    for sym in ordered_syms:
        order_rows = paper.query(
            'SELECT side, shares, price, created_at, note FROM paper_orders '
            f'WHERE symbol=? AND created_at<=? AND +account_id=1 ORDER BY created_at DESC LIMIT {INCUMBENT_ORDERS_LIMIT}',
            [sym, end_utc],
        )
        ordered_orders = list(reversed(order_rows or []))
        qty = 0.0
        lot_entry_date: str | None = None
        lot_entry_price: float | None = None
        lot_entry_auth_id: str | None = None
        lot_entry_idx = -1
        saw_full_reset = False

        for i, row in enumerate(ordered_orders):
            side = str(row.get('side') or '').lower()
            sh = float(row.get('shares') or 0.0)
            px = float(row.get('price') or 0.0)
            if sh <= 0 or not (math.isfinite(px) and px > 0):
                continue
            if side == 'buy':
                order_date = _tw_date_of_utc_timestamp(row['created_at'])
                note_raw = row.get('note')
                order_auth_id: str | None = None
                if isinstance(note_raw, str) and note_raw.startswith('{'):
                    try:
                        parsed = json.loads(note_raw)
                        if isinstance(parsed, dict) and isinstance(parsed.get('entry_authorization'), dict):
                            raw_id = parsed['entry_authorization'].get('id')
                            if isinstance(raw_id, str) and raw_id.strip():
                                order_auth_id = raw_id.strip()
                    except Exception:
                        order_auth_id = None
                # Prod paperEntryTasks.ts:2487,2531-2538:
                # Same-day continuation preserves first fill's entryDate/entryPrice;
                # fresh open, cross-day add, or distinct same-day authorization overwrites state.
                is_continuation = (
                    qty > 1e-9
                    and lot_entry_date == order_date
                    and (not order_auth_id or not lot_entry_auth_id or order_auth_id == lot_entry_auth_id)
                )
                if not is_continuation:
                    lot_entry_date = order_date
                    lot_entry_price = px
                    lot_entry_auth_id = order_auth_id
                    lot_entry_idx = i
                qty += sh
            elif side == 'sell':
                qty = max(0.0, qty - sh)
                if qty <= 1e-9:
                    qty = 0.0
                    lot_entry_date = None
                    lot_entry_price = None
                    lot_entry_auth_id = None
                    lot_entry_idx = -1
                    saw_full_reset = True

        # CR r2 建議-1: fail closed if LIMIT 64 truncated history right at the current lot start.
        if len(ordered_orders) >= INCUMBENT_ORDERS_LIMIT and not saw_full_reset and lot_entry_idx == 0:
            raise ExecUnavailableError(f'incumbent_pit_orders_truncated:{sym}:{signal_date}')

        if (
            lot_entry_date is None
            or lot_entry_price is None
            or qty <= 1e-9
            or lot_entry_date > signal_date
        ):
            raise ExecUnavailableError(f'incumbent_pit_orders_missing:{sym}:{signal_date}')
        if not (math.isfinite(lot_entry_price) and lot_entry_price > 0):
            raise ExecUnavailableError(f'incumbent_pit_entry_price_invalid:{sym}:{signal_date}')

        # Lookup entryOrLow:
        # 1) Always check paper_or_range_v1 (PK lookup) first.
        # 2) Pre-2026-12-04 only (Wei AQ Q2(b)): recompute via TS CLI mode='or15' (SPEC §2.1 single owner).
        # 3) From 2026-12-04 onward: paper_or_range_v1 is mandatory (fail closed on miss).
        entry_or_low: float | None = None
        or_low_source: str | None = None
        try:
            or_rows = paper.query(
                'SELECT or_low FROM paper_or_range_v1 WHERE account_id=1 AND trade_date=? AND symbol=?',
                [lot_entry_date, sym],
            )
            if or_rows and or_rows[0].get('or_low') is not None:
                val = float(or_rows[0]['or_low'])
                if math.isfinite(val) and val > 0:
                    entry_or_low = val
                    or_low_source = OR_LOW_SOURCE_TABLE
        except Exception as exc:
            if 'no such table' not in str(exc).lower():
                raise

        if entry_or_low is None:
            if lot_entry_date < PAPER_OR_RANGE_LAUNCH_DATE:
                if or15_bar_loader is None or cli_runner is None:
                    raise ExecUnavailableError(f'incumbent_pit_or_low_kbar_missing:{sym}:{lot_entry_date}')
                entry_kbars = or15_bar_loader(sym, lot_entry_date)
                if not entry_kbars:
                    raise ExecUnavailableError(f'incumbent_pit_or_low_kbar_missing:{sym}:{lot_entry_date}')
                or_resp = cli_runner({
                    'mode': 'or15',
                    'tradeDate': lot_entry_date,
                    'rawTradingConfig': raw_trading_config or {},
                    'rawRiskConfig': raw_risk_config,
                    'targets': [{'symbol': sym, 'rawKbars': list(entry_kbars)}],
                })
                or_res = (or_resp.get('results') or {}).get(sym) if isinstance(or_resp, dict) else None
                if not isinstance(or_res, dict) or or_res.get('orLow') is None:
                    raise ExecUnavailableError(f'incumbent_pit_or_low_kbar_missing:{sym}:{lot_entry_date}')
                val = float(or_res['orLow'])
                if not (math.isfinite(val) and val > 0):
                    raise ExecUnavailableError(f'incumbent_pit_or_low_kbar_missing:{sym}:{lot_entry_date}')
                entry_or_low = val
                or_low_source = OR_LOW_SOURCE_RESEARCH_KBAR
            else:
                raise ExecUnavailableError(f'incumbent_pit_or_low_missing:{sym}:{lot_entry_date}')

        # CR r2 必修-10: reconstruct corporate action priceAdjustments from canonical_market_daily
        # `adj_close / close` ratio transitions across (entryDate, signal_date].
        close_rows = market.query(
            "SELECT date, close, adj_close FROM canonical_market_daily "
            "WHERE stock_id=? AND source='finlab.price' AND date>=? AND date<=? ORDER BY date",
            [sym, lot_entry_date, signal_date],
        )
        prior_closes: list[dict[str, Any]] = []
        adj_ratios: list[float] = []
        for r in (close_rows or []):
            raw_c = r.get('close')
            adj_c = r.get('adj_close')
            if raw_c is None or adj_c is None:
                continue
            c_val = float(raw_c)
            ac_val = float(adj_c)
            if math.isfinite(c_val) and c_val > 0 and math.isfinite(ac_val) and ac_val > 0:
                prior_closes.append({'date': str(r['date'])[:10], 'close': c_val})
                adj_ratios.append(ac_val / c_val)
        if not prior_closes:
            raise ExecUnavailableError(f'incumbent_pit_prior_closes_missing:{sym}:{lot_entry_date}')

        price_adjustments: list[dict[str, Any]] = []
        cum_factor = 1.0
        for i in range(1, len(adj_ratios)):
            step_f = adj_ratios[i - 1] / adj_ratios[i]
            if abs(step_f - 1.0) > _CORPORATE_ACTION_RATIO_TOL:
                price_adjustments.append({'effectiveDate': prior_closes[i]['date'], 'factor': float(step_f)})
                cum_factor *= float(step_f)

        states[sym] = {
            'entryDate': lot_entry_date,
            'entryPrice': float(lot_entry_price * cum_factor),
            'entryOrLow': float(entry_or_low * cum_factor),
            'orLowSource': str(or_low_source),
            'priceAdjustments': price_adjustments,
            'priorCloses': prior_closes,
        }
        if earliest_entry is None or lot_entry_date < earliest_entry:
            earliest_entry = lot_entry_date

    cal_rows = market.query(
        "SELECT date FROM canonical_market_daily "
        "WHERE stock_id=? AND source='finlab.price' AND date>=? AND date<=? ORDER BY date",
        [proxy, earliest_entry, signal_date],
    ) if earliest_entry is not None else []
    prior_calendar = [str(r['date'])[:10] for r in (cal_rows or [])]
    if earliest_entry is not None and (not prior_calendar or prior_calendar[0] > earliest_entry):
        raise ExecUnavailableError(f'incumbent_pit_calendar_missing:{earliest_entry}:{signal_date}')
    return states, prior_calendar


def load_pit_execution_params(
    paper: Any,
    trade_date: str,
    *,
    raw_trading_config: dict[str, Any],
    raw_risk_config: dict[str, Any] | None = None,
    cli_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Load PIT execution params for `trade_date` (PK read) and verify via Node CLI.

    Never duplicates gate/exit defaults in Python: `exit_window` and all four
    digests come strictly from the TS CLI response `meta`.

    CR r1 必修-6: `booking_time_kv` fallback is ONLY allowed for pre-launch history /
    warm start (`first_snapshot_date is None or trade_date < first_snapshot_date`).
    Once `paper_execution_params_daily_v1` has a snapshot on or before `trade_date`,
    a missing row fails closed (`ExecUnavailableError`) so retry handles it instead
    of silently using replay-time KV.
    """
    rows = []
    first_snapshot_date: str | None = None
    if paper is not None:
        try:
            rows = paper.query(
                'SELECT raw_config_json,risk_params_json,gate_params_digest,gate_source_digest,'
                'exit_params_digest,exit_source_digest,payload_checksum '
                'FROM paper_execution_params_daily_v1 WHERE trade_date=?',
                [trade_date],
            )
            if not rows:
                first_rows = paper.query('SELECT MIN(trade_date) AS first_date FROM paper_execution_params_daily_v1')
                if first_rows and first_rows[0].get('first_date'):
                    first_snapshot_date = str(first_rows[0]['first_date'])[:10]
        except Exception as exc:
            if 'no such table' not in str(exc).lower():
                raise
            rows = []

    runner = cli_runner or invoke_exec_cli
    if rows:
        snap = rows[0]
        params_source = 'worker_daily_snapshot'
        cfg = json.loads(snap['raw_config_json']) if isinstance(snap['raw_config_json'], str) else snap['raw_config_json']
        raw_risk = snap.get('risk_params_json')
        risk = json.loads(raw_risk) if isinstance(raw_risk, str) and raw_risk else (raw_risk if isinstance(raw_risk, dict) else None)
        resp = runner({'mode': 'params', 'rawTradingConfig': cfg, 'rawRiskConfig': risk})
        meta = resp['meta']
        if (snap.get('gate_params_digest') != meta.get('gateParamsDigest')
                or snap.get('exit_params_digest') != meta.get('exitParamsDigest')):
            raise ValueError('opb_exec_pit_params_digest_mismatch')
    else:
        if first_snapshot_date is not None and trade_date >= first_snapshot_date:
            raise ExecUnavailableError(f'opb_exec_pit_snapshot_missing_post_launch:{trade_date}')
        params_source = 'booking_time_kv'
        cfg = raw_trading_config
        risk = raw_risk_config
        resp = runner({'mode': 'params', 'rawTradingConfig': cfg, 'rawRiskConfig': risk})
        meta = resp['meta']

    exit_window = meta.get('exitWindow')
    if type(exit_window) is not int or not 1 <= exit_window <= MAX_EXIT_WINDOW:
        raise ValueError('opb_exec_exit_window_invalid')
    return {
        'raw_trading_config': cfg,
        'raw_risk_config': risk,
        'params_source': params_source,
        'meta': meta,
        'exit_window': exit_window,
    }


# ---------------------------------------------------------------------------
# E7 Prod PortfolioRisk Event Reader (SPEC §2.2.2 #8 & §6.4 #6)
# ---------------------------------------------------------------------------

_TARGET_EXPOSURE_RE = re.compile(r'target(?:_?exposure|Exposure)\s*[=:]\s*([0-9]+(?:\.[0-9]+)?)')


def load_portfolio_risk_events(paper: Any, trade_date: str) -> list[dict[str, Any]]:
    """Read exogenous `[PortfolioRisk]` sell events for `trade_date` via indexed scan."""
    if paper is None:
        return []
    next_day = (date.fromisoformat(trade_date) + timedelta(days=1)).isoformat()
    rows = paper.query(
        "SELECT created_at, symbol, shares, price, note FROM paper_orders "
        "WHERE account_id=1 AND side='sell' AND created_at>=? AND created_at<? "
        "ORDER BY created_at",
        [trade_date, next_day],
    )
    events: list[dict[str, Any]] = []
    seen_minutes: set[int] = set()
    for row in rows:
        raw_note = row.get('note') or ''
        reason = ''
        target_exposure = None
        if isinstance(raw_note, str) and raw_note.lstrip().startswith('{'):
            try:
                parsed = json.loads(raw_note)
                reason = str(parsed.get('reason') or '')
                if parsed.get('targetExposure') is not None:
                    target_exposure = float(parsed['targetExposure'])
                elif parsed.get('target_exposure') is not None:
                    target_exposure = float(parsed['target_exposure'])
            except Exception:
                reason = raw_note
        else:
            reason = str(raw_note)
        if '[PortfolioRisk]' not in reason:
            continue
        if target_exposure is None:
            match = _TARGET_EXPOSURE_RE.search(reason)
            target_exposure = float(match.group(1)) if match else 0.0
        ts = datetime.fromisoformat(str(row['created_at']).replace(' ', 'T').replace('Z', '+00:00'))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        minute_ms = (int(ts.timestamp() * 1000) // 60_000) * 60_000
        if minute_ms in seen_minutes:
            continue
        seen_minutes.add(minute_ms)
        tw = datetime.fromtimestamp(minute_ms / 1000.0, tz=_TAIPEI_TZ)
        events.append({
            'minuteMs': minute_ms,
            'minute': tw.strftime('%H:%M'),
            'targetExposure': target_exposure,
            'reason': reason,
        })
    return events


# ---------------------------------------------------------------------------
# Own-Book Tranche Re-Solve (SPEC §2.2.2 #3 & #4, M11)
# ---------------------------------------------------------------------------

def _symbol_has_risk_history(history: Any, symbol: str) -> bool:
    if not isinstance(history, dict):
        return False
    if history.get('schema_version') == 'l4-dated-risk-v1':
        cov = (history.get('coverage') or {}).get(symbol)
        return (symbol in (history.get('returns') or {})
                and isinstance(cov, dict)
                and int(cov.get('observations') or 0) >= MIN_RETURN_OBSERVATIONS)
    series = history.get(symbol)
    return isinstance(series, list) and len(series) >= MIN_RETURN_OBSERVATIONS


def resolve_tranche_next_plan(
    *,
    snapshot_content: dict[str, Any],
    live_policy: dict[str, Any],
    arm_id: str,
    tranche_holdings: dict[str, dict[str, Any]],
    tranche_nav: float,
    run: Callable[..., Any] | None = None,
    frozen_override: Callable[..., Any] | None = None,
    artifact: dict[str, Any] | None = None,
    row_kind: str = ROW_LIVE,
) -> dict[str, Any]:
    """Re-solve `s_{k-1}`'s frozen snapshot using the tranche's OWN closing holdings.

    Returns the `_l4_portfolio_plan` object directly from `l4_distribution_runtime.run`,
    including `targets` and `sealed_execution.exit_rules` (never re-implemented here).
    """
    from services.l4_opb_arm_replay import _counterfactual_runtime
    if run is None:
        from services.l4_distribution_runtime import run

    inputs = snapshot_content['inputs']
    frozen = inputs['alpha_policy']['l4Distribution']
    runtime = deepcopy(frozen['runtime'])
    recommendations = deepcopy(inputs['recommendations'])
    history = inputs['return_history']

    orig_holdings = runtime['account'].get('holdings') or []
    by_orig = {str(h['symbol']): h for h in orig_holdings}
    rec_sectors = {
        str(r.get('symbol') or r.get('stock_id') or ''): str(r.get('sector') or 'UNKNOWN')
        for r in recommendations
        if isinstance(r, dict)
    }

    nav = float(tranche_nav)
    if not (math.isfinite(nav) and nav > 0):
        raise ValueError('opb_exec_tranche_nav_invalid')

    new_holdings = []
    total_mv = 0.0
    unrep_mv = 0.0
    unrep_count = 0
    for sym in sorted(tranche_holdings):
        pos = tranche_holdings[sym]
        shares = float(pos['shares'])
        price = float(pos['price'])
        if shares <= 0 or not (math.isfinite(price) and price > 0):
            continue
        mv = float(pos.get('market_value', shares * price))
        total_mv += mv
        if _symbol_has_risk_history(history, sym):
            if sym in by_orig:
                entry = deepcopy(by_orig[sym])
                entry.update(symbol=sym, shares=shares, price=price, market_value=mv)
            else:
                # CR r1 建議-3: never borrow another holding's sector/metadata for arm-unique holdings.
                entry = {
                    'symbol': sym,
                    'shares': shares,
                    'price': price,
                    'market_value': mv,
                    'sector': rec_sectors.get(sym, 'UNKNOWN'),
                }
            new_holdings.append(entry)
        else:
            # Arm-unique holding absent from s_{k-1}'s frozen risk history (dropped out
            # of pool and not held by prod): reserve its capital and slot; it stays
            # absent from plan['targets'] so E1/E2 do nothing and E3 skips via
            # ehat_target_missing (SPEC §2.2.4 #3), while E4/E5 still run in CLI.
            unrep_mv += mv
            unrep_count += 1

    runtime['account']['holdings'] = new_holdings
    runtime['account']['nav'] = nav
    runtime['account']['available_cash'] = max(0.0, nav - total_mv)

    if unrep_count > 0:
        limits = runtime['account'].get('risk_limits') or {}
        if 'exposure_cap' in limits and limits['exposure_cap'] is not None:
            limits['exposure_cap'] = max(0.0, float(limits['exposure_cap']) - unrep_mv / nav)
        if 'max_positions' in limits and isinstance(limits['max_positions'], int):
            limits['max_positions'] = max(1, limits['max_positions'] - unrep_count)

    if frozen_override is not None:
        runtime, recommendations = frozen_override(runtime, recommendations)

    limits = runtime['account']['risk_limits']
    halted = limits['exposure_cap'] == 0 or bool(limits.get('buys_halted'))
    counterfactual = live_policy['opb']['inert_counterfactual']
    if halted and counterfactual['enabled'] and row_kind == ROW_COUNTERFACTUAL_INERT:
        runtime = _counterfactual_runtime(runtime, counterfactual)

    policy = {**deepcopy(live_policy), 'runtime': runtime}
    if artifact is not None:
        if frozen_override is None or artifact.get('model_checksum') != live_policy['artifact'].get('model_checksum'):
            raise ValueError('l4_opb_arm_replay_artifact_override_invalid')
        policy['artifact'] = deepcopy(artifact)

    output = run(recommendations, policy, return_history=history, forced_arm=arm_id)
    return output[0]['_l4_portfolio_plan']


# ---------------------------------------------------------------------------
# §2.3 Session Piece, Terminal Mark & Execution-Path Equality (M3, M4, M12, M14)
# ---------------------------------------------------------------------------

def compute_exec_session_piece(
    *,
    nav: float,
    buy_cost: float,
    sell_cost: float,
    lots_start: dict[str, dict[str, float]],
    entry_fills: dict[str, dict[str, float]],
    exit_events: list[dict[str, Any]],
    session_close_adj: dict[str, float],
    is_terminal_session: bool = False,
) -> tuple[float, dict[str, float]]:
    """Compute exact §2.3 execution-aware session piece and end-of-session shares.

    Args:
        nav: Frozen tranche NAV (`NAV_S`).
        buy_cost: Buy transaction cost rate (commission).
        sell_cost: Sell transaction cost rate (commission + tax).
        lots_start: `{symbol: {'shares': q, 'ref_price_adj': R}}` held at session start
            (`open1_adj` on entry session for incumbents; `close_{k-1}_adj` on k >= 2).
        entry_fills: `{symbol: {'shares': q_buy, 'fill_price_adj': P_buy_adj}}` for
            filled entry buys/adds on session 1 ONLY. Unfilled buys MUST be omitted (M3).
        exit_events: List of `{'symbol', 'shares', 'adj_price'}` executed intraday.
        session_close_adj: `{symbol: close_k_adj}` adjusted close on session k.
        is_terminal_session: If True (`offset == exit_window`), remaining closing
            shares incur `sell_cost` terminal mark (M12).

    Returns:
        `(piece_k, closing_shares_by_symbol)`.
    """
    if not (math.isfinite(nav) and nav > 0):
        raise ValueError('opb_exec_piece_nav_invalid')

    exits_by_sym: dict[str, list[tuple[float, float]]] = {}
    for ev in exit_events:
        sym = str(ev['symbol'])
        q = float(ev['shares'])
        px = float(ev['adj_price'])
        if q > 0:
            exits_by_sym.setdefault(sym, []).append((q, px))

    symbols = sorted(set(lots_start) | set(entry_fills) | set(exits_by_sym))
    pnl = 0.0
    v_buy = 0.0
    v_sell = 0.0
    closing_shares: dict[str, float] = {}

    for sym in symbols:
        start_info = lots_start.get(sym)
        q_start = float(start_info['shares']) if start_info else 0.0
        r_start = float(start_info['ref_price_adj']) if start_info else 0.0

        fill_info = entry_fills.get(sym)
        q_buy = float(fill_info['shares']) if fill_info else 0.0
        p_buy = float(fill_info['fill_price_adj']) if fill_info else 0.0

        sym_exits = exits_by_sym.get(sym, [])
        q_sold_total = 0.0
        exit_proceeds = 0.0
        for q_e, p_e in sym_exits:
            q_sold_total += q_e
            exit_proceeds += q_e * p_e

        total_avail = q_start + q_buy
        if q_sold_total > total_avail + 1e-6:
            raise ValueError(f'opb_exec_oversell:{sym}')
        q_end = max(0.0, total_avail - q_sold_total)
        if q_end < 1e-9:
            q_end = 0.0

        close_adj = float(session_close_adj[sym]) if q_end > 0 else 0.0
        # Exact telescoping identity:
        # sum_e q_e * P_e + q_end * C_k - q_start * R_start - q_buy * P_buy
        pnl += exit_proceeds + q_end * close_adj - q_start * r_start - q_buy * p_buy
        v_buy += q_buy * p_buy
        v_sell += exit_proceeds
        if is_terminal_session and q_end > 0:
            v_sell += q_end * close_adj
        if q_end > 0:
            closing_shares[sym] = q_end

    piece = (pnl - buy_cost * v_buy - sell_cost * v_sell) / nav
    return float(piece), closing_shares


def execution_path_signature(
    entries: dict[str, dict[str, Any]],
    cumulative_exits: list[dict[str, Any]],
) -> str:
    """Canonical digest of an arm's entry fills and cumulative exit events through offset k."""
    norm_entries = {
        sym: {
            'dw': round(float(info.get('dw', 0.0)), 9),
            'filled': bool(info.get('filled')),
            'fill_ms': info.get('fill_ms'),
            'fill_price': round(float(info['fill_price']), 6) if info.get('fill_price') is not None else None,
            'reason': str(info.get('reason') or ''),
        }
        for sym, info in sorted(entries.items())
    }
    norm_exits = [
        {
            'offset': int(ev['offset']),
            'symbol': str(ev['symbol']),
            'minute': str(ev['minute']),
            'shares': round(float(ev['shares']), 6),
            'price': round(float(ev['price']), 6),
            'reason': str(ev['reason']),
        }
        for ev in cumulative_exits
    ]
    return digest({'entries': norm_entries, 'exits': norm_exits})


def is_exec_path_identical(
    arm_book: tuple[dict[str, float], dict[str, float]],
    base_book: tuple[dict[str, float], dict[str, float]],
    arm_exec_sig: str,
    base_exec_sig: str,
) -> bool:
    """True iff S-day books match within tolerance AND cumulative execution paths match (M14)."""
    return _same_book(arm_book, base_book) and arm_exec_sig == base_exec_sig


# ---------------------------------------------------------------------------
# Market Daily Price & Adjustment Factor Loader (PK Range Read, Zero SCAN)
# ---------------------------------------------------------------------------

def load_exec_daily_prices(
    symbols: set[str] | list[str],
    start_date: str,
    end_date: str,
    *,
    query: Callable[[str, list[Any]], list[dict[str, Any]]],
) -> dict[tuple[str, str], dict[str, float | None]]:
    """Load `(open, close, adj_open, adj_close, adj_factor)` from `canonical_market_daily`."""
    from services.forward_net_return import PRICE_SOURCES
    ordered = sorted(set(symbols))
    best: dict[tuple[str, str], tuple[int, dict[str, float | None]]] = {}
    for offset in range(0, len(ordered), 60):
        chunk = ordered[offset:offset + 60]
        marks = ','.join('?' for _ in chunk)
        rows = query(
            f'SELECT stock_id,date,source,open,close,adj_open,adj_close FROM canonical_market_daily '
            f"WHERE stock_id IN ({marks}) AND date>=? AND date<=? AND source IN ('finlab.price','finlab.rotc_price')",
            [*chunk, start_date, end_date],
        )
        for row in rows:
            key = (str(row['stock_id']), str(row['date'])[:10])
            priority = PRICE_SOURCES.index(row['source'])

            def _pos(field: str) -> float | None:
                val = row.get(field)
                if val is None:
                    return None
                f = float(val)
                return f if math.isfinite(f) and f > 0 else None

            raw_open = _pos('open')
            raw_close = _pos('close')
            adj_open = _pos('adj_open')
            adj_close = _pos('adj_close')
            # CR r5 必修-17: never cross-fill raw <-> adj or fabricate adj_factor=1.0 on half-NULL rows.
            adj_factor = (adj_close / raw_close) if (adj_close is not None and raw_close is not None) else None
            vals = {
                'open': raw_open,
                'close': raw_close,
                'adj_open': adj_open,
                'adj_close': adj_close,
                'adj_factor': adj_factor,
            }
            cur = best.get(key)
            if cur is None or priority < cur[0]:
                best[key] = (priority, vals)
            elif priority == cur[0] and cur[1] != vals:
                raise ValueError('forward_net_return_conflicting_price')
    return {k: v for k, (_, v) in best.items()}


def _latest_prior_close(
    daily_prices: dict[tuple[str, str], dict[str, float | None]],
    symbol: str,
    before_date: str,
) -> float | None:
    candidates = [d for (s, d), vals in daily_prices.items() if s == symbol and d < before_date and vals['close'] is not None]
    if not candidates:
        return None
    return daily_prices[(symbol, max(candidates))]['close']


# ---------------------------------------------------------------------------
# Insert-or-Verify Ledger Writer (v3)
# ---------------------------------------------------------------------------

def _build_v3_record(body: dict[str, Any], materialized_at: str) -> dict[str, Any]:
    """Compute `payload_checksum` over all non-timestamp columns (guarantees M6)."""
    return {**body, 'payload_checksum': digest(body), 'materialized_at': materialized_at}


def _insert_v3(learning: Any, records: list[dict[str, Any]]) -> None:
    """Insert-or-verify into `l4_opb_arm_replay_v3`."""
    if not records:
        return
    marks = ','.join('?' for _ in COLUMNS_V3)
    learning.batch_execute([
        (
            f'INSERT INTO l4_opb_arm_replay_v3({",".join(COLUMNS_V3)}) VALUES({marks}) '
            'ON CONFLICT(context_identity,signal_date,arm_digest,session_offset) DO NOTHING',
            [record[c] for c in COLUMNS_V3],
        )
        for record in records
    ])
    keys = {(r['context_identity'], r['signal_date']) for r in records}
    stored: dict[tuple[str, str, str, int], str] = {}
    for ctx, day in keys:
        for r in learning.query(
            'SELECT arm_digest,session_offset,payload_checksum FROM l4_opb_arm_replay_v3 '
            'WHERE context_identity=? AND signal_date=?',
            [ctx, day],
        ):
            stored[(ctx, day, r['arm_digest'], int(r['session_offset']))] = r['payload_checksum']
    for record in records:
        key = (record['context_identity'], record['signal_date'], record['arm_digest'], int(record['session_offset']))
        if stored.get(key) != record['payload_checksum']:
            raise ValueError('l4_opb_arm_replay_conflict')


def _prior_retry_attempts(learning: Any, context: str, signal_date: str) -> int:
    try:
        rows = learning.query(
            'SELECT attempts FROM l4_opb_arm_replay_retry_v1 WHERE context_identity=? AND signal_date=?',
            [context, signal_date],
        )
    except Exception:
        return 0
    return int(rows[0]['attempts']) if rows else 0


def self_check_prod_execution(
    paper: Any,
    *,
    plan_id: str,
    chosen_arm_id: str | None,
    chosen_records: list[dict[str, Any]],
) -> dict[str, Any]:
    """SPEC §6.2 nightly non-blocking self-check: compare the live plan's chosen arm replay
    entries/exits against prod `paper_orders` and `paper_execution_events`.

    Uses indexed reads only (`idx_paper_orders_account_side_created` and
    `idx_paper_execution_events_account_type_date`). Mismatch count > 0 emits a warning
    and is written to the receipt, never blocking ledger booking.
    """
    if not chosen_arm_id or not chosen_records:
        return {'mismatches': 0, 'checked_sessions': 0, 'details': []}
    mismatches: list[dict[str, Any]] = []
    checked = 0
    for rec in chosen_records:
        if rec.get('row_kind') != ROW_LIVE or rec.get('status') != 'complete':
            continue
        trade_day = str(rec['known_date'])
        offset = int(rec['session_offset'])
        exec_payload = json.loads(rec['execution_json']) if isinstance(rec['execution_json'], str) else rec['execution_json']
        entries = exec_payload.get('entries') or {}
        exits = exec_payload.get('exits') or []
        checked += 1
        start_ts = f'{trade_day} 00:00:00'
        end_ts = f'{trade_day} 23:59:59'
        # Indexed on idx_paper_orders_account_side_created (account_id, side, created_at DESC).
        buy_rows = paper.query(
            "SELECT symbol, shares, price, created_at, note FROM paper_orders "
            "WHERE account_id=1 AND side='buy' AND created_at>=? AND created_at<=? ORDER BY created_at",
            [start_ts, end_ts],
        )
        sell_rows = paper.query(
            "SELECT symbol, shares, price, created_at, note FROM paper_orders "
            "WHERE account_id=1 AND side='sell' AND created_at>=? AND created_at<=? ORDER BY created_at",
            [start_ts, end_ts],
        )
        # Indexed on idx_paper_execution_events_account_type_date (account_id, event_type, trade_date).
        ev_rows = paper.query(
            "SELECT symbol, side, status, reason FROM paper_execution_events "
            "WHERE account_id=1 AND event_type='intraday_technical_decision' AND trade_date=?",
            [trade_day],
        )
        prod_buy_syms: set[str] = set()
        for r in buy_rows or []:
            note_raw = r.get('note')
            note = {}
            if isinstance(note_raw, str) and note_raw.startswith('{'):
                try:
                    note = json.loads(note_raw)
                except Exception:
                    note = {}
            if not plan_id or not note.get('l4_plan_id') or note.get('l4_plan_id') == plan_id:
                prod_buy_syms.add(str(r['symbol']))
        prod_ev_status = {str(r['symbol']): str(r.get('status') or '') for r in (ev_rows or []) if r.get('symbol')}
        if offset == 1:
            for sym, entry_info in entries.items():
                replayed_filled = bool(entry_info.get('filled'))
                prod_filled = sym in prod_buy_syms
                if replayed_filled != prod_filled:
                    mismatches.append({
                        'trade_date': trade_day,
                        'offset': offset,
                        'kind': 'entry',
                        'symbol': sym,
                        'replay_filled': replayed_filled,
                        'prod_filled': prod_filled,
                        'prod_event_status': prod_ev_status.get(sym),
                    })
        prod_sell_syms = {str(r['symbol']) for r in (sell_rows or []) if r.get('symbol')}
        replay_exit_syms = {str(e['symbol']) for e in exits if e.get('reason') != 'terminal_mark' and e.get('symbol')}
        for sym in sorted(replay_exit_syms ^ prod_sell_syms):
            # Only flag symbols that were in this tranche's tracked book (entries or exits or current).
            book_syms = set(entries) | set(json.loads(rec['weights_json'])) | set(json.loads(rec['current_json']))
            if sym not in book_syms:
                continue
            mismatches.append({
                'trade_date': trade_day,
                'offset': offset,
                'kind': 'exit',
                'symbol': sym,
                'replay_exited': sym in replay_exit_syms,
                'prod_exited': sym in prod_sell_syms,
            })
    if mismatches:
        logger.warning(
            '[L4 OPB exec self-check] %d mismatch(es) for plan=%s arm=%s: %s',
            len(mismatches), plan_id, chosen_arm_id, mismatches[:10],
        )
    return {'mismatches': len(mismatches), 'checked_sessions': checked, 'details': mismatches[:20]}


# ---------------------------------------------------------------------------
# Main Execution-Aware Replay Entrypoint
# ---------------------------------------------------------------------------

def replay_day_exec_v3(
    *,
    live: dict[str, Any],
    signal_date: str,
    business_date: str,
    paper: Any,
    learning: Any,
    market: Any,
    raw_config: dict[str, Any] | None = None,
    raw_risk_config: dict[str, Any] | None = None,
    run: Callable[..., Any] | None = None,
    now: datetime | None = None,
    row_kind: str = ROW_LIVE,
    frozen_override: Callable[..., Any] | None = None,
    resolve_override_factory: Callable[[str], tuple[Callable[..., Any] | None, dict[str, Any] | None]] | None = None,
    score_source: str = 'serving',
    artifact: dict[str, Any] | None = None,
    solve: bool = True,
    bucket: Any = None,
    research_fetch: Callable[[list[str], str, str], Any] | None = None,
    usage_fetch: Callable[[], dict[str, Any]] | None = None,
    cli_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    session_counter: dict[str, int] | None = None,
    snapshot_loader: Callable[[str, str], dict[str, Any] | None] | None = None,
) -> dict[str, Any]:
    """Materialize execution-aware closed sessions of `signal_date` into `l4_opb_arm_replay_v3`."""
    from services.l4_opb_arm_replay import (
        STATUS_SOLVE_FAILED,
        _arms,
        _record_verdict,
        _solve_arms,
        first_formal_plan,
        session_pieces,
    )
    from services.paired_nav_journal import read_snapshot

    counter = session_counter if session_counter is not None else {'count': 0, 'research_bytes': 0}
    counter.setdefault('count', 0)
    counter.setdefault('research_bytes', 0)
    runner = cli_runner or invoke_exec_cli
    proxy = market_proxy(live)

    # Read up to MAX_EXIT_WINDOW future calendar sessions + 1 previous session for ATR warmup.
    sessions_all = market.query(
        "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' "
        "AND date>? ORDER BY date LIMIT ?",
        [proxy, signal_date, MAX_EXIT_WINDOW],
    )
    calendar_full = [str(r['date'])[:10] for r in sessions_all]
    if not calendar_full:
        return {'status': 'immature'}
    if calendar_full != sorted(set(calendar_full)) or calendar_full[0] <= signal_date:
        raise ValueError('forward_net_return_calendar_invalid')

    entry = calendar_full[0]
    if not entry < business_date:
        return {'status': 'immature'}

    context = context_identity(live, live['artifact']['l3_identity'])
    arms = _arms(live)
    base_digest = dict(arms)['base']
    terminal = frozen_override is None and row_kind == ROW_LIVE

    existing = learning.query(
        'SELECT arm_digest,session_offset,weights_json,current_json,execution_json,'
        'replay_plan_id,effective_digest,arm_exposure,base_exposure,arm_exec_exposure,base_exec_exposure,'
        'exit_window,exec_identical,row_kind,status,known_date,arm_piece,base_piece,market_piece,'
        'consistency,snapshot_id,plan_id,bars_digest,gate_params_digest,gate_source_digest,'
        'exit_params_digest,exit_source_digest,params_source '
        'FROM l4_opb_arm_replay_v3 WHERE context_identity=? AND signal_date=?',
        [context, signal_date],
    )
    have = {(r['arm_digest'], int(r['session_offset'])) for r in existing}
    stored_by_arm_offset = {(r['arm_digest'], int(r['session_offset'])): r for r in existing}
    stored_by_arm: dict[str, dict[str, Any]] = {}
    for r in existing:
        stored_by_arm.setdefault(r['arm_digest'], r)

    # Resolve PIT execution params for entry session (determines H = exit_window).
    effective_raw_config = raw_config if raw_config is not None else {'l4Distribution': live}
    prior_attempts = _prior_retry_attempts(learning, context, signal_date) if terminal else 0
    is_final_retry = (prior_attempts + 1) >= EXEC_RETRY_MAX_NIGHTS

    try:
        entry_pit = load_pit_execution_params(
            paper,
            entry,
            raw_trading_config=effective_raw_config,
            raw_risk_config=raw_risk_config,
            cli_runner=runner,
        )
    except Exception as exc:
        if is_final_retry:
            if terminal:
                return _record_verdict(
                    learning, context=context, signal_date=signal_date,
                    status='not_applicable', reason='exec_unavailable',
                    detail={'stage': 'pit_params', 'error': str(exc)[:200]}, now=now,
                )
            return {'status': 'not_applicable', 'reason': 'exec_unavailable'}
        return {'status': 'failed', 'reason': f'pit_params_failed:{str(exc)[:180]}', 'research_bytes': counter['research_bytes']}

    exit_window = int(entry_pit['exit_window'])
    # If rows already exist for this day, preserve their booked exit_window.
    if existing:
        booked_ew = {int(r['exit_window']) for r in existing}
        if len(booked_ew) != 1:
            raise ValueError('l4_opb_arm_replay_exit_window_inconsistent')
        exit_window = booked_ew.pop()

    calendar = calendar_full[:exit_window]
    sessions = [day for day in calendar if day < business_date]
    if not sessions:
        return {'status': 'immature'}

    wanted = {(d, i + 1) for _, d in arms for i in range(len(sessions))}
    if wanted <= have:
        return {'status': 'already_materialized', 'research_bytes': counter['research_bytes']}

    # Solve S-day targets for arms not yet booked on offset 1.
    targets: dict[str, dict[str, Any]] = {}
    consistency_by_arm: dict[str, str] = {}
    kind_by_arm: dict[str, str] = {}
    s_day_plans: dict[str, dict[str, Any]] = {}
    tranche_nav = 1_000_000.0
    stored_tranche_fees: dict[str, float] | None = None
    stored_prior_calendar: list[str] = []
    stored_or_low_sources: dict[str, str] = {}
    for _, arm_digest in arms:
        r = stored_by_arm.get(arm_digest)
        if r is not None:
            targets[arm_digest] = {
                'weights': json.loads(r['weights_json']),
                'current': json.loads(r['current_json']),
                'replay_plan_id': r['replay_plan_id'],
                'effective_digest': r['effective_digest'],
                'inert': r['status'] == 'inert',
                **({'solve_failed': 'booked'} if r['status'] == STATUS_SOLVE_FAILED else {}),
                **({'exec_unavailable': 'booked'} if r['status'] == STATUS_EXEC_UNAVAILABLE else {}),
            }
            consistency_by_arm[arm_digest] = r['consistency']
            kind_by_arm[arm_digest] = r['row_kind']
            exec_data = json.loads(r['execution_json'])
            if isinstance(exec_data, dict) and isinstance(exec_data.get('tranche_state'), dict):
                nav_val = exec_data['tranche_state'].get('nav')
                if nav_val:
                    tranche_nav = float(nav_val)
                if stored_tranche_fees is None and isinstance(exec_data['tranche_state'].get('fees'), dict):
                    stored_tranche_fees = {
                        'buy_cost': float(exec_data['tranche_state']['fees']['buy_cost']),
                        'sell_cost': float(exec_data['tranche_state']['fees']['sell_cost']),
                    }
                if not stored_prior_calendar and isinstance(exec_data['tranche_state'].get('prior_calendar'), list):
                    stored_prior_calendar = [str(d) for d in exec_data['tranche_state']['prior_calendar']]
                if not stored_or_low_sources and isinstance(exec_data['tranche_state'].get('or_low_sources'), dict):
                    stored_or_low_sources = {
                        str(k): str(v) for k, v in exec_data['tranche_state']['or_low_sources'].items()
                    }

    # CR r1 必修-5: Single-owner PIT fee extraction (zero hardcoded defaults; persisted in tranche_state).
    pit_fees = stored_tranche_fees if stored_tranche_fees is not None else _fees_from_pit_meta(entry_pit['meta'])

    new_failures: dict[str, str] = {}
    if len(targets) == len(arms) and all((d, 1) in have for _, d in arms):
        base_row = stored_by_arm[base_digest]
        snapshot_id, plan_id = base_row['snapshot_id'], base_row['plan_id']
        fees = pit_fees
    elif not solve:
        return {'status': 'needs_solve', 'research_bytes': counter['research_bytes']}
    else:
        solved = _solve_arms(
            live=live, signal_date=signal_date, entry=entry, arms=arms,
            paper=paper, learning=learning, run=run, now=now,
            context=context, terminal=terminal, row_kind=row_kind,
            frozen_override=frozen_override, artifact=artifact,
        )
        if 'receipt' in solved:
            return solved['receipt']
        snapshot_id, plan_id = solved['snapshot_id'], solved['plan_id']
        fees = pit_fees
        new_failures = solved['solve_failed']
        if 'nav' in solved:
            tranche_nav = float(solved['nav'])
        if 'plans' in solved:
            s_day_plans = solved['plans']
        for _, arm_digest in arms:
            if arm_digest not in targets:
                targets[arm_digest] = solved['targets'][arm_digest]
                consistency_by_arm[arm_digest] = solved['consistency']
                kind_by_arm[arm_digest] = solved['row_kind']

    # Load S-day snapshot nav/plans if needed for offset 1 sealed exit_rules.
    s_day_snapshot_content: dict[str, Any] | None = None
    if any((d, 1) not in have for _, d in arms) and not s_day_plans:
        try:
            saved = read_snapshot(learning.query, snapshot_id)
            s_day_snapshot_content = saved['payload']['content']
            rt = s_day_snapshot_content['inputs']['alpha_policy']['l4Distribution']['runtime']
            tranche_nav = float(rt['account']['nav'])
        except Exception:
            s_day_snapshot_content = None

    # Load daily prices for signal_date .. sessions[-1] for all S-day symbols + proxy.
    all_s_symbols = {s for t in targets.values() for s in (set(t['weights']) | set(t['current']))} | {proxy}
    prior_cal_rows = market.query(
        "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' "
        "AND date<=? ORDER BY date DESC LIMIT 2",
        [proxy, signal_date],
    )
    prior_cal = sorted(str(r['date'])[:10] for r in prior_cal_rows)
    prev_session_for_entry = prior_cal[-1] if prior_cal else signal_date
    price_start = prior_cal[0] if prior_cal else signal_date
    daily_prices = load_exec_daily_prices(all_s_symbols, price_start, sessions[-1], query=market.query)

    # Compute 0050 market_piece across sessions 1..len(sessions).
    proxy_pair_prices = {
        (proxy, d): (daily_prices[(proxy, d)]['adj_open'], daily_prices[(proxy, d)]['adj_close'])
        for d in sessions
        if (proxy, d) in daily_prices
    }
    proxy_pieces = session_pieces(
        {proxy: 1.0}, {proxy: 1.0}, sessions=sessions, prices=proxy_pair_prices, buy_cost=0.0, sell_cost=0.0,
    )
    if proxy_pieces is None:
        return {'status': 'missing_price', 'symbols': [proxy], 'research_bytes': counter['research_bytes']}

    # Preserve already-booked market and base pieces per offset.
    booked: dict[int, dict[str, float]] = {}
    for r in existing:
        off = int(r['session_offset'])
        if off > len(sessions):
            continue
        if str(r['known_date']) != sessions[off - 1]:
            raise ValueError('l4_opb_arm_replay_calendar_changed')
        booked.setdefault(off, {})['market'] = float(r['market_piece'])
        if r['arm_digest'] == base_digest:
            booked[off]['base'] = float(r['arm_piece'])

    # Helper to load snapshot for any intermediate signal day s_{k-1}.
    snapshot_cache: dict[str, dict[str, Any] | None] = {}

    def _get_snapshot(prev_day: str, trade_day: str) -> dict[str, Any] | None:
        if prev_day in snapshot_cache:
            return snapshot_cache[prev_day]
        if snapshot_loader is not None:
            snap = snapshot_loader(prev_day, trade_day)
            snapshot_cache[prev_day] = snap
            return snap
        p_row, _ = first_formal_plan(paper, prev_day, trade_day)
        if p_row is None:
            snapshot_cache[prev_day] = None
            return None
        saved = read_snapshot(learning.query, p_row['allocation_snapshot_id'])
        snapshot_cache[prev_day] = saved['payload']['content']
        return snapshot_cache[prev_day]

    # Per-arm tranche state across offsets.
    arm_states: dict[str, dict[str, Any]] = {}
    for arm_id, arm_digest in arms:
        # Restore from latest booked offset if any exists.
        max_booked = max((int(r['session_offset']) for r in existing if r['arm_digest'] == arm_digest), default=0)
        if max_booked > 0:
            prev_row = stored_by_arm_offset[(arm_digest, max_booked)]
            ex_json = json.loads(prev_row['execution_json'])
            t_state = deepcopy(ex_json.get('tranche_state') or {})
            arm_states[arm_digest] = {
                'positions': t_state.get('positions') or {},
                'entries': t_state.get('entries') or {},
                'cumulative_exits': t_state.get('cumulative_exits') or [],
                'exec_exposure': float(prev_row['arm_exec_exposure']),
                'failed': prev_row['status'] in (STATUS_SOLVE_FAILED, STATUS_EXEC_UNAVAILABLE),
                'failed_status': prev_row['status'] if prev_row['status'] in (STATUS_SOLVE_FAILED, STATUS_EXEC_UNAVAILABLE) else None,
            }
        else:
            t = targets[arm_digest]
            arm_states[arm_digest] = {
                'positions': {},
                'entries': {},
                'cumulative_exits': [],
                'exec_exposure': 0.0,
                'failed': 'solve_failed' in t,
                'failed_status': STATUS_SOLVE_FAILED if 'solve_failed' in t else None,
            }

    # Pre-check per-session execution and build records offset by offset.
    base_exposure = sum(targets[base_digest]['weights'].values())
    buy_cost = float(fees['buy_cost'])
    sell_cost = float(fees['sell_cost'])
    materialized_at = (now or datetime.now(timezone.utc)).isoformat()
    records: list[dict[str, Any]] = []
    arm_exec_failures: dict[str, str] = {}
    base_exec_failed_reason: str | None = None

    for idx, trade_day in enumerate(sessions):
        offset = idx + 1
        needed_arms = [(aid, ad) for aid, ad in arms if (ad, offset) not in have]
        if not needed_arms:
            continue

        is_entry = (offset == 1)
        is_terminal = (offset == exit_window)

        # Load PIT params for trade_day (offset 1 already loaded).
        if is_entry:
            day_pit = entry_pit
        else:
            try:
                day_pit = load_pit_execution_params(
                    paper, trade_day, raw_trading_config=effective_raw_config,
                    raw_risk_config=raw_risk_config, cli_runner=runner,
                )
            except Exception as exc:
                base_exec_failed_reason = f'pit_params_failed:{str(exc)[:160]}'
                break

        meta = day_pit['meta']
        gate_params_digest = str(meta['gateParamsDigest'])
        gate_source_digest = str(meta['gateSourceDigest'])
        exit_params_digest = str(meta['exitParamsDigest'])
        exit_source_digest = str(meta['exitSourceDigest'])
        params_source = str(day_pit['params_source'])

        # Gather E7 exogenous PortfolioRisk events for trade_day.
        portfolio_risk_events = load_portfolio_risk_events(paper, trade_day)

        # Offset >= 2: own-book re-solve on s_{k-1} for each active arm.
        prev_day = signal_date if is_entry else sessions[idx - 1]
        session_plans: dict[str, dict[str, Any]] = {}
        replacement_buy_symbols: dict[str, dict[str, dict[str, float]]] = {}

        if is_entry:
            for arm_id, arm_digest in needed_arms:
                if arm_digest in s_day_plans:
                    session_plans[arm_digest] = s_day_plans[arm_digest]
                else:
                    # Synthetic minimal plan for exit_rules when S-day plan not cached.
                    t = targets[arm_digest]
                    session_plans[arm_digest] = {
                        'signal_date': signal_date,
                        'weights': dict(t['weights']),
                        'targets': {
                            s: {'target_weight': t['weights'].get(s, 0.0), 'current_weight': t['current'].get(s, 0.0)}
                            for s in (set(t['weights']) | set(t['current']))
                        },
                        'sealed_execution': {'exit_rules': {}},
                    }
        else:
            prev_snap = _get_snapshot(prev_day, trade_day)
            if prev_snap is None:
                base_exec_failed_reason = f'resolve_snapshot_missing:{prev_day}'
                break
            res_override, res_artifact = (None, None)
            if resolve_override_factory is not None:
                res_override, res_artifact = resolve_override_factory(prev_day)
            for arm_id, arm_digest in needed_arms:
                st = arm_states[arm_digest]
                if st['failed'] or not st['positions']:
                    session_plans[arm_digest] = {'signal_date': prev_day, 'weights': {}, 'targets': {}, 'sealed_execution': {'exit_rules': {}}}
                    continue
                # Build closing holdings on prev_day.
                closing_h: dict[str, dict[str, Any]] = {}
                for sym, pos in st['positions'].items():
                    p_info = daily_prices.get((sym, prev_day))
                    px = (p_info['close'] if p_info and p_info['close'] else pos.get('last_close', pos['entryPrice']))
                    closing_h[sym] = {'shares': pos['shares'], 'price': float(px), 'market_value': float(pos['shares']) * float(px)}
                try:
                    plan = resolve_tranche_next_plan(
                        snapshot_content=prev_snap,
                        live_policy=live,
                        arm_id=arm_id,
                        tranche_holdings=closing_h,
                        tranche_nav=tranche_nav,
                        run=run,
                        frozen_override=res_override,
                        artifact=res_artifact,
                        row_kind=kind_by_arm[arm_digest],
                    )
                    session_plans[arm_digest] = plan
                    # Collect E2 replacement buy candidates from sealed exit_rules credits.
                    se = (plan.get('sealed_execution') or {}).get('exit_rules') or {}
                    rep_map: dict[str, dict[str, float]] = {}
                    for rule in se.values():
                        if isinstance(rule, dict) and rule.get('mode') == 'selected_ready_or_filled':
                            for credit in rule.get('credits') or []:
                                csym = str(credit.get('symbol') or '')
                                if not csym:
                                    continue
                                tw = float((plan.get('weights') or {}).get(csym, 0.0))
                                cw = float(((plan.get('targets') or {}).get(csym) or {}).get('current_weight', 0.0))
                                dw = max(0.0, tw - cw)
                                if dw > WEIGHT_SUPPORT:
                                    rep_map[csym] = {'dw': dw, 'tw': tw, 'cw': cw}
                    replacement_buy_symbols[arm_digest] = rep_map
                except Exception as exc:
                    if arm_digest == base_digest:
                        base_exec_failed_reason = f'base_resolve_failed:{prev_day}:{str(exc)[:140]}'
                        break
                    arm_exec_failures[arm_digest] = f'resolve_failed:{prev_day}:{str(exc)[:140]}'
                    st['failed'] = True
                    st['failed_status'] = STATUS_EXEC_UNAVAILABLE
            if base_exec_failed_reason is not None:
                break

        # Determine all (symbol, date) minute kbars needed for this session.
        backfill_cutoff = (meta.get('gateParams') or {}).get('backfillCutoff')
        raw_fees = (day_pit['raw_trading_config'].get('fees') or {}) if isinstance(day_pit['raw_trading_config'], dict) else {}
        raw_disc = raw_fees.get('commissionDiscountFactor')
        disc = (
            float(raw_disc)
            if isinstance(raw_disc, (int, float)) and not isinstance(raw_disc, bool) and 0 < float(raw_disc) <= 1.0
            else 1.0
        )
        exit_p = meta.get('exitParams') or {}
        session_round_trip_cost = (
            2.0 * float(exit_p.get('commission', buy_cost)) * disc
            + float(exit_p.get('tax', max(0.0, sell_cost - buy_cost)))
        )

        def _plan_backfill_candidates(plan_obj: dict[str, Any] | None, *, held_syms: set[str]) -> list[str]:
            if not isinstance(plan_obj, dict) or not isinstance(plan_obj.get('targets'), dict):
                return []
            rev_weights = (
                (plan_obj.get('execution_review') or {}).get('weights')
                if isinstance(plan_obj.get('execution_review'), dict)
                else None
            )
            cands: list[str] = []
            for sym, raw_t in plan_obj['targets'].items():
                if not isinstance(raw_t, dict) or raw_t.get('locked'):
                    continue
                cw_t = float(raw_t.get('current_weight') or 0.0)
                w_t = float(raw_t.get('weight') or 0.0)
                rw_t = float(rev_weights.get(sym, w_t)) if isinstance(rev_weights, dict) else w_t
                if cw_t != 0.0 or w_t > WEIGHT_SUPPORT or rw_t > WEIGHT_SUPPORT or sym in held_syms:
                    continue
                eg = raw_t.get('expected_return_gross')
                if isinstance(eg, bool) or not isinstance(eg, (int, float)) or not math.isfinite(float(eg)):
                    continue
                if float(eg) > session_round_trip_cost:
                    cands.append(str(sym))
            return sorted(cands)

        needed_kbars: set[tuple[str, str]] = set()
        entry_buy_targets_union: dict[str, dict[str, float]] = {}
        arm_backup_candidates: dict[str, list[str]] = {}
        rep_plan_buys: dict[str, dict[str, dict[str, float]]] = {}
        if is_entry:
            for _, arm_digest in needed_arms:
                if arm_states[arm_digest]['failed']:
                    continue
                t = targets[arm_digest]
                has_new_buy_donor = False
                for sym, w in t['weights'].items():
                    cw = float(t['current'].get(sym, 0.0))
                    dw = float(w) - cw
                    if dw > WEIGHT_SUPPORT:
                        entry_buy_targets_union.setdefault(sym, {'dw': dw, 'tw': float(w), 'cw': cw})
                        needed_kbars.add((sym, trade_day))
                        needed_kbars.add((sym, prev_session_for_entry))
                        if cw == 0.0:
                            has_new_buy_donor = True
                for sym, cw in t['current'].items():
                    if cw > WEIGHT_SUPPORT:
                        needed_kbars.add((sym, trade_day))
                if backfill_cutoff is not None and has_new_buy_donor:
                    held_entry = {s for s, cw in t['current'].items() if float(cw) > WEIGHT_SUPPORT}
                    backups = _plan_backfill_candidates(session_plans.get(arm_digest), held_syms=held_entry)
                    arm_backup_candidates[arm_digest] = backups
                    for bsym in backups:
                        needed_kbars.add((bsym, trade_day))
                        needed_kbars.add((bsym, prev_session_for_entry))
            if entry_buy_targets_union:
                needed_kbars.add((proxy, trade_day))
                needed_kbars.add((proxy, prev_session_for_entry))
        else:
            for _, arm_digest in needed_arms:
                st = arm_states[arm_digest]
                if st['failed']:
                    continue
                for sym in st['positions']:
                    needed_kbars.add((sym, trade_day))
                rep_syms = replacement_buy_symbols.get(arm_digest, {})
                for csym in rep_syms:
                    needed_kbars.add((csym, trade_day))
                    needed_kbars.add((csym, prev_day))
                    needed_kbars.add((proxy, trade_day))
                    needed_kbars.add((proxy, prev_day))
                if backfill_cutoff is not None and rep_syms:
                    plan_obj = session_plans.get(arm_digest) or {}
                    extra_buys: dict[str, dict[str, float]] = {}
                    for psym, raw_t in (plan_obj.get('targets') or {}).items():
                        if not isinstance(raw_t, dict) or raw_t.get('locked'):
                            continue
                        pw = float((plan_obj.get('weights') or {}).get(psym, raw_t.get('weight') or 0.0))
                        pcw = float(raw_t.get('current_weight') or 0.0)
                        pdw = pw - pcw
                        if pcw == 0.0 and pdw > WEIGHT_SUPPORT:
                            extra_buys[str(psym)] = {'dw': pdw, 'tw': pw, 'cw': pcw}
                            needed_kbars.add((str(psym), trade_day))
                            needed_kbars.add((str(psym), prev_day))
                    rep_plan_buys[arm_digest] = extra_buys
                    backups = _plan_backfill_candidates(plan_obj, held_syms=set(st['positions']))
                    arm_backup_candidates[arm_digest] = backups
                    for bsym in backups:
                        needed_kbars.add((bsym, trade_day))
                        needed_kbars.add((bsym, prev_day))

        # Ensure daily prices cover any newly discovered replacement symbols.
        extra_syms = {s for s, _ in needed_kbars} - all_s_symbols
        if extra_syms:
            daily_prices.update(load_exec_daily_prices(extra_syms, price_start, sessions[-1], query=market.query))
            all_s_symbols |= extra_syms

        # Fetch minute kbars with GCS cache + 600 cap + quota check.
        try:
            if needed_kbars:
                kbars_map, session_bars_digest = fetch_bars_cached(
                    needed_kbars,
                    bucket=bucket,
                    research_fetch=research_fetch,
                    usage_fetch=usage_fetch,
                    session_counter=counter,
                )
            else:
                kbars_map, session_bars_digest = {}, digest({})
        except ExecQuotaExceeded as exc:
            # Quota/cap stop: persist any earlier offsets already computed, then stop execution.
            if records:
                _insert_v3(learning, records)
            return {
                'status': 'failed',
                'reason': str(exc),
                'quota_stopped': True,
                'rows': len(records),
                'research_bytes': counter['research_bytes'],
            }
        except Exception as exc:
            base_exec_failed_reason = f'kbars_fetch_failed:{str(exc)[:160]}'
            break

        # Helper to run CLI entry gate for a set of buy targets on trade_day.
        def _run_entry_gate(
            buy_targets: dict[str, dict[str, float]],
            prev_d: str,
            *,
            plan_obj: dict[str, Any] | None = None,
            backfill_candidates: list[str] | None = None,
            active_position_symbols: set[str] | None = None,
        ) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None]:
            if not buy_targets:
                return {}, [], None
            bench_prev = _latest_prior_close(daily_prices, proxy, trade_day)
            bench_bars = list(kbars_map.get((proxy, prev_d), [])) + list(kbars_map.get((proxy, trade_day), []))
            cli_targets = []
            for sym in sorted(buy_targets):
                bt = buy_targets[sym]
                prev_c = _latest_prior_close(daily_prices, sym, trade_day)
                sym_bars = list(kbars_map.get((sym, prev_d), [])) + list(kbars_map.get((sym, trade_day), []))
                cli_targets.append({
                    'symbol': sym,
                    'deltaWeight': bt['dw'],
                    'targetWeight': bt['tw'],
                    'currentWeight': bt['cw'],
                    'previousClose': prev_c,
                    'rawPreviousClose': prev_c,
                    'rawKbars': sym_bars,
                    'isAdd': bt['cw'] > WEIGHT_SUPPORT,
                    'beta': None,
                })
            payload: dict[str, Any] = {
                'mode': 'entry',
                'tradeDate': trade_day,
                'previousSession': prev_d,
                'rawTradingConfig': day_pit['raw_trading_config'],
                'rawRiskConfig': day_pit['raw_risk_config'],
                'nav': tranche_nav,
                'benchmark': {'symbol': proxy, 'previousClose': bench_prev, 'rawKbars': bench_bars},
                'targets': cli_targets,
            }
            if backfill_cutoff is not None:
                cli_backups = []
                for bsym in sorted(backfill_candidates or []):
                    # Neither minute bars nor a daily close: the name did not trade, so prod had no quote either.
                    # Bars missing while a daily close exists is a data gap; the CLI fails closed on it.
                    if (not kbars_map.get((bsym, trade_day))
                            and (daily_prices.get((bsym, trade_day)) or {}).get('close') is None):
                        continue
                    b_prev_c = _latest_prior_close(daily_prices, bsym, trade_day)
                    b_bars = list(kbars_map.get((bsym, prev_d), [])) + list(kbars_map.get((bsym, trade_day), []))
                    cli_backups.append({
                        'symbol': bsym,
                        'previousClose': b_prev_c,
                        'rawPreviousClose': b_prev_c,
                        'rawKbars': b_bars,
                        'beta': None,
                    })
                payload['plan'] = plan_obj
                payload['backfillCandidates'] = cli_backups
                if active_position_symbols is not None:
                    payload['activePositionSymbols'] = sorted(active_position_symbols)
            resp = runner(payload)
            return (
                resp.get('results') or {},
                list(resp.get('backfills') or []),
                resp.get('executionReview'),
            )

        # CR r2 建議-2: load & cache prod PIT incumbent states ONCE per signal_date (shared across all arms).
        inc_pit_states_cache: dict[str, dict[str, Any]] = {}
        if is_entry:
            all_inc_syms = sorted({
                sym
                for _, ad in needed_arms
                if not arm_states[ad]['failed']
                for sym, cw in targets[ad]['current'].items()
                if float(cw) > WEIGHT_SUPPORT
            })
            if all_inc_syms:
                def _load_or15_entry_kbars(sym: str, entry_d: str) -> list[dict[str, Any]]:
                    km, _ = fetch_bars_cached(
                        {(sym, entry_d)},
                        bucket=bucket,
                        research_fetch=research_fetch,
                        usage_fetch=usage_fetch,
                        session_counter=counter,
                    )
                    return list(km.get((sym, entry_d), []))

                try:
                    inc_pit_states_cache, inc_prior_cal = load_incumbent_pit_states(
                        paper,
                        market,
                        signal_date=signal_date,
                        symbols=all_inc_syms,
                        proxy=proxy,
                        or15_bar_loader=_load_or15_entry_kbars,
                        cli_runner=runner,
                        raw_trading_config=day_pit['raw_trading_config'],
                        raw_risk_config=day_pit['raw_risk_config'],
                    )
                except ExecQuotaExceeded as exc:
                    if records:
                        _insert_v3(learning, records)
                    return {
                        'status': 'failed',
                        'reason': str(exc),
                        'quota_stopped': True,
                        'rows': len(records),
                        'research_bytes': counter['research_bytes'],
                    }
                except Exception as exc:
                    base_exec_failed_reason = f'incumbent_pit_failed:{str(exc)[:160]}'
                    break
                if inc_prior_cal:
                    stored_prior_calendar = sorted(set(stored_prior_calendar) | set(inc_prior_cal))
                stored_or_low_sources = {
                    sym: str(st_i['orLowSource']) for sym, st_i in sorted(inc_pit_states_cache.items())
                }

        # Per-arm session execution (entry + intraday exit + piece).
        session_arm_pieces: dict[str, float] = {}
        session_arm_exec_json: dict[str, dict[str, Any]] = {}
        session_arm_exec_sig: dict[str, str] = {}
        session_arm_status_override: dict[str, str] = {}

        for arm_id, arm_digest in needed_arms:
            st = arm_states[arm_digest]
            t = targets[arm_digest]
            if st['failed']:
                session_arm_pieces[arm_digest] = 0.0
                session_arm_exec_sig[arm_digest] = ''
                session_arm_status_override[arm_digest] = st['failed_status'] or STATUS_EXEC_UNAVAILABLE
                session_arm_exec_json[arm_digest] = {
                    'entries': {},
                    'exits': [],
                    'resolve_plan_digest': digest({}),
                    'or_low_source': _summarize_or_low_source(stored_or_low_sources),
                    'incumbent_or_low_sources': dict(stored_or_low_sources),
                    'limits': _execution_limits_for_sources(stored_or_low_sources),
                    'error': arm_exec_failures.get(arm_digest, st['failed_status']),
                }
                continue

            plan = session_plans[arm_digest]
            plan_digest = digest(plan)

            # 1) Entry gate (on offset 1 for arm buys; on offset >= 2 for E2 replacement credits).
            arm_entry_results: dict[str, dict[str, Any]] = {}
            arm_backfills: list[dict[str, Any]] = []
            entry_execution_review: dict[str, Any] | None = None
            entry_fills_for_piece: dict[str, dict[str, float]] = {}
            replacement_fills_for_exit: list[dict[str, Any]] = []
            lots_start: dict[str, dict[str, float]] = {}

            try:
                if is_entry:
                    arm_buys = {}
                    for sym, w in t['weights'].items():
                        cw = float(t['current'].get(sym, 0.0))
                        dw = float(w) - cw
                        if dw > WEIGHT_SUPPORT:
                            arm_buys[sym] = {'dw': dw, 'tw': float(w), 'cw': cw}
                    held_entry_set = {s for s, cw in t['current'].items() if float(cw) > WEIGHT_SUPPORT}
                    gate_res, arm_backfills, entry_execution_review = _run_entry_gate(
                        arm_buys,
                        prev_session_for_entry,
                        plan_obj=plan if backfill_cutoff is not None else None,
                        backfill_candidates=arm_backup_candidates.get(arm_digest) if backfill_cutoff is not None else None,
                        active_position_symbols=held_entry_set if backfill_cutoff is not None else None,
                    )
                    for sym, bt in arm_buys.items():
                        gr = gate_res.get(sym)
                        if not gr or gr.get('status') in ('execution_unknown', 'exec_unavailable'):
                            reason = str(gr.get('reason') or '') if gr else ''
                            if gr and gr.get('status') == 'exec_unavailable' and reason:
                                raise ExecUnavailableError(reason)
                            raise ExecUnavailableError(f'entry_execution_unknown:{sym}')
                        filled = bool(gr.get('filled'))
                        fill_px = float(gr['fillPrice']) if filled and gr.get('fillPrice') is not None else None
                        fill_ms = gr.get('fillMs') if filled else None
                        arm_entry_results[sym] = {
                            'dw': bt['dw'],
                            'filled': filled,
                            'fill_ms': fill_ms,
                            'fill_price': fill_px,
                            'reason': str(gr.get('reason') or ''),
                            'flat_open_minutes': int(gr.get('flatOpenMinutes') or 0),
                        }
                        if filled and fill_px is not None and fill_px > 0:
                            dp = daily_prices.get((sym, trade_day))
                            if dp is None or dp['adj_close'] is None or dp['close'] is None:
                                raise ExecUnavailableError(f'daily_price_missing:{sym}:{trade_day}')
                            adj_f = float(dp['adj_factor'])
                            fill_px_adj = fill_px * adj_f
                            q_buy = max(1, int(round((bt['dw'] * tranche_nav) / fill_px)))
                            entry_fills_for_piece[sym] = {'shares': float(q_buy), 'fill_price_adj': fill_px_adj}
                            replacement_fills_for_exit.append({
                                'symbol': sym,
                                'filled': True,
                                'fillMs': fill_ms,
                                'fillMinute': gr.get('fillMinute') or '',
                                'grossValue': float(q_buy) * fill_px,
                                'maxPrice': fill_px,
                            })
                    for bf in arm_backfills:
                        to_sym = str(bf['toSymbol'])
                        from_sym = str(bf['fromSymbol'])
                        bf_w = float(bf['weight'])
                        gr = gate_res.get(to_sym)
                        if not gr or gr.get('status') in ('execution_unknown', 'exec_unavailable'):
                            reason = str(gr.get('reason') or '') if gr else ''
                            if gr and gr.get('status') == 'exec_unavailable' and reason:
                                raise ExecUnavailableError(reason)
                            raise ExecUnavailableError(f'entry_execution_unknown:{to_sym}')
                        filled = bool(gr.get('filled'))
                        fill_px = float(gr['fillPrice']) if filled and gr.get('fillPrice') is not None else None
                        fill_ms = gr.get('fillMs') if filled else None
                        arm_entry_results[to_sym] = {
                            'dw': bf_w,
                            'filled': filled,
                            'fill_ms': fill_ms,
                            'fill_price': fill_px,
                            'reason': str(gr.get('reason') or ''),
                            'flat_open_minutes': int(gr.get('flatOpenMinutes') or 0),
                            'backfill_from': from_sym,
                        }
                        if filled and fill_px is not None and fill_px > 0:
                            dp = daily_prices.get((to_sym, trade_day))
                            if dp is None or dp['adj_close'] is None or dp['close'] is None:
                                raise ExecUnavailableError(f'daily_price_missing:{to_sym}:{trade_day}')
                            adj_f = float(dp['adj_factor'])
                            fill_px_adj = fill_px * adj_f
                            q_buy = max(1, int(round((bf_w * tranche_nav) / fill_px)))
                            entry_fills_for_piece[to_sym] = {'shares': float(q_buy), 'fill_price_adj': fill_px_adj}
                            replacement_fills_for_exit.append({
                                'symbol': to_sym,
                                'filled': True,
                                'fillMs': fill_ms,
                                'fillMinute': gr.get('fillMinute') or '',
                                'grossValue': float(q_buy) * fill_px,
                                'maxPrice': fill_px,
                            })
                    # Initialize incumbent start lots at open1_adj using cached prod PIT swing state as of S
                    # (CR r1 必修-1 + Wei Q1(a)/Q2(b) + CR r2 必修-9/10 & 建議-2).
                    inc_syms = sorted(sym for sym, cw in t['current'].items() if cw > WEIGHT_SUPPORT)
                    inc_positions: dict[str, dict[str, Any]] = {}
                    for sym in inc_syms:
                        cw = float(t['current'][sym])
                        dp = daily_prices.get((sym, trade_day))
                        if dp is None or dp['adj_open'] is None or dp['open'] is None or dp['adj_close'] is None or dp['close'] is None:
                            raise ExecUnavailableError(f'incumbent_price_missing:{sym}:{trade_day}')
                        pit_st = inc_pit_states_cache[sym]
                        q_inc = max(1, int(round((cw * tranche_nav) / float(dp['open']))))
                        lots_start[sym] = {'shares': float(q_inc), 'ref_price_adj': float(dp['adj_open'])}
                        inc_pos: dict[str, Any] = {
                            'symbol': sym,
                            'shares': q_inc,
                            'originalShares': q_inc,
                            'entryDate': pit_st['entryDate'],
                            'entryPrice': pit_st['entryPrice'],
                            'entryOrLow': pit_st['entryOrLow'],
                            'entryFillMs': None,
                            'swingState': None,
                            'priceAdjustments': deepcopy(pit_st.get('priceAdjustments') or []),
                            'priorCloses': deepcopy(pit_st['priorCloses']),
                        }
                        dp_sig = daily_prices.get((sym, signal_date))
                        if dp_sig is None or dp_sig['adj_close'] is None or dp_sig['close'] is None:
                            raise ExecUnavailableError(f'incumbent_signal_day_price_missing:{sym}:{signal_date}')
                        _apply_session_corporate_action(
                            inc_pos,
                            prev_adj_factor=float(dp_sig['adj_factor']),
                            cur_adj_factor=float(dp['adj_factor']),
                            trade_day=trade_day,
                        )
                        inc_positions[sym] = inc_pos
                    # Add filled new buys / adds to active positions for E4 intraday stop check.
                    active_positions = deepcopy(inc_positions)
                    for sym, fill_info in entry_fills_for_piece.items():
                        gr = gate_res[sym]
                        raw_fill_px = float(gr['fillPrice'])
                        q_buy_int = int(round(fill_info['shares']))
                        or_low = gr.get('orLow')
                        if or_low is None or not (math.isfinite(float(or_low)) and float(or_low) > 0):
                            raise ExecUnavailableError(f'entry_or_low_missing:{sym}:{trade_day}')
                        if sym in active_positions:
                            # Prod paperEntryTasks.ts:2472-2487,2531-2538: cross-day add overwrites swing state.
                            prev_pos = active_positions[sym]
                            active_positions[sym] = {
                                'symbol': sym,
                                'shares': int(round(prev_pos['shares'])) + q_buy_int,
                                'originalShares': int(round(prev_pos['originalShares'])),
                                'entryDate': trade_day,
                                'entryPrice': raw_fill_px,
                                'entryOrLow': float(or_low),
                                'entryFillMs': gr.get('fillMs'),
                                'swingState': None,
                                'priceAdjustments': [],
                                'priorCloses': [],
                            }
                        else:
                            active_positions[sym] = {
                                'symbol': sym,
                                'shares': q_buy_int,
                                'originalShares': q_buy_int,
                                'entryDate': trade_day,
                                'entryPrice': raw_fill_px,
                                'entryOrLow': float(or_low),
                                'entryFillMs': gr.get('fillMs'),
                                'swingState': None,
                                'priceAdjustments': [],
                                'priorCloses': [],
                            }
                    st['entries'] = arm_entry_results
                else:
                    # Offset >= 2: start lots from s_{k-1} closing positions at prev_close_adj.
                    active_positions = deepcopy(st['positions'])
                    for sym, pos in active_positions.items():
                        dp_prev = daily_prices.get((sym, prev_day))
                        dp_cur = daily_prices.get((sym, trade_day))
                        if (dp_prev is None or dp_prev['adj_close'] is None or dp_prev['close'] is None
                                or dp_cur is None or dp_cur['adj_close'] is None or dp_cur['close'] is None):
                            raise ExecUnavailableError(f'daily_price_missing:{sym}:{trade_day}')
                        lots_start[sym] = {'shares': float(pos['shares']), 'ref_price_adj': float(dp_prev['adj_close'])}
                        pos['entryFillMs'] = None  # held prior to trade_day
                        pos['priorCloses'] = [{'date': prev_day, 'close': float(dp_prev['close'])}]
                        _apply_session_corporate_action(
                            pos,
                            prev_adj_factor=float(dp_prev['adj_factor']),
                            cur_adj_factor=float(dp_cur['adj_factor']),
                            trade_day=trade_day,
                        )

                    # Run entry gate for E2 replacement credits (not added to tranche holdings!).
                    rep_map = replacement_buy_symbols.get(arm_digest, {})
                    if rep_map:
                        if backfill_cutoff is not None:
                            merged_rep_targets = {**rep_plan_buys.get(arm_digest, {}), **rep_map}
                            rep_res, _, _ = _run_entry_gate(
                                merged_rep_targets,
                                prev_day,
                                plan_obj=plan,
                                backfill_candidates=arm_backup_candidates.get(arm_digest),
                                active_position_symbols=set(active_positions),
                            )
                        else:
                            rep_res, _, _ = _run_entry_gate(rep_map, prev_day)
                        for csym, bt in rep_map.items():
                            gr = rep_res.get(csym)
                            if not gr or gr.get('status') in ('execution_unknown', 'exec_unavailable'):
                                reason = str(gr.get('reason') or '') if gr else ''
                                if gr and gr.get('status') == 'exec_unavailable' and reason:
                                    raise ExecUnavailableError(reason)
                                raise ExecUnavailableError(f'replacement_execution_unknown:{csym}')
                            if gr.get('filled') and gr.get('fillPrice') is not None:
                                replacement_fills_for_exit.append({
                                    'symbol': csym,
                                    'filled': True,
                                    'fillMs': gr.get('fillMs'),
                                    'fillMinute': gr.get('fillMinute') or '',
                                    'grossValue': bt['dw'] * tranche_nav,
                                    'maxPrice': float(gr['fillPrice']),
                                })

                # 2) Intraday exit replay via Node CLI (if any active positions exist).
                cli_exit_events: list[dict[str, Any]] = []
                closing_pos_map: dict[str, Any] = {}
                if active_positions:
                    cli_positions = []
                    for sym in sorted(active_positions):
                        pos = active_positions[sym]
                        dp = daily_prices.get((sym, trade_day))
                        if dp is None or dp['adj_close'] is None or dp['close'] is None:
                            raise ExecUnavailableError(f'daily_price_missing:{sym}:{trade_day}')
                        cli_positions.append({
                            'symbol': sym,
                            'shares': int(round(pos['shares'])),
                            'originalShares': int(round(pos['originalShares'])),
                            'entryDate': pos['entryDate'],
                            'entryPrice': pos['entryPrice'],
                            'entryOrLow': pos.get('entryOrLow'),
                            'entryFillMs': pos.get('entryFillMs'),
                            'swingState': pos.get('swingState'),
                            'priceAdjustments': pos.get('priceAdjustments') or [],
                            'priorCloses': pos.get('priorCloses') or [],
                            'rawKbars': list(kbars_map.get((sym, trade_day), [])),
                            'adjFactor': float(dp['adj_factor']),
                            'weakness': 0.0,
                        })
                    exit_calendar = sorted(set(stored_prior_calendar) | {signal_date, *calendar})
                    exit_plan = (
                        {**plan, 'execution_review': entry_execution_review}
                        if (is_entry and entry_execution_review is not None)
                        else plan
                    )
                    exit_resp = runner({
                        'mode': 'exit',
                        'tradeDate': trade_day,
                        'signalDate': prev_day,
                        'calendar': exit_calendar,
                        'rawTradingConfig': day_pit['raw_trading_config'],
                        'rawRiskConfig': day_pit['raw_risk_config'],
                        'trancheNav': tranche_nav,
                        'plan': exit_plan,
                        'positions': cli_positions,
                        'replacementFills': replacement_fills_for_exit,
                        'portfolioRiskEvents': portfolio_risk_events,
                    })
                    unknown_syms = exit_resp.get('executionUnknownSymbols') or []
                    if unknown_syms:
                        raise ExecUnavailableError(f'exit_execution_unknown:{",".join(sorted(unknown_syms))}')
                    cli_exit_events = list(exit_resp.get('events') or [])
                    closing_pos_map = exit_resp.get('closingPositions') or {}

                # 3) Compute exact §2.3 session piece (+ terminal mark on offset == exit_window).
                piece_exit_events = [
                    {
                        'symbol': str(ev['symbol']),
                        'shares': float(ev['shares']),
                        'adj_price': float(ev.get('adjPrice', float(ev['rawPrice']) * float(daily_prices[(str(ev['symbol']), trade_day)]['adj_factor']))),
                    }
                    for ev in cli_exit_events
                ]
                session_close_adj = {
                    sym: float(daily_prices[(sym, trade_day)]['adj_close'])
                    for sym in (set(lots_start) | set(entry_fills_for_piece) | set(active_positions))
                }
                piece_val, end_shares = compute_exec_session_piece(
                    nav=tranche_nav,
                    buy_cost=buy_cost,
                    sell_cost=sell_cost,
                    lots_start=lots_start,
                    entry_fills=entry_fills_for_piece,
                    exit_events=piece_exit_events,
                    session_close_adj=session_close_adj,
                    is_terminal_session=is_terminal,
                )

                # Record exits (including terminal_mark entries for auditability in execution_json).
                recorded_exits = [
                    {
                        'symbol': str(ev['symbol']),
                        'minute': str(ev['minute']),
                        'shares': float(ev['shares']),
                        'price': float(ev['rawPrice']),
                        'reason': str(ev['reason']),
                    }
                    for ev in cli_exit_events
                ]
                if is_terminal:
                    for sym, q_end in sorted(end_shares.items()):
                        if q_end > 0:
                            raw_c = float(daily_prices[(sym, trade_day)]['close'])
                            recorded_exits.append({
                                'symbol': sym,
                                'minute': '13:30',
                                'shares': q_end,
                                'price': raw_c,
                                'reason': 'terminal_mark',
                            })

                # Update persistent tranche state for next offset.
                next_positions: dict[str, dict[str, Any]] = {}
                if not is_terminal:
                    for sym, q_end in sorted(end_shares.items()):
                        if q_end <= 0:
                            continue
                        prev_pos = active_positions[sym]
                        closed_meta = closing_pos_map.get(sym) or {}
                        next_positions[sym] = {
                            'symbol': sym,
                            'shares': q_end,
                            'originalShares': prev_pos['originalShares'],
                            'entryDate': prev_pos['entryDate'],
                            'entryPrice': prev_pos['entryPrice'],
                            'entryOrLow': prev_pos.get('entryOrLow'),
                            'swingState': closed_meta.get('swingState', prev_pos.get('swingState')),
                            'last_close': float(daily_prices[(sym, trade_day)]['close']),
                        }

                # Compute s1 post-entry executed exposure on entry session.
                if is_entry:
                    filled_buy_w = sum(info['dw'] for info in arm_entry_results.values() if info['filled'])
                    inc_w = sum(float(cw) for cw in t['current'].values() if float(cw) > WEIGHT_SUPPORT)
                    exited_w = sum(
                        (float(ev['shares']) * float(ev['rawPrice'])) / tranche_nav
                        for ev in cli_exit_events
                    )
                    st['exec_exposure'] = max(0.0, inc_w + filled_buy_w - exited_w)

                for ev in recorded_exits:
                    st['cumulative_exits'].append({'offset': offset, **ev})
                st['positions'] = next_positions

                sig = execution_path_signature(st['entries'], st['cumulative_exits'])
                session_arm_pieces[arm_digest] = piece_val
                session_arm_exec_sig[arm_digest] = sig
                session_arm_exec_json[arm_digest] = {
                    'entries': arm_entry_results if is_entry else {},
                    **({'backfills': arm_backfills} if (is_entry and arm_backfills) else {}),
                    'exits': recorded_exits,
                    'resolve_plan_digest': plan_digest,
                    'or_low_source': _summarize_or_low_source(stored_or_low_sources),
                    'incumbent_or_low_sources': dict(stored_or_low_sources),
                    'limits': _execution_limits_for_sources(stored_or_low_sources),
                    'tranche_state': {
                        'nav': tranche_nav,
                        'fees': {'buy_cost': buy_cost, 'sell_cost': sell_cost},
                        'prior_calendar': stored_prior_calendar,
                        'or_low_sources': dict(stored_or_low_sources),
                        'positions': next_positions,
                        'entries': st['entries'],
                        'cumulative_exits': st['cumulative_exits'],
                    },
                }
            except Exception as exc:
                if arm_digest == base_digest:
                    base_exec_failed_reason = f'base_exec_failed:offset_{offset}:{str(exc)[:140]}'
                    break
                arm_exec_failures[arm_digest] = f'exec_failed:offset_{offset}:{str(exc)[:140]}'
                st['failed'] = True
                st['failed_status'] = STATUS_EXEC_UNAVAILABLE
                session_arm_pieces[arm_digest] = 0.0
                session_arm_exec_sig[arm_digest] = ''
                session_arm_status_override[arm_digest] = STATUS_EXEC_UNAVAILABLE
                session_arm_exec_json[arm_digest] = {
                    'entries': {},
                    'exits': [],
                    'resolve_plan_digest': plan_digest,
                    'or_low_source': _summarize_or_low_source(stored_or_low_sources),
                    'incumbent_or_low_sources': dict(stored_or_low_sources),
                    'limits': _execution_limits_for_sources(stored_or_low_sources),
                    'error': arm_exec_failures[arm_digest],
                }

        if base_exec_failed_reason is not None:
            break

        # If any challenger failed execution before night 3, do not book this offset yet (retry).
        if arm_exec_failures and not is_final_retry:
            if records:
                _insert_v3(learning, records)
            return {
                'status': 'failed',
                'reason': 'exec_unavailable_retry',
                'exec_failed_arms': {aid: arm_exec_failures[ad] for aid, ad in arms if ad in arm_exec_failures},
                'rows': len(records),
                'research_bytes': counter['research_bytes'],
            }

        # Book rows for all needed arms on this offset.
        base_book = (targets[base_digest]['weights'], targets[base_digest]['current'])
        base_exec_sig = session_arm_exec_sig.get(base_digest, '')
        if not base_exec_sig and (base_digest, offset) in stored_by_arm_offset:
            prev_base_ex = json.loads(stored_by_arm_offset[(base_digest, offset)]['execution_json'])
            ts_base = prev_base_ex.get('tranche_state') or {}
            base_exec_sig = execution_path_signature(ts_base.get('entries') or {}, ts_base.get('cumulative_exits') or [])
        base_piece = booked.get(offset, {}).get('base', session_arm_pieces.get(base_digest, 0.0))
        market_piece = booked.get(offset, {}).get('market', proxy_pieces[idx])
        base_exec_exposure = arm_states[base_digest]['exec_exposure']

        for arm_id, arm_digest in needed_arms:
            target = targets[arm_digest]
            exposure = sum(target['weights'].values())
            arm_exec_exposure = arm_states[arm_digest]['exec_exposure']
            arm_piece = base_piece if arm_digest == base_digest else session_arm_pieces[arm_digest]
            override_status = session_arm_status_override.get(arm_digest)

            if override_status == STATUS_SOLVE_FAILED or 'solve_failed' in target:
                status, delta, exec_ident = STATUS_SOLVE_FAILED, 0.0, 0
            elif override_status == STATUS_EXEC_UNAVAILABLE or 'exec_unavailable' in target:
                status, delta, exec_ident = STATUS_EXEC_UNAVAILABLE, 0.0, 0
            elif target['inert'] or targets[base_digest]['inert']:
                status, delta, exec_ident = 'inert', 0.0, 0
            elif exposure <= WEIGHT_SUPPORT or base_exposure <= WEIGHT_SUPPORT:
                status, delta, exec_ident = 'no_exposure', 0.0, 0
            else:
                arm_book = (target['weights'], target['current'])
                ident = True if arm_digest == base_digest else is_exec_path_identical(
                    arm_book, base_book, session_arm_exec_sig[arm_digest], base_exec_sig,
                )
                exec_ident = 1 if ident else 0
                status = 'complete'
                # M4: planned exposure normalization (arm_exposure / base_exposure), NOT arm_exec_exposure!
                delta = 0.0 if ident else (arm_piece * base_exposure / exposure - base_piece)

            body = {
                'context_identity': context,
                'signal_date': signal_date,
                'arm_digest': arm_digest,
                'session_offset': offset,
                'arm_id': arm_id,
                'schema_version': LEDGER_SCHEMA_V3,
                'reward_semantic': REWARD_EXECUTION_AWARE,
                'row_kind': kind_by_arm[arm_digest],
                'status': status,
                'known_date': trade_day,
                'arm_piece': float(arm_piece),
                'base_piece': float(base_piece),
                'market_piece': float(market_piece),
                'arm_exposure': float(exposure),
                'base_exposure': float(base_exposure),
                'arm_exec_exposure': float(arm_exec_exposure),
                'base_exec_exposure': float(base_exec_exposure),
                'exit_window': exit_window,
                'exec_identical': exec_ident,
                'delta': float(delta),
                'effective_digest': target['effective_digest'],
                'weights_json': json.dumps(target['weights'], sort_keys=True, separators=(',', ':')),
                'current_json': json.dumps(target['current'], sort_keys=True, separators=(',', ':')),
                'execution_json': json.dumps(session_arm_exec_json[arm_digest], sort_keys=True, separators=(',', ':')),
                'bars_digest': session_bars_digest,
                'gate_params_digest': gate_params_digest,
                'gate_source_digest': gate_source_digest,
                'exit_params_digest': exit_params_digest,
                'exit_source_digest': exit_source_digest,
                'params_source': params_source,
                'score_source': score_source,
                'snapshot_id': snapshot_id,
                'plan_id': plan_id,
                'replay_plan_id': target['replay_plan_id'],
                'consistency': consistency_by_arm[arm_digest],
            }
            records.append(_build_v3_record(body, materialized_at))

    # Handle base failure (after booking any earlier completed offsets, or terminal verdict on night 3).
    if base_exec_failed_reason is not None:
        if records:
            _insert_v3(learning, records)
        if is_final_retry:
            if terminal:
                verdict = _record_verdict(
                    learning, context=context, signal_date=signal_date,
                    status='not_applicable', reason='exec_unavailable',
                    detail={'reason': base_exec_failed_reason}, now=now,
                )
                return {**verdict, 'rows': len(records), 'research_bytes': counter['research_bytes']}
            return {'status': 'not_applicable', 'reason': 'exec_unavailable', 'rows': len(records),
                    'research_bytes': counter['research_bytes']}
        return {
            'status': 'failed',
            'reason': base_exec_failed_reason,
            'rows': len(records),
            'research_bytes': counter['research_bytes'],
        }

    _insert_v3(learning, records)
    # SPEC §6.2 non-blocking nightly self-check for the live plan's chosen arm.
    prod_exec_mismatches = 0
    if terminal and records:
        try:
            plan_rows = paper.query(
                "SELECT json_extract(payload_json,'$.opb.arm_id') AS arm_id FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                [plan_id],
            )
            chosen_arm_id = str(plan_rows[0]['arm_id']) if plan_rows and plan_rows[0].get('arm_id') else None
            if chosen_arm_id:
                chosen_recs = [r for r in records if r['arm_id'] == chosen_arm_id]
                sc = self_check_prod_execution(
                    paper, plan_id=plan_id, chosen_arm_id=chosen_arm_id, chosen_records=chosen_recs,
                )
                prod_exec_mismatches = int(sc['mismatches'])
        except Exception as exc:
            logger.warning('[L4 OPB exec self-check] non-blocking check failed for %s: %s', signal_date, str(exc)[:180])
    kinds = {kind_by_arm[d] for _, d in arms}
    verdicts = {consistency_by_arm[d] for _, d in arms}
    receipt: dict[str, Any] = {
        'status': 'materialized',
        'rows': len(records),
        'sessions': len(sessions),
        'exit_window': exit_window,
        'research_bytes': counter['research_bytes'],
        'prod_exec_mismatches': prod_exec_mismatches,
        'row_kind': kinds.pop() if len(kinds) == 1 else 'mixed',
        'consistency': verdicts.pop() if len(verdicts) == 1 else 'mixed',
    }
    if new_failures:
        receipt['solve_failed'] = new_failures
    if arm_exec_failures:
        receipt['exec_unavailable'] = {aid: arm_exec_failures[ad] for aid, ad in arms if ad in arm_exec_failures}
    return receipt
