"""Shared transient D1 degrade helper for L4 held-risk payload loading (board#673 / board#690).

Both the pre-seal P1 path (graphs/daily_pipeline_v2.py) and the strategy-bundle
seal path (services/paired_nav_strategy_bundle.py) call this helper so transient
CORE/MARKET D1 errors degrade identically:
- Catch ONLY `is_transient_d1_error(exc)`; non-transient errors (bad SQL, auth,
  identity missing, code bugs) still raise.
- Return placeholder rows that preserve every held symbol with `load_error`, so
  a sealed capture without that symbol still fails closed
  (`l4_risk_held_observations_insufficient`).
"""
from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)


def held_risk_load_error_code(exc: BaseException) -> str:
    """Error class only; provider messages can carry URLs or SQL."""
    match = re.match(r'D1 (?:raw )?request failed: HTTP (\d{3})', str(exc))
    if match:
        return f'http_{match.group(1)}'
    if 'network error' in str(exc):
        return 'network_error'
    return 'overloaded'


def load_held_risk_payloads_or_placeholders(*, holdings, payloads, signal_date, lookback):
    """board#673 / board#690: a transient CORE/MARKET D1 failure here must not stop the whole plan.

    Live held-risk prices come from the sealed FinLab capture by symbol
    (_load_capture_risk_payloads); the D1 rows only fill the sealed context.
    Only `is_transient_d1_error` is caught; placeholders keep every held symbol,
    so a capture without that column still fails runtime
    (l4_risk_held_observations_insufficient). Non-transient errors (bad SQL,
    auth, identity missing, code bugs) still raise.
    """
    from services.l4_risk_history import load_held_risk_payloads
    try:
        return load_held_risk_payloads(holdings=holdings, payloads=payloads,
                                       signal_date=signal_date, lookback=lookback)
    except Exception as exc:
        from services.d1_client import is_transient_d1_error
        if not is_transient_d1_error(exc):
            raise
        code = held_risk_load_error_code(exc)
    present = {str(row.get('symbol') or row.get('stock_id')) for row in payloads}
    needed = sorted({row['symbol'] for row in holdings} - present)
    logger.warning('[Pipeline V2] l4_held_risk_d1_load_failed held_symbols=%s error=%s', len(needed), code)
    return [{'symbol': s, 'stock_id': None, 'prices': [], 'source': 'market.stock_prices.adj_close',
             'as_of_date': signal_date, 'role': 'held_only_risk_not_l3_candidate', 'load_error': code}
            for s in needed]
