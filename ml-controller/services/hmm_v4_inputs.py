"""Price-only TAIEX input loader for HMM v4 shadow dual-run (board#733 S2).

Strictly isolated from v2 serving (`hmm_market_inputs.py`):
- Reads `canonical_market_index_daily` and `market_trading_sessions` from 2020-05-04 to run_date.
- Fail-closed `HMM_V4_PRICE_GAP` on any missing session, non-positive/non-finite price,
  duplicate conflicting close for the same date, or future date (> run_date).
- Pure causal closes (`<= t`) only; emits `hmm_v4_input_checksum` using the shared `checksum()`.
"""
from __future__ import annotations

from datetime import date
import math
from typing import Any, Sequence

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.hmm_input_contract import SOURCE, checksum

class _QueryOnlyD1Client:
    """Read-only wrapper exposing only `.query()` so shadow inputs cannot write D1."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def query(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self._inner.query(sql, params)


MARKET = _QueryOnlyD1Client(client_proxy_for_domain(D1DataDomain.MARKET))

V4_TRAIN_START = "2020-05-04"
V4_DEFAULT_MIN_SESSIONS = 500

V4_PRICES_SQL = (
    "SELECT date, close, source FROM canonical_market_index_daily "
    "WHERE symbol IN ('TWII','TAIEX') AND source=? AND date BETWEEN ? AND ? "
    "ORDER BY date ASC"
)
V4_SESSIONS_SQL = (
    "SELECT session_date FROM market_trading_sessions "
    "WHERE session_date BETWEEN ? AND ? "
    "ORDER BY session_date ASC"
)
V4_TRADING_DAY_SQL = (
    "SELECT session_date FROM market_trading_sessions "
    "WHERE session_date=? LIMIT 1"
)


def _canonical_iso_date(raw: Any, label: str) -> str:
    text = str(raw or "").strip()
    try:
        parsed = date.fromisoformat(text).isoformat()
    except (TypeError, ValueError) as exc:
        raise ValueError(f"HMM_V4_PRICE_GAP:invalid_{label}:{text}") from exc
    if parsed != text:
        raise ValueError(f"HMM_V4_PRICE_GAP:non_canonical_{label}:{text}")
    return parsed


def build_v4_env(
    run_date: str,
    prices: Sequence[dict[str, Any]],
    sessions: Sequence[dict[str, Any]],
    *,
    train_start: str = V4_TRAIN_START,
    min_sessions: int = V4_DEFAULT_MIN_SESSIONS,
) -> dict[str, Any]:
    """Validate and assemble the causal TAIEX price series for HMM v4 shadow."""
    requested = _canonical_iso_date(run_date, "run_date")
    start = _canonical_iso_date(train_start, "train_start")
    if requested < start:
        raise ValueError(f"HMM_V4_PRICE_GAP:run_date_before_train_start:{requested}<{start}")

    expected_set: set[str] = set()
    for row in sessions:
        raw_day = row.get("session_date") if isinstance(row, dict) else row
        day = _canonical_iso_date(raw_day, "session_date")
        if day > requested:
            raise ValueError(f"HMM_V4_PRICE_GAP:future_session_date:{day}>{requested}")
        if day < start:
            raise ValueError(f"HMM_V4_PRICE_GAP:session_before_train_start:{day}<{start}")
        expected_set.add(day)

    expected_days = sorted(expected_set)
    if not expected_days or expected_days[-1] != requested:
        raise ValueError(f"HMM_V4_PRICE_GAP:run_date_not_in_sessions:{requested}")

    by_date: dict[str, float] = {}
    for row in prices:
        if not isinstance(row, dict):
            raise ValueError("HMM_V4_PRICE_GAP:invalid_price_row")
        if row.get("source") != SOURCE:
            raise ValueError(f"HMM_V4_PRICE_GAP:source_mismatch:{row.get('source')}")
        day = _canonical_iso_date(row.get("date"), "price_date")
        if day > requested:
            raise ValueError(f"HMM_V4_PRICE_GAP:future_price_date:{day}>{requested}")
        if day < start:
            raise ValueError(f"HMM_V4_PRICE_GAP:price_before_train_start:{day}<{start}")

        raw_close = row.get("close")
        if raw_close is None or isinstance(raw_close, bool):
            raise ValueError(f"HMM_V4_PRICE_GAP:invalid_close:{day}")
        try:
            close_val = float(raw_close)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"HMM_V4_PRICE_GAP:invalid_close:{day}") from exc
        if not math.isfinite(close_val) or close_val <= 0.0:
            raise ValueError(f"HMM_V4_PRICE_GAP:non_positive_or_non_finite_close:{day}:{close_val}")

        if day in by_date and by_date[day] != close_val:
            raise ValueError(
                f"HMM_V4_PRICE_GAP:duplicate_conflicting_close:{day}:{by_date[day]}!={close_val}"
            )
        by_date[day] = close_val

    missing_sessions = [d for d in expected_days if d not in by_date]
    if missing_sessions:
        raise ValueError(
            f"HMM_V4_PRICE_GAP:missing_sessions:{len(missing_sessions)}:first={missing_sessions[0]}"
        )

    extra_price_days = [d for d in sorted(by_date) if d not in expected_set]
    if extra_price_days:
        raise ValueError(
            f"HMM_V4_PRICE_GAP:unexpected_price_dates:{len(extra_price_days)}:first={extra_price_days[0]}"
        )

    if len(expected_days) < int(min_sessions):
        raise ValueError(
            f"HMM_V4_PRICE_GAP:insufficient_sessions:{len(expected_days)}<{int(min_sessions)}"
        )

    closes_by_date = {d: by_date[d] for d in expected_days}
    closes = [closes_by_date[d] for d in expected_days]
    input_checksum = checksum(closes_by_date)

    return {
        "schema_version": "hmm-v4-input-env-v1",
        "benchmark": "TAIEX",
        "source": SOURCE,
        "train_start": start,
        "requested_run_date": requested,
        "session_count": len(expected_days),
        "dates": expected_days,
        "closes": closes,
        "closes_by_date": closes_by_date,
        "hmm_v4_input_checksum": input_checksum,
    }


def is_trading_session(run_date: str, *, market_client: Any = None) -> bool:
    """Return True iff `run_date` is present in `market_trading_sessions` (PK SEARCH)."""
    requested = _canonical_iso_date(run_date, "run_date")
    client = market_client or MARKET
    rows = client.query(V4_TRADING_DAY_SQL, [requested])
    return bool(rows and str(rows[0].get("session_date") or "") == requested)


def load_v4_env(
    run_date: str,
    *,
    market_client: Any = None,
    train_start: str = V4_TRAIN_START,
    min_sessions: int = V4_DEFAULT_MIN_SESSIONS,
) -> dict[str, Any]:
    """Load TAIEX closes and trading sessions from Market D1 and build v4 shadow input env."""
    requested = _canonical_iso_date(run_date, "run_date")
    start = _canonical_iso_date(train_start, "train_start")
    client = market_client or MARKET
    prices = client.query(V4_PRICES_SQL, [SOURCE, start, requested])
    sessions = client.query(V4_SESSIONS_SQL, [start, requested])
    return build_v4_env(
        requested,
        prices,
        sessions,
        train_start=start,
        min_sessions=min_sessions,
    )


# PG-native SQL (Card #955; not wired into live execution yet).
HMM_V4_PRICES_PG_SQL = (
    "SELECT date, close, source FROM market.canonical_market_index_daily "
    "WHERE symbol IN ('TWII', 'TAIEX') AND source = $1 AND date BETWEEN $2 AND $3 "
    # D1 reads the symbols in primary-key order, so a shared date keeps TAIEX before TWII.
    "ORDER BY date ASC, symbol ASC"
)
HMM_V4_SESSIONS_PG_SQL = (
    "SELECT session_date FROM market.market_trading_sessions "
    "WHERE session_date BETWEEN $1 AND $2 ORDER BY session_date ASC"
)
HMM_V4_TRADING_DAY_PG_SQL = (
    "SELECT session_date FROM market.market_trading_sessions WHERE session_date = $1 LIMIT 1"
)
