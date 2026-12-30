"""Cash-capital-increase (現增) ex-rights adjustment that FinLab etl:adj_* leaves out.

FinLab's adjusted prices apply cash and stock dividends on the ex-date but never
the cash capital increase offered to existing holders, so the adjusted return
across a 現增 ex-rights date is the raw drop to the exchange's reference price.
The exchange's reference price is

    ref = (prev_close - cash + ratio * subscription_price) / (1 + stock + ratio)

with ratio = 現金增資總股數 / 參加分派總股數 (new shares per share entitled) and
stock = stock dividend per share / 10. This is the ratio the exchange prices the
ex-date with: against TWSE TWT49U 2020-2024 (233 events) it matches the published
reference to the tick in 232 events (max 0.31%); 現金增資認股比率(%) is the
subscription rate per share after the issue and is off by a median 0.33%
(max 2.25%, e.g. 2543 2024-05-30 exchange 48.42 vs 49.00).
The correct day-over-day factor is k = ref / prev_close; FinLab's is
k_vendor = adj factor(prev) / adj factor(ex). Every adjusted price strictly before
the ex-date is multiplied by m = k / k_vendor (backward: the latest rows equal
FinLab's), so every adjusted return is unchanged except the one across the ex-date.

An event is applied only when all guards hold; otherwise it is reported and the
vendor value is kept:
  ambiguous_terms              more than one (ratio, price) for the same ex-date
  symbol_not_captured          the symbol has no price column
  ex_date_not_traded           no close on the ex-date
  gap_before_ex_date           the symbol did not trade on the previous session
  subscription_not_below_close the subscription price is not below the previous close. Of
                               the 15 such events in the 11/5 capture (2020-2026), 7 have a
                               TWSE/TPEx ex-rights row and move the reference by 0 to +1.5%;
                               8 have no row or only a dividend row, where applying would move
                               the history by up to +11% (1522 2021-06-23). Keeping the vendor
                               value is the smaller error.
  vendor_factor_unexpected     FinLab's factor is not its cash/stock-only factor
                               (e.g. it already applied the rights): never double-apply
  share_counts_missing         現金增資總股數 or 參加分派總股數 is missing or not positive
  share_counts_inconsistent    ratio / (認股率 / 100) outside [1.0, 1.6]: the issue reserves
                               10-35% for employees and the public, so the share-count ratio
                               is 1.11-1.49 x the subscription rate in every event the
                               exchange confirms; outside it the counts are not the common
                               shares' (preferred shares, 1475 2021-04-15: 0.62 vs TWSE 0.18)
  exchange_reference_mismatch  the ex-date open or close is outside that day's price
                               limits: on a rights ex-date the exchange caps the rise at
                               1.1 x the reference WITHOUT the rights (cash/stock only)
                               and the fall at 0.9 x the reference WITH them (one tick
                               of rounding allowed each side), so a print outside them
                               was not priced off this ref (stale or wrong terms)
  negligible                   |m - 1| <= 1e-4

CLI (local files only, no network, no D1):
  python tools/finlab_rights_adjustment.py <capture>/raw/daily_price_full_vintage \
      --announcements dividend_announcement.parquet --out DIR [--stock-ids ids.json] \
      [--table-starts canonical_market_daily=YYYY-MM-DD,stock_prices=YYYY-MM-DD] [--replay] \
      [--first-stored first_stored_prod.json] [--allow-rebase-runs RUN_ID,...] \
      [--preview-results preview_prod.json]
writes DIR/plan.csv, DIR/statements.csv, DIR/receipt.json and the D1 dry-run SQL
(first_stored / preview / explain / apply / rollback; one SELECT per line in first_stored and
preview). --first-stored takes first_stored.sql run on production and anchors the consistency
guard at each stock's first stored row (without it, at --table-starts); --replay checks the
statements on a local SQLite copy of the capture loaded from --table-starts; --preview-results
takes the preview run on production and writes apply_pending.sql / rollback_pending.sql with the
pending statements only.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SCHEMA_VERSION = "finlab-rights-adjustment-v2"
SOURCE = "finlab.dividend_announcement"
ADJUSTED_FIELDS = ("adj_open", "adj_high", "adj_low", "adj_close")
FACTOR_TOL = 0.002      # FinLab factor vs its cash/stock-only factor
LIMIT_UP, LIMIT_DOWN = 1.10, 0.90   # daily limits around the no-rights / rights reference
MIN_EFFECT = 1e-4
SHARE_COUNT_RATE_RANGE = (1.0, 1.6)   # share-count ratio / subscription rate
D1_RATIO_TOL = 1e-6     # stored factor ratio vs expected before/after state

RATIO = "現金增資認股比率(%)"      # kept for the report; the exchange uses ISSUED / BASE
ISSUED = "現金增資總股數(股)"
BASE = "參加分派總股數"
PRICE = "現金增資認購價(元/股)"
EX_RIGHTS = "除權交易日"
EX_DIVIDEND = "除息交易日"
CASH = ("盈餘分配之股東現金股利(元/股)", "法定盈餘公積、資本公積發放之現金(元/股)")
STOCK = ("盈餘轉增資配股(元/股)", "法定盈餘公積、資本公積轉增資配股(元/股)")
ANNOUNCEMENT_COLUMNS = (EX_RIGHTS, EX_DIVIDEND, RATIO, ISSUED, BASE, PRICE, *CASH, *STOCK)


def no_rights_announcement() -> pd.DataFrame:
    """A one-row dividend_announcement with no rights terms (test fakes of a FinLab session)."""
    return pd.DataFrame([{"stock_id": "0000", **{c: None for c in ANNOUNCEMENT_COLUMNS}}])


def _day(value) -> str | None:
    text = str(value)[:10] if value is not None else ""
    return text if len(text) == 10 and text[4] == "-" and text not in ("NaT", "None") else None


def _num(frame: pd.DataFrame, column: str) -> pd.Series:
    return pd.to_numeric(frame[column], errors="coerce").fillna(0.0)


def tick(price: float) -> float:
    """TWSE/TPEx stock tick size at this price."""
    for bound, size in ((10, 0.01), (50, 0.05), (100, 0.1), (500, 0.5), (1000, 1.0)):
        if price < bound:
            return size
    return 5.0


def subscription_events(announcements: pd.DataFrame) -> pd.DataFrame:
    """One row per (symbol, ex_date) with rights terms, same-day stock dividend and cash.
    ratio is NaN when the share counts are missing (status share_counts_missing)."""
    a = pd.DataFrame(announcements).copy()
    if not ({"stock_id", "symbol"} & set(a.columns)) or not set(ANNOUNCEMENT_COLUMNS) <= set(a.columns):
        raise ValueError("rights_adjustment_source_schema_invalid")
    symbol = a["stock_id"] if "stock_id" in a.columns else a["symbol"]
    issued, base = _num(a, ISSUED), _num(a, BASE)
    a = pd.DataFrame({
        "symbol": symbol.astype(str),
        "ex_date": a[EX_RIGHTS].map(_day),
        "cash_date": a[EX_DIVIDEND].map(_day),
        "ratio": (issued / base).where((issued > 0) & (base > 0)),
        "subscription_rate": _num(a, RATIO) / 100.0,
        "price": _num(a, PRICE),
        "stock": sum(_num(a, c) for c in STOCK) / 10.0,
        "cash": sum(_num(a, c) for c in CASH),
    })
    rights = a[((a["ratio"] > 0) | (a["subscription_rate"] > 0)) & (a["price"] > 0) & a["ex_date"].notna()]
    # A revision without share counts does not conflict with one that has them.
    counted = rights.groupby(["symbol", "ex_date"])["ratio"].transform(lambda r: r.notna().any())
    rights = rights[rights["ratio"].notna() | ~counted]
    distinct = rights.assign(ratio=rights["ratio"].round(12), price=rights["price"].round(6)).drop_duplicates(
        ["symbol", "ex_date", "ratio", "price"])
    terms = distinct.groupby(["symbol", "ex_date"]).agg(ratio=("ratio", "max"), price=("price", "max"),
                                                        subscription_rate=("subscription_rate", "max"),
                                                        terms=("price", "size"))
    # Revisions repeat the same event; the factor guard catches a wrong same-day sum.
    stock = a[a["ex_date"].notna()].groupby(["symbol", "ex_date"])["stock"].max()
    cash = a[a["cash_date"].notna()].groupby(["symbol", "cash_date"])["cash"].max()
    cash.index = cash.index.set_names(["symbol", "ex_date"])
    out = terms.join(stock, how="left").join(cash, how="left").fillna({"stock": 0.0, "cash": 0.0})
    return out.reset_index().sort_values(["symbol", "ex_date"]).reset_index(drop=True)


def _wide(frame: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(frame).copy()
    if "date" in out.columns:
        out = out.set_index("date")
    out.index = pd.Index([str(d)[:10] for d in out.index], name="date")
    out.columns = [str(c) for c in out.columns]
    return out.sort_index()


def plan_rights_adjustment(close: pd.DataFrame, adj_close: pd.DataFrame, events: pd.DataFrame,
                           adj_open: pd.DataFrame | None = None) -> pd.DataFrame:
    """Per event: status, prev_date, k_vendor, k_expect and multiplier m (1.0 unless applied).
    adj_open (optional) adds the ex-date open to the exchange-reference check."""
    close, adj = _wide(close), _wide(adj_close)
    adj_open = _wide(adj_open) if adj_open is not None else None
    dates = list(close.index)
    position = {d: i for i, d in enumerate(dates)}
    rows = []
    for e in events.itertuples(index=False):
        row = {**e._asdict(), "status": "applied", "prev_date": None, "prev_close": None, "open": None, "close": None,
               "ref": None, "ref_no_rights": None, "limit_low": None, "limit_high": None,
               "adj_prev": None, "adj_ex": None, "k_vendor": None, "k_no_rights": None, "k_expect": None, "m": 1.0}
        rows.append(row)
        if e.terms != 1:
            row["status"] = "ambiguous_terms"; continue
        if not np.isfinite(e.ratio):
            row["status"] = "share_counts_missing"; continue
        low_q, high_q = SHARE_COUNT_RATE_RANGE
        if not (e.subscription_rate > 0 and low_q <= e.ratio / e.subscription_rate <= high_q):
            row["status"] = "share_counts_inconsistent"; continue
        if e.symbol not in close.columns or e.symbol not in adj.columns:
            row["status"] = "symbol_not_captured"; continue
        i = position.get(e.ex_date)
        c = close[e.symbol]
        if i is None or i == 0 or not np.isfinite(c.iloc[i]) or c.iloc[i] <= 0:
            row["status"] = "ex_date_not_traded"; continue
        prev = dates[i - 1]
        p, x = c.iloc[i - 1], c.iloc[i]
        ap, ax = adj[e.symbol].get(prev), adj[e.symbol].get(e.ex_date)
        row.update(prev_date=prev, prev_close=p, close=x, adj_prev=ap, adj_ex=ax)
        if not all(np.isfinite(v) and v > 0 for v in (p, ap, ax)):
            row["status"] = "gap_before_ex_date"; continue
        if e.price >= p:
            row["status"] = "subscription_not_below_close"; continue
        ref = (p - e.cash + e.ratio * e.price) / (1 + e.stock + e.ratio)
        ref_no_rights = (p - e.cash) / (1 + e.stock)
        low, high = LIMIT_DOWN * ref - tick(ref), LIMIT_UP * ref_no_rights + tick(ref_no_rights)
        k_vendor = (ap / p) / (ax / x)
        k_no_rights = ref_no_rights / p
        row.update(ref=ref, ref_no_rights=ref_no_rights, limit_low=low, limit_high=high, k_vendor=k_vendor,
                   k_no_rights=k_no_rights, k_expect=ref / p)
        if abs(k_vendor / k_no_rights - 1) > FACTOR_TOL:
            row["status"] = "vendor_factor_unexpected"; continue
        o = np.nan
        if adj_open is not None and e.symbol in adj_open.columns:
            o = adj_open[e.symbol].get(e.ex_date, np.nan) / (ax / x)   # same-day factor
            row["open"] = o
        if not low <= x <= high or (np.isfinite(o) and not low <= o <= high):
            row["status"] = "exchange_reference_mismatch"; continue
        m = (ref / p) / k_vendor
        if abs(m - 1) <= MIN_EFFECT:
            row["status"] = "negligible"; continue
        row["m"] = m
    return pd.DataFrame(rows, columns=[*events.columns, "status", "prev_date", "prev_close", "open", "close", "ref",
                                       "ref_no_rights", "limit_low", "limit_high", "adj_prev", "adj_ex",
                                       "k_vendor", "k_no_rights",
                                       "k_expect", "m"])


def cumulative_multipliers(plan: pd.DataFrame, dates) -> pd.DataFrame:
    """date x symbol multiplier: product of m over applied events strictly after the date."""
    applied = plan[plan["status"] == "applied"]
    dates = [str(d)[:10] for d in dates]
    out = pd.DataFrame(1.0, index=pd.Index(dates, name="date"), columns=sorted(set(applied["symbol"])))
    for e in applied.itertuples(index=False):
        out.loc[out.index < e.ex_date, e.symbol] *= e.m
    return out


def apply_rights_adjustment(frame: pd.DataFrame, plan: pd.DataFrame) -> pd.DataFrame:
    """Same-shape copy of an adjusted wide frame (date index or column) with applied events."""
    out = pd.DataFrame(frame).copy()
    has_column = "date" in out.columns
    keys = out["date"] if has_column else pd.Series(out.index, index=out.index)
    day = keys.map(lambda d: str(d)[:10]).to_numpy()
    for e in plan[plan["status"] == "applied"].itertuples(index=False):
        if e.symbol in out.columns:
            mask = day < e.ex_date
            out.loc[mask, e.symbol] = out.loc[mask, e.symbol] * e.m
    out.attrs = dict(frame.attrs)
    return out


def plan_sha256(plan: pd.DataFrame) -> str:
    cols = ["symbol", "ex_date", "status", "m"]
    body = plan[cols].assign(m=plan["m"].map(lambda v: repr(float(v)))).to_csv(index=False)
    return hashlib.sha256(body.encode()).hexdigest()


def receipt(plan: pd.DataFrame, *, source_sha256: str | None) -> dict:
    applied = plan[plan["status"] == "applied"]
    return {"schema_version": SCHEMA_VERSION, "source": SOURCE, "source_sha256": source_sha256,
            "events": int(len(plan)), "applied": int(len(applied)), "applied_symbols": int(applied["symbol"].nunique()),
            "status_counts": {k: int(v) for k, v in plan["status"].value_counts().sort_index().items()},
            "plan_sha256": plan_sha256(plan)}


def frame_sha256(frame: pd.DataFrame) -> str:
    return hashlib.sha256(pd.util.hash_pandas_object(frame, index=True).values.tobytes()).hexdigest()


class CaptureRights:
    """Capture-time hook: plans once from FinLab's own close/adj_close and corrects adj_* frames."""

    def __init__(self, *, close: pd.DataFrame, adj_close: pd.DataFrame, announcements: pd.DataFrame,
                 end_date: str | None, adj_open: pd.DataFrame | None = None):
        events = subscription_events(announcements)
        first = _wide(close).index.min()
        # Events before the capture cannot move any captured row; future ex-dates are not facts yet.
        events = events[(events["ex_date"] > first) & (events["ex_date"] <= (end_date or "9999-12-31"))]
        events = events.reset_index(drop=True)
        self.plan = plan_rights_adjustment(close, adj_close, events, adj_open)
        self.receipt = receipt(self.plan, source_sha256=frame_sha256(pd.DataFrame(announcements)))

    def apply(self, frame: pd.DataFrame) -> pd.DataFrame:
        return apply_rights_adjustment(frame, self.plan)


def capture_rights(data, *, close_key: str, adj_close_key: str, frames: dict, normalize, end_date: str | None,
                   sealed: bool, adj_open_key: str | None = None):
    """Build the hook from the capture's FinLab session. Fails closed: a capture must not mix
    corrected and uncorrected history, so a missing source stops the lane."""
    if sealed:
        raise ValueError("rights_adjustment_source_not_in_sealed_raw")
    close = frames.get("close")
    if close is None:
        close = normalize(data.get(close_key), api_key_name=close_key)
    adj_close = normalize(data.get(adj_close_key), api_key_name=adj_close_key)
    adj_open = normalize(data.get(adj_open_key), api_key_name=adj_open_key) if adj_open_key else None
    announcements = data.get("dividend_announcement")
    if announcements is None or len(announcements) == 0:
        raise ValueError("rights_adjustment_source_empty")
    return CaptureRights(close=close, adj_close=adj_close, adj_open=adj_open, announcements=announcements,
                         end_date=end_date)


# ---------------------------------------------------------------- D1 dry-run SQL

def _lit(value) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return repr(float(value))


def _adj(table: str, key: str, key_value: str, day: str, extra: str = "") -> str:
    return (f"(SELECT adj_close FROM {table} WHERE {key}={key_value}{extra} AND date={_lit(day)} "
            f"AND adj_close > 0)")


def _adj_ratio(table: str, key: str, key_value: str, a: str, b: str, extra: str = "") -> str:
    """Stored adj_close(a) / adj_close(b) of one stock (NULL when a row is missing). Only adjusted
    closes: the legacy stock_prices mirror has rows whose raw close is not FinLab's (e.g. a pre-ex
    close stored net of the cash dividend), so a close-based factor would misread them."""
    return f"({_adj(table, key, key_value, a, extra)} / {_adj(table, key, key_value, b, extra)})"


def _near(expr: str, value: float) -> str:
    return f"ABS({expr} / {_lit(value)} - 1) < {D1_RATIO_TOL}"


REBASE_LINEAGE = "$.adjusted_rebase_repair"


def _rebased(symbol: str, allow_runs: tuple[str, ...]) -> str:
    """The stock has canonical rows marked by a daily adjusted-rebase repair (other than allowed runs)."""
    cond = f"json_type(lineage_json,'{REBASE_LINEAGE}') IS NOT NULL"
    if allow_runs:
        cond += (f" AND COALESCE(json_extract(lineage_json,'{REBASE_LINEAGE}.run_id'),'') "
                 f"NOT IN ({','.join(_lit(r) for r in allow_runs)})")
    return (f"EXISTS (SELECT 1 FROM canonical_market_daily WHERE stock_id={_lit(symbol)} "
            f"AND source='finlab.price' AND {cond})")


TABLES = {"canonical_market_daily": ("stock_id", " AND source='finlab.price'", ADJUSTED_FIELDS),
          "stock_prices": ("stock_id", "", ("adj_close",))}


def first_stored_statements(plan: pd.DataFrame, stock_ids: dict | None = None) -> list[str]:
    """Read-only: each applied stock's first stored date per table, one SELECT per line (the rebase
    writes date-ascending from there, so that row is the consistency guard's anchor)."""
    out = []
    for symbol in sorted(set(plan.loc[plan["status"] == "applied", "symbol"])):
        targets = [("canonical_market_daily", _lit(symbol))]
        if stock_ids is not None and symbol in stock_ids:
            targets.append(("stock_prices", str(int(stock_ids[symbol]))))
        for table, key_value in targets:
            key, extra, _fields = TABLES[table]
            out.append(f"SELECT '{table}' AS tbl, {_lit(symbol)} AS symbol, "
                       f"(SELECT MIN(date) FROM {table} WHERE {key}={key_value}{extra}) AS first_date;")
    return out


def anchors(adj_close: pd.DataFrame, plan: pd.DataFrame, starts: dict | None = None,
            first_stored: dict | None = None) -> dict:
    """{table: {symbol: (date, FinLab adj_close)}}: each applied stock's first captured row on or after its
    first stored date in that table (first_stored {table: {symbol: date or None}} from production; without
    it the table's first stored date in starts, default the capture's first row). A stock with nothing
    stored, or nothing captured from there, has no anchor: none of its rows are in reach."""
    adj = _wide(adj_close)
    out: dict = {}
    for table in TABLES:
        rows = {}
        for symbol in sorted(set(plan.loc[plan["status"] == "applied", "symbol"])):
            if first_stored is not None:
                start = first_stored.get(table, {}).get(symbol)
                if not start:
                    continue
            else:
                start = (starts or {}).get(table, "")
            series = adj[symbol][(adj.index >= start) & (adj[symbol] > 0)] if symbol in adj.columns else []
            if len(series):
                rows[symbol] = (series.index[0], float(series.iloc[0]))
        out[table] = rows
    return out


def _consistent(table: str, key_value: str, events: pd.DataFrame, anchor) -> str:
    """The stock's stored adjusted closes equal FinLab's up to this tool's own multipliers.

    Each applied event's pair (prev, ex) must read FinLab's ratio or FinLab's x m, and each stretch
    between two event boundaries (the anchor -> first prev, ex -> next prev) FinLab's ratio: these
    statements scale such a stretch as a whole, so only a write that stopped inside it (a daily
    adjusted-rebase repair killed part way: it writes the stock_prices mirror with no lineage, then
    canonical, each date-ascending) can break it. NULL (a row not stored) counts as inconsistent."""
    key, extra, _fields = TABLES[table]
    checks = []
    boundary = anchor
    for e in events.itertuples(index=False):
        v = e.adj_prev / e.adj_ex
        r = _adj_ratio(table, key, key_value, e.prev_date, e.ex_date, extra)
        checks.append(f"({_near(r, v)} OR {_near(r, v * e.m)})")
        if boundary is not None and boundary[0] < e.prev_date:
            checks.append(_near(_adj_ratio(table, key, key_value, boundary[0], e.prev_date, extra),
                                boundary[1] / e.adj_prev))
        boundary = (e.ex_date, e.adj_ex)
    return "COALESCE(" + " AND ".join(checks) + ", 0)" if checks else "1"   # nothing stored in reach


def d1_statements(plan: pd.DataFrame, stock_ids: dict | None = None, allow_rebase_runs: tuple[str, ...] = (),
                  anchor_rows: dict | None = None) -> dict[str, list]:
    """Range UPDATEs per applied event and table, guarded by the stored adj_close ratio across the
    ex-date: apply only while it equals FinLab's (adj_prev / adj_ex), roll back only while it equals
    FinLab's x m, and neither unless the stock's stored history is consistent (see _consistent; events
    before the anchor, i.e. the table's first stored date, are out of reach and left out) and carries no
    rebase lineage (_rebased). The ratio of two rows both before an ex-date is unchanged by that event,
    so the statements are order independent and idempotent.
    Preview states: rebased, no_rows (prev or ex-date row not stored), mismatch, inconsistent, pending,
    applied. Only pending statements are to be applied (select_pending)."""
    out = {"keys": [], "preview": [], "explain": [], "apply": [], "rollback": []}
    anchor_rows = anchor_rows or {}
    applied = plan[plan["status"] == "applied"].sort_values(["symbol", "ex_date"])
    for symbol, events in applied.groupby("symbol", sort=True):
        rebased = _rebased(symbol, tuple(allow_rebase_runs))
        rebase_runs = (f"(SELECT group_concat(DISTINCT json_extract(lineage_json,'{REBASE_LINEAGE}.run_id')) "
                       f"FROM canonical_market_daily WHERE stock_id={_lit(symbol)} AND source='finlab.price' "
                       f"AND json_type(lineage_json,'{REBASE_LINEAGE}') IS NOT NULL)")
        targets = [("canonical_market_daily", _lit(symbol))]
        if stock_ids is not None and symbol in stock_ids:
            targets.append(("stock_prices", str(int(stock_ids[symbol]))))
        for table, key_value in targets:
            key, extra, fields = TABLES[table]
            anchor = anchor_rows.get(table, {}).get(symbol)
            if anchor is not None:
                in_reach = events[events["prev_date"] >= anchor[0]]
            else:   # with anchors given, no anchor means nothing stored in reach; without, no anchor check
                in_reach = events.iloc[0:0] if table in anchor_rows else events
            consistent = _consistent(table, key_value, in_reach, anchor)
            for e in events.itertuples(index=False):
                v = e.adj_prev / e.adj_ex
                ratio = _adj_ratio(table, key, key_value, e.prev_date, e.ex_date, extra)
                where = f"{key}={key_value}{extra} AND date < {_lit(e.ex_date)}"
                before, after = _near(ratio, v), _near(ratio, v * e.m)
                tag = f"-- {table} {symbol} ex {e.ex_date} m={e.m!r}"
                out["keys"].append({"tbl": table, "symbol": symbol, "ex_date": e.ex_date, "m": float(e.m)})
                out["preview"].append(
                    f"SELECT '{table}' AS tbl, {_lit(symbol)} AS symbol, {_lit(e.ex_date)} AS ex_date, "
                    f"{ratio} AS stored_ratio, {_lit(v)} AS vendor_ratio, {_lit(v * e.m)} AS corrected_ratio, "
                    f"(SELECT COUNT(*) FROM {table} WHERE {where}) AS rows_before_ex, {rebase_runs} AS rebase_runs, "
                    f"{consistent} AS consistent, "
                    f"CASE WHEN {rebased} THEN 'rebased' WHEN {ratio} IS NULL THEN 'no_rows' "
                    f"WHEN NOT ({before} OR {after}) THEN 'mismatch' WHEN NOT {consistent} THEN 'inconsistent' "
                    f"WHEN {before} THEN 'pending' ELSE 'applied' END AS state;")
                sets = ", ".join(f"{f} = {f} * {_lit(e.m)}" for f in fields)
                unsets = ", ".join(f"{f} = {f} / {_lit(e.m)}" for f in fields)
                guard = f"AND {consistent} AND NOT {rebased}"
                out["apply"].append(f"{tag}\nUPDATE {table} SET {sets} WHERE {where} AND {before} {guard};")
                out["rollback"].append(f"{tag}\nUPDATE {table} SET {unsets} WHERE {where} AND {after} {guard};")
                out["explain"].append(f"EXPLAIN QUERY PLAN UPDATE {table} SET {sets} WHERE {where} AND {before} {guard};")
    return out


def select_pending(statements: dict, preview_rows: list[dict]) -> dict:
    """Keep the apply/rollback statements whose preview state is pending (rollback in reverse order).
    preview_rows: the preview SELECT results, one row per statement (any order)."""
    state = {(r["tbl"], str(r["symbol"]), r["ex_date"]): r for r in preview_rows}
    missing = [k for k in statements["keys"] if (k["tbl"], k["symbol"], k["ex_date"]) not in state]
    if missing:
        raise ValueError(f"preview_rows_missing: {len(missing)} statements have no preview row")
    keep = [i for i, k in enumerate(statements["keys"]) if state[(k["tbl"], k["symbol"], k["ex_date"])]["state"] == "pending"]
    counts: dict = {}
    for k in statements["keys"]:
        row = state[(k["tbl"], k["symbol"], k["ex_date"])]
        bucket = counts.setdefault(k["tbl"], {})
        bucket[row["state"]] = bucket.get(row["state"], 0) + 1
        if row["state"] == "pending":
            bucket["pending_rows"] = bucket.get("pending_rows", 0) + int(row.get("rows_before_ex") or 0)
    return {"apply": [statements["apply"][i] for i in keep], "rollback": [statements["rollback"][i] for i in reversed(keep)],
            "keys": [statements["keys"][i] for i in keep], "counts": counts}


# ---------------------------------------------------------------- local replay

def _schema_sql(repo: Path) -> str:
    base = (repo / "worker/domain-migrations/market/0001_market_baseline.sql").read_text()
    runtime = (repo / "worker/domain-migrations/market/0002_runtime_owned_tables.sql").read_text()
    def table(sql, name):
        start = sql.index(f"CREATE TABLE IF NOT EXISTS {name} (")
        return sql[start:sql.index(");", start) + 2]
    return "\n".join([table(base, "stock_prices"),
                      "CREATE INDEX IF NOT EXISTS idx_prices_stock_date ON stock_prices(stock_id, date);",
                      "CREATE INDEX IF NOT EXISTS idx_prices_date_stock ON stock_prices(date, stock_id);",
                      table(runtime, "canonical_market_daily")])


def replay(root: Path, plan: pd.DataFrame, statements: dict, stock_ids: dict, repo: Path,
           starts: dict | None = None) -> dict:
    """Load the capture's rows for the planned symbols into SQLite with the production schema (from each
    table's first stored date in starts, default the whole capture), then
    preview -> apply -> apply again -> compare with the corrected capture -> rollback -> compare."""
    import sqlite3

    applied = plan[plan["status"] == "applied"]
    symbols = sorted(set(applied["symbol"]))
    close, adj_close, adj_open = (_wide(pd.read_parquet(root / f"{n}.parquet")) for n in ("close", "adj_close", "adj_open"))
    db = sqlite3.connect(":memory:")
    db.executescript(_schema_sql(repo))
    canon, legacy = [], []
    starts = starts or {}
    canon_from, legacy_from = starts.get("canonical_market_daily", ""), starts.get("stock_prices", "")
    for s in symbols:
        frame = pd.DataFrame({"close": close[s], "adj_close": adj_close[s], "adj_open": adj_open[s]}).dropna()
        for d, r in frame.iterrows():
            if d >= canon_from:
                canon.append((s, d, r.close, r.close, r.close, r.close, r.adj_open, r.adj_close, r.adj_close, r.adj_close))
            if d >= legacy_from:
                legacy.append((stock_ids[s], d, r.close, r.adj_close))
    db.executemany("INSERT INTO canonical_market_daily (stock_id,date,open,high,low,close,adj_open,adj_high,adj_low,"
                   "adj_close,source,lineage_json,as_of_date) VALUES (?,?,?,?,?,?,?,?,?,?,'finlab.price','{}','2026-11-05')", canon)
    db.executemany("INSERT INTO stock_prices (stock_id,date,close,adj_close) VALUES (?,?,?,?)", legacy)
    snapshot = lambda: db.execute("SELECT stock_id,date,adj_open,adj_high,adj_low,adj_close FROM canonical_market_daily "
                                  "ORDER BY stock_id,date").fetchall() + db.execute(
                                  "SELECT stock_id,date,adj_close,adj_close,adj_close,adj_close FROM stock_prices "
                                  "ORDER BY stock_id,date").fetchall()
    run = lambda kind: sum(db.execute(sql).rowcount for sql in statements[kind] if sql.lstrip().startswith(("UPDATE", "--")))
    states = lambda: pd.Series([db.execute(sql).fetchone()[-1] for sql in statements["preview"]]).value_counts().to_dict()
    plans = {row[-1] for sql in statements["explain"] for row in db.execute(sql).fetchall()}
    original = snapshot()
    result = {"symbols": len(symbols), "canonical_rows": len(canon), "legacy_rows": len(legacy),
              "explain_details": sorted(plans), "preview_before": states()}
    result["apply_rows"] = run("apply")
    result["preview_after_apply"] = states()
    result["apply_again_rows"] = run("apply")
    expected_close = apply_rights_adjustment(adj_close[symbols], plan)
    expected_open = apply_rights_adjustment(adj_open[symbols], plan)
    worst = 0.0
    for s, d, a_open, _h, _l, a_close in db.execute(
            "SELECT stock_id,date,adj_open,adj_high,adj_low,adj_close FROM canonical_market_daily").fetchall():
        worst = max(worst, abs(a_close / expected_close.at[d, s] - 1), abs(a_open / expected_open.at[d, s] - 1))
    by_id = {v: k for k, v in stock_ids.items()}
    for sid, d, a_close in db.execute("SELECT stock_id,date,adj_close FROM stock_prices").fetchall():
        worst = max(worst, abs(a_close / expected_close.at[d, by_id[sid]] - 1))
    result["max_rel_diff_vs_corrected_capture"] = worst
    result["rollback_rows"] = run("rollback")
    restored = snapshot()
    result["max_rel_diff_after_rollback"] = max(
        (abs(a / b - 1) for x, y in zip(original, restored) for a, b in zip(x[2:], y[2:]) if a and b), default=0.0)
    result["rollback_keys_equal"] = [r[:2] for r in original] == [r[:2] for r in restored]
    result["preview_after_rollback"] = states()
    return result


def _result_rows(raw: list) -> list[dict]:
    """Rows from wrangler --json output (blocks with results) or a plain list of rows."""
    if raw and isinstance(raw[0], dict) and "results" in raw[0]:
        return [r for block in raw for r in block.get("results", [])]
    return raw


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("root", type=Path, help="capture raw/daily_price_full_vintage directory")
    ap.add_argument("--announcements", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--end-date")
    ap.add_argument("--stock-ids", type=Path, help="JSON {symbol: stocks.id} for the legacy stock_prices mirror")
    ap.add_argument("--replay", action="store_true")
    ap.add_argument("--table-starts", "--replay-from", dest="table_starts", default="",
                    help="table=YYYY-MM-DD,... first stored date per table in production, e.g. "
                         "canonical_market_daily=2026-04-27,stock_prices=2024-12-31: anchors the "
                         "consistency guard and the --replay copy")
    ap.add_argument("--allow-rebase-runs", default="",
                    help="comma-separated adjusted_rebase_repair run_ids confirmed to predate the capture fix")
    ap.add_argument("--first-stored", type=Path,
                    help="JSON of first_stored.sql run on production (wrangler --json output or a list of rows): "
                         "anchors the consistency guard at each stock's first stored row")
    ap.add_argument("--preview-results", type=Path,
                    help="JSON of the preview run on production (wrangler --json output or a list of rows): "
                         "writes apply_pending.sql / rollback_pending.sql with the pending statements only")
    ap.add_argument("--dialect", choices=("d1", "pg"), default="d1",
                    help="target SQL dialect for emitted .sql files: d1 (default, Cloudflare D1 / SQLite) or pg (Cloud SQL PostgreSQL 16)")
    args = ap.parse_args(argv)
    if args.replay and args.dialect == "pg":
        ap.error("--replay verifies emitted SQL against local SQLite and only supports --dialect d1")
    manifest = json.loads((args.root / "manifest.json").read_text())
    end_date = args.end_date or manifest.get("end_date")
    hook = CaptureRights(close=pd.read_parquet(args.root / "close.parquet"),
                         adj_close=pd.read_parquet(args.root / "adj_close.parquet"),
                         adj_open=pd.read_parquet(args.root / "adj_open.parquet"),
                         announcements=pd.read_parquet(args.announcements), end_date=end_date)
    plan = hook.plan
    args.out.mkdir(parents=True, exist_ok=True)
    plan.to_csv(args.out / "plan.csv", index=False)
    stock_ids = json.loads(args.stock_ids.read_text()) if args.stock_ids else None
    allow = tuple(r for r in args.allow_rebase_runs.split(",") if r)
    starts = dict(item.split("=", 1) for item in args.table_starts.split(",") if item)
    first_stored = None
    if args.first_stored:
        first_stored = {}
        for r in _result_rows(json.loads(args.first_stored.read_text())):
            first_stored.setdefault(r["tbl"], {})[str(r["symbol"])] = r["first_date"]
    anchor_rows = anchors(pd.read_parquet(args.root / "adj_close.parquet"), plan, starts, first_stored)
    if args.dialect == "pg":
        statements = build_rights_adjustment_pg_sql(plan, stock_ids, allow, anchor_rows)
        first_stored_sql = first_stored_pg_sql(plan, stock_ids)
    else:
        statements = d1_statements(plan, stock_ids, allow, anchor_rows)
        first_stored_sql = first_stored_statements(plan, stock_ids)
    header = (f"-- {SCHEMA_VERSION} dry-run from capture {manifest.get('capture_id')} end {end_date}\n"
              f"-- plan_sha256 {hook.receipt['plan_sha256']}; applied events {hook.receipt['applied']}\n")
    pd.DataFrame(statements["keys"]).to_csv(args.out / "statements.csv", index=False)
    for kind in ("preview", "explain", "apply", "rollback"):
        (args.out / f"{kind}.sql").write_text(header + "\n".join(statements[kind]) + "\n")
    (args.out / "first_stored.sql").write_text(header + "\n".join(first_stored_sql) + "\n")
    report = {**hook.receipt, "capture_id": manifest.get("capture_id"), "end_date": end_date,
              "dialect": args.dialect,
              "statements": {k: len(statements[k]) for k in ("preview", "apply", "rollback")},
              "stock_prices_included": stock_ids is not None, "allow_rebase_runs": list(allow),
              "table_starts": starts, "first_stored": first_stored is not None}
    if args.preview_results:
        pending = select_pending(statements, _result_rows(json.loads(args.preview_results.read_text())))
        for kind in ("apply", "rollback"):
            (args.out / f"{kind}_pending.sql").write_text(header + "\n".join(pending[kind]) + "\n")
        report["pending"] = {"statements": len(pending["keys"]), "by_table": pending["counts"]}
    if args.replay:
        repo = Path(__file__).resolve().parents[1]
        ids = stock_ids or {s: i + 1 for i, s in enumerate(sorted(set(plan.loc[plan.status == "applied", "symbol"])))}
        replay_statements = statements if stock_ids else d1_statements(plan, ids, allow, anchor_rows)
        report["replay"] = {"from": starts, **replay(args.root, plan, replay_statements, ids, repo, starts)}
    (args.out / "receipt.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    return 0


# ============================================================================
# Card #955 Item B (SA Decision #3) — Additive PG16 SQL Generators
# (0 deleted lines in D1 path; default --dialect d1 unchanged byte-for-byte)
# ============================================================================


def _lit_pg_sql(value) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return repr(float(value))


def _adj_pg_sql(table: str, key: str, key_value: str, day: str, extra: str = "") -> str:
    return (
        f"(SELECT adj_close FROM market.{table} WHERE {key}={key_value}{extra} "
        f"AND date={_lit_pg_sql(day)} AND adj_close > 0)"
    )


def _adj_ratio_pg_sql(table: str, key: str, key_value: str, a: str, b: str, extra: str = "") -> str:
    return f"({_adj_pg_sql(table, key, key_value, a, extra)} / {_adj_pg_sql(table, key, key_value, b, extra)})"


def _near_pg_sql(expr: str, value: float, tol: float = 1e-6) -> str:
    return f"ABS({expr} / ({_lit_pg_sql(value)})::double precision - 1) < {tol}"


def _rebased_pg_sql(symbol: str, allow_runs: tuple[str, ...]) -> str:
    cond = "_lj.val IS NOT NULL"
    if allow_runs:
        cond += (
            " AND COALESCE(_lj.val ->> 'run_id', '') "
            f"NOT IN ({','.join(_lit_pg_sql(r) for r in allow_runs)})"
        )
    return (
        "EXISTS (SELECT 1 FROM ("
        "SELECT (NULLIF(lineage_json, '')::jsonb -> 'adjusted_rebase_repair') AS val "
        f"FROM market.canonical_market_daily WHERE stock_id={_lit_pg_sql(symbol)} "
        f"AND source='finlab.price') AS _lj WHERE {cond})"
    )


def _consistent_pg_sql(table: str, key: str, extra: str, key_value: str, events, anchor) -> str:
    checks = []
    boundary = anchor
    for e in events:
        v = e.adj_prev / e.adj_ex
        r = _adj_ratio_pg_sql(table, key, key_value, e.prev_date, e.ex_date, extra)
        checks.append(f"({_near_pg_sql(r, v)} OR {_near_pg_sql(r, v * e.m)})")
        if boundary is not None and boundary[0] < e.prev_date:
            checks.append(
                _near_pg_sql(
                    _adj_ratio_pg_sql(table, key, key_value, boundary[0], e.prev_date, extra),
                    boundary[1] / e.adj_prev,
                )
            )
        boundary = (e.ex_date, e.adj_ex)
    return "COALESCE(" + " AND ".join(checks) + ", FALSE)" if checks else "TRUE"


def first_stored_pg_sql(plan, stock_ids: dict | None = None) -> list[str]:
    """PG16 equivalent of first_stored_statements (schema-qualified market.*)."""
    tables = {
        "canonical_market_daily": ("stock_id", " AND source='finlab.price'"),
        "stock_prices": ("stock_id", ""),
    }
    out = []
    for symbol in sorted(set(plan.loc[plan["status"] == "applied", "symbol"])):
        targets = [("canonical_market_daily", _lit_pg_sql(symbol))]
        if stock_ids is not None and symbol in stock_ids:
            targets.append(("stock_prices", str(int(stock_ids[symbol]))))
        for table, key_value in targets:
            key, extra = tables[table]
            out.append(
                f"SELECT '{table}'::text AS tbl, {_lit_pg_sql(symbol)}::text AS symbol, "
                f"(SELECT MIN(date) FROM market.{table} WHERE {key}={key_value}{extra}) AS first_date;"
            )
    return out


def build_rights_adjustment_pg_sql(
    plan,
    stock_ids: dict | None = None,
    allow_rebase_runs: tuple[str, ...] = (),
    anchor_rows: dict | None = None,
) -> dict[str, list]:
    """PG16 equivalent of d1_statements: schema-qualified market.*, single-parse JSONB CTE
    (PG001 clean), PG boolean guards, and EXPLAIN UPDATE (PG002 clean)."""
    tables = {
        "canonical_market_daily": ("stock_id", " AND source='finlab.price'", ("adj_open", "adj_high", "adj_low", "adj_close")),
        "stock_prices": ("stock_id", "", ("adj_close",)),
    }
    out: dict[str, list] = {"keys": [], "preview": [], "explain": [], "apply": [], "rollback": []}
    anchor_rows = anchor_rows or {}
    applied = plan[plan["status"] == "applied"].sort_values(["symbol", "ex_date"])
    allow_tuple = tuple(allow_rebase_runs)
    allow_cond = ""
    if allow_tuple:
        allow_cond = (
            " AND COALESCE(_lj.val ->> 'run_id', '') "
            f"NOT IN ({','.join(_lit_pg_sql(r) for r in allow_tuple)})"
        )
    for symbol, events in applied.groupby("symbol", sort=True):
        rebased = _rebased_pg_sql(symbol, allow_tuple)
        rebase_cte = (
            "WITH _rebase_meta AS ("
            "SELECT "
            f"COALESCE(BOOL_OR(_lj.val IS NOT NULL{allow_cond}), FALSE) AS is_rebased, "
            "string_agg(DISTINCT (_lj.val ->> 'run_id'), ',' ORDER BY (_lj.val ->> 'run_id')) "
            "FILTER (WHERE _lj.val IS NOT NULL) AS rebase_runs "
            "FROM ("
            "SELECT (NULLIF(lineage_json, '')::jsonb -> 'adjusted_rebase_repair') AS val "
            f"FROM market.canonical_market_daily WHERE stock_id={_lit_pg_sql(symbol)} "
            "AND source='finlab.price') AS _lj) "
        )
        targets = [("canonical_market_daily", _lit_pg_sql(symbol))]
        if stock_ids is not None and symbol in stock_ids:
            targets.append(("stock_prices", str(int(stock_ids[symbol]))))
        event_rows = list(events.itertuples(index=False))
        for table, key_value in targets:
            key, extra, fields = tables[table]
            anchor = anchor_rows.get(table, {}).get(symbol)
            if anchor is not None:
                in_reach = [e for e in event_rows if e.prev_date >= anchor[0]]
            else:
                in_reach = [] if table in anchor_rows else event_rows
            consistent_bool = _consistent_pg_sql(table, key, extra, key_value, in_reach, anchor)
            for e in event_rows:
                v = e.adj_prev / e.adj_ex
                ratio = _adj_ratio_pg_sql(table, key, key_value, e.prev_date, e.ex_date, extra)
                where = f"{key}={key_value}{extra} AND date < {_lit_pg_sql(e.ex_date)}"
                before, after = _near_pg_sql(ratio, v), _near_pg_sql(ratio, v * e.m)
                tag = f"-- {table} {symbol} ex {e.ex_date} m={e.m!r}"
                out["keys"].append({"tbl": table, "symbol": symbol, "ex_date": e.ex_date, "m": float(e.m)})
                out["preview"].append(
                    f"{rebase_cte}"
                    f"SELECT '{table}'::text AS tbl, {_lit_pg_sql(symbol)}::text AS symbol, "
                    f"{_lit_pg_sql(e.ex_date)}::text AS ex_date, "
                    f"{ratio} AS stored_ratio, ({_lit_pg_sql(v)})::double precision AS vendor_ratio, "
                    f"({_lit_pg_sql(v * e.m)})::double precision AS corrected_ratio, "
                    f"(SELECT COUNT(*) FROM market.{table} WHERE {where}) AS rows_before_ex, "
                    "_rebase_meta.rebase_runs AS rebase_runs, "
                    f"(CASE WHEN {consistent_bool} THEN 1 ELSE 0 END) AS consistent, "
                    "CASE WHEN _rebase_meta.is_rebased THEN 'rebased' "
                    f"WHEN {ratio} IS NULL THEN 'no_rows' "
                    f"WHEN NOT ({before} OR {after}) THEN 'mismatch' "
                    f"WHEN NOT ({consistent_bool}) THEN 'inconsistent' "
                    f"WHEN {before} THEN 'pending' ELSE 'applied' END AS state "
                    "FROM _rebase_meta;"
                )
                sets = ", ".join(f"{f} = {f} * ({_lit_pg_sql(e.m)})::double precision" for f in fields)
                unsets = ", ".join(f"{f} = {f} / ({_lit_pg_sql(e.m)})::double precision" for f in fields)
                guard = f"AND ({consistent_bool}) AND NOT ({rebased})"
                out["apply"].append(f"{tag}\nUPDATE market.{table} SET {sets} WHERE {where} AND {before} {guard};")
                out["rollback"].append(f"{tag}\nUPDATE market.{table} SET {unsets} WHERE {where} AND {after} {guard};")
                out["explain"].append(f"EXPLAIN UPDATE market.{table} SET {sets} WHERE {where} AND {before} {guard};")
    return out


pg_statements = build_rights_adjustment_pg_sql


if __name__ == "__main__":
    sys.exit(main())
