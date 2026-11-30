"""Cash-capital-increase (現增) ex-rights adjustment that FinLab etl:adj_* leaves out.

FinLab's adjusted prices apply cash and stock dividends on the ex-date but never
the cash capital increase offered to existing holders, so the adjusted return
across a 現增 ex-rights date is the raw drop to the exchange's reference price.
The exchange's reference price is

    ref = (prev_close - cash + ratio * subscription_price) / (1 + stock + ratio)

with ratio = 現金增資認股比率(%) / 100 and stock = stock dividend per share / 10.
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
  vendor_factor_unexpected     FinLab's factor is not its cash/stock-only factor
                               (e.g. it already applied the rights): never double-apply
  exchange_reference_mismatch  the ex-date open or close is beyond the 10% limit from
                               ref (+0.5%), so the exchange did not price that day off
                               this ref (stale terms, or the ratio is not the exchange's)
  negligible                   |m - 1| <= 1e-4

CLI (local files only, no network, no D1):
  python tools/finlab_rights_adjustment.py <capture>/raw/daily_price_full_vintage \
      --announcements dividend_announcement.parquet --out DIR [--stock-ids ids.json] [--replay]
writes DIR/plan.csv, DIR/receipt.json and the D1 dry-run SQL (preview / explain /
apply / rollback); --replay checks them on a local SQLite copy of the capture.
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

SCHEMA_VERSION = "finlab-rights-adjustment-v1"
SOURCE = "finlab.dividend_announcement"
ADJUSTED_FIELDS = ("adj_open", "adj_high", "adj_low", "adj_close")
FACTOR_TOL = 0.002      # FinLab factor vs its cash/stock-only factor
LIMIT_BAND = 0.105      # 10% daily limit plus tick rounding
MIN_EFFECT = 1e-4
D1_RATIO_TOL = 1e-6     # stored factor ratio vs expected before/after state

RATIO = "現金增資認股比率(%)"
PRICE = "現金增資認購價(元/股)"
EX_RIGHTS = "除權交易日"
EX_DIVIDEND = "除息交易日"
CASH = ("盈餘分配之股東現金股利(元/股)", "法定盈餘公積、資本公積發放之現金(元/股)")
STOCK = ("盈餘轉增資配股(元/股)", "法定盈餘公積、資本公積轉增資配股(元/股)")
ANNOUNCEMENT_COLUMNS = (EX_RIGHTS, EX_DIVIDEND, RATIO, PRICE, *CASH, *STOCK)


def no_rights_announcement() -> pd.DataFrame:
    """A one-row dividend_announcement with no rights terms (test fakes of a FinLab session)."""
    return pd.DataFrame([{"stock_id": "0000", **{c: None for c in ANNOUNCEMENT_COLUMNS}}])


def _day(value) -> str | None:
    text = str(value)[:10] if value is not None else ""
    return text if len(text) == 10 and text[4] == "-" and text not in ("NaT", "None") else None


def _num(frame: pd.DataFrame, column: str) -> pd.Series:
    return pd.to_numeric(frame[column], errors="coerce").fillna(0.0)


def subscription_events(announcements: pd.DataFrame) -> pd.DataFrame:
    """One row per (symbol, ex_date) with rights terms, same-day stock dividend and cash."""
    a = pd.DataFrame(announcements).copy()
    if not ({"stock_id", "symbol"} & set(a.columns)) or not set(ANNOUNCEMENT_COLUMNS) <= set(a.columns):
        raise ValueError("rights_adjustment_source_schema_invalid")
    symbol = a["stock_id"] if "stock_id" in a.columns else a["symbol"]
    a = pd.DataFrame({
        "symbol": symbol.astype(str),
        "ex_date": a[EX_RIGHTS].map(_day),
        "cash_date": a[EX_DIVIDEND].map(_day),
        "ratio": _num(a, RATIO) / 100.0,
        "price": _num(a, PRICE),
        "stock": sum(_num(a, c) for c in STOCK) / 10.0,
        "cash": sum(_num(a, c) for c in CASH),
    })
    rights = a[(a["ratio"] > 0) & (a["price"] > 0) & a["ex_date"].notna()]
    distinct = rights.assign(ratio=rights["ratio"].round(12), price=rights["price"].round(6)).drop_duplicates(
        ["symbol", "ex_date", "ratio", "price"])
    terms = distinct.groupby(["symbol", "ex_date"]).agg(ratio=("ratio", "max"), price=("price", "max"),
                                                        terms=("ratio", "size"))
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
               "ref": None, "k_vendor": None, "k_no_rights": None, "k_expect": None, "m": 1.0}
        rows.append(row)
        if e.terms != 1:
            row["status"] = "ambiguous_terms"; continue
        if e.symbol not in close.columns or e.symbol not in adj.columns:
            row["status"] = "symbol_not_captured"; continue
        i = position.get(e.ex_date)
        c = close[e.symbol]
        if i is None or i == 0 or not np.isfinite(c.iloc[i]) or c.iloc[i] <= 0:
            row["status"] = "ex_date_not_traded"; continue
        prev = dates[i - 1]
        p, x = c.iloc[i - 1], c.iloc[i]
        ap, ax = adj[e.symbol].get(prev), adj[e.symbol].get(e.ex_date)
        row.update(prev_date=prev, prev_close=p, close=x)
        if not all(np.isfinite(v) and v > 0 for v in (p, ap, ax)):
            row["status"] = "gap_before_ex_date"; continue
        ref = (p - e.cash + e.ratio * e.price) / (1 + e.stock + e.ratio)
        k_vendor = (ap / p) / (ax / x)
        k_no_rights = (p - e.cash) / (1 + e.stock) / p
        row.update(ref=ref, k_vendor=k_vendor, k_no_rights=k_no_rights, k_expect=ref / p)
        if abs(k_vendor / k_no_rights - 1) > FACTOR_TOL:
            row["status"] = "vendor_factor_unexpected"; continue
        o = np.nan
        if adj_open is not None and e.symbol in adj_open.columns:
            o = adj_open[e.symbol].get(e.ex_date, np.nan) / (ax / x)   # same-day factor
            row["open"] = o
        if abs(x / ref - 1) > LIMIT_BAND or (np.isfinite(o) and abs(o / ref - 1) > LIMIT_BAND):
            row["status"] = "exchange_reference_mismatch"; continue
        m = (ref / p) / k_vendor
        if abs(m - 1) <= MIN_EFFECT:
            row["status"] = "negligible"; continue
        row["m"] = m
    return pd.DataFrame(rows, columns=[*events.columns, "status", "prev_date", "prev_close", "open", "close", "ref",
                                       "k_vendor", "k_no_rights", "k_expect", "m"])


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


def _factor_ratio(table: str, key: str, key_value: str, prev: str, ex: str, extra: str = "") -> str:
    """Stored factor(prev) / factor(ex) from two rows of the same stock (NULL when a row is missing)."""
    one = lambda d: (f"(SELECT adj_close / close FROM {table} WHERE {key}={key_value}{extra} "
                     f"AND date={_lit(d)} AND close > 0 AND adj_close > 0)")
    return f"({one(prev)} / {one(ex)})"


def d1_statements(plan: pd.DataFrame, stock_ids: dict | None = None) -> dict[str, list[str]]:
    """Range UPDATEs per applied event, guarded by the stored factor ratio across the ex-date:
    apply only while it equals FinLab's (k_vendor), rollback only while it equals k_expect.
    The ratio of two rows both before an ex-date is unchanged by that event, so the
    statements are order independent, idempotent and skip rows a rebase already corrected."""
    out = {"preview": [], "explain": [], "apply": [], "rollback": []}
    canonical = ("canonical_market_daily", "stock_id", " AND source='finlab.price'")
    for e in plan[plan["status"] == "applied"].sort_values(["symbol", "ex_date"]).itertuples(index=False):
        targets = [(canonical, _lit(e.symbol), ADJUSTED_FIELDS)]
        if stock_ids is not None and e.symbol in stock_ids:
            targets.append((("stock_prices", "stock_id", ""), str(int(stock_ids[e.symbol])), ("adj_close",)))
        for (table, key, extra), key_value, fields in targets:
            ratio = _factor_ratio(table, key, key_value, e.prev_date, e.ex_date, extra)
            where = f"{key}={key_value}{extra} AND date < {_lit(e.ex_date)}"
            before = f"ABS({ratio} / {_lit(e.k_vendor)} - 1) < {D1_RATIO_TOL}"
            after = f"ABS({ratio} / {_lit(e.k_vendor * e.m)} - 1) < {D1_RATIO_TOL}"
            tag = f"-- {table} {e.symbol} ex {e.ex_date} m={e.m!r}"
            out["preview"].append(
                f"SELECT '{table}' AS tbl, {_lit(e.symbol)} AS symbol, {_lit(e.ex_date)} AS ex_date, "
                f"{ratio} AS stored_ratio, {_lit(e.k_vendor)} AS k_vendor, {_lit(e.k_vendor * e.m)} AS k_expect, "
                f"(SELECT COUNT(*) FROM {table} WHERE {where}) AS rows_before_ex, "
                f"CASE WHEN {before} THEN 'pending' WHEN {after} THEN 'applied' ELSE 'mismatch' END AS state;")
            sets = ", ".join(f"{f} = {f} * {_lit(e.m)}" for f in fields)
            unsets = ", ".join(f"{f} = {f} / {_lit(e.m)}" for f in fields)
            out["apply"].append(f"{tag}\nUPDATE {table} SET {sets} WHERE {where} AND {before};")
            out["rollback"].append(f"{tag}\nUPDATE {table} SET {unsets} WHERE {where} AND {after};")
            out["explain"].append(f"EXPLAIN QUERY PLAN UPDATE {table} SET {sets} WHERE {where} AND {before};")
    out["rollback"].reverse()
    return out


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


def replay(root: Path, plan: pd.DataFrame, statements: dict, stock_ids: dict, repo: Path) -> dict:
    """Load the capture's rows for the planned symbols into SQLite with the production schema, then
    preview -> apply -> apply again -> compare with the corrected capture -> rollback -> compare."""
    import sqlite3

    applied = plan[plan["status"] == "applied"]
    symbols = sorted(set(applied["symbol"]))
    close, adj_close, adj_open = (_wide(pd.read_parquet(root / f"{n}.parquet")) for n in ("close", "adj_close", "adj_open"))
    db = sqlite3.connect(":memory:")
    db.executescript(_schema_sql(repo))
    canon, legacy = [], []
    for s in symbols:
        frame = pd.DataFrame({"close": close[s], "adj_close": adj_close[s], "adj_open": adj_open[s]}).dropna()
        for d, r in frame.iterrows():
            canon.append((s, d, r.close, r.close, r.close, r.close, r.adj_open, r.adj_close, r.adj_close, r.adj_close))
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


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("root", type=Path, help="capture raw/daily_price_full_vintage directory")
    ap.add_argument("--announcements", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--end-date")
    ap.add_argument("--stock-ids", type=Path, help="JSON {symbol: stocks.id} for the legacy stock_prices mirror")
    ap.add_argument("--replay", action="store_true")
    args = ap.parse_args(argv)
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
    statements = d1_statements(plan, stock_ids)
    header = (f"-- {SCHEMA_VERSION} dry-run from capture {manifest.get('capture_id')} end {end_date}\n"
              f"-- plan_sha256 {hook.receipt['plan_sha256']}; applied events {hook.receipt['applied']}\n")
    for kind, sqls in statements.items():
        (args.out / f"{kind}.sql").write_text(header + "\n".join(sqls) + "\n")
    report = {**hook.receipt, "capture_id": manifest.get("capture_id"), "end_date": end_date,
              "statements": {k: len(v) for k, v in statements.items()},
              "stock_prices_included": stock_ids is not None}
    if args.replay:
        repo = Path(__file__).resolve().parents[1]
        ids = stock_ids or {s: i + 1 for i, s in enumerate(sorted(set(plan.loc[plan.status == "applied", "symbol"])))}
        replay_statements = statements if stock_ids else d1_statements(plan, ids)
        report["replay"] = replay(args.root, plan, replay_statements, ids, repo)
    (args.out / "receipt.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
