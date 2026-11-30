"""N16 D3 check: single-day adjusted returns beyond the daily price limit.

Reads one capture's wide adj_close / adj_open parquet (date column plus one
column per symbol) and lists close->close and close->open returns beyond the
limit. Report-only kinds:
  first5_after_listing  first 5 sessions of a symbol (no price limit)
  after_gap             resumes after a gap in the symbol's own sessions
  etf_00                00-prefixed ETFs (leveraged/inverse ones have wider limits)
  etn_02                02-prefixed ETNs within +-20.5%. Empirical, not an exchange rule:
                        2x-leveraged (L/R) ETNs are limited to +-20%, while other 02 ETNs
                        appear to have no daily limit; every 02 move in the 11/5 capture
                        was within 20.5%, so a larger one is left to `other`
  rights_ex_date        a 現增 ex-rights date the capture corrected (rights_adjustment_plan.csv
                        status applied): its adjusted return is measured from the rights
                        reference, and the exchange lets it rise to 1.1 x the no-rights
                        reference, so it can exceed 10.5% (6225 2026-08-18: +62%); the plan
                        already checked the open and close against both limits
Everything else is `other`, which the runbook inspects row by row.

Usage:
  python tools/price_jump_check.py <root>/raw/daily_price_full_vintage [--fixture 3004:2026-09-23:2026-09-30]
"""
from __future__ import annotations

import argparse
import hashlib
import sys
from pathlib import Path

import polars as pl

LIMIT = 0.105            # 10% daily limit plus tick-rounding tolerance
ETN_LIMIT = 0.205        # 2x leveraged ETN: 20% daily limit plus tolerance


def long_frame(wide: pl.DataFrame, name: str) -> pl.DataFrame:
    wide = wide.with_columns(pl.col("date").cast(pl.String).str.slice(0, 10))
    out = wide.unpivot(index="date", variable_name="symbol", value_name=name)
    return out.with_columns(pl.col(name).cast(pl.Float64, strict=False)).drop_nulls(name)


def returns(adj_close: pl.DataFrame, adj_open: pl.DataFrame) -> pl.DataFrame:
    """Rows with a positive previous close, plus cc/oc returns and listing/gap markers."""
    c, o = long_frame(adj_close, "adj_close"), long_frame(adj_open, "adj_open")
    dates = c.select("date").unique().sort("date").with_row_index("di")
    x = c.join(o, on=["date", "symbol"], how="left").join(dates, on="date").sort(["symbol", "date"])
    x = x.with_columns(prev=pl.col("adj_close").shift(1).over("symbol"), prev_di=pl.col("di").shift(1).over("symbol"),
                       n=pl.int_range(pl.len()).over("symbol"))
    x = x.filter(pl.col("prev").is_not_null() & (pl.col("prev") > 0))
    return x.with_columns(cc=pl.col("adj_close") / pl.col("prev") - 1, oc=pl.col("adj_open") / pl.col("prev") - 1)


def rights_ex_dates(root: str | Path) -> set[tuple[str, str]]:
    """(symbol, ex_date) of the capture's applied 現增 corrections; empty when the capture has no plan."""
    path = Path(root) / "rights_adjustment_plan.csv"
    if not path.exists():
        return set()
    plan = pl.read_csv(path, schema_overrides={"symbol": pl.String, "ex_date": pl.String})
    return {(s, d) for s, d in plan.filter(pl.col("status") == "applied").select("symbol", "ex_date").iter_rows()}


def classify(x: pl.DataFrame, rights: set[tuple[str, str]] = frozenset()) -> pl.DataFrame:
    """Rows beyond the 10% limit, each with a kind. 02 ETNs beyond 20% stay `other`."""
    worst = pl.max_horizontal(pl.col("cc").abs(), pl.col("oc").abs())
    bad = x.filter(worst > LIMIT)
    keys = pl.DataFrame({"symbol": [s for s, _ in rights], "date": [d for _, d in rights]},
                        schema={"symbol": pl.String, "date": pl.String}).with_columns(rights_ex=pl.lit(True))
    bad = bad.join(keys, on=["symbol", "date"], how="left").with_columns(pl.col("rights_ex").fill_null(False))
    return bad.with_columns(kind=pl.when(pl.col("n") < 5).then(pl.lit("first5_after_listing"))
                            .when(pl.col("di") - pl.col("prev_di") > 1).then(pl.lit("after_gap"))
                            .when(pl.col("symbol").str.starts_with("00")).then(pl.lit("etf_00"))
                            .when(pl.col("symbol").str.starts_with("02") & (worst <= ETN_LIMIT)).then(pl.lit("etn_02"))
                            .when(pl.col("rights_ex")).then(pl.lit("rights_ex_date"))
                            .otherwise(pl.lit("other"))).drop("rights_ex")


def other_digest(bad: pl.DataFrame) -> tuple[int, str, list[str]]:
    """Count, sha256[:12] of sorted `symbol:date` keys (comma-joined), and the keys."""
    o = bad.filter(pl.col("kind") == "other").sort(["symbol", "date"])
    keys = [f"{s}:{d}" for s, d in zip(o["symbol"], o["date"])]
    return len(keys), hashlib.sha256(",".join(keys).encode()).hexdigest()[:12], keys


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("root", help="directory holding adj_close.parquet and adj_open.parquet")
    ap.add_argument("--fixture", default="3004:2026-09-23:2026-09-30", help="symbol:start:end to print")
    args = ap.parse_args(argv)
    x = returns(pl.read_parquet(f"{args.root}/adj_close.parquet"), pl.read_parquet(f"{args.root}/adj_open.parquet"))
    bad = classify(x, rights_ex_dates(args.root))
    print("rows checked", x.height, "| symbols", x.select("symbol").n_unique(), "| dates with a return", x.select("date").n_unique())
    with pl.Config(tbl_rows=-1):
        print(bad.group_by("kind").len().sort("kind"))
        print("other (top 30 by |cc|):")
        print(bad.filter(pl.col("kind") == "other").with_columns(a=pl.col("cc").abs()).sort("a", descending=True)
              .select("symbol", "date", "prev", "adj_open", "adj_close", "oc", "cc").head(30))
    symbol, start, end = args.fixture.split(":")
    print(f"fixture {symbol} {start}..{end}:")
    print(x.filter((pl.col("symbol") == symbol) & pl.col("date").is_between(pl.lit(start), pl.lit(end)))
          .select("date", "prev", "adj_open", "adj_close", "oc", "cc"))
    count, digest, keys = other_digest(bad)
    print("other_digest", count, digest, ",".join(keys))
    return 0


if __name__ == "__main__":
    sys.exit(main())
