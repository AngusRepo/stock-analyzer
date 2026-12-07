#!/usr/bin/env python3
"""Compact one prediction_date of existing full `predictions` rows (D1 M2). NOT RUN BY DEFAULT.

Dry-run (default) reads the date's rows through the hydrating learning client and prints
before/after bytes. `--apply` needs Wei's go: it publishes the run contract through the
Worker (KV gate must be on) and rewrites each row with a compare-and-swap UPDATE on the
exact original text, so a row changed since the read is skipped, never overwritten.

Page reclaim (findings P0-9): an in-place UPDATE frees pages only when the original row
had overflow pages (> ~4 KB, e.g. active8 ensemble rows); smaller rows shrink in place
with no file-size change. New rows are compact from the writer; this is for old dates only.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services import predictions_run_contract as prc  # noqa: E402

READ_SQL = ("SELECT id, model_name, forecast_data FROM predictions "
            "WHERE prediction_date=? AND id>? ORDER BY id LIMIT 200")
UPDATE_SQL = "UPDATE predictions SET forecast_data=? WHERE id=? AND forecast_data=?"
CAS_COLUMN = 0


def read_rows(query, day: str) -> list[dict]:
    rows, cursor = [], 0
    while True:
        page = query(READ_SQL, [day, cursor])
        if not page:
            return rows
        cursor = page[-1]["id"]
        rows.extend(page)


def plan(rows: list[dict], day: str, *, post=None) -> tuple[list[tuple[str, list]], dict]:
    """CAS statements for rows that change. Rows already compact were hydrated by the reader."""
    texts = [r["forecast_data"] for r in rows if isinstance(r.get("forecast_data"), str)]
    report = prc.compact_bytes_report(texts)
    if post is None:
        return [], report
    statements = [(UPDATE_SQL, [r["forecast_data"], r["id"], r["forecast_data"]])
                  for r in rows if isinstance(r.get("forecast_data"), str)]
    rewritten = prc.apply_run_contract(statements, day, insert_columns={UPDATE_SQL: CAS_COLUMN}, post=post)
    return [s for s, o in zip(rewritten, statements) if s[1][0] != o[1][0]], report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True, help="prediction_date YYYY-MM-DD")
    parser.add_argument("--apply", action="store_true", help="publish the contract and UPDATE rows (Wei go required)")
    args = parser.parse_args(argv)
    from services.d1_domain_client import D1DataDomain, client_for_domain
    learning = client_for_domain(D1DataDomain.LEARNING)
    rows = read_rows(learning.query, args.date)
    statements, report = plan(rows, args.date, post=prc._worker_post if args.apply else None)
    print(json.dumps({"date": args.date, "apply": args.apply, **report, "updates": len(statements)}))
    if args.apply and statements:
        result = learning.batch_execute(statements)
        print(json.dumps({"batch": result}, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
