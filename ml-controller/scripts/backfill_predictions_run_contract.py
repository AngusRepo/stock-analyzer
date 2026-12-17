#!/usr/bin/env python3
"""Compact one prediction_date of existing full `predictions` rows (D1 M2). NOT RUN BY DEFAULT.

Dry-run (default) reads raw unhydrated rows (`hydrate=False`) for the date and prints
`already_compact`, `planned_updates`, and before/after bytes. `--apply` needs Wei's go:
it publishes the run contract through the Worker (KV gate must be on) and rewrites each
full row with a compare-and-swap UPDATE on the exact original text, reporting
`planned_updates`, `actual_updates` (`changes_total`), `skipped_cas`, `errors`, and
`partial_failure`.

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
        page = query(READ_SQL, [day, cursor], hydrate=False)
        if not page:
            return rows
        cursor = page[-1]["id"]
        rows.extend(page)


def plan(rows: list[dict], day: str, *, post=None) -> tuple[list[tuple[str, list]], dict]:
    """CAS statements for full rows that change. Rows already compact are counted in `already_compact`."""
    string_rows = [r for r in rows if isinstance(r.get("forecast_data"), str)]
    already_compact = sum(1 for r in string_rows if prc.REF_MARKER in r["forecast_data"])
    full_rows = [r for r in string_rows if prc.REF_MARKER not in r["forecast_data"]]
    texts = [r["forecast_data"] for r in full_rows]
    report = prc.compact_bytes_report(texts)
    report["already_compact"] = already_compact
    if post is None:
        if len(texts) >= 2:
            compact, used = prc.compact_run(texts)
            if used and len(prc._dumps(used).encode("utf-8")) <= prc.MAX_CONTRACT_BYTES:
                report["planned_updates"] = sum(1 for c, t in zip(compact, texts) if c != t)
            else:
                report["planned_updates"] = 0
        else:
            report["planned_updates"] = 0
        return [], report
    statements = [(UPDATE_SQL, [r["forecast_data"], r["id"], r["forecast_data"]]) for r in full_rows]
    rewritten = prc.apply_run_contract(statements, day, insert_columns={UPDATE_SQL: CAS_COLUMN}, post=post)
    changed = [s for s, o in zip(rewritten, statements) if s[1][0] != o[1][0]]
    report["planned_updates"] = len(changed)
    return changed, report


def main(argv: list[str] | None = None, *, learning=None, post=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", required=True, help="prediction_date YYYY-MM-DD")
    parser.add_argument("--apply", action="store_true", help="publish the contract and UPDATE rows (Wei go required)")
    args = parser.parse_args(argv)
    if learning is None:
        from services.d1_domain_client import D1DataDomain, client_for_domain
        learning = client_for_domain(D1DataDomain.LEARNING)
    sender = (post or prc._worker_post) if args.apply else None
    rows = read_rows(learning.query, args.date)
    statements, report = plan(rows, args.date, post=sender)
    print(json.dumps({"date": args.date, "apply": args.apply, **report}))
    if args.apply:
        planned_updates = len(statements)
        if statements:
            result = learning.batch_execute(statements)
            actual_updates = int(result.get("changes_total") or 0)
            skipped_cas = planned_updates - actual_updates
            errors = int(result.get("error_count") or 0)
            partial_failure = bool(result.get("partial_failure"))
            print(json.dumps({
                "date": args.date,
                "planned_updates": planned_updates,
                "actual_updates": actual_updates,
                "skipped_cas": skipped_cas,
                "errors": errors,
                "partial_failure": partial_failure,
                "batch": result,
            }, default=str))
            if errors > 0 or partial_failure:
                return 1
        else:
            print(json.dumps({
                "date": args.date,
                "planned_updates": 0,
                "actual_updates": 0,
                "skipped_cas": 0,
                "errors": 0,
                "partial_failure": False,
            }))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
