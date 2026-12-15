#!/usr/bin/env python3
"""De-compact `predictions.forecast_data` rows back to full JSON text (board#10 / R33-NEW-13).

Minimum rollback version (`MIN_READER_COMMIT = "a2432ae3"`, PR #451 merge commit):
- Once the KV gate (`predictions:run-contract-writer:v1`) has ever been enabled, rolling back
  Worker, controller, or execution gateway to any commit earlier than `a2432ae3` requires first
  running this script with `--apply` for every compacted `prediction_date`.
- After `--apply`, run a readback check (`--date <YYYY-MM-DD>` dry-run) to confirm zero rows
  still match `instr(forecast_data, '"$rc_artifact"')>0`.
- R2 run-contract artifacts are NEVER deleted by this script: cold-archived rows remain compact
  (`retention_history.py`) and run contracts are ten-year immutable artifacts.
"""
from __future__ import annotations

import argparse
from datetime import date
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services import predictions_run_contract as prc  # noqa: E402

READ_SQL = (
    "SELECT id, forecast_data FROM predictions "
    "WHERE prediction_date=? AND id>? AND instr(forecast_data, '\"$rc_artifact\"')>0 "
    "ORDER BY id LIMIT 200"
)
UPDATE_SQL = "UPDATE predictions SET forecast_data=? WHERE id=? AND forecast_data=?"


def read_compact_rows(query, day: str) -> list[dict]:
    rows: list[dict] = []
    cursor = 0
    while True:
        page = query(READ_SQL, [day, cursor], hydrate=False)
        if not page:
            return rows
        cursor = page[-1]["id"]
        rows.extend(page)


def plan_decompact(
    rows: list[dict],
    *,
    post=None,
) -> tuple[list[tuple[str, list[Any]]], dict[str, Any]]:
    """Build CAS UPDATE statements restoring each compact row to exact full JSON text.

    Third CAS parameter is the raw compact text currently stored in D1.
    Any row whose contract cannot be fetched/verified or whose restored text fails
    `json.loads` / `row_ref(...) is None` increments `contract_read_failures`.
    """
    statements: list[tuple[str, list[Any]]] = []
    before_bytes = 0
    after_bytes = 0
    failures = 0

    for row in rows:
        row_id = row["id"]
        compact_text = row.get("forecast_data")
        if not isinstance(compact_text, str):
            failures += 1
            continue
        before_bytes += len(compact_text.encode("utf-8"))
        try:
            ref = prc.row_ref(compact_text)
            if ref is None:
                raise ValueError("predictions_run_contract_ref_missing")
            values = prc.fetch_contract_values(ref, post=post)
            full_text = prc.hydrate_text(compact_text, values)
            json.loads(full_text)
            if prc.row_ref(full_text) is not None:
                raise ValueError("predictions_run_contract_decompact_residual_ref")
        except Exception:
            failures += 1
            continue
        after_bytes += len(full_text.encode("utf-8"))
        statements.append((UPDATE_SQL, [full_text, row_id, compact_text]))

    report = {
        "compact_rows": len(rows),
        "planned_updates": len(statements),
        "contract_read_failures": failures,
        "before_bytes": before_bytes,
        "after_bytes": after_bytes,
    }
    return statements, report


def _validate_iso_date(day: str) -> str:
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError(f"invalid_date:{day}")
    return day


def main(argv: list[str] | None = None, *, learning=None, post=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--date",
        dest="dates",
        action="append",
        required=True,
        help="prediction_date YYYY-MM-DD (repeatable)",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="apply CAS UPDATEs to restore full JSON text in Learning D1",
    )
    args = parser.parse_args(argv)
    days = [_validate_iso_date(d) for d in args.dates]

    if learning is None:
        from services.d1_domain_client import D1DataDomain, client_for_domain
        learning = client_for_domain(D1DataDomain.LEARNING)

    exit_code = 0
    for day in days:
        rows = read_compact_rows(learning.query, day)
        statements, report = plan_decompact(rows, post=post)

        if not args.apply:
            print(json.dumps({"date": day, "apply": False, **report}))
            if report["contract_read_failures"] > 0:
                exit_code = 1
            continue

        # Fail-closed: if ANY row on this date failed contract read/verification, write ZERO rows.
        if report["contract_read_failures"] > 0:
            print(json.dumps({
                "date": day,
                "apply": True,
                **report,
                "planned_updates": 0,
                "actual_updates": 0,
                "skipped_cas": 0,
                "errors": report["contract_read_failures"],
                "partial_failure": False,
            }))
            exit_code = 1
            continue

        planned_updates = len(statements)
        if statements:
            result = learning.batch_execute(statements)
            actual_updates = int(result.get("changes_total") or 0)
            skipped_cas = planned_updates - actual_updates
            errors = int(result.get("error_count") or 0)
            partial_failure = bool(result.get("partial_failure"))
            print(json.dumps({
                "date": day,
                "apply": True,
                **report,
                "planned_updates": planned_updates,
                "actual_updates": actual_updates,
                "skipped_cas": skipped_cas,
                "errors": errors,
                "partial_failure": partial_failure,
                "batch": result,
            }, default=str))
            if errors > 0 or partial_failure:
                exit_code = 1
        else:
            print(json.dumps({
                "date": day,
                "apply": True,
                **report,
                "planned_updates": 0,
                "actual_updates": 0,
                "skipped_cas": 0,
                "errors": 0,
                "partial_failure": False,
            }))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
