#!/usr/bin/env python3
"""Card #895 (PR-A, #773 follow-up): Parquet + Receipt Exporter for #771 Stage B3.

Exports:
  - `industry_pit_v1.parquet`
  - `receipt.json` (run_id, source_sha256, result_sha256, ref_csv_sha256,
    parquet_sha256, total_rows, symbol_count, basis_counts, and 4 SPEC §3 audit-date counts)

Design contract (SPEC §5):
  - Default mode is `--dry-run` (writes 0 files to disk).
  - Supports exporting from local feather files OR from Cloud SQL (`--from-pg`).
  - When `--from-pg` is used, DSN is read ONLY from an environment variable and never printed.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Mapping, Sequence

THIS_DIR = Path(__file__).resolve().parent
if str(THIS_DIR) not in sys.path:
    sys.path.insert(0, str(THIS_DIR))

import loader as ldr  # noqa: E402
import rebuild as rb  # noqa: E402

PARQUET_FILENAME = "industry_pit_v1.parquet"
RECEIPT_FILENAME = "receipt.json"
RECEIPT_SCHEMA_VERSION = "industry_pit_v1"


def build_parquet_table(
    intervals: Sequence[rb.IndustryInterval],
    *,
    run_id: str,
) -> Any:
    """Build a strongly typed PyArrow Table matching `market.industry_pit_history_v1`."""
    import pyarrow as pa

    rb.validate_intervals(intervals)
    schema = pa.schema(
        [
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("effective_from", pa.date32(), nullable=False),
            pa.field("effective_to", pa.date32(), nullable=True),
            pa.field("industry", pa.string(), nullable=True),
            pa.field("basis", pa.string(), nullable=False),
            pa.field("is_delisted_inferred", pa.bool_(), nullable=False),
            pa.field("announced_on", pa.date32(), nullable=True),
            pa.field("source_url", pa.string(), nullable=True),
            pa.field("run_id", pa.string(), nullable=False),
        ]
    )
    ordered = sorted(intervals, key=lambda r: (r.symbol, r.effective_from))
    columns = {
        "symbol": [r.symbol for r in ordered],
        "effective_from": [r.effective_from for r in ordered],
        "effective_to": [r.effective_to for r in ordered],
        "industry": [r.industry for r in ordered],
        "basis": [r.basis for r in ordered],
        "is_delisted_inferred": [r.is_delisted_inferred for r in ordered],
        "announced_on": [r.announced_on for r in ordered],
        "source_url": [r.source_url for r in ordered],
        "run_id": [run_id for _ in ordered],
    }
    return pa.Table.from_pydict(columns, schema=schema)


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", dir=str(target.parent))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.replace(tmp_name, target)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def write_parquet_and_receipt(
    result: rb.RebuildResult,
    *,
    run_id: str,
    out_dir: str | Path | None,
    audit_metrics: Mapping[str, Mapping[str, int]] | None = None,
    apply: bool = False,
) -> dict[str, Any]:
    """Build receipt and optionally atomically write `industry_pit_v1.parquet` + `receipt.json`."""
    import pyarrow.parquet as pq

    table = build_parquet_table(result.intervals, run_id=run_id)
    parquet_sha256: str | None = None

    if apply:
        if out_dir is None:
            raise ValueError("--out-dir is required when --apply is set")
        out_path = Path(out_dir)
        out_path.mkdir(parents=True, exist_ok=True)
        pq_target = out_path / PARQUET_FILENAME
        fd, tmp_pq = tempfile.mkstemp(prefix=f".{PARQUET_FILENAME}.", dir=str(out_path))
        os.close(fd)
        try:
            pq.write_table(table, tmp_pq, compression="snappy")
            os.replace(tmp_pq, pq_target)
        except Exception:
            try:
                os.unlink(tmp_pq)
            except OSError:
                pass
            raise
        parquet_sha256 = rb.sha256_file(pq_target)

    receipt: dict[str, Any] = {
        "schema_version": RECEIPT_SCHEMA_VERSION,
        "mode": "apply" if apply else "dry-run",
        "run_id": run_id,
        "source_sha256": result.source_sha256,
        "result_sha256": result.result_sha256,
        "ref_csv_sha256": result.ref_csv_sha256,
        "parquet_filename": PARQUET_FILENAME,
        "parquet_sha256": parquet_sha256,
        "total_rows": result.total_rows,
        "symbol_count": result.symbol_count,
        "basis_counts": dict(result.basis_counts),
        "audit_dates": {k: dict(v) for k, v in (audit_metrics or {}).items()},
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    if apply:
        assert out_dir is not None
        receipt_target = Path(out_dir) / RECEIPT_FILENAME
        receipt_bytes = (json.dumps(receipt, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        _atomic_write_bytes(receipt_target, receipt_bytes)

    return receipt


def fetch_current_from_pg_connection(conn: Any) -> tuple[str, rb.RebuildResult]:
    """Read active run metadata and intervals from Cloud SQL PG 16 and verify SHA parity."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT run_id, source_sha256, result_sha256, total_rows
              FROM market.industry_pit_runs_v1
             WHERE is_current IS TRUE
            """
        )
        run_row = cur.fetchone()
        if run_row is None:
            raise ldr.IndustryPitLoadError("No active run (is_current=TRUE) found in market.industry_pit_runs_v1")
        run_id, source_sha256, expected_result_sha256, expected_rows = run_row

        cur.execute(
            """
            SELECT symbol, effective_from, effective_to, industry, basis,
                   is_delisted_inferred, announced_on, source_url
              FROM market.industry_pit_history_v1
             WHERE run_id = %s
             ORDER BY symbol ASC, effective_from ASC
            """,
            (run_id,),
        )
        raw_rows = cur.fetchall()
    conn.rollback()

    intervals = tuple(
        rb.IndustryInterval(
            symbol=str(r[0]),
            effective_from=r[1],
            effective_to=r[2],
            industry=r[3],
            basis=str(r[4]),
            is_delisted_inferred=bool(r[5]),
            announced_on=r[6],
            source_url=r[7],
        )
        for r in raw_rows
    )
    rb.validate_intervals(intervals)
    actual_sha = rb.compute_result_sha256(intervals)
    if actual_sha != expected_result_sha256:
        raise ldr.IndustryPitLoadError(
            f"PG readback SHA mismatch for run {run_id}: expected {expected_result_sha256}, got {actual_sha}"
        )
    if len(intervals) != int(expected_rows):
        raise ldr.IndustryPitLoadError(
            f"PG readback row count mismatch for run {run_id}: expected {expected_rows}, got {len(intervals)}"
        )

    counts = Counter(row.basis for row in intervals)
    ref_csv_sha = hashlib.sha256(rb.render_ref_csv_bytes(intervals)).hexdigest()
    result = rb.RebuildResult(
        intervals=intervals,
        source_sha256=str(source_sha256),
        result_sha256=actual_sha,
        ref_csv_sha256=ref_csv_sha,
        total_rows=len(intervals),
        symbol_count=len({r.symbol for r in intervals}),
        basis_counts={
            "snapshot_inferred": counts.get("snapshot_inferred", 0),
            "official_change": counts.get("official_change", 0),
            "unknown": counts.get("unknown", 0),
        },
    )
    return str(run_id), result


def _build_cli() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Export industry_pit_v1.parquet + receipt.json for #771 Stage B3 "
            "(defaults to --dry-run; DSN read ONLY from env when --from-pg)."
        )
    )
    p.add_argument("--from-pg", action="store_true", help="Read current run from Cloud SQL PG via env DSN.")
    p.add_argument(
        "--dsn-env",
        default=ldr.DEFAULT_DSN_ENV,
        help=f"Environment variable holding PG DSN when --from-pg (default: {ldr.DEFAULT_DSN_ENV}).",
    )
    p.add_argument("--history-feather", default=None, help="Path to security_categories_history.feather")
    p.add_argument(
        "--close-feather",
        default=None,
        help="Path to price#收盤價.feather (required for SPEC §5 4-date receipt counts in both modes)",
    )
    p.add_argument("--out-dir", default=None, help="Output directory for industry_pit_v1.parquet + receipt.json")
    p.add_argument(
        "--run-id",
        default=None,
        help="Optional explicit run_id (offline feather mode only; use --from-pg to match Cloud SQL run_id)",
    )
    p.add_argument(
        "--dry-run",
        dest="apply",
        action="store_false",
        default=False,
        help="Validate and print receipt without writing files (default).",
    )
    p.add_argument(
        "--apply",
        dest="apply",
        action="store_true",
        help="Write industry_pit_v1.parquet and receipt.json to --out-dir.",
    )
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_cli().parse_args(argv)
    audit_metrics: dict[str, dict[str, int]] = {}

    if args.from_pg:
        if not args.close_feather:
            raise SystemExit(
                "--from-pg requires --close-feather so receipt.json includes all 4 SPEC §5 audit dates"
            )
        dsn = ldr.read_dsn_from_env(args.dsn_env)
        import psycopg

        try:
            conn = psycopg.connect(dsn, autocommit=False)
        except Exception as exc:
            raise ldr.IndustryPitLoadError(
                f"Database connection failed: {ldr.sanitize_pg_error(exc)}"
            ) from None
        try:
            run_id, result = fetch_current_from_pg_connection(conn)
        finally:
            conn.close()
        _alive, traded_by_date = rb.read_close_price_info(args.close_feather)
        audit_metrics = rb.compute_audit_date_metrics(result.intervals, traded_by_date)
    else:
        if not args.history_feather or not args.close_feather:
            raise SystemExit("Offline mode requires both --history-feather and --close-feather (or pass --from-pg)")
        result, audit_metrics = rb.rebuild_from_feathers(args.history_feather, args.close_feather)
        run_id = args.run_id or ldr.make_run_id(result.result_sha256)

    missing_audit_dates = [d for d in rb.AUDIT_DATES if d not in audit_metrics]
    if missing_audit_dates:
        raise SystemExit(
            f"Close feather is missing required SPEC §5 audit dates: {missing_audit_dates}"
        )

    receipt = write_parquet_and_receipt(
        result,
        run_id=run_id,
        out_dir=args.out_dir,
        audit_metrics=audit_metrics,
        apply=args.apply,
    )
    print(json.dumps(receipt, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
