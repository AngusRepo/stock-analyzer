#!/usr/bin/env python3
"""Card #895 (PR-A, #773 follow-up): Cloud SQL PostgreSQL 16 Loader for `market.industry_pit_history_v1`.

Design contract (SPEC §4 & §5):
  - Default mode is `--dry-run` (rebuilds & validates locally, 0 DB connections / 0 writes).
  - Connection string is read EXCLUSIVELY from an environment variable (`CLOUDSQL_PG_DSN` by
    default) and is NEVER accepted as a CLI flag or printed to stdout/stderr/logs/errors.
  - Full-table replace executes inside a SINGLE PostgreSQL transaction:
      1. Lock `market.industry_pit_runs_v1` and `market.industry_pit_history_v1`.
      2. If active run (`is_current IS TRUE`) already has matching `result_sha256`, skip write
         cleanly (`UNCHANGED_SKIPPED`).
      3. Otherwise flip previous `is_current` to FALSE, insert new run with `is_current=TRUE`,
         delete previous rows in `market.industry_pit_history_v1`, insert all new rows, and
         read back exact row count before committing.
  - Any mid-transaction error rolls back completely, preserving the prior committed version.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import datetime as dt
import json
import os
from pathlib import Path
import sys
from typing import Any, Callable, Sequence

THIS_DIR = Path(__file__).resolve().parent
if str(THIS_DIR) not in sys.path:
    sys.path.insert(0, str(THIS_DIR))

import rebuild as rb  # noqa: E402

DEFAULT_DSN_ENV = "CLOUDSQL_PG_DSN"
DDL_FILENAME = "01_industry_pit_tables.sql"
DDL_PATH = THIS_DIR / DDL_FILENAME


class IndustryPitLoadError(RuntimeError):
    """Fail-closed error during Cloud SQL loading (never contains DSN or raw secrets)."""


@dataclass(frozen=True)
class LoadReport:
    status: str  # DRY_RUN | UNCHANGED_SKIPPED | LOADED
    run_id: str
    source_sha256: str
    result_sha256: str
    ref_csv_sha256: str
    total_rows: int
    symbol_count: int
    basis_counts: dict[str, int]
    rows_written: int
    previous_run_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "run_id": self.run_id,
            "source_sha256": self.source_sha256,
            "result_sha256": self.result_sha256,
            "ref_csv_sha256": self.ref_csv_sha256,
            "total_rows": self.total_rows,
            "symbol_count": self.symbol_count,
            "basis_counts": self.basis_counts,
            "rows_written": self.rows_written,
            "previous_run_id": self.previous_run_id,
        }


def make_run_id(result_sha256: str, *, now_utc: dt.datetime | None = None) -> str:
    """Build a deterministic-format run identifier (`pit_YYYYMMDDTHHMMSSZ_<sha8>`)."""
    ts = (now_utc or dt.datetime.now(dt.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    return f"pit_{ts}_{result_sha256[:8]}"


def read_dsn_from_env(env_var: str = DEFAULT_DSN_ENV) -> str:
    """Read PostgreSQL DSN exclusively from environment variable; never echo its value."""
    dsn = os.environ.get(env_var, "").strip()
    if not dsn:
        raise IndustryPitLoadError(
            f"Required environment variable {env_var!r} is unset or empty"
        )
    return dsn


def sanitize_pg_error(exc: Exception) -> str:
    """Return a secret-free diagnostic summary of a PostgreSQL driver exception."""
    sqlstate = getattr(exc, "sqlstate", None)
    diag = getattr(exc, "diag", None)
    constraint = getattr(diag, "constraint_name", None) if diag is not None else None
    table = getattr(diag, "table_name", None) if diag is not None else None
    column = getattr(diag, "column_name", None) if diag is not None else None
    parts = [f"type={type(exc).__name__}"]
    if sqlstate:
        parts.append(f"sqlstate={sqlstate}")
    if table:
        parts.append(f"table={table}")
    if column:
        parts.append(f"column={column}")
    if constraint:
        parts.append(f"constraint={constraint}")
    return "PostgreSQL error (" + ", ".join(parts) + ")"


def read_ddl_sql(ddl_path: Path = DDL_PATH) -> str:
    """Read the committed Cloud SQL PG 16 DDL script."""
    return ddl_path.read_text(encoding="utf-8")


def apply_ddl(conn: Any, *, ddl_path: Path = DDL_PATH) -> None:
    """Execute `01_industry_pit_tables.sql` on an open psycopg connection."""
    sql_text = read_ddl_sql(ddl_path)
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text)
        conn.commit()
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        raise IndustryPitLoadError(f"DDL apply failed: {sanitize_pg_error(exc)}") from None


def load_into_pg_connection(
    conn: Any,
    result: rb.RebuildResult,
    *,
    run_id: str | None = None,
    force: bool = False,
    _after_delete_hook: Callable[[Any], None] | None = None,
) -> LoadReport:
    """Atomically replace `market.industry_pit_history_v1` in a single PG transaction.

    Skips write when the current active run already matches `result.result_sha256`
    (unless `force=True`). Re-validates all intervals before touching the database.
    """
    rb.validate_intervals(result.intervals)
    if len(result.source_sha256) != 64 or len(result.result_sha256) != 64:
        raise IndustryPitLoadError("source_sha256 and result_sha256 must be 64-char hex SHA-256")

    effective_run_id = run_id or make_run_id(result.result_sha256)

    try:
        with conn.cursor() as cur:
            cur.execute(
                "LOCK TABLE market.industry_pit_runs_v1, market.industry_pit_history_v1 "
                "IN SHARE ROW EXCLUSIVE MODE"
            )
            cur.execute(
                "SELECT run_id, result_sha256 FROM market.industry_pit_runs_v1 "
                "WHERE is_current IS TRUE"
            )
            current_row = cur.fetchone()
            prev_run_id: str | None = current_row[0] if current_row else None
            prev_sha: str | None = current_row[1] if current_row else None

            if not force and prev_sha == result.result_sha256 and prev_run_id is not None:
                conn.rollback()
                return LoadReport(
                    status="UNCHANGED_SKIPPED",
                    run_id=prev_run_id,
                    source_sha256=result.source_sha256,
                    result_sha256=result.result_sha256,
                    ref_csv_sha256=result.ref_csv_sha256,
                    total_rows=result.total_rows,
                    symbol_count=result.symbol_count,
                    basis_counts=dict(result.basis_counts),
                    rows_written=0,
                    previous_run_id=prev_run_id,
                )

            cur.execute(
                "UPDATE market.industry_pit_runs_v1 SET is_current = FALSE WHERE is_current IS TRUE"
            )
            cur.execute(
                """
                INSERT INTO market.industry_pit_runs_v1 (
                    run_id,
                    source_sha256,
                    result_sha256,
                    total_rows,
                    symbol_count,
                    snapshot_inferred_rows,
                    official_change_rows,
                    unknown_rows,
                    is_current
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, TRUE)
                """,
                (
                    effective_run_id,
                    result.source_sha256,
                    result.result_sha256,
                    result.total_rows,
                    result.symbol_count,
                    result.basis_counts["snapshot_inferred"],
                    result.basis_counts["official_change"],
                    result.basis_counts["unknown"],
                ),
            )
            cur.execute("DELETE FROM market.industry_pit_history_v1")

            if _after_delete_hook is not None:
                _after_delete_hook(cur)

            row_params = [
                (
                    row.symbol,
                    row.effective_from,
                    row.effective_to,
                    row.industry,
                    row.basis,
                    row.is_delisted_inferred,
                    row.announced_on,
                    row.source_url,
                    effective_run_id,
                )
                for row in result.intervals
            ]
            if row_params:
                cur.executemany(
                    """
                    INSERT INTO market.industry_pit_history_v1 (
                        symbol,
                        effective_from,
                        effective_to,
                        industry,
                        basis,
                        is_delisted_inferred,
                        announced_on,
                        source_url,
                        run_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    row_params,
                )

            cur.execute(
                "SELECT COUNT(*) FROM market.industry_pit_history_v1 WHERE run_id = %s",
                (effective_run_id,),
            )
            count_row = cur.fetchone()
            readback_count = int(count_row[0]) if count_row is not None else -1
            if readback_count != result.total_rows:
                raise IndustryPitLoadError(
                    f"Readback count mismatch: expected {result.total_rows}, got {readback_count}"
                )

        conn.commit()
        return LoadReport(
            status="LOADED",
            run_id=effective_run_id,
            source_sha256=result.source_sha256,
            result_sha256=result.result_sha256,
            ref_csv_sha256=result.ref_csv_sha256,
            total_rows=result.total_rows,
            symbol_count=result.symbol_count,
            basis_counts=dict(result.basis_counts),
            rows_written=result.total_rows,
            previous_run_id=prev_run_id,
        )
    except IndustryPitLoadError:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        raise IndustryPitLoadError(f"Transaction aborted and rolled back: {sanitize_pg_error(exc)}") from None


def load_from_feathers(
    history_feather: str | Path,
    close_feather: str | Path,
    *,
    apply: bool = False,
    apply_ddl_first: bool = False,
    dsn_env: str = DEFAULT_DSN_ENV,
    run_id: str | None = None,
    force: bool = False,
) -> LoadReport:
    """Rebuild from local feather files and optionally load into Cloud SQL PG 16."""
    result, _audit = rb.rebuild_from_feathers(history_feather, close_feather)
    effective_run_id = run_id or make_run_id(result.result_sha256)

    if not apply:
        return LoadReport(
            status="DRY_RUN",
            run_id=effective_run_id,
            source_sha256=result.source_sha256,
            result_sha256=result.result_sha256,
            ref_csv_sha256=result.ref_csv_sha256,
            total_rows=result.total_rows,
            symbol_count=result.symbol_count,
            basis_counts=dict(result.basis_counts),
            rows_written=0,
            previous_run_id=None,
        )

    dsn = read_dsn_from_env(dsn_env)
    import psycopg

    try:
        conn = psycopg.connect(dsn, autocommit=False)
    except Exception as exc:
        raise IndustryPitLoadError(f"Database connection failed: {sanitize_pg_error(exc)}") from None

    try:
        if apply_ddl_first:
            apply_ddl(conn)
        return load_into_pg_connection(conn, result, run_id=effective_run_id, force=force)
    finally:
        conn.close()


def _build_cli() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Load PIT historical industry intervals into Cloud SQL PG 16 "
            "(defaults to --dry-run; connection string read ONLY from env)."
        )
    )
    p.add_argument("--history-feather", required=True, help="Path to security_categories_history.feather")
    p.add_argument("--close-feather", required=True, help="Path to price#收盤價.feather")
    p.add_argument(
        "--dsn-env",
        default=DEFAULT_DSN_ENV,
        help=f"Environment variable holding PG DSN (default: {DEFAULT_DSN_ENV}).",
    )
    p.add_argument(
        "--dry-run",
        dest="apply",
        action="store_false",
        default=False,
        help="Validate and compute hashes without touching Cloud SQL (default).",
    )
    p.add_argument(
        "--apply",
        dest="apply",
        action="store_true",
        help="Connect to PG via env DSN and perform transactional load.",
    )
    p.add_argument(
        "--apply-ddl",
        action="store_true",
        help="Apply 01_industry_pit_tables.sql before loading (only with --apply).",
    )
    p.add_argument("--run-id", default=None, help="Optional explicit run_id override.")
    p.add_argument("--force", action="store_true", help="Write a new run even when result_sha256 is unchanged.")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_cli().parse_args(argv)
    if args.apply_ddl and not args.apply:
        raise SystemExit("--apply-ddl requires --apply")
    report = load_from_feathers(
        args.history_feather,
        args.close_feather,
        apply=args.apply,
        apply_ddl_first=args.apply_ddl,
        dsn_env=args.dsn_env,
        run_id=args.run_id,
        force=args.force,
    )
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
