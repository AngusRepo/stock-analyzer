"""Idempotent backfill of Paper `allocation_context_manifests_v1` from Learning D1.

Card #200 Phase A CR F1 (step A5-1.5):
Before cutover (before 12/22 15:05 TW deploy), historical `allocation_context`
manifests live only in Learning D1 (`paired_nav_frozen_manifests_v1` +
`paired_nav_cold_objects_v1`). After cutover, serving consumers
(`inspectL4DistributionClosure`, `l4_replan`, `paired_nav_collection`) read
Paper `allocation_context_manifests_v1` exclusively.

This module copies every historical `snapshot_kind='allocation_context'` row
from Learning into Paper using PG-compatible `ON CONFLICT(snapshot_id) DO NOTHING`,
enforces fail-closed cold-object and checksum checks, and performs mandatory
row-for-row readback verification against Paper D1.
"""
from __future__ import annotations

import argparse
import json
from datetime import date
from typing import Any, Callable

Query = Callable[[str, list[Any]], list[dict[str, Any]]]
Writer = Callable[[list[tuple[str, list[Any]]]], Any]

_INSERT_BATCH_SIZE = 50
_READBACK_CHUNK_SIZE = 80

_BACKFILL_INSERT_SQL = (
    "INSERT INTO allocation_context_manifests_v1("
    "snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,"
    "cold_locator,payload_bytes,part_count,prospective,frozen_at"
    ") VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(snapshot_id) DO NOTHING"
)

# Card #957 (P4 paper Batch 2): PG-native SQL constants & builders (additive only; D1 runtime untouched).
PG_BACKFILL_INSERT_SQL = (
    "INSERT INTO paper.allocation_context_manifests_v1 ("
    "snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum, "
    "cold_locator, payload_bytes, part_count, prospective, frozen_at"
    ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
    "ON CONFLICT (snapshot_id) DO NOTHING"
)

_PG_LOAD_LEARNING_ALLOCATION_MANIFESTS_TEMPLATE = (
    "SELECT "
    "m.snapshot_id, m.signal_date, m.source_run_id, m.frozen_at, "
    "m.payload_checksum, m.part_count, m.prospective, m.snapshot_kind, "
    "c.object_key AS cold_locator, c.payload_checksum AS cold_checksum, "
    "c.payload_bytes, c.original_part_count "
    "FROM learning.paired_nav_frozen_manifests_v1 AS m "
    "LEFT JOIN learning.paired_nav_cold_objects_v1 AS c ON c.snapshot_id = m.snapshot_id "
    "WHERE {where_sql} "
    "ORDER BY m.signal_date ASC, m.snapshot_id ASC"
)

_PG_FETCH_PAPER_MANIFESTS_BY_IDS_TEMPLATE = (
    "SELECT snapshot_id, signal_date, source_run_id, snapshot_kind, "
    "manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at "
    "FROM paper.allocation_context_manifests_v1 "
    "WHERE snapshot_id IN ({placeholders})"
)


def build_pg_load_learning_allocation_manifests_sql(
    *,
    has_min_date: bool = False,
    has_max_date: bool = False,
) -> str:
    clauses = ["m.snapshot_kind = 'allocation_context'"]
    param_idx = 1
    if has_min_date:
        clauses.append(f"m.signal_date >= ${param_idx}")
        param_idx += 1
    if has_max_date:
        clauses.append(f"m.signal_date <= ${param_idx}")
    return _PG_LOAD_LEARNING_ALLOCATION_MANIFESTS_TEMPLATE.format(
        where_sql=" AND ".join(clauses)
    )


def build_pg_fetch_paper_manifests_by_ids_sql(count: int) -> str:
    if not isinstance(count, int) or count <= 0:
        raise ValueError("count must be a positive integer")
    placeholders = ", ".join(f"${i}" for i in range(1, count + 1))
    return _PG_FETCH_PAPER_MANIFESTS_BY_IDS_TEMPLATE.format(placeholders=placeholders)


def _assert_batch_ack(ack: Any, expected_count: int) -> None:
    if (
        not isinstance(ack, dict)
        or type(ack.get("success_count")) is not int
        or type(ack.get("error_count")) is not int
        or ack["success_count"] != expected_count
        or ack["error_count"] != 0
        or ack.get("partial_failure")
        or ack.get("mode") == "allocator_contract_noop"
    ):
        raise RuntimeError("backfill_allocation_context_write_incomplete")


def _validate_iso_date(value: str | None, label: str) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    if not normalized:
        return None
    if date.fromisoformat(normalized).isoformat() != normalized:
        raise ValueError(f"backfill_allocation_context_invalid_{label}:{value}")
    return normalized


def _load_learning_allocation_manifests(
    learning_query: Query,
    *,
    min_date: str | None = None,
    max_date: str | None = None,
) -> list[dict[str, Any]]:
    clauses = ["m.snapshot_kind = 'allocation_context'"]
    params: list[Any] = []
    if min_date is not None:
        clauses.append("m.signal_date >= ?")
        params.append(min_date)
    if max_date is not None:
        clauses.append("m.signal_date <= ?")
        params.append(max_date)
    where_sql = " AND ".join(clauses)
    rows = learning_query(
        "SELECT "
        "m.snapshot_id, m.signal_date, m.source_run_id, m.frozen_at, "
        "m.payload_checksum, m.part_count, m.prospective, m.snapshot_kind, "
        "c.object_key AS cold_locator, c.payload_checksum AS cold_checksum, "
        "c.payload_bytes, c.original_part_count "
        "FROM paired_nav_frozen_manifests_v1 AS m "
        "LEFT JOIN paired_nav_cold_objects_v1 AS c ON c.snapshot_id = m.snapshot_id "
        f"WHERE {where_sql} "
        "ORDER BY m.signal_date ASC, m.snapshot_id ASC",
        params,
    )
    validated: list[dict[str, Any]] = []
    for row in rows or []:
        snapshot_id = str(row.get("snapshot_id") or "").strip()
        signal_date = str(row.get("signal_date") or "").strip()
        source_run_id = str(row.get("source_run_id") or "").strip()
        frozen_at = str(row.get("frozen_at") or "").strip()
        manifest_checksum = str(row.get("payload_checksum") or "").strip()
        snapshot_kind = str(row.get("snapshot_kind") or "").strip()
        cold_locator = str(row.get("cold_locator") or "").strip()
        cold_checksum = str(row.get("cold_checksum") or "").strip()
        payload_bytes_raw = row.get("payload_bytes")
        part_count_raw = row.get("part_count")
        prospective_raw = row.get("prospective")

        if (
            not snapshot_id
            or not signal_date
            or not source_run_id
            or not frozen_at
            or not manifest_checksum
            or snapshot_kind != "allocation_context"
        ):
            raise RuntimeError(f"backfill_allocation_context_manifest_invalid:{snapshot_id or 'unknown'}")
        if not cold_locator or payload_bytes_raw is None or int(payload_bytes_raw) <= 0:
            raise RuntimeError(f"backfill_allocation_context_cold_object_missing:{snapshot_id}")
        if cold_checksum != manifest_checksum:
            raise RuntimeError(f"backfill_allocation_context_checksum_mismatch:{snapshot_id}")

        validated.append({
            "snapshot_id": snapshot_id,
            "signal_date": signal_date,
            "source_run_id": source_run_id,
            "snapshot_kind": snapshot_kind,
            "manifest_checksum": manifest_checksum,
            "cold_locator": cold_locator,
            "payload_bytes": int(payload_bytes_raw),
            "part_count": int(part_count_raw if part_count_raw is not None else row.get("original_part_count") or 0),
            "prospective": int(prospective_raw or 0),
            "frozen_at": frozen_at,
        })
    return validated


def _fetch_paper_manifests_by_ids(paper_query: Query, snapshot_ids: list[str]) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for start in range(0, len(snapshot_ids), _READBACK_CHUNK_SIZE):
        chunk = snapshot_ids[start:start + _READBACK_CHUNK_SIZE]
        placeholders = ",".join("?" for _ in chunk)
        rows = paper_query(
            "SELECT snapshot_id, signal_date, source_run_id, snapshot_kind, "
            "manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at "
            f"FROM allocation_context_manifests_v1 WHERE snapshot_id IN ({placeholders})",
            chunk,
        )
        for row in rows or []:
            found[str(row["snapshot_id"])] = {
                "snapshot_id": str(row["snapshot_id"]),
                "signal_date": str(row["signal_date"]),
                "source_run_id": str(row["source_run_id"]),
                "snapshot_kind": str(row["snapshot_kind"]),
                "manifest_checksum": str(row["manifest_checksum"]),
                "cold_locator": str(row["cold_locator"]),
                "payload_bytes": int(row["payload_bytes"]),
                "part_count": int(row["part_count"]),
                "prospective": int(row["prospective"]),
                "frozen_at": str(row["frozen_at"]),
            }
    return found


def verify_backfilled_consumers(
    *,
    paper_query: Query,
    snapshot_ids: list[str],
    store=None,
) -> list[dict[str, Any]]:
    """Read-only consumer verification via `read_allocation_context_from_paper`."""
    from services.paired_nav_journal import read_allocation_context_from_paper

    verified: list[dict[str, Any]] = []
    for snapshot_id in snapshot_ids:
        result = read_allocation_context_from_paper(paper_query, snapshot_id, store=store)
        manifest = result["manifest"]
        verified.append({
            "snapshot_id": manifest["snapshot_id"],
            "signal_date": manifest["signal_date"],
            "manifest_checksum": manifest["manifest_checksum"],
            "cold_locator": manifest["cold_locator"],
        })
    return verified


def backfill_paper_allocation_manifests(
    *,
    learning_query: Query | None = None,
    paper_query: Query | None = None,
    paper_writer: Writer | None = None,
    min_date: str | None = None,
    max_date: str | None = None,
    dry_run: bool = False,
    verify_gcs: bool = False,
    store=None,
) -> dict[str, Any]:
    """Idempotently backfill Paper `allocation_context_manifests_v1` from Learning D1.

    Fail-closed on missing Learning cold objects, checksum mismatch, incomplete
    Paper batch ack, or row-for-row Paper readback mismatch.
    """
    min_date_norm = _validate_iso_date(min_date, "min_date")
    max_date_norm = _validate_iso_date(max_date, "max_date")
    if min_date_norm and max_date_norm and max_date_norm < min_date_norm:
        raise ValueError("backfill_allocation_context_invalid_date_range")

    if learning_query is None or paper_query is None or (not dry_run and paper_writer is None):
        from services.d1_domain_client import D1DataDomain, client_for_domain

        if learning_query is None:
            learning_query = client_for_domain(D1DataDomain.LEARNING).query
        if paper_query is None or (not dry_run and paper_writer is None):
            paper_client = client_for_domain(D1DataDomain.PAPER)
            paper_query = paper_query or paper_client.query
            if not dry_run:
                paper_writer = paper_writer or paper_client.batch_execute

    source_rows = _load_learning_allocation_manifests(
        learning_query,
        min_date=min_date_norm,
        max_date=max_date_norm,
    )
    snapshot_ids = [row["snapshot_id"] for row in source_rows]
    existing_before = _fetch_paper_manifests_by_ids(paper_query, snapshot_ids) if snapshot_ids else {}

    missing_rows: list[dict[str, Any]] = []
    already_present_count = 0
    for row in source_rows:
        existing = existing_before.get(row["snapshot_id"])
        if existing is not None:
            if existing != row:
                raise RuntimeError(f"backfill_allocation_context_existing_conflict:{row['snapshot_id']}")
            already_present_count += 1
        else:
            missing_rows.append(row)

    inserted_count = 0
    if not dry_run and missing_rows:
        assert paper_writer is not None
        for start in range(0, len(missing_rows), _INSERT_BATCH_SIZE):
            chunk = missing_rows[start:start + _INSERT_BATCH_SIZE]
            statements = [
                (
                    _BACKFILL_INSERT_SQL,
                    [
                        row["snapshot_id"],
                        row["signal_date"],
                        row["source_run_id"],
                        row["snapshot_kind"],
                        row["manifest_checksum"],
                        row["cold_locator"],
                        row["payload_bytes"],
                        row["part_count"],
                        row["prospective"],
                        row["frozen_at"],
                    ],
                )
                for row in chunk
            ]
            _assert_batch_ack(paper_writer(statements), len(statements))
            inserted_count += len(chunk)

    verified_count = 0
    if not dry_run and source_rows:
        readback = _fetch_paper_manifests_by_ids(paper_query, snapshot_ids)
        for row in source_rows:
            actual = readback.get(row["snapshot_id"])
            if actual != row:
                raise RuntimeError(f"backfill_allocation_context_readback_mismatch:{row['snapshot_id']}")
            verified_count += 1

    gcs_verified: list[dict[str, Any]] = []
    if verify_gcs and not dry_run and snapshot_ids:
        gcs_verified = verify_backfilled_consumers(
            paper_query=paper_query,
            snapshot_ids=snapshot_ids,
            store=store,
        )

    return {
        "status": "dry_run" if dry_run else "backfilled",
        "source_count": len(source_rows),
        "already_present_count": already_present_count,
        "to_insert_count": len(missing_rows),
        "inserted_count": inserted_count,
        "verified_count": verified_count,
        "gcs_verified_count": len(gcs_verified),
        "signal_dates": sorted({row["signal_date"] for row in source_rows}),
        "snapshot_ids": snapshot_ids,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Idempotently backfill Paper allocation_context_manifests_v1 from Learning D1.",
    )
    parser.add_argument("--min-date", dest="min_date", default=None, help="Inclusive YYYY-MM-DD lower bound.")
    parser.add_argument("--max-date", dest="max_date", default=None, help="Inclusive YYYY-MM-DD upper bound.")
    parser.add_argument("--dry-run", action="store_true", help="Inspect rows and conflicts without writing Paper D1.")
    parser.add_argument(
        "--verify-gcs",
        action="store_true",
        help="Also verify every backfilled manifest against GCS cold_locator via read_allocation_context_from_paper.",
    )
    args = parser.parse_args(argv)
    summary = backfill_paper_allocation_manifests(
        min_date=args.min_date,
        max_date=args.max_date,
        dry_run=args.dry_run,
        verify_gcs=args.verify_gcs,
    )
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
