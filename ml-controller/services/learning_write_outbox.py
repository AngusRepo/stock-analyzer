"""GCS-backed durable outbox for deferred Learning D1 evidence writes.

Premarket serving writes its authoritative records to Paper D1 and GCS cold storage.
When Learning D1 writes fail (e.g. capacity exhaustion / transient outage), Learning
evidence projections are durably captured here with `if_generation_match=0` and
mandatory download readback verification (fail-closed if outbox write/readback fails).

Drain (`drain_pending`) replays deferred writes idempotently against Learning D1,
preserving every original timestamp verbatim (generated_at, frozen_at, prospective,
verified_at, retain_until) and re-verifying readback counts, checksums, and
`active8_nav_execution.read_execution` before marking an entry drained.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from google.api_core.exceptions import NotFound, PreconditionFailed

from services import premarket_pipeline as owner
from services._predictions_schema import (
    COL_DIRECTION_ACCURACY,
    COL_ENTRY_PRICE,
    COL_FEATURE_VERSION,
    COL_FORECAST_DATA,
    COL_GENERATED_AT,
    COL_HORIZON,
    COL_MODEL_NAME,
    COL_PREDICTION_DATE,
    COL_SIGNAL_RAW,
    COL_STOCK_ID,
    COL_STOP_LOSS,
    COL_TARGET1,
    COL_TARGET2,
    COL_TRADE_SIGNAL,
)

logger = logging.getLogger(__name__)

SCHEMA_VERSION = "learning-write-outbox-v1"
DRAINED_SCHEMA_VERSION = "learning-write-outbox-drained-v1"
OUTBOX_PREFIX = "pipeline-v2/learning-outbox/"

KIND_ALLOCATION_CONTEXT_PROJECTION = "allocation_context_projection"
KIND_DAILY_JOURNAL = "paired_nav_daily_journal"
KIND_PREDICTIONS = "predictions"

VALID_KINDS = (
    KIND_ALLOCATION_CONTEXT_PROJECTION,
    KIND_DAILY_JOURNAL,
    KIND_PREDICTIONS,
)
_DRAIN_ORDER = {
    KIND_ALLOCATION_CONTEXT_PROJECTION: 0,
    KIND_DAILY_JOURNAL: 1,
    KIND_PREDICTIONS: 2,
}

from services.d1_client import (
    D1_CAPACITY_EXHAUSTED_SUBSTRINGS,
    is_d1_capacity_exhausted_error,
    is_transient_d1_error,
)

# Explicit-timestamp INSERTs (PG-compatible: no INSERT OR, no datetime('now') on replay).
INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL = f"""
INSERT INTO predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""".strip()


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=False,
    ).encode("utf-8")


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical_json_bytes(value)).hexdigest()


def _gzip_deterministic(raw: bytes) -> bytes:
    return gzip.compress(raw, mtime=0)


def classify_learning_write_error(exc: BaseException) -> dict[str, Any]:
    return {
        "error_type": type(exc).__name__,
        "message": str(exc)[:300],
        "capacity_exhausted": is_d1_capacity_exhausted_error(exc),
        "transient": is_transient_d1_error(exc),
    }


def _entry_base_key(signal_date: str, kind: str, entry_id: str) -> str:
    if kind not in VALID_KINDS:
        raise ValueError(f"learning_outbox_invalid_kind:{kind}")
    datetime.strptime(signal_date, "%Y-%m-%d")
    safe_id = hashlib.sha256(str(entry_id).encode("utf-8")).hexdigest()[:32]
    return f"{OUTBOX_PREFIX}{signal_date}/{kind}/{safe_id}"


def _entry_blob_key(signal_date: str, kind: str, entry_id: str) -> str:
    return _entry_base_key(signal_date, kind, entry_id) + ".entry.json.gz"


def _drained_blob_key(entry_blob_key: str) -> str:
    if not entry_blob_key.endswith(".entry.json.gz"):
        raise ValueError("learning_outbox_invalid_entry_blob_key")
    return entry_blob_key[:-len(".entry.json.gz")] + ".drained.json"


def _write_immutable_verified(blob, raw_bytes: bytes, content_type: str) -> bytes:
    """Write with if_generation_match=0 and mandatory download readback verification."""
    try:
        blob.upload_from_string(raw_bytes, content_type=content_type, if_generation_match=0)
    except PreconditionFailed:
        existing = blob.download_as_bytes()
        if existing != raw_bytes:
            raise RuntimeError("learning_outbox_immutable_conflict")
        return existing
    readback = blob.download_as_bytes()
    if readback != raw_bytes:
        raise RuntimeError("learning_outbox_readback_mismatch")
    return readback


def enqueue(
    *,
    kind: str,
    signal_date: str,
    run_id: str,
    entry_id: str,
    payload: dict[str, Any],
    error: BaseException | None = None,
    client=None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Durably enqueue one Learning write payload into GCS with mandatory readback verification.

    Fail-closed: any upload failure, checksum mismatch, or readback failure raises.
    """
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("learning_outbox_run_id_missing")
    if not isinstance(entry_id, str) or not entry_id.strip():
        raise ValueError("learning_outbox_entry_id_missing")
    payload_checksum = _digest(payload)
    key = _entry_blob_key(signal_date, kind, entry_id)
    b = owner.bucket(client)
    blob = b.blob(key)

    envelope: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "kind": kind,
        "signal_date": signal_date,
        "run_id": run_id,
        "entry_id": entry_id,
        "payload": payload,
        "payload_checksum": payload_checksum,
        "error": classify_learning_write_error(error) if error is not None else None,
        "enqueued_at": (now or datetime.now(timezone.utc)).isoformat(),
    }
    raw_json = _canonical_json_bytes(envelope)
    raw_gz = _gzip_deterministic(raw_json)
    try:
        blob.upload_from_string(raw_gz, content_type="application/gzip", if_generation_match=0)
    except PreconditionFailed:
        # Idempotent retry: allow identical semantic payload even if enqueued_at/error text differs.
        existing_raw = gzip.decompress(blob.download_as_bytes())
        existing_env = json.loads(existing_raw)
        if (
            existing_env.get("schema_version") != SCHEMA_VERSION
            or existing_env.get("kind") != kind
            or existing_env.get("signal_date") != signal_date
            or existing_env.get("entry_id") != entry_id
            or existing_env.get("payload_checksum") != payload_checksum
            or _digest(existing_env.get("payload")) != payload_checksum
        ):
            raise RuntimeError("learning_outbox_immutable_conflict")
        return {
            "status": "deferred_to_outbox",
            "kind": kind,
            "signal_date": signal_date,
            "entry_id": entry_id,
            "gcs_uri": f"gs://{b.name}/{key}",
            "blob_key": key,
            "payload_checksum": payload_checksum,
            "idempotent_existing": True,
        }

    # Mandatory download readback + checksum verification.
    downloaded_gz = blob.download_as_bytes()
    if downloaded_gz != raw_gz:
        raise RuntimeError("learning_outbox_readback_bytes_mismatch")
    downloaded_env = json.loads(gzip.decompress(downloaded_gz))
    if (
        downloaded_env != envelope
        or downloaded_env.get("payload_checksum") != payload_checksum
        or _digest(downloaded_env.get("payload")) != payload_checksum
    ):
        raise RuntimeError("learning_outbox_readback_checksum_mismatch")
    return {
        "status": "deferred_to_outbox",
        "kind": kind,
        "signal_date": signal_date,
        "entry_id": entry_id,
        "gcs_uri": f"gs://{b.name}/{key}",
        "blob_key": key,
        "payload_checksum": payload_checksum,
        "idempotent_existing": False,
    }


def enqueue_allocation_context_projection(
    *,
    snapshot_id: str,
    signal_date: str,
    source_run_id: str,
    manifest: dict[str, Any],
    cold_receipt: dict[str, Any],
    view_chunks: list[str],
    error: BaseException | None = None,
    client=None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Defer Learning paired_nav_cold_views/cold_objects/frozen_manifests writes preserving original stamps."""
    payload = {
        "snapshot_id": snapshot_id,
        "signal_date": signal_date,
        "source_run_id": source_run_id,
        "manifest": {
            "snapshot_id": manifest["snapshot_id"],
            "signal_date": manifest["signal_date"],
            "source_run_id": manifest["source_run_id"],
            "frozen_at": manifest["frozen_at"],
            "payload_checksum": manifest["payload_checksum"],
            "part_count": int(manifest["part_count"]),
            "prospective": int(manifest["prospective"]),
            "snapshot_kind": manifest["snapshot_kind"],
            "parent_snapshot_id": manifest.get("parent_snapshot_id"),
        },
        "cold_receipt": {
            "snapshot_id": cold_receipt["snapshot_id"],
            "payload_checksum": cold_receipt["payload_checksum"],
            "object_key": cold_receipt["object_key"],
            "payload_bytes": int(cold_receipt["payload_bytes"]),
            "original_part_count": int(cold_receipt["original_part_count"]),
            "view_kind": cold_receipt["view_kind"],
            "view_checksum": cold_receipt["view_checksum"],
            "view_part_count": int(cold_receipt["view_part_count"]),
            "verified_at": cold_receipt["verified_at"],
            "retain_until": cold_receipt["retain_until"],
        },
        "view_chunks": list(view_chunks),
    }
    return enqueue(
        kind=KIND_ALLOCATION_CONTEXT_PROJECTION,
        signal_date=signal_date,
        run_id=source_run_id,
        entry_id=f"alloc_ctx:{snapshot_id}",
        payload=payload,
        error=error,
        client=client,
        now=now,
    )


def enqueue_daily_journal(
    *,
    pair_id: str,
    session_date: str,
    snapshot_id: str,
    previous_checksum: str | None,
    payload_json: str,
    payload_checksum: str,
    error: BaseException | None = None,
    client=None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Defer Learning paired_nav_daily_journal_v1 write (AQ-2)."""
    payload = {
        "pair_id": pair_id,
        "session_date": session_date,
        "snapshot_id": snapshot_id,
        "previous_checksum": previous_checksum,
        "payload_json": payload_json,
        "payload_checksum": payload_checksum,
    }
    return enqueue(
        kind=KIND_DAILY_JOURNAL,
        signal_date=session_date,
        run_id=snapshot_id,
        entry_id=f"journal:{pair_id}:{session_date}:{snapshot_id}",
        payload=payload,
        error=error,
        client=client,
        now=now,
    )


def predictions_rows_checksum(rows: list[dict[str, Any]]) -> str:
    """Deterministic checksum over canonical prediction row tuples."""
    canonical = sorted(
        [
            [
                int(row["stock_id"]),
                str(row["model_name"]),
                str(row["generated_at"]),
                str(row["prediction_date"]),
                int(row["horizon"]),
                row["direction_accuracy"],
                str(row["forecast_data"]),
                row["entry_price"],
                row["stop_loss"],
                row["target1"],
                row["target2"],
                row["trade_signal"],
                str(row["feature_version"]),
                row["signal_raw"],
            ]
            for row in rows
        ],
        key=lambda item: (item[0], item[1]),
    )
    return _digest(canonical)


def enqueue_predictions(
    *,
    prediction_date: str,
    producer_run_id: str,
    prune_stock_ids: list[int],
    delete_stock_ids: list[int],
    rows: list[dict[str, Any]],
    nav_execution_receipt: dict[str, Any] | None = None,
    error: BaseException | None = None,
    client=None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Defer Learning predictions prune + insert batch carrying original serving timestamps."""
    if not rows:
        raise ValueError("learning_outbox_predictions_empty")
    for row in rows:
        if not isinstance(row.get("generated_at"), str) or not row["generated_at"].strip():
            raise ValueError("learning_outbox_prediction_generated_at_missing")
    rows_checksum = predictions_rows_checksum(rows)
    payload = {
        "prediction_date": prediction_date,
        "producer_run_id": producer_run_id,
        "prune_stock_ids": sorted({int(x) for x in prune_stock_ids if x}),
        "delete_stock_ids": sorted({int(x) for x in delete_stock_ids if x}),
        "rows": rows,
        "expected_row_count": len(rows),
        "rows_checksum": rows_checksum,
        "nav_execution_receipt": nav_execution_receipt,
    }
    return enqueue(
        kind=KIND_PREDICTIONS,
        signal_date=prediction_date,
        run_id=producer_run_id,
        entry_id=f"predictions:{prediction_date}:{producer_run_id}:{rows_checksum[:16]}",
        payload=payload,
        error=error,
        client=client,
        now=now,
    )


def _parse_blob_meta(blob_name: str) -> tuple[str, str, str] | None:
    if not blob_name.startswith(OUTBOX_PREFIX) or not blob_name.endswith(".entry.json.gz"):
        return None
    rest = blob_name[len(OUTBOX_PREFIX):]
    parts = rest.split("/")
    if len(parts) != 3:
        return None
    signal_date, kind, filename = parts
    if kind not in VALID_KINDS:
        return None
    return signal_date, kind, filename


_DATE_SCOPED_LIST_MAX_DAYS = 90


def _list_outbox_blobs(
    b,
    *,
    kind: str | None = None,
    min_date: str | None = None,
    max_date: str | None = None,
) -> list[Any]:
    """List GCS outbox blobs using date-scoped prefixes whenever bounded.

    When both `min_date` and `max_date` are provided and span <= 90 days,
    lists `f"{OUTBOX_PREFIX}{d}/{kind}/"` (or `f"{OUTBOX_PREFIX}{d}/"`) per day
    so historical drained markers never cause unbounded O(history) bucket scans.
    """
    if min_date is not None and max_date is not None:
        start_d = date.fromisoformat(min_date)
        end_d = date.fromisoformat(max_date)
        if end_d < start_d:
            return []
        span_days = (end_d - start_d).days
        if span_days <= _DATE_SCOPED_LIST_MAX_DAYS:
            blobs: list[Any] = []
            seen: set[str] = set()
            for offset in range(span_days + 1):
                day_str = (start_d + timedelta(days=offset)).isoformat()
                day_prefix = (
                    f"{OUTBOX_PREFIX}{day_str}/{kind}/"
                    if kind is not None
                    else f"{OUTBOX_PREFIX}{day_str}/"
                )
                for blob in b.list_blobs(prefix=day_prefix):
                    if blob.name not in seen:
                        seen.add(blob.name)
                        blobs.append(blob)
            return blobs
    return list(b.list_blobs(prefix=OUTBOX_PREFIX))


def list_pending(
    *,
    client=None,
    kind: str | None = None,
    min_date: str | None = None,
    max_date: str | None = None,
) -> list[dict[str, Any]]:
    """List undrained outbox entries, ordered by (signal_date, kind_order, blob_name)."""
    b = owner.bucket(client)
    blobs = _list_outbox_blobs(b, kind=kind, min_date=min_date, max_date=max_date)
    drained_keys = {blob.name for blob in blobs if blob.name.endswith(".drained.json")}
    pending: list[dict[str, Any]] = []
    for blob in blobs:
        parsed = _parse_blob_meta(blob.name)
        if parsed is None:
            continue
        signal_date, entry_kind, _ = parsed
        if kind is not None and entry_kind != kind:
            continue
        if min_date is not None and signal_date < min_date:
            continue
        if max_date is not None and signal_date > max_date:
            continue
        if _drained_blob_key(blob.name) in drained_keys:
            continue
        pending.append({
            "blob_key": blob.name,
            "gcs_uri": f"gs://{b.name}/{blob.name}",
            "signal_date": signal_date,
            "kind": entry_kind,
        })
    pending.sort(key=lambda item: (item["signal_date"], _DRAIN_ORDER.get(item["kind"], 99), item["blob_key"]))
    return pending


def pending_prediction_dates_for_window(
    *,
    min_date: str,
    max_date: str,
    client=None,
) -> list[str]:
    """Return sorted prediction dates with undrained `predictions` outbox entries in [min_date, max_date]."""
    items = list_pending(
        client=client,
        kind=KIND_PREDICTIONS,
        min_date=min_date,
        max_date=max_date,
    )
    return sorted({item["signal_date"] for item in items})


def _load_verified_entry(bucket_obj, blob_key: str) -> dict[str, Any]:
    raw_gz = bucket_obj.blob(blob_key).download_as_bytes()
    envelope = json.loads(gzip.decompress(raw_gz))
    if envelope.get("schema_version") != SCHEMA_VERSION:
        raise RuntimeError("learning_outbox_schema_invalid")
    payload = envelope.get("payload")
    if not isinstance(payload, dict) or _digest(payload) != envelope.get("payload_checksum"):
        raise RuntimeError("learning_outbox_payload_checksum_mismatch")
    return envelope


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
        raise RuntimeError("learning_outbox_drain_write_incomplete")


def _replay_allocation_context_projection(payload: dict[str, Any], *, query: Callable, writer: Callable) -> dict[str, Any]:
    manifest = payload["manifest"]
    cold = payload["cold_receipt"]
    chunks = payload["view_chunks"]
    snapshot_id = payload["snapshot_id"]

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    # PR #983 CR #8: serialize cold view parts + cold receipt + frozen manifest per snapshot_id.
    with with_domain_transaction(
        "learning",
        [advisory_lock("learning", f"learning:paired_nav_frozen_parts:{snapshot_id}")],
    ):
        # 1. Cold views (PG-compatible ON CONFLICT DO NOTHING; no INSERT OR).
        for start in range(0, len(chunks), 10):
            batch = [
                (
                    "INSERT INTO paired_nav_cold_views_v1(snapshot_id,part_no,payload_text) "
                    "VALUES(?,?,?) ON CONFLICT(snapshot_id,part_no) DO NOTHING",
                    [snapshot_id, i, chunks[i]],
                )
                for i in range(start, min(start + 10, len(chunks)))
            ]
            _assert_batch_ack(writer(batch), len(batch))
        view_rows = query(
            "SELECT part_no,payload_text FROM paired_nav_cold_views_v1 WHERE snapshot_id=? ORDER BY part_no",
            [snapshot_id],
        )
        raw_view = "".join(chunks)
        if (
            [r["part_no"] for r in view_rows] != list(range(len(chunks)))
            or "".join(r["payload_text"] for r in view_rows) != raw_view
            or hashlib.sha256(raw_view.encode("utf-8")).hexdigest() != cold["view_checksum"]
        ):
            raise RuntimeError("learning_outbox_drain_cold_view_readback_failed")

        # 2. Cold object receipt preserving original verified_at & retain_until verbatim.
        cold_cols = (
            "snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,"
            "view_kind,view_checksum,view_part_count,verified_at,retain_until"
        )
        cold_vals = [
            cold["snapshot_id"],
            cold["payload_checksum"],
            cold["object_key"],
            int(cold["payload_bytes"]),
            int(cold["original_part_count"]),
            cold["view_kind"],
            cold["view_checksum"],
            int(cold["view_part_count"]),
            cold["verified_at"],
            cold["retain_until"],
        ]
        cold_stmt = [
            (
                f"INSERT INTO paired_nav_cold_objects_v1({cold_cols}) "
                f"VALUES({','.join('?' for _ in cold_vals)}) ON CONFLICT(snapshot_id) DO NOTHING",
                cold_vals,
            )
        ]
        _assert_batch_ack(writer(cold_stmt), 1)
        cold_rows = query("SELECT * FROM paired_nav_cold_objects_v1 WHERE snapshot_id=?", [snapshot_id])
        if len(cold_rows) != 1 or any(
            cold_rows[0].get(k) != v for k, v in zip(cold_cols.split(","), cold_vals)
        ):
            raise RuntimeError("learning_outbox_drain_cold_receipt_readback_failed")

        # 3. Frozen manifest preserving original frozen_at & prospective verbatim.
        manifest_vals = [
            manifest["snapshot_id"],
            manifest["signal_date"],
            manifest["source_run_id"],
            manifest["frozen_at"],
            manifest["payload_checksum"],
            int(manifest["part_count"]),
            int(manifest["prospective"]),
            manifest["snapshot_kind"],
            manifest.get("parent_snapshot_id"),
        ]
        manifest_stmt = [
            (
                "INSERT INTO paired_nav_frozen_manifests_v1("
                "snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,"
                "part_count,prospective,snapshot_kind,parent_snapshot_id"
                ") VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(snapshot_id) DO NOTHING",
                manifest_vals,
            )
        ]
        _assert_batch_ack(writer(manifest_stmt), 1)
        manifest_rows = query("SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?", [snapshot_id])
        if (
            len(manifest_rows) != 1
            or manifest_rows[0].get("payload_checksum") != manifest["payload_checksum"]
            or manifest_rows[0].get("frozen_at") != manifest["frozen_at"]
            or int(manifest_rows[0].get("prospective")) != int(manifest["prospective"])
            or int(manifest_rows[0].get("part_count")) != int(manifest["part_count"])
        ):
            raise RuntimeError("learning_outbox_drain_manifest_readback_failed")

    return {
        "snapshot_id": snapshot_id,
        "view_part_count": len(chunks),
        "payload_checksum": manifest["payload_checksum"],
    }


def _replay_daily_journal(payload: dict[str, Any], *, query: Callable, writer: Callable) -> dict[str, Any]:
    pair_id = payload["pair_id"]
    session_date = payload["session_date"]
    snapshot_id = payload["snapshot_id"]
    previous_checksum = payload.get("previous_checksum")
    payload_json = payload["payload_json"]
    payload_checksum = payload["payload_checksum"]

    if _digest(json.loads(payload_json)) != payload_checksum:
        raise RuntimeError("learning_outbox_drain_journal_payload_corrupt")

    stmt = [
        (
            "INSERT INTO paired_nav_daily_journal_v1"
            "(pair_id,session_date,snapshot_id,previous_checksum,payload_json,payload_checksum) "
            "SELECT ?,?,?,?,?,? WHERE NOT EXISTS ("
            "  SELECT 1 FROM paired_nav_daily_journal_v1 WHERE pair_id=? AND session_date>?"
            ") AND COALESCE((SELECT payload_checksum FROM paired_nav_daily_journal_v1 "
            "  WHERE pair_id=? AND session_date<? ORDER BY session_date DESC LIMIT 1),'')=? "
            "ON CONFLICT(pair_id,session_date) DO NOTHING",
            [
                pair_id,
                session_date,
                snapshot_id,
                previous_checksum,
                payload_json,
                payload_checksum,
                pair_id,
                session_date,
                pair_id,
                session_date,
                previous_checksum or "",
            ],
        )
    ]
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    with with_domain_transaction("learning", [advisory_lock("learning", f"learning:paired_nav_daily_journal:{pair_id}")]):
        _assert_batch_ack(writer(stmt), 1)
        readback = query(
            "SELECT snapshot_id,payload_json,payload_checksum FROM paired_nav_daily_journal_v1 "
            "WHERE pair_id=? AND session_date=?",
            [pair_id, session_date],
        )
    if (
        len(readback) != 1
        or readback[0]["snapshot_id"] != snapshot_id
        or readback[0]["payload_json"] != payload_json
        or readback[0]["payload_checksum"] != payload_checksum
    ):
        raise RuntimeError("learning_outbox_drain_journal_readback_failed")
    return {"pair_id": pair_id, "session_date": session_date, "payload_checksum": payload_checksum}


def _resolve_paper_predictions_authority(
    paper_query: Callable,
    prediction_date: str,
) -> tuple[str, dict[int, str]]:
    """Return authoritative `(producer_run_id, {stock_id: generated_at})` from Paper D1."""
    rows = paper_query(
        "SELECT stock_id, producer_run_id, generated_at "
        "FROM premarket_serving_predictions_v1 "
        "WHERE prediction_date = ? AND model_name = 'ensemble' "
        "ORDER BY stock_id",
        [prediction_date],
    )
    if not rows:
        raise RuntimeError(f"learning_outbox_paper_authority_missing:{prediction_date}")
    run_ids = {str(r["producer_run_id"]) for r in rows if r.get("producer_run_id")}
    if len(run_ids) != 1:
        raise RuntimeError(f"learning_outbox_paper_authority_ambiguous:{prediction_date}")
    auth_run_id = next(iter(run_ids))
    ts_by_stock = {int(r["stock_id"]): str(r["generated_at"]) for r in rows}
    return auth_run_id, ts_by_stock


def _replay_predictions(
    payload: dict[str, Any],
    *,
    query: Callable,
    writer: Callable,
    paper_query: Callable,
    paper_authority_cache: dict[str, tuple[str, dict[int, str]]] | None = None,
    entry_run_id: str | None = None,
) -> dict[str, Any]:
    prediction_date = payload["prediction_date"]
    prune_stock_ids = [int(x) for x in (payload.get("prune_stock_ids") or []) if x]
    delete_stock_ids = [int(x) for x in (payload.get("delete_stock_ids") or []) if x]
    rows = payload["rows"]
    expected_row_count = int(payload["expected_row_count"])
    expected_checksum = payload["rows_checksum"]

    if len(rows) != expected_row_count or predictions_rows_checksum(rows) != expected_checksum:
        raise RuntimeError("learning_outbox_drain_predictions_payload_corrupt")

    # Card #200 CR F3: deterministic same-day dedup against Paper serving authority.
    # Only the entry matching Paper's authoritative (producer_run_id, ensemble generated_at map)
    # may write Learning D1; any stale/superseded run or retry is marked drained without
    # touching Learning D1 regardless of GCS blob replay order.
    cache = paper_authority_cache if paper_authority_cache is not None else {}
    if prediction_date not in cache:
        cache[prediction_date] = _resolve_paper_predictions_authority(paper_query, prediction_date)
    auth_run_id, auth_ts_by_stock = cache[prediction_date]

    producer_run_id = str(payload.get("producer_run_id") or entry_run_id or "")
    entry_ensemble_ts = {
        int(r["stock_id"]): str(r["generated_at"])
        for r in rows
        if str(r.get("model_name")) == "ensemble"
    }
    if producer_run_id != auth_run_id or entry_ensemble_ts != auth_ts_by_stock:
        return {
            "status": "superseded",
            "prediction_date": prediction_date,
            "entry_producer_run_id": producer_run_id,
            "authoritative_producer_run_id": auth_run_id,
            "row_count": 0,
            "rows_checksum": expected_checksum,
            "learning_execution_verified": False,
        }

    # If Learning already holds the exact authoritative row set (e.g. a subsequent attempt
    # wrote directly to Learning, or a previous drain crashed before writing .drained.json),
    # skip redundant DELETE+INSERT and mark drained idempotently.
    from services.predictions_run_contract import hydrate_rows

    existing_learning_raw = query(
        f"SELECT {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, "
        f"{COL_HORIZON}, {COL_DIRECTION_ACCURACY}, {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, "
        f"{COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2}, {COL_TRADE_SIGNAL}, "
        f"{COL_FEATURE_VERSION}, {COL_SIGNAL_RAW} "
        f"FROM predictions WHERE {COL_PREDICTION_DATE} = ? ORDER BY {COL_STOCK_ID}, {COL_MODEL_NAME}",
        [prediction_date],
    )
    existing_learning = hydrate_rows(existing_learning_raw)
    if len(existing_learning) == expected_row_count and predictions_rows_checksum(existing_learning) == expected_checksum:
        learning_execution = None
        receipt = payload.get("nav_execution_receipt")
        if receipt is not None:
            from services.active8_nav_execution import read_execution

            learning_execution = read_execution(query=query, receipt=receipt)
            if learning_execution.get("readback_verified") is not True:
                raise RuntimeError("learning_outbox_drain_nav_execution_readback_failed")
        return {
            "status": "already_present",
            "prediction_date": prediction_date,
            "producer_run_id": producer_run_id,
            "row_count": len(existing_learning),
            "rows_checksum": expected_checksum,
            "learning_execution_verified": learning_execution is not None,
        }

    statements: list[tuple[str, list[Any]]] = []
    # 1. Prune rows outside current universe for prediction_date.
    safe_ids = set(prune_stock_ids)
    existing_rows = query(
        f"SELECT DISTINCT {COL_STOCK_ID} AS stock_id FROM predictions WHERE {COL_PREDICTION_DATE} = ?",
        [prediction_date],
    )
    stale_ids = sorted({
        int(r["stock_id"])
        for r in (existing_rows or [])
        if r.get("stock_id") is not None and int(r["stock_id"]) not in safe_ids
    })
    for start in range(0, len(stale_ids), 80):
        chunk = stale_ids[start:start + 80]
        placeholders = ",".join("?" for _ in chunk)
        statements.append((
            f"DELETE FROM predictions WHERE {COL_PREDICTION_DATE} = ? AND {COL_STOCK_ID} IN ({placeholders})",
            [prediction_date, *chunk],
        ))

    # 2. Delete existing rows for target stocks before clean re-insert (idempotent replay).
    for stock_id in sorted(set(delete_stock_ids) | {int(r["stock_id"]) for r in rows}):
        statements.append((
            f"DELETE FROM predictions WHERE {COL_STOCK_ID} = ? AND {COL_PREDICTION_DATE} = ?",
            [stock_id, prediction_date],
        ))

    # 3. Re-insert every row with its ORIGINAL generated_at timestamp verbatim.
    for row in rows:
        statements.append((
            INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL,
            [
                int(row["stock_id"]),
                str(row["model_name"]),
                str(row["generated_at"]),
                str(row["prediction_date"]),
                int(row["horizon"]),
                row["direction_accuracy"],
                str(row["forecast_data"]),
                row["entry_price"],
                row["stop_loss"],
                row["target1"],
                row["target2"],
                row["trade_signal"],
                str(row["feature_version"]),
                row["signal_raw"],
            ],
        ))

    from services.predictions_run_contract import apply_run_contract

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    compacted = apply_run_contract(
        statements,
        prediction_date,
        insert_columns={INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL: 6},
    )
    with with_domain_transaction("learning", [advisory_lock("learning", "retention_exact_delete:learning:predictions")]):
        _assert_batch_ack(writer(compacted), len(compacted))

    # 4. Readback count + checksum verification (hydrating any compacted rows).
    from services.predictions_run_contract import hydrate_rows

    readback_raw = query(
        f"SELECT {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, "
        f"{COL_HORIZON}, {COL_DIRECTION_ACCURACY}, {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, "
        f"{COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2}, {COL_TRADE_SIGNAL}, "
        f"{COL_FEATURE_VERSION}, {COL_SIGNAL_RAW} "
        f"FROM predictions WHERE {COL_PREDICTION_DATE} = ? ORDER BY {COL_STOCK_ID}, {COL_MODEL_NAME}",
        [prediction_date],
    )
    readback = hydrate_rows(readback_raw)
    if len(readback) != expected_row_count or predictions_rows_checksum(readback) != expected_checksum:
        raise RuntimeError(
            f"learning_outbox_drain_predictions_readback_mismatch:"
            f"actual_count={len(readback)}:expected_count={expected_row_count}"
        )

    # 5. Re-verify Learning active8_nav_execution readback when receipt was attached (Option A').
    learning_execution = None
    receipt = payload.get("nav_execution_receipt")
    if receipt is not None:
        from services.active8_nav_execution import read_execution

        learning_execution = read_execution(query=query, receipt=receipt)
        if learning_execution.get("readback_verified") is not True:
            raise RuntimeError("learning_outbox_drain_nav_execution_readback_failed")

    return {
        "status": "replayed",
        "prediction_date": prediction_date,
        "producer_run_id": producer_run_id,
        "row_count": len(readback),
        "rows_checksum": expected_checksum,
        "learning_execution_verified": learning_execution is not None,
    }


def drain_pending(
    *,
    client=None,
    learning_query: Callable | None = None,
    learning_writer: Callable | None = None,
    paper_query: Callable | None = None,
    kind: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Idempotently drain pending Learning outbox entries with readback verification.

    Entries that fail replay or readback remain pending and emit an advisory entry.
    For `predictions` entries, Paper `premarket_serving_predictions_v1` is consulted
    as the authoritative producer run / timestamp source so same-day retries are
    deterministically deduplicated regardless of replay order.
    """
    b = owner.bucket(client)
    pending = list_pending(client=client, kind=kind)
    if not pending:
        return {
            "status": "empty",
            "drained_count": 0,
            "failed_count": 0,
            "pending_count": 0,
            "drained": [],
            "failed": [],
            "advisories": [],
        }

    if learning_query is None or learning_writer is None:
        from services.d1_domain_client import D1DataDomain, client_for_domain

        learning_client = client_for_domain(D1DataDomain.LEARNING)
        learning_query = learning_query or learning_client.query
        learning_writer = learning_writer or learning_client.batch_execute

    if paper_query is None and any(item["kind"] == KIND_PREDICTIONS for item in pending):
        from services.d1_domain_client import D1DataDomain, client_for_domain

        paper_query = client_for_domain(D1DataDomain.PAPER).query

    drained: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    advisories: list[str] = []
    paper_authority_cache: dict[str, tuple[str, dict[int, str]]] = {}

    for item in pending:
        blob_key = item["blob_key"]
        entry_kind = item["kind"]
        try:
            envelope = _load_verified_entry(b, blob_key)
            payload = envelope["payload"]
            if entry_kind == KIND_ALLOCATION_CONTEXT_PROJECTION:
                detail = _replay_allocation_context_projection(
                    payload, query=learning_query, writer=learning_writer
                )
            elif entry_kind == KIND_DAILY_JOURNAL:
                detail = _replay_daily_journal(
                    payload, query=learning_query, writer=learning_writer
                )
            elif entry_kind == KIND_PREDICTIONS:
                assert paper_query is not None
                detail = _replay_predictions(
                    payload,
                    query=learning_query,
                    writer=learning_writer,
                    paper_query=paper_query,
                    paper_authority_cache=paper_authority_cache,
                    entry_run_id=envelope.get("run_id"),
                )
            else:
                raise RuntimeError(f"learning_outbox_unknown_kind:{entry_kind}")

            marker = {
                "schema_version": DRAINED_SCHEMA_VERSION,
                "blob_key": blob_key,
                "kind": entry_kind,
                "signal_date": envelope["signal_date"],
                "entry_id": envelope["entry_id"],
                "payload_checksum": envelope["payload_checksum"],
                "detail": detail,
                "drained_at": (now or datetime.now(timezone.utc)).isoformat(),
            }
            _write_immutable_verified(
                b.blob(_drained_blob_key(blob_key)),
                _canonical_json_bytes(marker),
                "application/json",
            )
            drained.append({"blob_key": blob_key, "kind": entry_kind, "signal_date": envelope["signal_date"], **detail})
        except Exception as exc:  # noqa: BLE001
            reason = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "[LearningOutbox] Drain failed for %s (%s %s): %s",
                blob_key,
                entry_kind,
                item["signal_date"],
                reason,
            )
            failed.append({
                "blob_key": blob_key,
                "kind": entry_kind,
                "signal_date": item["signal_date"],
                "error": reason[:300],
                "classification": classify_learning_write_error(exc),
            })
            advisories.append(f"learning_outbox:drain_failed:{entry_kind}:{item['signal_date']}:{type(exc).__name__}")

    status = "drained" if not failed else ("partial" if drained else "failed")
    return {
        "status": status,
        "drained_count": len(drained),
        "failed_count": len(failed),
        "pending_count": len(failed),
        "drained": drained,
        "failed": failed,
        "advisories": advisories,
    }


# ── Card #954 (P1 learning Batch 4): PG-native SQL & locks (additive; D1 unchanged) ──
#
# Shared writers across batches:
#   - `learning.paired_nav_daily_journal_v1`:
#       * ml-controller/services/learning_write_outbox.py (954-b4): `_replay_daily_journal`
#       * ml-controller/services/paired_nav_journal.py (954-ng / PR #935): chain append
#       * worker/src/lib/pairedNavJournalFrontier.ts (954-b3 / PR #937): FOR SHARE frontier guard
#     Lock sequence (READ COMMITTED — aligned byte-for-byte with PR #935 & PR #937):
#       1. LEARNING_OUTBOX_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#       2. LEARNING_OUTBOX_JOURNAL_ADVISORY_LOCK_PG_SQL (`learning:paired_nav_daily_journal:<pair_id>`)
#       3. LEARNING_OUTBOX_JOURNAL_ROW_LOCK_PG_SQL (`SELECT pair_id, session_date ... ORDER BY session_date ASC FOR UPDATE`)
#       4. REPLAY_DAILY_JOURNAL_INSERT_PG_SQL
#   - `learning.paired_nav_cold_views_v1` / `paired_nav_cold_objects_v1` / `paired_nav_frozen_manifests_v1`:
#       * ml-controller/services/learning_write_outbox.py (954-b4): `_replay_allocation_context_projection`
#       * ml-controller/services/paired_nav_journal.py (954-ng / PR #935)
#       * ml-controller/services/paired_nav_cold.py (954-ng / PR #935)
#       * ml-controller/services/paired_nav_orphan_archive.py (954-b3 / PR #937)
#     Aligned per `snapshot_id` via `LEARNING_OUTBOX_FROZEN_PARTS_ADVISORY_LOCK_PG_SQL`
#     (`learning:paired_nav_frozen_parts:<snapshot_id>`).
#   - `learning.predictions`:
#       * ml-controller/services/learning_write_outbox.py (954-b4): `_replay_predictions`
#       * worker/src/lib/retentionExactRows.ts (957-b2), worker/src/lib/retentionPredictionColdStats.ts (954-b3)
#     Aligned via `LEARNING_OUTBOX_PREDICTIONS_ADVISORY_LOCK_PG_SQL` (`retention_exact_delete:'learning':'predictions'`)
#     + `LEARNING_OUTBOX_PREDICTIONS_ROW_LOCK_PG_SQL` (`ORDER BY id ASC FOR UPDATE`).
#     Lock sequence for `_replay_predictions` — all in ONE transaction, locks before the first read:
#       1. LEARNING_OUTBOX_LOCK_TIMEOUT_PG_SQL
#       2. LEARNING_OUTBOX_PREDICTIONS_ADVISORY_LOCK_PG_SQL
#       3. LEARNING_OUTBOX_PREDICTIONS_ROW_LOCK_PG_SQL
#       4. REPLAY_PREDICTIONS_READ_EXISTING_PG_SQL / REPLAY_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL
#       5. stale + target DELETE, then INSERT_PREDICTION_EXPLICIT_TIMESTAMP_PG_SQL
#     ml-controller/services/recommendation_service.py (not yet migrated) deletes and re-inserts the
#     same prediction_date and must take the same two locks when its batch lands.

LEARNING_OUTBOX_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

LEARNING_OUTBOX_JOURNAL_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"
)

LEARNING_OUTBOX_JOURNAL_ROW_LOCK_PG_SQL = """
SELECT pair_id, session_date
  FROM learning.paired_nav_daily_journal_v1
 WHERE pair_id = $1
 ORDER BY session_date ASC
   FOR UPDATE
""".strip()

LEARNING_OUTBOX_FROZEN_PARTS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))"
)

LEARNING_OUTBOX_PREDICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"
)

LEARNING_OUTBOX_PREDICTIONS_ROW_LOCK_PG_SQL = """
SELECT id
  FROM learning.predictions
 WHERE prediction_date = $1
 ORDER BY id ASC
   FOR UPDATE
""".strip()

INSERT_PREDICTION_EXPLICIT_TIMESTAMP_PG_SQL = f"""
INSERT INTO learning.predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
""".strip()

REPLAY_COLD_VIEWS_INSERT_PG_SQL = """
INSERT INTO learning.paired_nav_cold_views_v1 (snapshot_id, part_no, payload_text)
VALUES ($1, $2, $3)
ON CONFLICT (snapshot_id, part_no) DO NOTHING
""".strip()

REPLAY_COLD_VIEWS_READBACK_PG_SQL = """
SELECT part_no, payload_text
  FROM learning.paired_nav_cold_views_v1
 WHERE snapshot_id = $1
 ORDER BY part_no ASC
""".strip()

REPLAY_COLD_OBJECTS_INSERT_PG_SQL = (
    "INSERT INTO learning.paired_nav_cold_objects_v1 "
    "(snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, "
    "view_kind, view_checksum, view_part_count, verified_at, retain_until) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
    "ON CONFLICT (snapshot_id) DO NOTHING"
)

REPLAY_COLD_OBJECTS_READBACK_PG_SQL = """
SELECT snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count,
       view_kind, view_checksum, view_part_count, verified_at, retain_until
  FROM learning.paired_nav_cold_objects_v1
 WHERE snapshot_id = $1
""".strip()

REPLAY_FROZEN_MANIFEST_INSERT_PG_SQL = (
    "INSERT INTO learning.paired_nav_frozen_manifests_v1 "
    "(snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, "
    "part_count, prospective, snapshot_kind, parent_snapshot_id) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) "
    "ON CONFLICT (snapshot_id) DO NOTHING"
)

REPLAY_FROZEN_MANIFEST_READBACK_PG_SQL = """
SELECT snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum,
       part_count, prospective, snapshot_kind, parent_snapshot_id
  FROM learning.paired_nav_frozen_manifests_v1
 WHERE snapshot_id = $1
""".strip()

REPLAY_DAILY_JOURNAL_INSERT_PG_SQL = """
INSERT INTO learning.paired_nav_daily_journal_v1 (
  pair_id, session_date, snapshot_id, previous_checksum, payload_json, payload_checksum
)
SELECT $1::text, $2::text, $3::text, $4::text, $5::text, $6::text
 WHERE NOT EXISTS (
   SELECT 1
     FROM learning.paired_nav_daily_journal_v1
    WHERE pair_id = $7 AND session_date > $8
 )
   AND COALESCE(
     (SELECT payload_checksum
        FROM learning.paired_nav_daily_journal_v1
       WHERE pair_id = $9 AND session_date < $10
       ORDER BY session_date DESC
       LIMIT 1),
     ''
   ) = $11
ON CONFLICT (pair_id, session_date) DO NOTHING
""".strip()

REPLAY_DAILY_JOURNAL_READBACK_PG_SQL = """
SELECT snapshot_id, payload_json, payload_checksum
  FROM learning.paired_nav_daily_journal_v1
 WHERE pair_id = $1
   AND session_date = $2
""".strip()

RESOLVE_PAPER_PREDICTIONS_AUTHORITY_PG_SQL = """
SELECT stock_id, producer_run_id, generated_at
  FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date = $1
   AND model_name = 'ensemble'
 ORDER BY stock_id ASC
""".strip()

REPLAY_PREDICTIONS_READ_EXISTING_PG_SQL = f"""
SELECT {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE},
       {COL_HORIZON}, {COL_DIRECTION_ACCURACY}, {COL_FORECAST_DATA}, {COL_ENTRY_PRICE},
       {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2}, {COL_TRADE_SIGNAL},
       {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
  FROM learning.predictions
 WHERE {COL_PREDICTION_DATE} = $1
 ORDER BY {COL_STOCK_ID} ASC, {COL_MODEL_NAME} ASC, {COL_GENERATED_AT} DESC NULLS LAST, id DESC
""".strip()

REPLAY_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL = f"""
SELECT DISTINCT {COL_STOCK_ID} AS stock_id
  FROM learning.predictions
 WHERE {COL_PREDICTION_DATE} = $1
 ORDER BY {COL_STOCK_ID} ASC
""".strip()


def build_replay_predictions_delete_stale_pg_sql(stock_id_count: int) -> str:
    if not isinstance(stock_id_count, int) or stock_id_count < 1:
        raise ValueError(f"learning_outbox_invalid_stale_stock_id_count:{stock_id_count}")
    placeholders = ", ".join(f"${i}" for i in range(2, stock_id_count + 2))
    return (
        f"DELETE FROM learning.predictions "
        f"WHERE {COL_PREDICTION_DATE} = $1 AND {COL_STOCK_ID} IN ({placeholders})"
    )


REPLAY_PREDICTIONS_DELETE_TARGET_PG_SQL = f"""
DELETE FROM learning.predictions
 WHERE {COL_STOCK_ID} = $1
   AND {COL_PREDICTION_DATE} = $2
""".strip()

REPLAY_PREDICTIONS_READBACK_PG_SQL = REPLAY_PREDICTIONS_READ_EXISTING_PG_SQL
