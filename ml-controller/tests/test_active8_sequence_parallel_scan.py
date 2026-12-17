"""Contract tests for bounded-parallel sequence manifest scanning (board#144)."""
from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from services import active8_prep_lifecycle as lifecycle
from services import training_session_calendar


class _TrackedBlob:
    def __init__(
        self,
        store: dict[str, bytes],
        name: str,
        *,
        delays: dict[str, float] | None = None,
        failing_reads: set[str] | None = None,
        tracker: dict[str, Any] | None = None,
    ):
        self.store = store
        self.name = name
        self._delays = delays or {}
        self._failing_reads = failing_reads or set()
        self._tracker = tracker

    def exists(self) -> bool:
        return self.name in self.store

    def download_as_bytes(self) -> bytes:
        return self.store[self.name]

    def download_as_text(self) -> str:
        tracker = self._tracker
        if tracker is not None:
            with tracker["lock"]:
                tracker["reads"].append(self.name)
                tracker["active"] += 1
                if tracker["active"] > tracker["peak"]:
                    tracker["peak"] = tracker["active"]
        try:
            delay = self._delays.get(self.name, 0.0)
            if delay > 0:
                time.sleep(delay)
            if self.name in self._failing_reads:
                raise RuntimeError(f"simulated download failure for {self.name}")
            return self.store[self.name].decode("utf-8")
        finally:
            if tracker is not None:
                with tracker["lock"]:
                    tracker["active"] -= 1


class _TrackedBucket:
    name = "test-bucket"

    def __init__(
        self,
        store: dict[str, bytes],
        *,
        delays: dict[str, float] | None = None,
        failing_reads: set[str] | None = None,
    ):
        self.store = store
        self.delays = delays or {}
        self.failing_reads = failing_reads or set()
        self.tracker: dict[str, Any] = {
            "lock": threading.Lock(),
            "active": 0,
            "peak": 0,
            "reads": [],
        }

    def blob(self, name: str) -> _TrackedBlob:
        return _TrackedBlob(
            self.store,
            name,
            delays=self.delays,
            failing_reads=self.failing_reads,
            tracker=self.tracker,
        )

    def list_blobs(self, prefix: str) -> list[_TrackedBlob]:
        return [
            self.blob(name)
            for name in sorted(self.store)
            if name.startswith(prefix)
        ]


def _seal_manifest(
    store: dict[str, bytes],
    run_id: str,
    *,
    date_max: str,
    created_at: str,
    sessions: int = 1600,
    date_min: str = "2020-05-04",
    prefix: str | None = None,
    bom: bool = False,
) -> tuple[str, dict[str, Any], bytes]:
    full_prefix = prefix or f"{lifecycle.SEQUENCE_PREFIX}{run_id}"
    batch_path = f"{full_prefix}/prep/batch_0.npz"
    raw_batch = f"batch-{run_id}".encode("utf-8")
    store[batch_path] = raw_batch
    price_root = f"finlab/v4/backfill/{run_id}/raw/daily_price_full_vintage"
    store[f"{price_root}/manifest.json"] = json.dumps(
        {"start": date_min, "end": date_max, "sessions": sessions}
    ).encode("utf-8")
    manifest: dict[str, Any] = {
        "schema_version": "finlab-long-history-sequence-prep-v2",
        "status": "ready",
        "created_at": created_at,
        "contract": "sequence_records_v3",
        "output_gcs_prefix": full_prefix,
        "batch_count": 1,
        "batch_rows": [100],
        "summary": {"date_min": date_min, "date_max": date_max},
        "lane_reports": [
            {
                "lane": "daily_price",
                "source_rows": sessions,
                "source_uri": {
                    "capture_id": run_id,
                    "close": f"gs://test-bucket/{price_root}/adj_close.parquet",
                },
            }
        ],
        "output_checksums": {batch_path: hashlib.sha256(raw_batch).hexdigest()},
    }
    manifest["manifest_checksum"] = lifecycle._manifest_checksum(manifest)
    encoded = (("\ufeff" if bom else "") + json.dumps(manifest)).encode("utf-8")
    store[f"{full_prefix}/prep/sequence_manifest.json"] = encoded
    return full_prefix, manifest, encoded


def _patch_calendar(monkeypatch: pytest.MonkeyPatch) -> None:
    def _verify(bucket: Any, *, price_capture: dict[str, Any]) -> dict[str, Any]:
        meta = json.loads(bucket.blob(price_capture["capture_manifest_path"]).download_as_bytes())
        return {
            "start": meta["start"],
            "end": meta["end"],
            "sessions": meta["sessions"],
            "calendar_sha256": "c" * 64,
        }

    monkeypatch.setattr(training_session_calendar, "verify_training_calendar", _verify)


def _patch_registry(monkeypatch: pytest.MonkeyPatch, registry: dict[str, Any]) -> None:
    original_read_text = Path.read_text

    def _read_text(self: Path, *args: Any, **kwargs: Any) -> str:
        if self.name == "active8_sequence_sources.json":
            return json.dumps(registry)
        return original_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", _read_text)


def _build_parity_fixture() -> tuple[dict[str, bytes], dict[str, float], set[str], dict[str, Any]]:
    store: dict[str, bytes] = {}
    delays: dict[str, float] = {}
    failing: set[str] = set()

    # Two identical (date_max, created_at) daily candidates to exercise stable-sort tie-breaking.
    # Make tie-a slower than tie-b so tie-b finishes first under parallel execution.
    tie_a, _, _ = _seal_manifest(
        store,
        "finlab-v4-daily-20261030-tie-a",
        date_max="2026-10-30",
        created_at="2026-10-30T14:00:00+00:00",
        sessions=1600,
        bom=True,
    )
    _seal_manifest(
        store,
        "finlab-v4-daily-20261030-tie-b",
        date_max="2026-10-30",
        created_at="2026-10-30T14:00:00+00:00",
        sessions=1600,
    )
    delays[f"{tie_a}/prep/sequence_manifest.json"] = 0.03

    # Older valid daily candidate.
    _seal_manifest(
        store,
        "finlab-v4-daily-20261029-older",
        date_max="2026-10-29",
        created_at="2026-10-29T14:00:00+00:00",
        sessions=1900,
    )

    # Future date_max > cutoff (must be skipped).
    _seal_manifest(
        store,
        "finlab-v4-daily-20261102-future",
        date_max="2026-11-02",
        created_at="2026-11-02T14:00:00+00:00",
        sessions=1600,
    )

    # Corrupt JSON candidate + non-dict JSON candidate.
    store[f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-bad-json/prep/sequence_manifest.json"] = b"{broken"
    store[f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-list-json/prep/sequence_manifest.json"] = b"[1,2,3]"

    # Candidate whose download_as_text raises an exception.
    err_path = f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-io-err/prep/sequence_manifest.json"
    store[err_path] = b"{}"
    failing.add(err_path)

    # Training runs: skipped (never downloaded) by _latest_immutable_sequence,
    # included by _r33_sequence_selection (with stable-sort tie-breaking as well).
    r33_tie_a, _, _ = _seal_manifest(
        store,
        "finlab-v4-3y-r33full-20261030-a",
        date_max="2026-10-30",
        created_at="2026-10-30T20:00:00+00:00",
        sessions=1600,
    )
    _seal_manifest(
        store,
        "finlab-v4-3y-r33full-20261030-b",
        date_max="2026-10-30",
        created_at="2026-10-30T20:00:00+00:00",
        sessions=1600,
    )
    delays[f"{r33_tie_a}/prep/sequence_manifest.json"] = 0.03

    # Registered source (used in R33 test when cutoff matches).
    reg_prefix, _, reg_raw = _seal_manifest(
        store,
        "registered-r33-20261030",
        date_max="2026-10-30",
        created_at="2026-10-30T10:00:00+00:00",
        sessions=1650,
        prefix="formal-monthly-r33-registered",
    )
    registry = {
        "2026-10-30": {
            "prefix": reg_prefix,
            "manifest_sha256": hashlib.sha256(reg_raw).hexdigest(),
            "capture_id": "registered-r33-20261030",
        }
    }
    return store, delays, failing, registry


def test_latest_immutable_sequence_parallel_matches_sequential_exactly(monkeypatch, caplog):
    store, delays, failing, _ = _build_parity_fixture()
    _patch_registry(monkeypatch, {})
    results: dict[int, tuple[str, dict[str, Any]]] = {}
    reads_by_workers: dict[int, list[str]] = {}

    for workers in (1, 8):
        monkeypatch.setattr(lifecycle, "SEQUENCE_MANIFEST_READ_WORKERS", workers)
        bucket = _TrackedBucket(store, delays=delays, failing_reads=failing)
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=lifecycle.logger.name):
            results[workers] = lifecycle._latest_immutable_sequence(bucket, "2026-10-31")
        reads_by_workers[workers] = list(bucket.tracker["reads"])
        assert any(
            f"[active8_prep] sequence manifests scanned=7 skipped_training=2 candidates=3 workers={workers} seconds="
            in rec.getMessage()
            for rec in caplog.records
        )

    assert results[8] == results[1]
    # Stable sort must pick tie-a over tie-b even though tie-a completed later.
    assert results[8][0].endswith("finlab-v4-daily-20261030-tie-a")
    # Training manifests must never be downloaded in non-R33 mode.
    for workers in (1, 8):
        assert not [path for path in reads_by_workers[workers] if "-3y-" in path]


@pytest.mark.parametrize("cutoff,with_registered", [("2026-10-31", False), ("2026-10-30", True)])
def test_r33_sequence_selection_parallel_matches_sequential_byte_for_byte(
    monkeypatch, caplog, cutoff, with_registered
):
    store, delays, failing, registry = _build_parity_fixture()
    _patch_calendar(monkeypatch)
    _patch_registry(monkeypatch, registry if with_registered else {})
    results: dict[int, tuple[str, dict[str, Any], dict[str, Any]]] = {}

    for workers in (1, 8):
        monkeypatch.setattr(lifecycle, "SEQUENCE_MANIFEST_READ_WORKERS", workers)
        bucket = _TrackedBucket(store, delays=delays, failing_reads=failing)
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=lifecycle.logger.name):
            results[workers] = lifecycle._r33_sequence_selection(bucket, cutoff)
        expected_candidates = 6 if with_registered else 5
        assert any(
            f"[active8_prep] r33 sequence manifests scanned=9 skipped_training=0 "
            f"candidates={expected_candidates} workers={workers} seconds=" in rec.getMessage()
            for rec in caplog.records
        )

    assert results[8] == results[1]
    assert json.dumps(results[8][2], sort_keys=True) == json.dumps(results[1][2], sort_keys=True)
    if with_registered:
        assert results[8][0] == "formal-monthly-r33-registered"
    else:
        # Stable sort picks tie-a over tie-b despite tie-a finishing later.
        assert results[8][0].endswith("finlab-v4-3y-r33full-20261030-a")


@pytest.mark.parametrize("mode", ["daily", "r33"])
def test_bounded_concurrency_is_parallel_and_never_exceeds_worker_limit(monkeypatch, mode):
    _patch_calendar(monkeypatch)
    _patch_registry(monkeypatch, {})
    store: dict[str, bytes] = {}
    delays: dict[str, float] = {}
    for idx in range(30):
        prefix, _, _ = _seal_manifest(
            store,
            f"finlab-v4-daily-20261030-{idx:02d}",
            date_max="2026-10-30",
            created_at=f"2026-10-30T14:00:{idx:02d}+00:00",
            sessions=1600,
        )
        delays[f"{prefix}/prep/sequence_manifest.json"] = 0.01

    assert lifecycle.SEQUENCE_MANIFEST_READ_WORKERS == 8
    bucket = _TrackedBucket(store, delays=delays)
    if mode == "daily":
        selected_prefix, _ = lifecycle._latest_immutable_sequence(bucket, "2026-10-31")
    else:
        selected_prefix, _, _ = lifecycle._r33_sequence_selection(bucket, "2026-10-31")

    assert selected_prefix.endswith("finlab-v4-daily-20261030-29")
    assert 1 < bucket.tracker["peak"] <= lifecycle.SEQUENCE_MANIFEST_READ_WORKERS

    # Sanity bound when workers=1: concurrency must stay strictly sequential.
    monkeypatch.setattr(lifecycle, "SEQUENCE_MANIFEST_READ_WORKERS", 1)
    seq_bucket = _TrackedBucket(store, delays=delays)
    if mode == "daily":
        lifecycle._latest_immutable_sequence(seq_bucket, "2026-10-31")
    else:
        lifecycle._r33_sequence_selection(seq_bucket, "2026-10-31")
    assert seq_bucket.tracker["peak"] == 1


def test_all_broken_candidates_raise_identical_pending_errors(monkeypatch):
    _patch_calendar(monkeypatch)
    _patch_registry(monkeypatch, {})

    # Case 1: all manifests corrupt or failing download -> immutable_sequence_v3_missing
    broken_store: dict[str, bytes] = {
        f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-a/prep/sequence_manifest.json": b"not-json",
        f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-b/prep/sequence_manifest.json": b"{}",
    }
    failing = {f"{lifecycle.SEQUENCE_PREFIX}finlab-v4-daily-20261030-b/prep/sequence_manifest.json"}

    daily_errors: dict[int, tuple[str, dict[str, Any]]] = {}
    r33_missing_errors: dict[int, tuple[str, dict[str, Any]]] = {}
    for workers in (1, 8):
        monkeypatch.setattr(lifecycle, "SEQUENCE_MANIFEST_READ_WORKERS", workers)
        with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc_daily:
            lifecycle._latest_immutable_sequence(
                _TrackedBucket(broken_store, failing_reads=failing), "2026-10-31"
            )
        daily_errors[workers] = (exc_daily.value.reason, exc_daily.value.evidence)

        with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc_r33:
            lifecycle._r33_sequence_selection(
                _TrackedBucket(broken_store, failing_reads=failing), "2026-10-31"
            )
        r33_missing_errors[workers] = (exc_r33.value.reason, exc_r33.value.evidence)

    assert daily_errors[8] == daily_errors[1]
    assert daily_errors[8][0] == "immutable_sequence_v3_missing"
    assert r33_missing_errors[8] == r33_missing_errors[1]
    assert r33_missing_errors[8][0] == "immutable_sequence_v3_missing"

    # Case 2: R33 has valid manifests at freshest date_max, but all have insufficient sessions
    # (mixed with corrupt/erroring manifests) -> r33_sequence_history_insufficient with identical evidence.
    short_store = dict(broken_store)
    _seal_manifest(
        short_store,
        "finlab-v4-daily-20261030-short-1",
        date_max="2026-10-30",
        created_at="2026-10-30T12:00:00+00:00",
        sessions=729,
    )
    _seal_manifest(
        short_store,
        "finlab-v4-3y-20261030-short-2",
        date_max="2026-10-30",
        created_at="2026-10-30T13:00:00+00:00",
        sessions=1500,
    )
    r33_short_errors: dict[int, tuple[str, str]] = {}
    for workers in (1, 8):
        monkeypatch.setattr(lifecycle, "SEQUENCE_MANIFEST_READ_WORKERS", workers)
        with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc_short:
            lifecycle._r33_sequence_selection(
                _TrackedBucket(short_store, failing_reads=failing), "2026-10-31"
            )
        r33_short_errors[workers] = (
            exc_short.value.reason,
            json.dumps(exc_short.value.evidence, sort_keys=True),
        )

    assert r33_short_errors[8] == r33_short_errors[1]
    assert r33_short_errors[8][0] == "r33_sequence_history_insufficient"
