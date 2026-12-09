"""Verify A1 release-lookup index seek plan and result parity for Python cold history readers."""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

from services.retention_history import archived_predictions
from services.retention_learning_history import archived_learning_rows
from services.retention_market_history import archived_market_projection

REPO_ROOT = Path(__file__).resolve().parents[2]
OPS_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "ops.sql"
OPS_MIGRATIONS_DIR = REPO_ROOT / "worker" / "domain-migrations" / "ops"


def _load_ops_db() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(OPS_SCHEMA_PATH.read_text(encoding="utf-8-sig"))
    for mig in sorted(OPS_MIGRATIONS_DIR.glob("*.sql")):
        try:
            db.executescript(mig.read_text(encoding="utf-8-sig"))
        except sqlite3.OperationalError:
            pass
    return db


def _seed_ops(db: sqlite3.Connection) -> None:
    domains = [
        "retention_learning_lineage_v1_predictions",
        "retention_learning_lineage_v1_dataset_snapshots",
        "retention_canonical_market_hot_v1_stock_prices",
    ]
    for idx, domain in enumerate(domains):
        for i in range(4):
            art_id = f"art-{idx}-{i}"
            checksum = f"ck-{idx}-{i}"
            db.execute(
                """INSERT INTO run_artifacts(
                    artifact_id, retention_class, status, domain, business_date, producer_run_id,
                    r2_key, checksum, schema_version, row_count, byte_size, metadata_json,
                    checksum_verified_at, payload_deleted_at, created_at
                ) VALUES (?, 'ten_year_cold_archive', 'ready', ?, '2024-01-01', 'run-1', ?, ?,
                          'd1-retention-hot-window-drain-v1', 10, 512, ?, '2024-01-02', NULL, '2024-01-01 00:00:00')""",
                (
                    art_id,
                    domain,
                    f"r2/{art_id}.json",
                    checksum,
                    json.dumps(
                        {
                            "coverage_start": "2024-01-01",
                            "coverage_end": "2024-01-31",
                            "generated_coverage_start": "2024-01-01T00:00:00Z",
                            "generated_coverage_end": "2024-01-31T23:59:59Z",
                        }
                    ),
                ),
            )
            if i % 2 == 0:
                run_id = f"run-{idx}-{i}"
                db.execute(
                    "INSERT INTO data_retention_runs(run_id, policy_id, business_date, status) "
                    "VALUES (?, 'learning_lineage_v1', '2024-01-01', 'success')",
                    (run_id,),
                )
                db.execute(
                    """INSERT INTO data_retention_run_items(
                        run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows,
                        deleted_rows, archived_bytes, backlog_remaining, evidence_json, completed_at
                    ) VALUES (?, 'ds', 'success', 10, 10, 0, 10, 512, 0, ?, ?)""",
                    (run_id, json.dumps({"artifact_id": art_id, "checksum": checksum}), f"2024-02-0{i + 1} 00:00:00"),
                )


def test_python_retention_readers_seek_artifact_release_index():
    db = _load_ops_db()
    try:
        _seed_ops(db)
        captured: list[tuple[str, str, list]] = []

        def make_ops(reader_name: str):
            def _query_ops(sql: str, params=None):
                captured.append((reader_name, sql, list(params or [])))
                return []

            return _query_ops

        assert list(
            archived_predictions(
                "2024-01-01",
                "2024-01-31",
                query_ops=make_ops("retention_history"),
                query_hot=lambda *_a: [],
                download=lambda *_a: b"",
            )
        ) == []
        assert list(
            archived_learning_rows(
                "dataset_snapshots",
                "2024-01-01",
                "2024-01-31",
                query_ops=make_ops("retention_learning_history"),
                query_hot=lambda *_a: [],
                download=lambda *_a: b"",
            )
        ) == []
        assert list(
            archived_market_projection(
                "stock_prices",
                "SELECT * FROM stock_prices",
                [],
                "2024-01-01",
                "2024-01-31",
                query_ops=make_ops("retention_market_history"),
                query_hot=lambda *_a: [],
                download=lambda *_a: b"",
            )
        ) == []

        assert len(captured) == 3
        for reader_name, sql, params in captured:
            assert "=+a.artifact_id" in sql, f"{reader_name}: missing unary + on a.artifact_id"
            plan = [row["detail"] for row in db.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]
            joined = "\n".join(plan)
            assert re.search(
                r"SEARCH i USING INDEX idx_retention_item_artifact_release \(<expr>=\? AND status=\? AND deleted_rows=\?\)",
                joined,
            ), f"{reader_name} bad plan:\n{joined}"
            for line in plan:
                assert not re.match(r"^SCAN (run_artifacts|data_retention_run_items)\b", line), (
                    f"{reader_name} base-table scan: {line}"
                )

            old_sql = sql.replace("=+a.artifact_id", "=a.artifact_id")
            actual = [
                (r["artifact_id"], r["release_verified_at"])
                for r in db.execute(sql, params).fetchall()
            ]
            expected = [
                (r["artifact_id"], r["release_verified_at"])
                for r in db.execute(old_sql, params).fetchall()
            ]
            assert actual == expected, f"{reader_name} release_verified_at parity mismatch"
            assert any(v is not None for _, v in actual), f"{reader_name} should return verified rows"
            assert any(v is None for _, v in actual), f"{reader_name} should preserve unverified rows"
    finally:
        db.close()
