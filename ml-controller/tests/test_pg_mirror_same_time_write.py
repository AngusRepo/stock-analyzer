"""Card #952 (SPEC 12/25): Unit & CI Ratchet tests for same-time RETURNING row_image dual-write.

Runs cleanly in standard CI without an external PostgreSQL server.
Live PostgreSQL 16.16 row-for-row parity tests live in
`scripts/cloudsql/tests/test_pg_mirror_same_time_write_live.py`.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_SCRIPTS_DIR = REPO_ROOT / "scripts" / "cloudsql"
for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import check_learning_same_time_write as same_time_check  # noqa: E402
from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import catchup as pg_catchup  # noqa: E402
from pg_mirror import hook as pg_hook  # noqa: E402
from services.row_image_sql import RowImageSql, mark_row_image_sql  # noqa: E402


def _make_sqlite_learning_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    sql = (REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8-sig")
    conn.executescript(sql)
    return conn


def _make_sqlite_d1_module(conn: sqlite3.Connection, recorded_sqls: list[str]) -> SimpleNamespace:
    """Simulated d1_client module backed by real in-memory SQLite."""

    def _exec_one(sql: str, params: list[Any], *, raw_format: bool) -> dict[str, Any]:
        recorded_sqls.append(str(sql))
        cur = conn.execute(str(sql), list(params or []))
        if cur.description is not None:
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            changes = int(conn.execute("SELECT changes()").fetchone()[0])
            if raw_format:
                return {
                    "success": True,
                    "results": {"columns": cols, "rows": [list(r) for r in rows]},
                    "meta": {"changes": changes, "last_row_id": cur.lastrowid or 0},
                }
            return {
                "success": True,
                "results": [dict(zip(cols, r)) for r in rows],
                "meta": {"changes": changes, "last_row_id": cur.lastrowid or 0},
            }
        changes = int(cur.rowcount if cur.rowcount >= 0 else 0)
        return {
            "success": True,
            "results": {"columns": [], "rows": []} if raw_format else [],
            "meta": {"changes": changes, "last_row_id": cur.lastrowid or 0},
        }

    def _post(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        item = _exec_one(body["sql"], body.get("params") or [], raw_format=False)
        conn.commit()
        return {"success": True, "result": [item]}

    def _post_raw(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        results = [_exec_one(s["sql"], s.get("params") or [], raw_format=True) for s in body["batch"]]
        conn.commit()
        return {"success": True, "result": results}

    return SimpleNamespace(
        CF_D1_DB_ID="learning-db-test",
        _post=_post,
        _post_raw=_post_raw,
    )


def test_ci_ratchet_passes_with_zero_unclassified() -> None:
    report = same_time_check.run_check(REPO_ROOT)
    assert report["ok"] is True, f"CI ratchet failed: {report['errors']}"
    summary = report["summary"]
    assert summary["static_untranslatable_formal_row_image"] == 7
    assert summary["dynamic_formal_row_image"] == 6
    assert summary["total_formal_row_image"] == 13
    assert summary["unclassified_total"] == 0


def test_ci_ratchet_turns_red_when_any_of_13_row_image_markers_is_removed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC 12/25 驗收 #3: removing ANY statement's row_image marker MUST turn CI RED."""
    doc = json.loads(same_time_check.DEFAULT_DISPOSITIONS_PATH.read_text(encoding="utf-8"))
    targets: list[tuple[str, str]] = []
    for entry in doc["static_untranslatable_formal_row_image"]:
        targets.append((entry["marker_files"][0], entry["table"]))
    for entry in doc["dynamic_sql_dispositions"]:
        if entry["conclusion"] == "row_image":
            targets.append((entry["marker_files"][0], entry["tables"][0]))
    assert len(targets) == 13

    real_checker = same_time_check._has_row_image_marker_for_table
    for broken_file, broken_table in targets:
        def _patched_checker(repo_root: Path, rel_file: str, table: str, **kw: Any) -> bool:
            if rel_file == broken_file and table == broken_table:
                return False
            return real_checker(repo_root, rel_file, table, **kw)

        monkeypatch.setattr(same_time_check, "_has_row_image_marker_for_table", _patched_checker)
        report = same_time_check.run_check(REPO_ROOT)
        assert report["ok"] is False, (
            f"CI ratchet MUST turn RED when marker is removed from {broken_file} ({broken_table})"
        )


def test_python_hook_dual_write_off_sends_byte_identical_sql_to_d1() -> None:
    """SPEC 12/25 #2: when dual-write is OFF, D1 receives exact original SQL with zero RETURNING."""
    conn = _make_sqlite_learning_db()
    recorded_sqls: list[str] = []
    d1_mod = _make_sqlite_d1_module(conn, recorded_sqls)
    flushes: list[dict[str, Any]] = []

    res = pg_hook.install(
        source="controller:ml-controller",
        d1_module=d1_mod,
        routing_provider=lambda: {"mode": "d1_only"},
        env={"CF_D1_LEARNING_DB_ID": "learning-db-test"},
    )
    assert res.installed is True
    try:
        raw_delete = (
            "DELETE FROM parameter_candidate_evidence "
            "WHERE candidate_id = ? AND evidence_type = ? "
            "AND json_extract(evidence_json, '$.validation_run_id') = ?"
        )
        marked = mark_row_image_sql(
            raw_delete,
            op="delete",
            table="parameter_candidate_evidence",
            pk=("id",),
        )
        assert isinstance(marked, str)
        assert marked == raw_delete
        assert json.dumps({"sql": marked}) == json.dumps({"sql": raw_delete})

        d1_mod._post_raw(
            {"batch": [{"sql": marked, "params": ["cand-1", "candidate_specific_validation", "run-1"]}]},
            database_id="learning-db-test",
        )
        assert recorded_sqls == [raw_delete], "dual-write OFF must send byte-for-byte original SQL"
        assert "RETURNING" not in recorded_sqls[0]
        assert flushes == []
    finally:
        pg_hook.uninstall(d1_mod)
        conn.close()


def test_python_hook_dual_write_on_captures_row_image_and_preserves_caller_meta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC 12/25 #2, #3, #6: dual-write ON appends RETURNING, captures row_image in batch order,
    and restores caller meta.changes + empty results."""
    conn = _make_sqlite_learning_db()
    conn.execute(
        "INSERT INTO parameter_candidate_evidence (id, candidate_id, evidence_type, decision, evidence_json) "
        "VALUES (101, 'cand-1', 'candidate_specific_validation', 'PASS', '{\"validation_run_id\":\"vr-1\",\"label\":\"測試\"}')"
    )
    conn.execute(
        "INSERT INTO parameter_candidate_evidence (id, candidate_id, evidence_type, decision, evidence_json) "
        "VALUES (102, 'cand-1', 'candidate_specific_validation', 'PASS', '{\"validation_run_id\":\"vr-2\"}')"
    )
    conn.commit()

    recorded_sqls: list[str] = []
    d1_mod = _make_sqlite_d1_module(conn, recorded_sqls)
    captured_flushes: list[dict[str, Any]] = []

    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (captured_flushes.append(payload), pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"]))[1],
    )

    res = pg_hook.install(
        source="controller:ml-controller",
        d1_module=d1_mod,
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        env={"CF_D1_LEARNING_DB_ID": "learning-db-test"},
    )
    assert res.installed is True
    try:
        from routers import config_pool

        class _FakeLearningClient:
            def atomic_batch_execute(self, statements: list[tuple[str, list[Any]]], timeout: float = 30.0) -> dict[str, Any]:
                data = d1_mod._post_raw(
                    {"batch": [{"sql": sql, "params": params} for sql, params in statements]},
                    timeout=timeout,
                    database_id="learning-db-test",
                )
                items = data["result"]
                # Verify caller sees empty sanitized results + exact meta.changes == 1 on DELETE
                assert items[0]["results"] == {"columns": [], "rows": []}
                assert items[0]["meta"]["changes"] == 1
                return {
                    "total": len(statements),
                    "success_count": len(items),
                    "error_count": 0,
                    "changes_total": sum(int((it.get("meta") or {}).get("changes") or 0) for it in items),
                    "atomic": True,
                }

        monkeypatch.setattr(config_pool, "LEARNING_D1_CLIENT", _FakeLearningClient())
        packet_id = asyncio.run(
            config_pool._persist_parameter_candidate_evidence(
                "cand-1",
                {"note": "繁體中文證據"},
                "PASS",
                source="unit_test",
                validation_run_id="vr-1",
            )
        )
        assert packet_id and packet_id.startswith("promotion_packet:cand-1:")

        # Only statement 0 got RETURNING "id"; statements 1..4 remained untouched!
        assert len(recorded_sqls) == 5
        assert recorded_sqls[0].endswith('RETURNING "id"')
        assert all("RETURNING" not in s for s in recorded_sqls[1:])

        assert len(captured_flushes) == 1
        entries = captured_flushes[0]["entries"]
        assert len(entries) == 5
        assert entries[0]["type"] == "row_image"
        assert entries[0]["op"] == "delete"
        assert entries[0]["table"] == "parameter_candidate_evidence"
        assert entries[0]["pk"] == ["id"]
        assert entries[0]["rows"] == [{"id": 101}]
        assert entries[0]["d1_meta"]["changes"] == 1
        # Statements 2..5 stay ordered normal SQL entries in the SAME flush!
        assert [e.get("type") for e in entries[1:]] == [None, None, None, None]
        assert "parameter_candidate_registry" in entries[1]["sql"]
        assert "parameter_candidate_evidence" in entries[2]["sql"]
    finally:
        pg_hook.uninstall(d1_mod)
        conn.close()


def test_oof_hot_archive_row_image_hook_and_dual_write_off() -> None:
    """Dynamic +6: oof_hot_archive._delete_hot_rows uses mark_row_image_sql and preserves changes loop."""
    from services import oof_hot_archive

    conn = _make_sqlite_learning_db()
    for i in range(3):
        conn.execute(
            "INSERT INTO l4_oof_predictions "
            "(cohort_id, fold_id, prediction_date, symbol, market_segment, expected_return, "
            " prediction_json, trained_until, model_version, eligible_for_efficacy) "
            "VALUES ('c1', 'f1', ?, '2330', 'TWSE', 0.05, '{}', '2026-11-30', 'v1', 1)",
            [f"2026-12-0{i+1}"],
        )
    conn.commit()
    recorded: list[str] = []
    d1_mod = _make_sqlite_d1_module(conn, recorded)

    def _exec(sql: str, params: list[Any], timeout: float = 60.0) -> dict[str, Any]:
        data = d1_mod._post({"sql": sql, "params": params}, timeout=timeout, database_id="learning-db-test")
        it = data["result"][0]
        return {"success": True, "meta": it["meta"], "results": it["results"]}

    def _query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
        cur = conn.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    # Dual-write OFF -> zero RETURNING
    pg_hook.install(
        source="controller:oof",
        d1_module=d1_mod,
        routing_provider=lambda: {"mode": "d1_only"},
        env={"CF_D1_LEARNING_DB_ID": "learning-db-test"},
    )
    try:
        deleted = oof_hot_archive._delete_hot_rows(
            cohort_id="c1",
            table="l4_oof_predictions",
            execute_fn=_exec,
            query_fn=_query,
            chunk_size=2,
        )
        assert deleted == 3
        assert all("RETURNING" not in s for s in recorded)
    finally:
        pg_hook.uninstall(d1_mod)
        conn.close()


def test_row_image_payload_validation_and_2mib_split_and_catchup_window() -> None:
    # 1. Payload validation rejects bad ops, pg_ prefix, missing columns
    bad_payloads = [
        {"flush_id": "f1", "source": "w", "entries": [{"type": "row_image", "op": "truncate", "table": "strategy_decision_log", "pk": ["decision_id"], "columns": [], "rows": []}]},
        {"flush_id": "f1", "source": "w", "entries": [{"type": "row_image", "op": "delete", "table": "pg_class", "pk": ["id"], "columns": [], "rows": []}]},
        {"flush_id": "f1", "source": "w", "entries": [{"type": "row_image", "op": "update", "table": "strategy_decision_log", "pk": ["decision_id"], "columns": [], "rows": []}]},
        {"flush_id": "f1", "source": "w", "entries": [{"type": "row_image", "op": "delete", "table": "parameter_candidate_evidence", "pk": ["id"], "columns": ["decision"], "rows": []}]},
    ]
    for bp in bad_payloads:
        ok, err = pg_apply._validate_flush_payload(bp)
        assert ok is False and err == "invalid_payload"

    # 2. _split_row_image_entries splits multi-row & isolates oversized single row
    spec = pg_hook.RowImageSpec(op="update", table="strategy_decision_log", pk=("decision_id",), columns=("evidence_json",))
    rows = [{"decision_id": f"d{i}", "evidence_json": "a" * 600} for i in range(6)]
    entries, oversized = pg_hook._split_row_image_entries(spec=spec, rows=rows, seq_start=1, group="g0", max_batch_bytes=1600)
    assert len(entries) >= 3
    assert oversized == []
    assert [r["decision_id"] for e in entries for r in e["rows"]] == [f"d{i}" for i in range(6)]

    entries2, oversized2 = pg_hook._split_row_image_entries(
        spec=spec,
        rows=[{"decision_id": "huge", "evidence_json": "x" * 2000}],
        seq_start=1,
        group="g0",
        max_batch_bytes=1024,
    )
    assert entries2 == []
    assert oversized2 == ["strategy_decision_log"]

    # 3. catchup._is_payload_safe_in_window fails closed on off-window row_image entries!
    from datetime import datetime, timezone

    catalog = {
        "strategy_decision_log": SimpleNamespace(
            table="strategy_decision_log",
            catchup_class="full",
            scale_tier="large_ge_20k",
            keyrange_column="date",
            keyrange_mode="date_lookback",
            keyrange_window_days=45,
            off_window_mutable=True,
            pk_columns=("decision_id",),
            unique_key_sets=(),
        )
    }
    now_utc = datetime(2026, 12, 25, 0, 0, tzinfo=timezone.utc)
    stale_payload = {
        "entries": [
            {
                "type": "row_image",
                "op": "update",
                "table": "strategy_decision_log",
                "pk": ["decision_id"],
                "columns": ["evaluable"],
                "rows": [{"decision_id": "d1", "date": "2025-01-01", "evaluable": 1}],
            }
        ]
    }
    assert pg_catchup._payload_is_window_safe(
        stale_payload, tables=("strategy_decision_log",), catalog=catalog, now_utc=now_utc
    ) is False

    # Missing date column in partial UPDATE row_image MUST also fail closed (never assume safe!)
    missing_date_payload = {
        "entries": [
            {
                "type": "row_image",
                "op": "update",
                "table": "strategy_decision_log",
                "pk": ["decision_id"],
                "columns": ["evaluable"],
                "rows": [{"decision_id": "d1", "evaluable": 1}],
            }
        ]
    }
    assert pg_catchup._payload_is_window_safe(
        missing_date_payload, tables=("strategy_decision_log",), catalog=catalog, now_utc=now_utc
    ) is False
