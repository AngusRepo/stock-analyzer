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
    assert summary["verified_call_sites"] == 16
    assert summary["unclassified_total"] == 0


def test_ci_ratchet_turns_red_when_any_of_16_call_site_markers_is_actually_removed(
    tmp_path: Path,
) -> None:
    """SPEC 12/25 驗收 #3 / CR r1 F5: ACTUALLY remove each of the 16 call-site markers
    one by one in a real temporary repo copy (ZERO monkeypatching!) and verify the real
    `check_learning_same_time_write.run_check(tmp_root)` turns RED for ALL 16 / 16 sites!"""
    import os
    import re
    import shutil

    doc = json.loads(same_time_check.DEFAULT_DISPOSITIONS_PATH.read_text(encoding="utf-8"))
    site_files: list[str] = []
    for entry in doc["static_untranslatable_formal_row_image"]:
        for s in entry["marker_sites"]:
            if s["file"] not in site_files:
                site_files.append(s["file"])
    for entry in doc["dynamic_sql_dispositions"]:
        if entry["conclusion"] == "row_image":
            for s in entry["marker_sites"]:
                if s["file"] not in site_files:
                    site_files.append(s["file"])

    # Build a lightweight temp repo root sharing read-only dirs via symlinks except the
    # mutable parent directories of our 10 marker source files.
    tmp_root = tmp_path / "repo"
    tmp_root.mkdir()
    mutable_top_dirs = {Path(rel).parts[0] for rel in site_files}
    for child in REPO_ROOT.iterdir():
        if child.name == ".git":
            continue
        dst = tmp_root / child.name
        if child.name not in mutable_top_dirs:
            os.symlink(child, dst)
        else:
            dst.mkdir()
            for sub in child.iterdir():
                sub_dst = dst / sub.name
                sub_rel_prefix = f"{child.name}/{sub.name}/"
                if any(rel.startswith(sub_rel_prefix) for rel in site_files):
                    sub_dst.mkdir()
                    for sub2 in sub.iterdir():
                        sub2_dst = sub_dst / sub2.name
                        sub2_rel_prefix = f"{child.name}/{sub.name}/{sub2.name}/"
                        if any(rel.startswith(sub2_rel_prefix) for rel in site_files):
                            sub2_dst.mkdir()
                            for leaf in sub2.iterdir():
                                leaf_rel = f"{child.name}/{sub.name}/{sub2.name}/{leaf.name}"
                                if leaf_rel in site_files:
                                    shutil.copy2(leaf, sub2_dst / leaf.name)
                                else:
                                    os.symlink(leaf, sub2_dst / leaf.name)
                        else:
                            leaf_rel = f"{child.name}/{sub.name}/{sub2.name}"
                            if leaf_rel in site_files:
                                shutil.copy2(sub2, sub2_dst)
                            else:
                                os.symlink(sub2, sub2_dst)
                else:
                    os.symlink(sub, sub_dst)

    # Confirm baseline temp repo passes 100%
    base_report = same_time_check.run_check(tmp_root)
    assert base_report["ok"] is True, f"Baseline temp repo should pass: {base_report['errors']}"
    assert base_report["summary"]["verified_call_sites"] == 16

    # Enumerate ALL 16 real call-site marker occurrences across the 10 files
    call_occurrences: list[tuple[str, int, int, str]] = []
    for rel in site_files:
        text = (tmp_root / rel).read_text(encoding="utf-8")
        token = "mark_row_image_sql(" if rel.endswith(".py") else "markRowImageStatement("
        for m in re.finditer(re.escape(token), text):
            line_start = text.rfind("\n", 0, m.start()) + 1
            line_text = text[line_start : text.find("\n", m.start())]
            if line_text.lstrip().startswith(("import ", "export function", "def ", "//", "#")):
                continue
            line_no = text.count("\n", 0, m.start()) + 1
            call_occurrences.append((rel, m.start(), m.end(), f"{rel}:{line_no}"))

    assert len(call_occurrences) == 16, (
        f"Expected exactly 16 concrete call-site markers across 10 files, found {len(call_occurrences)}: "
        f"{[x[3] for x in call_occurrences]}"
    )

    # Actually strip EACH of the 16 call-site markers one by one and verify run_check turns RED!
    for rel, start, end, label in call_occurrences:
        fp = tmp_root / rel
        original = fp.read_text(encoding="utf-8")
        try:
            mutated = original[:start] + "/*marker_removed*/(" + original[end:]
            fp.write_text(mutated, encoding="utf-8")
            rep = same_time_check.run_check(tmp_root)
            assert rep["ok"] is False, (
                f"CR r1 F5 FAIL: removing marker at {label} MUST turn CI ratchet RED!"
            )
        finally:
            fp.write_text(original, encoding="utf-8")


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

    # 4. CR r1 F2: conflict_keys allowed on insert, rejected on update/delete or unsafe ident
    ok_ck, err_ck = pg_apply._validate_flush_payload(
        {
            "flush_id": "f-ck-ok",
            "source": "w",
            "entries": [
                {
                    "type": "row_image",
                    "op": "insert",
                    "table": "strategy_decision_log",
                    "pk": ["decision_id"],
                    "conflict_keys": ["date", "symbol", "strategy_id", "strategy_version"],
                    "columns": ["decision_id", "date", "symbol", "strategy_id", "strategy_version"],
                    "rows": [],
                }
            ],
        }
    )
    assert ok_ck is True and err_ck is None
    bad_ck, _ = pg_apply._validate_flush_payload(
        {
            "flush_id": "f-ck-bad",
            "source": "w",
            "entries": [
                {
                    "type": "row_image",
                    "op": "update",
                    "table": "strategy_decision_log",
                    "pk": ["decision_id"],
                    "conflict_keys": ["date"],
                    "columns": ["evaluable"],
                    "rows": [],
                }
            ],
        }
    )
    assert bad_ck is False


def test_python_d1_client_retry_after_unknown_attempt_marks_table_dirty_for_row_image(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 F4: when d1_client._post or _post_raw commits DELETE on attempt 1, loses the response,
    and succeeds with 0 RETURNING rows on retry attempt 2, hook.py MUST still emit table_dirty(d1_commit_unknown)."""
    import httpx
    from services import d1_client
    from services.row_image_sql import mark_row_image_sql

    conn = _make_sqlite_learning_db()
    conn.execute(
        "INSERT INTO parameter_candidate_evidence (id, candidate_id, evidence_type, decision, evidence_json) "
        "VALUES (501, 'cand-f4', 'candidate_specific_validation', 'PASS', '{\"validation_run_id\":\"vr-f4\"}')"
    )
    conn.execute(
        "INSERT INTO l4_oof_predictions "
        "(cohort_id, fold_id, prediction_date, symbol, market_segment, expected_return, "
        " prediction_json, trained_until, model_version, eligible_for_efficacy) "
        "VALUES ('coh-f4', 'f1', '2026-12-20', '2330', 'TWSE', 0.05, '{}', '2026-12-01', 'v1', 1)"
    )
    conn.commit()

    unknown_markers: list[tuple[list[str], int]] = []
    flushes: list[dict[str, Any]] = []

    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "acc-test")
    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "tok-test")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-f4")
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda attempt: None)
    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (flushes.append(payload), pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"]))[1],
    )
    monkeypatch.setattr(
        pg_hook,
        "_record_d1_commit_unknown_marker",
        lambda runtime, *, touched_tables, entry_count, exc: unknown_markers.append((list(touched_tables), int(entry_count))),
    )

    attempt_counter = {"raw": 0, "query": 0}

    class _FakeResp:
        def __init__(self, payload: dict[str, Any], status_code: int = 200) -> None:
            self.status_code = status_code
            self._payload = payload
            self.text = json.dumps(payload)
            self.content = self.text.encode("utf-8")

        def json(self) -> dict[str, Any]:
            return self._payload

    def _fake_httpx_post(url: str, headers: dict[str, str], json: dict[str, Any], timeout: float = 60.0) -> _FakeResp:
        if url.endswith("/raw"):
            attempt_counter["raw"] += 1
            stmt = json["batch"][0]
            cur = conn.execute(stmt["sql"], stmt.get("params") or [])
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description] if cur.description else []
            conn.commit()
            if attempt_counter["raw"] == 1:
                # Attempt 1 committed DELETE, then response was lost!
                raise httpx.ReadTimeout("simulated disconnect after commit")
            return _FakeResp({
                "success": True,
                "result": [{"success": True, "results": {"columns": cols, "rows": [list(r) for r in rows]}, "meta": {"changes": len(rows)}}],
            })
        attempt_counter["query"] += 1
        cur = conn.execute(json["sql"], json.get("params") or [])
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description] if cur.description else []
        conn.commit()
        if attempt_counter["query"] == 1:
            raise httpx.ReadTimeout("simulated disconnect after commit")
        return _FakeResp({
            "success": True,
            "result": [{"success": True, "results": [dict(zip(cols, r)) for r in rows], "meta": {"changes": len(rows)}}],
        })

    monkeypatch.setattr(d1_client.httpx, "post", _fake_httpx_post)

    res = pg_hook.install(
        source="controller:f4-test",
        d1_module=d1_client,
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        env={"CF_D1_LEARNING_DB_ID": "learning-db-f4"},
    )
    assert res.installed is True
    try:
        # 1) _post_raw path (config_pool.py DELETE)
        del_raw = mark_row_image_sql(
            "DELETE FROM parameter_candidate_evidence WHERE candidate_id = ? AND json_extract(evidence_json, '$.validation_run_id') = ?",
            op="delete",
            table="parameter_candidate_evidence",
            pk=("id",),
        )
        out_raw = d1_client._post_raw({"batch": [{"sql": del_raw, "params": ["cand-f4", "vr-f4"]}]}, database_id="learning-db-f4")
        assert attempt_counter["raw"] == 2
        assert out_raw["result"][0]["meta"]["changes"] == 0
        assert unknown_markers[-1] == (["parameter_candidate_evidence"], 1)

        # 2) _post path (oof_hot_archive.py DELETE)
        del_q = mark_row_image_sql(
            "DELETE FROM l4_oof_predictions WHERE rowid IN (SELECT rowid FROM l4_oof_predictions WHERE cohort_id = ? LIMIT ?)",
            op="delete",
            table="l4_oof_predictions",
            pk=("cohort_id", "fold_id", "prediction_date", "symbol", "market_segment"),
        )
        out_q = d1_client._post({"sql": del_q, "params": ["coh-f4", 10]}, database_id="learning-db-f4")
        assert attempt_counter["query"] == 2
        assert out_q["result"][0]["meta"]["changes"] == 0
        assert unknown_markers[-1] == (["l4_oof_predictions"], 1)

        # 3) Control: clean 1st-attempt 0-row DELETE (no retry!) must NOT emit d1_commit_unknown
        before_cnt = len(unknown_markers)
        d1_client._post({"sql": del_q, "params": ["coh-f4", 10]}, database_id="learning-db-f4")
        assert len(unknown_markers) == before_cnt
    finally:
        pg_hook.uninstall(d1_client)
        conn.close()


def test_ci_ratchet_tolerates_line_shift_and_rejects_new_untranslatable_sql(
    tmp_path: Path,
) -> None:
    """CR r2 F1:
    (a) Inserting +20 comment lines at the top of `ml-controller/services/paired_nav_journal.py`
        (shifting static SQL past ±6 lines) MUST STILL PASS check_learning_same_time_write.
    (b) Adding a brand-new untranslatable static SQL statement MUST turn CI RED!
    """
    import os
    import shutil

    target_rel = "ml-controller/services/paired_nav_journal.py"
    tmp_root = tmp_path / "repo_r2_f1"
    tmp_root.mkdir()
    for child in REPO_ROOT.iterdir():
        if child.name == ".git":
            continue
        dst = tmp_root / child.name
        if child.name != "ml-controller":
            os.symlink(child, dst)
        else:
            dst.mkdir()
            for sub in child.iterdir():
                sub_dst = dst / sub.name
                if sub.name != "services":
                    os.symlink(sub, sub_dst)
                else:
                    sub_dst.mkdir()
                    for leaf in sub.iterdir():
                        if leaf.name == "paired_nav_journal.py":
                            shutil.copy2(leaf, sub_dst / leaf.name)
                        else:
                            os.symlink(leaf, sub_dst / leaf.name)

    fp = tmp_root / target_rel
    original = fp.read_text(encoding="utf-8")

    # (a) Insert +20 comment lines at the top of paired_nav_journal.py -> MUST PASS!
    shifted = "".join(f"# cr-r2-f1-shift-line-{i}\n" for i in range(20)) + original
    fp.write_text(shifted, encoding="utf-8")
    rep_shifted = same_time_check.run_check(tmp_root)
    assert rep_shifted["ok"] is True, (
        f"CR r2 F1 FAIL: +20 comment lines in paired_nav_journal.py MUST pass! errors={rep_shifted['errors']}"
    )
    assert rep_shifted["summary"]["unclassified_total"] == 0

    # (b) Add a new unhandled untranslatable static SQL statement -> MUST turn RED!
    untranslatable_snippet = (
        "\ndef _cr_r2_f1_probe_untranslatable(db):\n"
        "    return db.execute(\"UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, '{}') WHERE decision_id = ?\", ['x'])\n"
    )
    fp.write_text(original + untranslatable_snippet, encoding="utf-8")
    rep_bad = same_time_check.run_check(tmp_root)
    assert rep_bad["ok"] is False, (
        "CR r2 F1 FAIL: adding a new untranslatable SQL statement MUST turn CI RED!"
    )


def test_apply_row_image_fake_cursor_conflict_keys_and_last_write_wins_dedupe() -> None:
    """CR r2 S1: CI-executed fake cursor test verifying:
    (1) PG SQL uses explicit non-PK `ON CONFLICT ("date", "symbol", "strategy_id", "strategy_version") DO UPDATE SET "decision_id" = EXCLUDED."decision_id", ...`
    (2) Duplicate conflict-key rows in one batch are deduplicated keeping ONLY the last row!
    """
    executed: list[tuple[str, Any]] = []

    class _FakeCursor:
        rowcount = 1

        def execute(self, sql: str, params: Any = None) -> None:
            executed.append((sql, params))

        def fetchall(self) -> list[Any]:
            return []

    cols = [
        "decision_id", "date", "symbol", "name", "strategy_id", "strategy_version",
        "strategy_status", "alpha_bucket", "matched", "match_score", "reason_code",
        "context_json", "evidence_json", "created_at", "context_id", "evidence_artifact_id",
        "evaluable", "unavailable_reason", "evaluation_contract_version", "evaluability_status",
    ]
    base_row = {c: None for c in cols}
    row_v1 = {
        **base_row,
        "decision_id": "dec-old",
        "date": "2026-12-20",
        "symbol": "2330",
        "name": "台積電",
        "strategy_id": "s1",
        "strategy_version": "v1",
        "strategy_status": "active",
        "alpha_bucket": "momentum",
        "matched": 0,
        "reason_code": "first",
        "evaluable": 1,
        "evaluation_contract_version": "v2",
        "evaluability_status": "EVALUABLE",
    }
    row_v2 = {
        **row_v1,
        "decision_id": "dec-new",
        "matched": 1,
        "reason_code": "second-wins",
    }

    entry = {
        "type": "row_image",
        "op": "insert",
        "table": "strategy_decision_log",
        "pk": ["decision_id"],
        "conflict_keys": ["date", "symbol", "strategy_id", "strategy_version"],
        "columns": cols,
        "rows": [row_v1, row_v2],
        "d1_meta": {"changes": 1},
    }
    cur = _FakeCursor()
    pg_changes, mismatch, unsupported, rec = pg_apply._apply_row_image_entry(
        cur,
        entry,
        applied_at="2026-12-25 00:00:00",
        flush_id="f-s1-test",
        source="test:s1",
    )
    assert unsupported == 0 and mismatch == 0 and rec == 0 and pg_changes == 1
    assert len(executed) == 1
    sql, col_arrays = executed[0]
    assert 'ON CONFLICT ("date", "symbol", "strategy_id", "strategy_version") DO UPDATE SET' in sql
    assert '"decision_id" = EXCLUDED."decision_id"' in sql
    # Deduplicated: only 1 row sent per column array, keeping row_v2 ('dec-new', 'second-wins')!
    assert col_arrays[0] == ["dec-new"], f"Expected last-write-wins dedupe keeping ['dec-new'], got {col_arrays[0]}"
    reason_idx = cols.index("reason_code")
    assert col_arrays[reason_idx] == ["second-wins"]


def test_ci_ratchet_dynamic_write_count_guard_and_extra_returning_date(
    tmp_path: Path,
) -> None:
    """Card #961 #2 & #4:
    (a) Adding an unregistered dynamic write with the SAME (file, verb, table) as an existing
        registered dynamic write (e.g. `INSERT INTO strategy_decision_log` in `strategyLearning.ts`)
        MUST turn `check_learning_same_time_write.run_check` RED!
    (b) Removing `extraReturningColumns: ['date']` from `strategyLearning.ts` strategy_decision_log
        row_image UPDATE MUST turn `check_learning_same_time_write.run_check` RED!
    """
    import os
    import shutil

    target_rel = "worker/src/lib/strategyLearning.ts"
    tmp_root = tmp_path / "repo_961_dyn_guard"
    tmp_root.mkdir()
    for child in REPO_ROOT.iterdir():
        if child.name == ".git":
            continue
        dst = tmp_root / child.name
        if child.name != "worker":
            os.symlink(child, dst)
        else:
            dst.mkdir()
            for sub in child.iterdir():
                sub_dst = dst / sub.name
                if sub.name != "src":
                    os.symlink(sub, sub_dst)
                else:
                    sub_dst.mkdir()
                    for sub2 in sub.iterdir():
                        sub2_dst = sub_dst / sub2.name
                        if sub2.name != "lib":
                            os.symlink(sub2, sub2_dst)
                        else:
                            sub2_dst.mkdir()
                            for leaf in sub2.iterdir():
                                if leaf.name == "strategyLearning.ts":
                                    shutil.copy2(leaf, sub2_dst / leaf.name)
                                else:
                                    os.symlink(leaf, sub2_dst / leaf.name)

    fp = tmp_root / target_rel
    original = fp.read_text(encoding="utf-8")

    # Baseline passes cleanly
    rep_base = same_time_check.run_check(tmp_root)
    assert rep_base["ok"] is True, f"Baseline temp repo should pass: {rep_base['errors']}"
    assert rep_base["summary"]["dynamic_count_exceeded"] == 0

    # (a) Card #961 #2: append a brand-new unregistered dynamic `INSERT INTO strategy_decision_log`
    extra_dyn_snippet = (
        "\nexport async function _card961ProbeUnregisteredDynamicInsert(db: any, cols: string) {\n"
        "  await db.prepare(`INSERT INTO strategy_decision_log (${cols}) VALUES (?)`).bind('x').run()\n"
        "}\n"
    )
    try:
        fp.write_text(original + extra_dyn_snippet, encoding="utf-8")
        rep_dyn = same_time_check.run_check(tmp_root)
        assert rep_dyn["ok"] is False, (
            "Card #961 #2 FAIL: adding an unregistered dynamic write with existing (file, verb, table) MUST turn RED!"
        )
        assert rep_dyn["summary"]["dynamic_count_exceeded"] >= 1
        assert any("Dynamic write count exceeded" in err and "strategy_decision_log" in err for err in rep_dyn["errors"])
    finally:
        fp.write_text(original, encoding="utf-8")

    # (b) Card #961 #4: removing `extraReturningColumns: ['date']` from strategyLearning.ts MUST turn RED!
    needle = "extraReturningColumns: ['date'],"
    assert needle in original, "expected extraReturningColumns: ['date'] in strategyLearning.ts"
    try:
        fp.write_text(original.replace(needle, "// extraReturningColumns removed", 1), encoding="utf-8")
        rep_no_date = same_time_check.run_check(tmp_root)
        assert rep_no_date["ok"] is False, (
            "Card #961 #4 FAIL: removing extraReturningColumns: ['date'] from strategy_decision_log UPDATE MUST turn RED!"
        )
        assert any("extraReturningColumns" in err for err in rep_no_date["errors"])
    finally:
        fp.write_text(original, encoding="utf-8")

    # (c) Card #961 CR r1 F1: dynamic write placed 2 lines above an existing static write to the SAME
    # table & SAME verb MUST NOT be masked by the nearby static statement -> MUST turn RED!
    static_insert_anchor = "INSERT INTO strategy_decision_log ("
    anchor_pos = original.find(static_insert_anchor)
    assert anchor_pos != -1, "expected static INSERT INTO strategy_decision_log in strategyLearning.ts"
    anchor_line_start = original.rfind("\n", 0, anchor_pos) + 1
    # Find the line containing `db.prepare(` immediately before the static INSERT
    prep_pos = original.rfind("prepare(", 0, anchor_line_start)
    assert prep_pos != -1
    insert_at = original.rfind("\n", 0, prep_pos) + 1

    near_same_verb_snippet = (
        "  await db.prepare(`INSERT INTO strategy_decision_log (${_probeCols}) VALUES (?)`).bind('x').run()\n"
        "  // spacer line (2 lines above static INSERT)\n"
    )
    try:
        fp.write_text(original[:insert_at] + near_same_verb_snippet + original[insert_at:], encoding="utf-8")
        rep_near_same = same_time_check.run_check(tmp_root)
        assert rep_near_same["ok"] is False, (
            "Card #961 CR r1 F1 FAIL: dynamic INSERT 2 lines above static INSERT MUST turn RED!"
        )
        assert rep_near_same["summary"]["dynamic_count_exceeded"] >= 1
    finally:
        fp.write_text(original, encoding="utf-8")

    # (d) Card #961 CR r1 F1: dynamic write placed at the SAME spot (immediately above static INSERT)
    # with a DIFFERENT verb (UPDATE vs INSERT) MUST NOT match the static INSERT -> MUST turn RED!
    near_diff_verb_snippet = (
        "  await db.prepare(`UPDATE strategy_decision_log SET ${_probeSet} WHERE decision_id = ?`).bind('x').run()\n"
    )
    try:
        fp.write_text(original[:insert_at] + near_diff_verb_snippet + original[insert_at:], encoding="utf-8")
        rep_near_diff = same_time_check.run_check(tmp_root)
        assert rep_near_diff["ok"] is False, (
            "Card #961 CR r1 F1 FAIL: dynamic UPDATE next to static INSERT MUST turn RED!"
        )
        assert any("strategy_decision_log" in err for err in rep_near_diff["errors"])
    finally:
        fp.write_text(original, encoding="utf-8")


def test_python_hook_row_image_meta_changes_mismatch_writes_table_dirty_and_warns(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Card #961 #3: in Python pg_mirror hook (_post & _post_raw), when D1 `meta.changes` !=
    `RETURNING` row count, hook MUST write `table_dirty` (`unmirrored_context`) and log a warning."""
    outbox_calls: list[dict[str, Any]] = []
    flushes: list[dict[str, Any]] = []
    scripted = {"changes": 3, "rows": [{"id": 101}]}

    def _fake_post(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        return {
            "success": True,
            "result": [
                {
                    "success": True,
                    "results": list(scripted["rows"]),
                    "meta": {"changes": scripted["changes"], "last_row_id": 0},
                }
            ],
        }

    def _fake_post_raw(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        return {
            "success": True,
            "result": [
                {
                    "success": True,
                    "results": {"columns": ["id"], "rows": [[r["id"]] for r in scripted["rows"]]},
                    "meta": {"changes": scripted["changes"], "last_row_id": 0},
                }
            ],
        }

    d1_mod = SimpleNamespace(CF_D1_DB_ID="learning-db-test", _post=_fake_post, _post_raw=_fake_post_raw)
    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (flushes.append(payload), pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"]))[1],
    )

    res = pg_hook.install(
        source="controller:ml-controller",
        d1_module=d1_mod,
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        outbox_writer=lambda **kw: (outbox_calls.append(kw), True)[1],
        env={"CF_D1_LEARNING_DB_ID": "learning-db-test"},
    )
    assert res.installed is True
    try:
        del_sql = mark_row_image_sql(
            "DELETE FROM parameter_candidate_evidence WHERE candidate_id = ?",
            op="delete",
            table="parameter_candidate_evidence",
            pk=("id",),
        )
        with caplog.at_level("WARNING", logger="pg_mirror.hook"):
            # 1) _post mismatch: meta.changes=3 vs 1 returned row
            d1_mod._post({"sql": del_sql, "params": ["cand-1"]}, database_id="learning-db-test")
            # 2) _post_raw mismatch: meta.changes=2 vs 1 returned row
            scripted["changes"] = 2
            d1_mod._post_raw({"batch": [{"sql": del_sql, "params": ["cand-1"]}]}, database_id="learning-db-test")
            # 3) Control: meta.changes=1 == 1 returned row -> NO extra table_dirty
            scripted["changes"] = 1
            d1_mod._post({"sql": del_sql, "params": ["cand-1"]}, database_id="learning-db-test")

        dirty = [c for c in outbox_calls if c.get("kind") == "table_dirty"]
        assert len(dirty) == 2, f"Expected exactly 2 table_dirty writes for mismatches, got {dirty}"
        for d in dirty:
            assert d["error_class"] == "unmirrored_context"
            assert list(d["tables"]) == ["parameter_candidate_evidence"]
            assert str(d["flush_id"]).startswith("rowimg-mismatch-")
        warn_msgs = [r.getMessage() for r in caplog.records if "row_image_changes_mismatch" in r.getMessage()]
        assert len(warn_msgs) == 2
        assert "d1_changes=3 returned_rows=1" in warn_msgs[0]
        assert "d1_changes=2 returned_rows=1" in warn_msgs[1]
    finally:
        pg_hook.uninstall(d1_mod)


def test_strategy_decision_log_row_image_update_with_date_survives_outbox_replay_and_skips_date_set() -> None:
    """Card #961 #4: strategy_decision_log row_image UPDATE payload carrying `date` in `rows`
    (from `extraReturningColumns: ['date']`, without `date` in `columns`):
    (1) passes `catchup._payload_is_window_safe` -> True for in-window rows (no weekend reload!),
    (2) fails closed -> False when `date` is missing or off-window,
    (3) applies cleanly via `pg_apply._apply_row_image_entry` without putting `date` in PG `SET`."""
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
    now_utc = datetime(2026, 12, 26, 0, 0, tzinfo=timezone.utc)
    entry_with_date = {
        "type": "row_image",
        "op": "update",
        "table": "strategy_decision_log",
        "pk": ["decision_id"],
        "columns": [
            "evaluable", "evaluability_status", "unavailable_reason",
            "evaluation_contract_version", "matched", "match_score", "reason_code", "evidence_json",
        ],
        "rows": [
            {
                "decision_id": "dec-961",
                "date": "2026-12-20",
                "evaluable": 1,
                "evaluability_status": "EVALUABLE",
                "unavailable_reason": None,
                "evaluation_contract_version": "strategy-evaluation-v2",
                "matched": 1,
                "match_score": 0.95,
                "reason_code": "strategy_spec_matched",
                "evidence_json": "{\"ok\":true}",
            }
        ],
        "d1_meta": {"changes": 1},
    }
    assert pg_catchup._payload_is_window_safe(
        {"entries": [entry_with_date]}, tables=("strategy_decision_log",), catalog=catalog, now_utc=now_utc
    ) is True, "in-window strategy_decision_log row_image UPDATE with date MUST pass outbox replay window check"

    # Removing `date` from the row MUST flip _payload_is_window_safe to False (needs_weekend_reload)!
    row_without_date = {k: v for k, v in entry_with_date["rows"][0].items() if k != "date"}
    entry_without_date = {**entry_with_date, "rows": [row_without_date]}
    assert pg_catchup._payload_is_window_safe(
        {"entries": [entry_without_date]}, tables=("strategy_decision_log",), catalog=catalog, now_utc=now_utc
    ) is False

    # PG apply executes cleanly and does NOT touch "date" in UPDATE SET
    executed: list[tuple[str, Any]] = []

    class _FakeCursor:
        def execute(self, sql: str, params: Any = None) -> None:
            executed.append((sql, params))

        def fetchall(self) -> list[Any]:
            return []

    pg_changes, mismatch, unsupported, rec = pg_apply._apply_row_image_entry(
        _FakeCursor(),
        entry_with_date,
        applied_at="2026-12-26 00:00:00",
        flush_id="f-961-date",
        source="worker",
    )
    assert (pg_changes, mismatch, unsupported, rec) == (1, 0, 0, 0)
    assert len(executed) == 1
    assert '"date" =' not in executed[0][0], "PG UPDATE SET must not overwrite immutable date column"
    assert '"evaluable" =' in executed[0][0]
