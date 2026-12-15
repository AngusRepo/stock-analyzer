"""M2 predictions compact rows: byte-exact hydration, pinned reader paths, writer fallback,
the R33 NAV readback through hydration, and the per-row width budget (CI fails over budget)."""
import hashlib
import json

import pytest

from services import predictions_run_contract as prc
from services import recommendation_service as writer
from services import active8_nav_execution as execution
from test_r33_paper_nav_receipt import chain, d1  # noqa: F401  (fixtures)

DAY = "2026-11-10"
# Row-width budgets in bytes (storage only), checked on the test fixture rows. Ensemble rows
# must stay under one 4 KiB SQLite page (no overflow chain); per-model rows under 1 KiB.
# Real data does not meet the ensemble budget: prod 2026-11-27 compact ensemble rows are
# 7,264-7,627 B (median 7,383; all 594 over 4 KiB, from 16-18 KB full); per-model rows
# 920-962 B. The fixture budget is a regression guard, not a claim about production pages.
ENSEMBLE_ROW_BUDGET = 4096
PER_MODEL_ROW_BUDGET = 1024


class FakeWorker:
    """The Worker's predictions-run-contract write/read, with writeEvidenceArtifact's body format."""

    def __init__(self, enabled=True):
        self.enabled, self.objects, self.calls = enabled, {}, []

    def __call__(self, path, payload):
        self.calls.append(path)
        if path == prc.GATE_PATH:
            assert payload == {}
            return 200, {"ok": True, "writer_enabled": self.enabled}
        if path == prc.WRITE_PATH:
            if not self.enabled:
                return 200, {"ok": True, "writer_enabled": False}
            body = json.dumps({"schema_version": prc.CONTRACT_SCHEMA, "domain": prc.CONTRACT_DOMAIN,
                               "business_date": payload["run_date"], "payload": payload["contract"]},
                              ensure_ascii=False, separators=(",", ":"))
            checksum = "sha256:" + hashlib.sha256(body.encode()).hexdigest()
            artifact_id = f"artifact:{prc.CONTRACT_DOMAIN}:{payload['run_date']}:{checksum[7:31]}"
            self.objects[artifact_id] = body
            return 200, {"ok": True, "writer_enabled": True, "artifact_id": artifact_id, "checksum": checksum}
        body = self.objects.get(payload["artifact_id"])
        return (200, {"ok": True, "body": body}) if body else (404, {"error": "missing"})


@pytest.fixture(autouse=True)
def _clear_cache():
    prc._CACHE.clear()
    yield
    prc._CACHE.clear()


def _rows(conn):
    return [dict(r) for r in conn.execute("SELECT id, model_name, forecast_data FROM predictions ORDER BY id")]


def _write(monkeypatch, predictions, worker, day=DAY):
    # Production reads go through DomainD1Client.query, which hydrates learning rows.
    raw = writer._predictions_query
    monkeypatch.setattr(writer, "_predictions_query",
                        lambda sql, params=None, timeout=None: prc.hydrate_rows(raw(sql, params), post=worker))
    monkeypatch.setattr(prc, "_worker_post", worker)
    return writer.write_predictions_to_d1(predictions, {s: i + 1 for i, s in enumerate(sorted(predictions))}, day)


def _full_rows(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1
    _write(monkeypatch, predictions, FakeWorker(enabled=False))
    rows = _rows(conn)
    conn.execute("DELETE FROM predictions")
    return rows


def test_gate_off_writes_today_full_rows(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1
    worker = FakeWorker(enabled=False)

    compacted = []  # recorded, not raised: apply_run_contract turns any exception into full rows
    monkeypatch.setattr(prc, "compact_run", lambda texts: compacted.append(texts) or ([], {}))
    _write(monkeypatch, predictions, worker)
    assert compacted == [], "gate off must not compact"
    assert worker.calls == [prc.GATE_PATH]  # no contract upload
    assert all(prc.REF_MARKER not in r["forecast_data"] for r in _rows(conn))


def test_worker_without_gate_route_writes_full_rows(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1
    calls = []

    def old_worker(path, payload):
        calls.append(path)
        return 404, {}
    _write(monkeypatch, predictions, old_worker)
    assert calls == [prc.GATE_PATH]
    assert all(prc.REF_MARKER not in r["forecast_data"] for r in _rows(conn))


def test_unreachable_worker_writes_full_rows(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1

    def down(path, payload):
        raise RuntimeError("connect timeout")
    _write(monkeypatch, predictions, down)
    assert all(prc.REF_MARKER not in r["forecast_data"] for r in _rows(conn))


def test_compact_rows_hydrate_byte_identical_and_meet_width_budget(monkeypatch, chain, d1):  # noqa: F811
    full = _full_rows(monkeypatch, chain, d1)
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1
    worker = FakeWorker()
    _write(monkeypatch, predictions, worker)
    compact = _rows(conn)
    assert len(compact) == len(full) and all(prc.REF_MARKER in r["forecast_data"] for r in compact)
    hydrated = prc.hydrate_rows(compact, post=worker)
    assert [r["forecast_data"] for r in hydrated] == [r["forecast_data"] for r in full]
    before = sum(len(r["forecast_data"].encode()) for r in full)
    after = sum(len(r["forecast_data"].encode()) for r in compact)
    assert after < before * 0.75, (before, after)
    for row in compact:
        budget = ENSEMBLE_ROW_BUDGET if row["model_name"] == "ensemble" else PER_MODEL_ROW_BUDGET
        assert len(row["forecast_data"].encode()) <= budget, (row["model_name"], len(row["forecast_data"]))


def test_pinned_sql_paths_stay_inline(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, receipt, _s = chain
    conn, _q = d1
    full = _full_rows(monkeypatch, chain, d1)
    _write(monkeypatch, predictions, FakeWorker())
    paths = ["$.ensemble_v2.artifact_id", "$.ensemble_v2.artifact_checksum", "$.ensemble_v2.cohort_id",
             "$.ensemble_v2.base_artifact_set_checksum", "$.ensemble_v2.avg_rank", "$.ensemble_v2.signal_policy",
             "$.ensemble_v2.validation", "$.ensemble_v2.target_semantic_version", "$.models",
             "$.model_score_lineage.target_semantic_version", "$.alpha_context", "$.stock_meta.market_segment",
             "$.nav_inference_execution.receipt.execution_checksum", "$.signal",
             "$.ensemble_v2.r33.role", "$.ensemble_v2.forecast_return_5bar", "$.ensemble_v2.semantic_version",
             "$.ensemble_v2.signal_policy.round_trip_cost", "$.ensemble_v2.signal_policy.schema_version"]
    got = [[conn.execute(f"SELECT json_extract(forecast_data, '{p}') FROM predictions WHERE id=?", [r["id"]]).fetchone()[0]
            for p in paths] for r in _rows(conn)]
    ref = sqlite_extract(full, paths)
    assert got == ref


def sqlite_extract(rows, paths):
    import sqlite3
    db = sqlite3.connect(":memory:")
    return [[db.execute(f"SELECT json_extract(?, '{p}')", [r["forecast_data"]]).fetchone()[0] for p in paths]
            for r in rows]


def test_r33_nav_readback_verifies_through_hydration(monkeypatch, chain, d1):  # noqa: F811
    _e, _c, predictions, receipt, _s = chain
    conn, query = d1
    worker = FakeWorker()
    observations = []
    monkeypatch.setattr(writer, "_predictions_query",
                        lambda sql, params=None, timeout=None: prc.hydrate_rows(query(sql, params), post=worker))
    monkeypatch.setattr(prc, "_worker_post", worker)
    writer.write_predictions_to_d1(predictions, {s: i + 1 for i, s in enumerate(sorted(predictions))}, DAY,
                                   execution_sink=observations.append)
    assert any(prc.REF_MARKER in r["forecast_data"] for r in _rows(conn))
    assert observations[0]["readback_verified"] is True
    hydrating = lambda sql, params=None, timeout=None: prc.hydrate_rows(query(sql, params), post=worker)  # noqa: E731
    assert execution.read_execution(query=hydrating, receipt=receipt) == observations[0]


def test_like_tokens_and_reserved_keys_never_move():
    shared = {"risk": {"structure_detail": {"poc_price": 1.0, "pad": "x" * 80}}, "big": {"pad": "y" * 80}}
    texts = [json.dumps({"id": i, **shared}, ensure_ascii=False) for i in range(3)]
    compact, used = prc.compact_run(texts)
    assert all("structure_detail" in c for c in compact)
    assert not any("structure_detail" in fragment for fragment in used.values())   # LIKE token stays inline
    assert '"big": {"pad": "' + "y" * 80 + '"}' in used.values()
    reserved = json.dumps({"$rc": "a" * 24, "big": {"pad": "y" * 80}})
    compact, _used = prc.compact_run([reserved, reserved])
    assert compact == [reserved, reserved]


def test_hydration_rejects_tampered_contract():
    texts = [json.dumps({"id": i, "big": {"pad": "z" * 90}}) for i in range(2)]
    worker = FakeWorker()
    statements = [("INS", [t]) for t in texts]
    out = prc.apply_run_contract(statements, DAY, insert_columns={"INS": 0}, post=worker)
    row = out[0][1][0]
    artifact_id = prc.row_ref(row)["artifact_id"]
    worker.objects[artifact_id] = worker.objects[artifact_id].replace("zzz", "zzy", 1)
    prc._CACHE.clear()
    with pytest.raises(ValueError, match="checksum_mismatch"):
        prc.hydrate_value(row, post=worker)


def test_old_full_rows_pass_through_unchanged():
    rows = [{"id": 1, "forecast_data": json.dumps({"signal": "BUY", "ensemble_v2": {"avg_rank": 0.7}})}]
    assert prc.hydrate_rows(rows, post=lambda *a: pytest.fail("no contract read for a full row")) is rows


def test_domain_client_hydrates_learning_reads(monkeypatch):
    from services import d1_domain_client as dc
    texts = [json.dumps({"id": i, "big": {"pad": "q" * 90}}) for i in range(2)]
    worker = FakeWorker()
    out = prc.apply_run_contract([("INS", [t]) for t in texts], DAY, insert_columns={"INS": 0}, post=worker)
    stored = [{"id": i, "forecast_data": s[1][0]} for i, s in enumerate(out)]
    monkeypatch.setattr(prc, "_worker_post", worker)
    monkeypatch.setattr(dc.DomainD1Client, "_query_raw", lambda self, *a: stored)
    monkeypatch.setattr(dc.DomainD1Client, "_uses_mining_gateway", lambda self: False)
    monkeypatch.setattr(dc.DomainD1Client, "database_id", property(lambda self: "db"))

    # Default hydrate=True hydrates learning rows byte-identically.
    learning = dc.DomainD1Client(dc.D1DataDomain.LEARNING).query("SELECT id, forecast_data FROM predictions")
    assert [r["forecast_data"] for r in learning] == texts

    # hydrate=False returns raw stored compact rows without calling contract hydration.
    prc._CACHE.clear()
    monkeypatch.setattr(prc, "_worker_post", lambda *a, **k: pytest.fail("hydrate=False must not fetch contract"))
    raw_learning = dc.DomainD1Client(dc.D1DataDomain.LEARNING).query(
        "SELECT id, forecast_data FROM predictions", hydrate=False
    )
    assert raw_learning is stored
    assert all(prc.REF_MARKER in r["forecast_data"] for r in raw_learning)

    # DomainD1ClientProxy forwards hydrate=False and preserves default hydrate=True.
    proxy = dc.DomainD1ClientProxy(dc.D1DataDomain.LEARNING)
    assert proxy.query("SELECT id, forecast_data FROM predictions", hydrate=False) is stored
    monkeypatch.setattr(prc, "_worker_post", worker)
    assert [r["forecast_data"] for r in proxy.query("SELECT id, forecast_data FROM predictions")] == texts

    market = dc.DomainD1Client(dc.D1DataDomain.MARKET).query("SELECT 1")
    assert market is stored


from test_nav_l3_execution_receipt import persisted  # noqa: E402,F401  (active8 writer with per-model rows)
from test_nav_l3_frozen_inference import frozen, ready, prepared, environment  # noqa: E402,F401


def test_active8_ensemble_and_per_model_rows_meet_width_budget(monkeypatch, persisted):  # noqa: F811
    db, predictions, _receipt, _query, _control, *_ = persisted
    _write(monkeypatch, predictions, FakeWorker(enabled=False), "2026-09-22")
    full = [dict(r) for r in db.conn.execute("SELECT model_name, forecast_data FROM predictions ORDER BY model_name, stock_id")]
    db.conn.execute("DELETE FROM predictions")
    worker = FakeWorker()
    _write(monkeypatch, predictions, worker, "2026-09-22")
    compact = [dict(r) for r in db.conn.execute("SELECT model_name, forecast_data FROM predictions ORDER BY model_name, stock_id")]
    assert {r["model_name"] for r in compact} - {"ensemble"}, "fixture must produce per-model rows"
    assert [r["forecast_data"] for r in prc.hydrate_rows(compact, post=worker)] == [r["forecast_data"] for r in full]
    for row in compact:
        budget = ENSEMBLE_ROW_BUDGET if row["model_name"] == "ensemble" else PER_MODEL_ROW_BUDGET
        assert len(row["forecast_data"].encode()) <= budget, (row["model_name"], len(row["forecast_data"]))


def test_golden_fixture_is_the_codec_output():
    """The Worker hydrates the same fixture (worker/src/lib/predictionsRunContract.test.ts)."""
    from pathlib import Path
    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    compact, used = prc.compact_run(golden["full"])
    assert used == golden["values"]
    assert [c[: c.rfind(prc.REF_MARKER)] + "}" if prc.REF_MARKER in c else c for c in golden["compact"]] == compact
    assert [prc.hydrate_text(c, used) for c in golden["compact"]] == golden["full"]


def _learning_predictions_db():
    import re
    import sqlite3
    from pathlib import Path
    schema = (Path(__file__).parents[2] / "worker/domain-schemas/learning.sql").read_text(encoding="utf-8")
    db = sqlite3.connect(":memory:")
    db.executescript(re.search(r"CREATE TABLE IF NOT EXISTS predictions \([\s\S]*?\n\);", schema).group())
    for index in re.findall(r"CREATE INDEX IF NOT EXISTS \w+\s+ON predictions\([^;]*\);", schema):
        db.execute(index)
    return db


def test_backfill_sql_seeks_predictions_without_scan():
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import backfill_predictions_run_contract as backfill
    db = _learning_predictions_db()
    for sql, params in ((backfill.READ_SQL, [DAY, 0]), (backfill.UPDATE_SQL, ["{}", 1, "{}"])):
        plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)]
        assert any(detail.startswith("SEARCH predictions") for detail in plan), plan
        assert not any(detail.startswith("SCAN") for detail in plan), plan


def test_backfill_plan_is_cas_and_hydrates_to_the_original():
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import backfill_predictions_run_contract as backfill
    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    rows = [{"id": i + 1, "model_name": "ensemble", "forecast_data": t} for i, t in enumerate(golden["full"])]
    dry, report = backfill.plan(rows, DAY)
    assert dry == [] and report["after_bytes"] < report["before_bytes"]
    worker = FakeWorker()
    updates, _ = backfill.plan(rows, DAY, post=worker)
    assert len(updates) == len(rows)
    for (sql, (new, row_id, original)), row in zip(updates, rows):
        assert sql == backfill.UPDATE_SQL and row_id == row["id"] and original == row["forecast_data"]
        assert prc.hydrate_value(new, post=worker) == original


def test_archived_cold_rows_hydrate_to_the_original(monkeypatch):
    """retention_history.archived_predictions: rows the drain archived while compact come back full."""
    from services.retention_archive import SCHEMA
    from services.retention_history import archived_predictions
    golden = json.load(open(__file__.rsplit("/", 1)[0] + "/fixtures/predictions_run_contract_golden.json"))
    worker = FakeWorker()
    monkeypatch.setattr(prc, "_worker_post", worker)
    status, written = worker(prc.WRITE_PATH, {"run_date": "2025-01-01",
                                              "contract": prc.contract_payload("2025-01-01", golden["values"])})
    ref = prc.REF_MARKER + prc._dumps({"artifact_id": written["artifact_id"], "checksum": written["checksum"]}) + "}"
    compact = [row[:row.rfind(prc.REF_MARKER)] + ref for row in golden["compact"]]
    rows = [{"__cursor_key": i + 1, "__archive_date": "2025-01-01", "id": i + 1, "stock_id": 100 + i, "model_name": "ensemble",
             "prediction_date": "2025-01-01", "generated_at": "2025-01-01T00:00:00", "forecast_data": text}
            for i, text in enumerate(compact)]
    payload = {"schema_version": SCHEMA, "policy_id": "learning_lineage_v1", "dataset_id": "predictions",
               "source_domain": "learning", "cutoff_date": "2026-01-01",
               "source_schema_sql": "CREATE TABLE predictions(id INTEGER PRIMARY KEY,stock_id INTEGER,model_name TEXT,"
                                    "prediction_date TEXT,generated_at TEXT,forecast_data TEXT)", "rows": rows}
    raw = json.dumps({"schema_version": SCHEMA, "domain": "retention_learning_lineage_v1_predictions", "payload": payload},
                     ensure_ascii=False).encode()
    manifest = {"artifact_id": "a", "checksum": hashlib.sha256(raw).hexdigest(), "domain": "retention_learning_lineage_v1_predictions",
                "schema_version": SCHEMA, "row_count": len(rows), "release_verified_at": "2026-01-02", "metadata_json": "{}"}
    got = list(archived_predictions("2025-01-01", "2025-01-02", query_ops=lambda *a: [manifest],
                                    query_hot=lambda *a: [], download=lambda m: raw))
    assert [r["forecast_data"] for r in got] == golden["full"]


@pytest.mark.parametrize("answer", [
    (500, {"error": "boom"}),                                  # 5xx: never fail open
    (200, {"ok": True, "writer_enabled": "true"}),            # truthy but not True
    (200, {"ok": True, "writer_enabled": 1}),
    (200, {"ok": False, "writer_enabled": True}),
])
def test_gate_other_than_exact_true_writes_full_rows_without_upload(monkeypatch, chain, d1, answer):  # noqa: F811
    _e, _c, predictions, _r, _s = chain
    conn, _q = d1
    calls = []

    def worker(path, payload):
        calls.append(path)
        if path == prc.GATE_PATH:
            return answer
        raise AssertionError(f"no contract call after the gate: {path}")

    # Recorded, not raised: apply_run_contract turns any exception into full rows.
    compacted = []
    monkeypatch.setattr(prc, "compact_run", lambda texts: compacted.append(texts) or ([], {}))
    _write(monkeypatch, predictions, worker)
    assert compacted == [], "gate not exactly True must not compact"
    assert calls == [prc.GATE_PATH]
    assert all(prc.REF_MARKER not in r["forecast_data"] for r in _rows(conn))


# ── Card #10 prereq (a): de-compaction tool + MIN_READER_COMMIT ──────────────

def _make_sqlite_learning_client(db):
    import sqlite3

    db.row_factory = sqlite3.Row

    class FakeLearningClient:
        def __init__(self):
            self.hydrate_flags: list[bool] = []
            self.batch_calls: list[list] = []

        def query(self, sql, params=None, timeout=60.0, *, hydrate: bool = True):
            self.hydrate_flags.append(hydrate)
            return [dict(r) for r in db.execute(sql, list(params or []))]

        def batch_execute(self, statements, timeout=30.0, chunk_size=250):
            self.batch_calls.append(list(statements))
            changes = 0
            for sql, params in statements:
                cur = db.execute(sql, list(params))
                changes += cur.rowcount
            db.commit()
            return {
                "total": len(statements),
                "success_count": len(statements),
                "error_count": 0,
                "changes_total": changes,
                "partial_failure": False,
            }

    return FakeLearningClient()


def test_decompact_sql_seeks_predictions_without_scan():
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import decompact_predictions_run_contract as decompact

    db = _learning_predictions_db()
    try:
        for sql, params in ((decompact.READ_SQL, [DAY, 0]), (decompact.UPDATE_SQL, ["{}", 1, "{}"])):
            plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql, params)]
            assert any(detail.startswith("SEARCH predictions") for detail in plan), plan
            assert not any(detail.startswith("SCAN") for detail in plan), plan
    finally:
        db.close()


def test_decompact_golden_roundtrip_is_byte_exact_and_repeatable_dates(capsys):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import decompact_predictions_run_contract as decompact

    assert prc.MIN_READER_COMMIT == "a2432ae3"
    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    worker = FakeWorker()
    db = _learning_predictions_db()
    try:
        day2 = "2026-11-11"
        row_id = 1
        for day in (DAY, day2):
            stmts = [("INS", [t]) for t in golden["full"]]
            compacted = prc.apply_run_contract(stmts, day, insert_columns={"INS": 0}, post=worker)
            for idx, (_, (text,)) in enumerate(compacted):
                assert prc.REF_MARKER in text
                db.execute(
                    "INSERT INTO predictions(id, stock_id, model_name, prediction_date, horizon, forecast_data) "
                    "VALUES(?, ?, 'ensemble', ?, 5, ?)",
                    [row_id, 100 + idx, day, text],
                )
                row_id += 1
        db.commit()
        client = _make_sqlite_learning_client(db)

        # Dry-run inspects both dates without writing DB.
        rc_dry = decompact.main(["--date", DAY, "--date", day2], learning=client, post=worker)
        assert rc_dry == 0
        assert client.batch_calls == []
        assert all(flag is False for flag in client.hydrate_flags)
        dry_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
        assert len(dry_lines) == 2
        for line, expected_day in zip(dry_lines, (DAY, day2)):
            assert line["date"] == expected_day and line["apply"] is False
            assert line["compact_rows"] == len(golden["full"])
            assert line["planned_updates"] == len(golden["full"])
            assert line["contract_read_failures"] == 0
            assert line["after_bytes"] > line["before_bytes"]

        # Apply restores every row byte-exact to golden["full"].
        rc_apply = decompact.main(["--date", DAY, "--date", day2, "--apply"], learning=client, post=worker)
        assert rc_apply == 0
        apply_lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
        assert len(apply_lines) == 2
        for line in apply_lines:
            assert line["apply"] is True
            assert line["planned_updates"] == len(golden["full"])
            assert line["actual_updates"] == len(golden["full"])
            assert line["skipped_cas"] == 0
            assert line["errors"] == 0
            assert line["partial_failure"] is False

        # Verify DB rows match golden["full"] byte-exact and follow-up dry-run sees 0 compact rows.
        for day in (DAY, day2):
            stored = [r[0] for r in db.execute("SELECT forecast_data FROM predictions WHERE prediction_date=? ORDER BY id", [day])]
            assert stored == golden["full"]
        assert decompact.main(["--date", DAY], learning=client, post=worker) == 0
        readback_line = json.loads(capsys.readouterr().out.strip())
        assert readback_line["compact_rows"] == 0 and readback_line["planned_updates"] == 0
    finally:
        db.close()


def test_decompact_cas_skips_modified_row_and_reports_skipped_cas(capsys):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import decompact_predictions_run_contract as decompact

    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    worker = FakeWorker()
    db = _learning_predictions_db()
    try:
        compacted = prc.apply_run_contract([("INS", [t]) for t in golden["full"]], DAY, insert_columns={"INS": 0}, post=worker)
        for idx, (_, (text,)) in enumerate(compacted, start=1):
            db.execute(
                "INSERT INTO predictions(id, stock_id, model_name, prediction_date, horizon, forecast_data) "
                "VALUES(?, ?, 'ensemble', ?, 5, ?)",
                [idx, 100 + idx, DAY, text],
            )
        db.commit()
        base_client = _make_sqlite_learning_client(db)

        class ConcurrentMutatingClient:
            def query(self, sql, params=None, timeout=60.0, *, hydrate: bool = True):
                rows = base_client.query(sql, params, timeout=timeout, hydrate=hydrate)
                # Simulate a concurrent writer changing row 1 after read before CAS batch_execute.
                if rows:
                    db.execute("UPDATE predictions SET forecast_data=? WHERE id=1", ['{"concurrent":"write"}'])
                    db.commit()
                return rows

            def batch_execute(self, statements, timeout=30.0, chunk_size=250):
                return base_client.batch_execute(statements, timeout=timeout, chunk_size=chunk_size)

        rc = decompact.main(["--date", DAY, "--apply"], learning=ConcurrentMutatingClient(), post=worker)
        assert rc == 0
        out = json.loads(capsys.readouterr().out.strip())
        assert out["planned_updates"] == len(golden["full"])
        assert out["actual_updates"] == len(golden["full"]) - 1
        assert out["skipped_cas"] == 1
        assert out["errors"] == 0
        # Row 1 kept its concurrent write; remaining rows were restored cleanly.
        assert db.execute("SELECT forecast_data FROM predictions WHERE id=1").fetchone()[0] == '{"concurrent":"write"}'
    finally:
        db.close()


def test_decompact_tampered_contract_exits_nonzero_and_writes_zero_rows(capsys):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import decompact_predictions_run_contract as decompact

    texts = [json.dumps({"id": i, "big": {"pad": "z" * 90}}) for i in range(2)]
    worker = FakeWorker()
    out_stmts = prc.apply_run_contract([("INS", [t]) for t in texts], DAY, insert_columns={"INS": 0}, post=worker)
    db = _learning_predictions_db()
    try:
        for idx, (_, (compact_text,)) in enumerate(out_stmts, start=1):
            db.execute(
                "INSERT INTO predictions(id, stock_id, model_name, prediction_date, horizon, forecast_data) "
                "VALUES(?, ?, 'ensemble', ?, 5, ?)",
                [idx, 100 + idx, DAY, compact_text],
            )
        db.commit()
        artifact_id = prc.row_ref(out_stmts[0][1][0])["artifact_id"]
        worker.objects[artifact_id] = worker.objects[artifact_id].replace("zzz", "zzy", 1)
        prc._CACHE.clear()
        client = _make_sqlite_learning_client(db)

        rc = decompact.main(["--date", DAY, "--apply"], learning=client, post=worker)
        assert rc != 0
        assert client.batch_calls == [], "tampered contract must not write any row"
        summary = json.loads(capsys.readouterr().out.strip())
        assert summary["contract_read_failures"] == 2
        assert summary["actual_updates"] == 0
        assert summary["errors"] == 2
        stored = [r[0] for r in db.execute("SELECT forecast_data FROM predictions ORDER BY id")]
        assert stored == [s[1][0] for s in out_stmts]
    finally:
        db.close()


# ── Card #10 prereq (b): backfill planned_updates + actual_updates + hydrate=False ──

def test_backfill_skips_already_compact_and_dry_run_counts_planned_updates(capsys):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import backfill_predictions_run_contract as backfill

    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    worker = FakeWorker()
    compacted = prc.apply_run_contract([("INS", [t]) for t in golden["full"]], DAY, insert_columns={"INS": 0}, post=worker)
    mixed_rows = [
        {"id": 1, "model_name": "ensemble", "forecast_data": compacted[0][1][0]},
        {"id": 2, "model_name": "ensemble", "forecast_data": compacted[1][1][0]},
        {"id": 3, "model_name": "ensemble", "forecast_data": golden["full"][0]},
        {"id": 4, "model_name": "ensemble", "forecast_data": golden["full"][1]},
    ]
    # Dry-run: plan returns [], report has already_compact=2 and planned_updates=2 (NOT 0!).
    dry_stmts, dry_report = backfill.plan(mixed_rows, DAY)
    assert dry_stmts == []
    assert dry_report["already_compact"] == 2
    assert dry_report["planned_updates"] == 2
    assert dry_report["rows"] == 2

    # Apply plan generates CAS UPDATEs ONLY for the 2 full rows (ids 3 and 4).
    apply_stmts, apply_report = backfill.plan(mixed_rows, DAY, post=worker)
    assert apply_report["already_compact"] == 2
    assert apply_report["planned_updates"] == 2
    assert [stmt[1][1] for stmt in apply_stmts] == [3, 4]


def test_backfill_main_reports_actual_updates_skipped_cas_and_fails_on_error(capsys):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
    import backfill_predictions_run_contract as backfill

    golden = json.loads((Path(__file__).parent / "fixtures/predictions_run_contract_golden.json").read_text(encoding="utf-8"))
    worker = FakeWorker()
    rows = [{"id": i + 1, "model_name": "ensemble", "forecast_data": t} for i, t in enumerate(golden["full"])]

    class FakeClient:
        def __init__(self, batch_result):
            self.batch_result = batch_result
            self.hydrate_flags: list[bool] = []
            self._called = False

        def query(self, sql, params=None, timeout=60.0, *, hydrate: bool = True):
            self.hydrate_flags.append(hydrate)
            if not self._called:
                self._called = True
                return rows
            return []

        def batch_execute(self, statements, timeout=30.0, chunk_size=250):
            return self.batch_result

    # 1. changes_total < planned_updates -> skipped_cas accurate, exit 0.
    partial_cas_client = FakeClient({
        "total": len(rows), "success_count": len(rows), "error_count": 0,
        "changes_total": len(rows) - 1, "partial_failure": False,
    })
    rc = backfill.main(["--date", DAY, "--apply"], learning=partial_cas_client, post=worker)
    assert rc == 0
    assert all(flag is False for flag in partial_cas_client.hydrate_flags)
    lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert "updates" not in lines[0]
    assert lines[0]["planned_updates"] == len(rows)
    assert lines[1]["planned_updates"] == len(rows)
    assert lines[1]["actual_updates"] == len(rows) - 1
    assert lines[1]["skipped_cas"] == 1
    assert lines[1]["errors"] == 0
    assert lines[1]["partial_failure"] is False

    # 2. error_count > 0 -> exit 1.
    err_client = FakeClient({
        "total": len(rows), "success_count": len(rows) - 1, "error_count": 1,
        "changes_total": len(rows) - 1, "partial_failure": False,
    })
    assert backfill.main(["--date", DAY, "--apply"], learning=err_client, post=worker) == 1
    capsys.readouterr()

    # 3. partial_failure=True -> exit 1.
    pf_client = FakeClient({
        "total": len(rows), "success_count": len(rows), "error_count": 0,
        "changes_total": len(rows), "partial_failure": True,
    })
    assert backfill.main(["--date", DAY, "--apply"], learning=pf_client, post=worker) == 1
    capsys.readouterr()


# ── Card #10 prereq (c): controller /read bounded retry ──────────────────────

def _sample_contract_ref_and_body():
    texts = [json.dumps({"id": i, "big": {"pad": "r" * 90}}) for i in range(2)]
    worker = FakeWorker()
    out = prc.apply_run_contract([("INS", [t]) for t in texts], DAY, insert_columns={"INS": 0}, post=worker)
    ref = prc.row_ref(out[0][1][0])
    body = worker.objects[ref["artifact_id"]]
    prc._CACHE.clear()
    return ref, body


def test_read_retry_recovers_after_two_503s_with_bounded_backoff_and_logs(caplog):
    import logging

    ref, body = _sample_contract_ref_and_body()
    calls: list[tuple[str, float]] = []
    sleeps: list[float] = []
    responses = [
        (503, {"error": "edge_unavailable"}),
        (503, {"error": "edge_unavailable"}),
        (200, {"ok": True, "body": body}),
    ]

    def flaky_post(path, payload, *, timeout=20.0):
        calls.append((path, timeout))
        return responses[len(calls) - 1]

    with caplog.at_level(logging.WARNING, logger=prc.logger.name):
        values = prc.fetch_contract_values(ref, post=flaky_post, sleep=sleeps.append)

    assert len(values) == 1
    assert len(calls) == 3
    assert all(path == prc.READ_PATH and timeout == prc.READ_TIMEOUT_S for path, timeout in calls)
    assert sleeps == [1.0, 3.0]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert "attempt=1/3" in warnings[0] and "http_503" in warnings[0] and ref["artifact_id"][:40] in warnings[0]
    assert "attempt=2/3" in warnings[1] and "http_503" in warnings[1] and ref["artifact_id"][:40] in warnings[1]
    assert all("Bearer" not in msg for msg in warnings)


def test_read_retry_three_timeouts_raises_read_failed():
    import httpx

    ref, _body = _sample_contract_ref_and_body()
    calls = 0
    sleeps: list[float] = []

    def timeout_post(path, payload, *, timeout=20.0):
        nonlocal calls
        calls += 1
        assert timeout == prc.READ_TIMEOUT_S
        raise httpx.ReadTimeout("timed out")

    with pytest.raises(RuntimeError, match="predictions_run_contract_read_failed"):
        prc.fetch_contract_values(ref, post=timeout_post, sleep=sleeps.append)
    assert calls == 3
    assert sleeps == [1.0, 3.0]


@pytest.mark.parametrize("perm_error", [
    "manifest_missing",
    "object_missing",
    "checksum_mismatch",
    "byte_limit",
    "artifact_identity_invalid",
    "identity_mismatch",
])
def test_read_retry_permanent_500_does_not_retry(perm_error):
    ref, _body = _sample_contract_ref_and_body()
    calls = 0
    sleeps: list[float] = []

    def perm_fail(path, payload):
        nonlocal calls
        calls += 1
        return 500, {"error": f"evidence:{perm_error}"}

    with pytest.raises(RuntimeError, match="predictions_run_contract_read_failed:http_500"):
        prc.fetch_contract_values(ref, post=perm_fail, sleep=sleeps.append)
    assert calls == 1
    assert sleeps == []


def test_read_retry_transient_500_retries_and_succeeds():
    ref, body = _sample_contract_ref_and_body()
    calls = 0
    sleeps: list[float] = []

    def transient_500_then_ok(path, payload):
        nonlocal calls
        calls += 1
        if calls == 1:
            return 500, {"error": "temporary_d1_overloaded"}
        return 200, {"ok": True, "body": body}

    values = prc.fetch_contract_values(ref, post=transient_500_then_ok, sleep=sleeps.append)
    assert len(values) == 1
    assert calls == 2
    assert sleeps == [1.0]


@pytest.mark.parametrize("status", [400, 404])
def test_read_retry_4xx_does_not_retry(status):
    ref, _body = _sample_contract_ref_and_body()
    calls = 0
    sleeps: list[float] = []

    def bad_request(path, payload):
        nonlocal calls
        calls += 1
        return status, {"error": "bad_request"}

    with pytest.raises(RuntimeError, match=f"predictions_run_contract_read_failed:http_{status}"):
        prc.fetch_contract_values(ref, post=bad_request, sleep=sleeps.append)
    assert calls == 1
    assert sleeps == []


def test_read_retry_checksum_mismatch_does_not_retry():
    ref, body = _sample_contract_ref_and_body()
    calls = 0
    sleeps: list[float] = []

    def tampered(path, payload):
        nonlocal calls
        calls += 1
        return 200, {"ok": True, "body": body.replace("rrr", "rrx", 1)}

    with pytest.raises(ValueError, match="predictions_run_contract_checksum_mismatch"):
        prc.fetch_contract_values(ref, post=tampered, sleep=sleeps.append)
    assert calls == 1
    assert sleeps == []


def test_read_cache_hit_skips_post():
    ref, body = _sample_contract_ref_and_body()
    calls = 0

    def once(path, payload):
        nonlocal calls
        calls += 1
        return 200, {"ok": True, "body": body}

    v1 = prc.fetch_contract_values(ref, post=once)
    v2 = prc.fetch_contract_values(ref, post=lambda *a: pytest.fail("cache hit must not call post"))
    assert calls == 1
    assert v2 == v1
