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
    learning = dc.DomainD1Client(dc.D1DataDomain.LEARNING).query("SELECT id, forecast_data FROM predictions")
    assert [r["forecast_data"] for r in learning] == texts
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
