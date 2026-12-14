"""Card #200 Phase A tests: Learning D1 write-failure plan continuity (T-A1..T-A8, Option A', AQ-2, N1/N2/N4, W3, Parity Drill).

All tests are strictly local (in-memory SQLite + in-memory GCS fake). Zero prod/D1/GCS I/O.
"""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import sqlite3
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from google.api_core.exceptions import NotFound, PreconditionFailed

from graphs import daily_pipeline_v2 as dp
from graphs import verify_pipeline as vp
from services import active8_nav_execution as nav_exec
from services import backfill_paper_allocation_manifests as backfill_mod
from services import d1_client
from services import learning_write_outbox as outbox
from services import paired_nav_cold as cold
from services import paired_nav_collection as collection
from services import paired_nav_journal as journal
from services import paired_nav_native_holdings as native_holdings
from services import paired_native_carry as native_carry
from services import premarket_pipeline as owner
from services import premarket_postclose as postclose
from services import premarket_publication as publication
from services import recommendation_service as rec_svc
from services.l4_replan import replan
from test_l4_distribution_runtime import fixture as l4_fixture
from test_l4_replan_claim import LeaseDB
from test_premarket_pipeline import f, Jobs, Storage as BaseStorage
from test_premarket_publication import prepared as prepared_pub
import verify_job_main


REPO_ROOT = Path(__file__).resolve().parents[2]
PAPER_SCHEMA_SQL = (REPO_ROOT / "worker" / "domain-schemas" / "paper.sql").read_text(encoding="utf-8")
LEARNING_SCHEMA_SQL = (REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8")


class FakeGCSBlob:
    def __init__(self, store: "FakeGCSBucket", name: str):
        self.store = store
        self.name = name
        self.generation = 1
        self.metageneration = 1
        self.temporary_hold = False

    def exists(self) -> bool:
        return self.name in self.store.objects

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        if self.store.fail_upload_prefix and self.name.startswith(self.store.fail_upload_prefix):
            raise RuntimeError("gcs_outbox_upload_failed")
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if if_generation_match == 0 and self.name in self.store.objects:
            raise PreconditionFailed("already exists")
        self.store.objects[self.name] = raw
        self.generation += 1

    def upload_from_filename(self, path, content_type=None, if_generation_match=None):
        raw = Path(path).read_bytes()
        self.upload_from_string(raw, content_type=content_type, if_generation_match=if_generation_match)

    def download_as_bytes(self) -> bytes:
        if self.name not in self.store.objects:
            raise NotFound(self.name)
        if self.store.corrupt_readback_prefix and self.name.startswith(self.store.corrupt_readback_prefix):
            return b"corrupted-bytes"
        return self.store.objects[self.name]

    def download_to_filename(self, path):
        Path(path).write_bytes(self.download_as_bytes())

    def reload(self):
        if self.name not in self.store.objects:
            raise NotFound(self.name)
        self.temporary_hold = self.store.holds.get(self.name, False)

    def patch(self, if_generation_match=None, if_metageneration_match=None):
        self.store.holds[self.name] = bool(self.temporary_hold)
        self.metageneration += 1


class FakeGCSBucket:
    def __init__(self, name: str = "test-bucket"):
        self.name = name
        self.objects: dict[str, bytes] = {}
        self.holds: dict[str, bool] = {}
        self.fail_upload_prefix: str | None = None
        self.corrupt_readback_prefix: str | None = None
        self.list_prefixes: list[str] = []

    def bucket(self, name: str | None = None) -> "FakeGCSBucket":
        return self

    def blob(self, name: str, chunk_size=None) -> FakeGCSBlob:
        return FakeGCSBlob(self, name)

    def list_blobs(self, prefix: str = ""):
        self.list_prefixes.append(prefix)
        return [FakeGCSBlob(self, k) for k in sorted(self.objects) if k.startswith(prefix)]


class SqliteDomainDB:
    """In-memory SQLite D1 harness with optional write/read fault injection."""

    def __init__(self, schema_sql: str, *, fixed_timestamp: str | None = None):
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.fixed_timestamp = fixed_timestamp
        self.conn.executescript(self._rewrite(schema_sql))
        self.fail_writes: Exception | None = None
        self.fail_reads: Exception | None = None
        self.queries: list[str] = []
        self.writes: list[str] = []

    def _rewrite(self, sql: str) -> str:
        if self.fixed_timestamp:
            sql = sql.replace("CURRENT_TIMESTAMP", f"'{self.fixed_timestamp}'")
            sql = sql.replace("datetime('now')", f"'{self.fixed_timestamp}'")
        return sql

    def query(self, sql: str, params=None, timeout: float = 60.0) -> list[dict]:
        self.queries.append(sql)
        if self.fail_reads is not None:
            raise self.fail_reads
        cur = self.conn.execute(self._rewrite(sql), list(params or []))
        return [dict(row) for row in cur.fetchall()]

    def execute(self, sql: str, params=None, timeout: float = 60.0) -> dict:
        self.writes.append(sql)
        if self.fail_writes is not None:
            raise self.fail_writes
        cur = self.conn.execute(self._rewrite(sql), list(params or []))
        self.conn.commit()
        return {"success": True, "meta": {"changes": cur.rowcount}}

    def batch_execute(self, statements: list[tuple[str, list]]) -> dict:
        if self.fail_writes is not None:
            raise self.fail_writes
        with self.conn:
            for sql, params in statements:
                self.writes.append(sql)
                self.conn.execute(self._rewrite(sql), list(params or []))
        return {"success_count": len(statements), "error_count": 0, "partial_failure": False}

    def close(self) -> None:
        self.conn.close()


def _make_prediction_fixture(run_date: str = "2026-12-11", run_id: str = "run-1211",
                             captured_at: str = "2026-12-11T00:00:00+00:00",
                             with_nav_receipt: bool = True):
    artifact_checksum = "a" * 64
    context_checksum = "b" * 64
    pub_receipt = {"schema_version": "pub-v1", "id": "pub-1"}
    preds = {
        "2330": {
            "signal": "BUY",
            "feature_version": "formal137-pit-asof-source-quality-v3",
            "entry_price": 1000.0,
            "stop_loss": 950.0,
            "target1": 1080.0,
            "target2": 1120.0,
            "ensemble_v2": {
                "signal": "BUY",
                "signal_source": "active8_ensemble_artifact",
                "adoption_basis": "committed_paired_nav",
                "artifact_checksum": artifact_checksum,
                "nav_inference_context_checksum": context_checksum,
                "lineage_status": "complete",
                "avg_rank": 0.91,
            },
            "rank_scores": {"LightGBM": 0.88, "XGBoost": 0.94},
        },
        "2317": {
            "signal": "HOLD",
            "feature_version": "formal137-pit-asof-source-quality-v3",
            "entry_price": 200.0,
            "stop_loss": 190.0,
            "target1": 215.0,
            "target2": 225.0,
            "ensemble_v2": {
                "signal": "HOLD",
                "signal_source": "active8_ensemble_artifact",
                "adoption_basis": "committed_paired_nav",
                "artifact_checksum": artifact_checksum,
                "nav_inference_context_checksum": context_checksum,
                "lineage_status": "complete",
                "avg_rank": 0.55,
            },
            "rank_scores": {"LightGBM": 0.52, "XGBoost": 0.58},
        },
    }
    stock_id_map = {"2330": 1, "2317": 2}
    receipt = None
    if with_nav_receipt:
        outputs = [
            [sym, journal.digest(nav_exec._output(pred["ensemble_v2"]))]
            for sym, pred in sorted(preds.items())
        ]
        body = {
            "schema_version": nav_exec.SCHEMA,
            "scope": "inference_only_not_nav_maturity",
            "run_id": run_id,
            "run_date": run_date,
            "artifact_checksum": artifact_checksum,
            "publication_receipt_checksum": journal.digest(pub_receipt),
            "context_checksum": context_checksum,
            "context_captured_at": captured_at,
            "symbol_count": len(outputs),
            "outputs_checksum": journal.digest(outputs),
        }
        receipt = {**body, "execution_checksum": journal.digest(body)}
        for sym, pred in preds.items():
            pred["nav_inference_execution"] = {"symbol": sym, "receipt": receipt}
    return preds, stock_id_map, receipt


def _capacity_error() -> RuntimeError:
    return RuntimeError("D1 request failed: HTTP 500: D1_ERROR: Exceeded maximum DB size (code: 7500)")


# ── A2-7: D1 capacity classification ──────────────────────────────────────────

def test_d1_capacity_classification_never_relies_on_code_7500_alone():
    assert d1_client.is_d1_capacity_exhausted_error(_capacity_error()) is True
    assert d1_client.is_d1_capacity_exhausted_error(
        RuntimeError("Your account has exceeded D1's maximum account storage limit, please contact Cloudflare")
    ) is True
    assert d1_client.is_d1_capacity_exhausted_error(RuntimeError("SQLITE_FULL: database or disk is full")) is True
    # Hard rule: generic code 7500 without capacity wording is NEVER capacity exhaustion.
    assert d1_client.is_d1_capacity_exhausted_error(RuntimeError("D1_ERROR: no such table foo [code: 7500]")) is False
    # Capacity exhaustion is permanent, never transient or retryable even on HTTP 500.
    assert d1_client.is_transient_d1_error(_capacity_error()) is False
    assert d1_client._is_retryable_d1_response(500, "D1_ERROR: Exceeded maximum DB size") is False
    assert d1_client._is_retryable_d1_response(500, "temporary upstream failure") is True
    assert d1_client.is_transient_d1_error(RuntimeError("D1 request failed: HTTP 503: upstream")) is True


# ── T-A1, T-A2, T-A3: Normal, Learning Capacity Full + Outbox, Idempotent Drain ──

def test_t_a1_a2_a3_normal_and_learning_full_outbox_drain_with_timestamp_preservation(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr("services.predictions_run_contract.apply_run_contract", lambda stmts, *a, **k: stmts)
    bucket = FakeGCSBucket()
    cold_store = cold.ColdObjects(bucket)
    run_date = "2026-12-11"
    run_id = "run-1211"
    stamp = datetime(2026, 12, 11, 0, 15, 0, tzinfo=timezone.utc)
    paper_ts = "2026-12-11 00:15:02"
    later_drain_ts = "2026-12-11 06:20:00"  # 14:20 TW (6+ hours after serving)

    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp=paper_ts)
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL, fixed_timestamp=later_drain_ts)
    try:
        # Inject Learning capacity full during morning serving.
        learning_db.fail_writes = _capacity_error()
        defer_events: list[dict] = []
        manifest = journal.freeze_snapshot(
            signal_date=run_date,
            source_run_id=run_id,
            snapshot_kind="allocation_context",
            content={"inputs": {"x": 1}, "capture": {"status": "ok"}},
            query=learning_db.query,
            writer=learning_db.batch_execute,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            store=cold_store,
            outbox_client=bucket,
            now=stamp,
            learning_defer_sink=defer_events.append,
        )
        assert defer_events[0]["status"] == "deferred_to_outbox"
        assert paper_db.query("SELECT snapshot_id, cold_locator FROM allocation_context_manifests_v1", [])[0]["snapshot_id"] == manifest["snapshot_id"]
        assert learning_db.query("SELECT snapshot_id FROM paired_nav_frozen_manifests_v1", []) == []
        assert learning_db.query("SELECT snapshot_id FROM paired_nav_cold_objects_v1", []) == []

        # Write Paper serving predictions (Option A') and defer Learning predictions.
        preds, stock_id_map, receipt = _make_prediction_fixture(run_date=run_date, run_id=run_id)
        monkeypatch.setattr(rec_svc, "_predictions_query", learning_db.query)
        monkeypatch.setattr(rec_svc, "_predictions_execute", learning_db.execute)
        monkeypatch.setattr(rec_svc, "_predictions_batch_execute", learning_db.batch_execute)

        paper_obs: list[dict] = []
        serving_res = rec_svc.write_serving_predictions_to_paper(
            predictions=preds,
            stock_id_map=stock_id_map,
            run_date=run_date,
            producer_run_id=run_id,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            execution_sink=paper_obs.append,
        )
        assert serving_res["count"] == 2
        assert len(paper_obs) == 1
        assert paper_obs[0]["readback_verified"] is True
        assert paper_obs[0]["observation_scope"] == "paper_serving_authority"
        assert serving_res["generated_at_by_stock"] == {1: paper_ts, 2: paper_ts}

        write_statuses: list[dict] = []
        written = rec_svc.write_predictions_to_d1(
            preds,
            stock_id_map,
            run_date,
            generated_at_by_stock=serving_res["generated_at_by_stock"],
            allow_outbox_defer=True,
            producer_run_id=run_id,
            prune_stock_ids=[1, 2],
            outbox_client=bucket,
            write_status_sink=write_statuses.append,
        )
        assert written == 6  # 2 ensemble + 4 per-model rows
        assert write_statuses[0]["status"] == "deferred_to_outbox"
        assert write_statuses[0]["predictions_persistence"] == "outbox"
        assert write_statuses[0]["learning_execution_readback"] == "deferred"
        assert write_statuses[0]["error"]["capacity_exhausted"] is True
        assert write_statuses[0]["error"]["transient"] is False
        assert learning_db.query("SELECT COUNT(*) AS n FROM predictions", [])[0]["n"] == 0

        # Outbox has 2 pending entries (allocation_context_projection + predictions).
        pending = outbox.list_pending(client=bucket)
        assert [p["kind"] for p in pending] == [
            outbox.KIND_ALLOCATION_CONTEXT_PROJECTION,
            outbox.KIND_PREDICTIONS,
        ]

        # Learning D1 recovers at 14:20 TW (6+ hours later) -> drain replays verbatim original stamps!
        learning_db.fail_writes = None
        drain_1 = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
            paper_query=paper_db.query,
            now=datetime(2026, 12, 11, 6, 20, 0, tzinfo=timezone.utc),
        )
        assert drain_1["status"] == "drained"
        assert drain_1["drained_count"] == 2
        assert drain_1["failed_count"] == 0

        # Verify original stamps preserved verbatim (NOT overwritten by later_drain_ts / drain clock!).
        lm = learning_db.query("SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?", [manifest["snapshot_id"]])[0]
        assert lm["frozen_at"] == stamp.isoformat()
        assert lm["prospective"] == int(manifest["prospective"])
        lc = learning_db.query("SELECT * FROM paired_nav_cold_objects_v1 WHERE snapshot_id=?", [manifest["snapshot_id"]])[0]
        assert lc["verified_at"] == stamp.isoformat()
        assert lc["retain_until"] == (stamp + timedelta(days=cold.COLD_DAYS)).isoformat()
        lpreds = learning_db.query("SELECT stock_id, model_name, generated_at FROM predictions WHERE prediction_date=? ORDER BY stock_id, model_name", [run_date])
        assert len(lpreds) == 6
        assert all(row["generated_at"] == paper_ts for row in lpreds), f"must preserve original paper_ts={paper_ts}, got {lpreds}"
        # Post-drain Learning active8_nav_execution read_execution passes!
        post_drain_obs = nav_exec.read_execution(query=learning_db.query, receipt=receipt)
        assert post_drain_obs["readback_verified"] is True

        # Idempotency: second drain is an empty no-op with zero duplicate rows.
        drain_2 = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
            paper_query=paper_db.query,
        )
        assert drain_2["status"] == "empty"
        assert learning_db.query("SELECT COUNT(*) AS n FROM predictions WHERE prediction_date=?", [run_date])[0]["n"] == 6
    finally:
        paper_db.close()
        learning_db.close()


# ── T-A4: Fail-closed when Learning fails AND outbox upload/readback fails ───

def test_t_a4_outbox_upload_or_readback_failure_is_fail_closed(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-11 00:15:02")
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)
    learning_db.fail_writes = _capacity_error()
    try:
        # Case 1: GCS outbox upload fails -> raises fail-closed.
        bucket = FakeGCSBucket()
        bucket.fail_upload_prefix = outbox.OUTBOX_PREFIX
        with pytest.raises(RuntimeError, match="gcs_outbox_upload_failed"):
            journal.freeze_snapshot(
                signal_date="2026-12-11",
                source_run_id="run-fail-outbox",
                snapshot_kind="allocation_context",
                content={"inputs": {"x": 1}},
                query=learning_db.query,
                writer=learning_db.batch_execute,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
                store=cold.ColdObjects(bucket),
                outbox_client=bucket,
                now=datetime(2026, 12, 11, 0, 15, 0, tzinfo=timezone.utc),
            )
        # Case 2: GCS outbox readback corrupted -> raises fail-closed.
        bucket2 = FakeGCSBucket()
        bucket2.corrupt_readback_prefix = outbox.OUTBOX_PREFIX
        with pytest.raises(RuntimeError, match="learning_outbox_readback_bytes_mismatch"):
            outbox.enqueue(
                kind=outbox.KIND_PREDICTIONS,
                signal_date="2026-12-11",
                run_id="run-corrupt",
                entry_id="e1",
                payload={"x": 1},
                client=bucket2,
            )
    finally:
        paper_db.close()
        learning_db.close()


# ── T-A5: Fail-closed when Paper write or readback fails ─────────────────────

def test_t_a5_paper_write_or_readback_failure_is_fail_closed(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-11 00:15:02")
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)  # Healthy Learning DB!
    try:
        paper_db.fail_writes = RuntimeError("paper_d1_write_failed")
        with pytest.raises(RuntimeError, match="paper_d1_write_failed"):
            journal.freeze_snapshot(
                signal_date="2026-12-11",
                source_run_id="run-paper-fail",
                snapshot_kind="allocation_context",
                content={"inputs": {"x": 1}},
                query=learning_db.query,
                writer=learning_db.batch_execute,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
                store=cold.ColdObjects(bucket),
                outbox_client=bucket,
                now=datetime(2026, 12, 11, 0, 15, 0, tzinfo=timezone.utc),
            )
        preds, stock_id_map, _ = _make_prediction_fixture()
        with pytest.raises(RuntimeError, match="paper_d1_write_failed"):
            rec_svc.write_serving_predictions_to_paper(
                predictions=preds,
                stock_id_map=stock_id_map,
                run_date="2026-12-11",
                producer_run_id="run-1211",
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
            )
    finally:
        paper_db.close()
        learning_db.close()


# ── Option A' Integrity Checks (Paper readback, timing gate, no outbox self-verify) ──

def test_option_a_prime_paper_readback_and_timing_gates():
    preds, stock_id_map, receipt = _make_prediction_fixture(
        run_date="2026-12-11", run_id="run-1211", captured_at="2026-12-11T00:15:00+00:00"
    )
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-11 00:15:05")
    try:
        res = rec_svc.write_serving_predictions_to_paper(
            predictions=preds,
            stock_id_map=stock_id_map,
            run_date="2026-12-11",
            producer_run_id="run-1211",
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        assert res["nav_observation"]["observation_scope"] == "paper_serving_authority"
        # 1. Tamper stored Paper forecast_data -> read_serving_execution fails closed.
        paper_db.execute(
            "UPDATE premarket_serving_predictions_v1 SET forecast_data=replace(forecast_data, '0.91', '0.11') WHERE stock_id=1",
            [],
        )
        with pytest.raises(ValueError, match="active8_nav_execution_output_readback_mismatch"):
            nav_exec.read_serving_execution(query=paper_db.query, receipt=receipt)

        # 2. Restore clean rows, then backdate generated_at before captured_at -> timing gate fails closed!
        rec_svc.write_serving_predictions_to_paper(
            predictions=preds,
            stock_id_map=stock_id_map,
            run_date="2026-12-11",
            producer_run_id="run-1211",
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        paper_db.execute(
            "UPDATE premarket_serving_predictions_v1 SET generated_at='2026-12-11 00:10:00' WHERE stock_id=1",
            [],
        )
        with pytest.raises(ValueError, match="active8_nav_execution_row_mismatch"):
            nav_exec.read_serving_execution(query=paper_db.query, receipt=receipt)

        # 3. Future generated_at > observed_at -> timing gate fails closed!
        paper_db.execute(
            "UPDATE premarket_serving_predictions_v1 SET generated_at='2026-12-11 00:20:00' WHERE stock_id=1",
            [],
        )
        with pytest.raises(ValueError, match="active8_nav_execution_row_mismatch"):
            nav_exec.read_serving_execution(query=paper_db.query, receipt=receipt)
    finally:
        paper_db.close()


# ── T-A7 + T-A8: Drain readback mismatch keeps pending + verify_v2 waiting gate ──

def test_t_a7_a8_drain_failure_keeps_pending_and_verify_v2_waits(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    preds, stock_id_map, receipt = _make_prediction_fixture(
        run_date="2026-12-08", run_id="run-1208", captured_at="2026-12-08T00:00:00+00:00"
    )
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-08 00:15:02")
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL, fixed_timestamp="2026-12-08 06:20:00")
    try:
        serving = rec_svc.write_serving_predictions_to_paper(
            predictions=preds,
            stock_id_map=stock_id_map,
            run_date="2026-12-08",
            producer_run_id="run-1208",
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        learning_db.fail_writes = _capacity_error()
        monkeypatch.setattr(rec_svc, "_predictions_query", learning_db.query)
        monkeypatch.setattr(rec_svc, "_predictions_execute", learning_db.execute)
        monkeypatch.setattr(rec_svc, "_predictions_batch_execute", learning_db.batch_execute)
        monkeypatch.setattr("services.predictions_run_contract.apply_run_contract", lambda stmts, *a, **k: stmts)

        rec_svc.write_predictions_to_d1(
            preds, stock_id_map, "2026-12-08",
            generated_at_by_stock=serving["generated_at_by_stock"],
            allow_outbox_defer=True,
            producer_run_id="run-1208",
            prune_stock_ids=[1, 2],
            outbox_client=bucket,
        )

        # T-A7: drain while Learning still full -> fails, stays pending, emits advisory.
        drain_fail = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
            paper_query=paper_db.query,
        )
        assert drain_fail["status"] == "failed"
        assert drain_fail["pending_count"] == 1
        assert len(drain_fail["advisories"]) == 1
        assert len(outbox.list_pending(client=bucket, kind=outbox.KIND_PREDICTIONS)) == 1

        # T-A8: verify_v2 checks window [2026-12-01, 2026-12-09] -> returns status='waiting' (NEVER skipped/ok!).
        monkeypatch.setattr(
            vp.verify_service,
            "_resolve_verification_prediction_window",
            lambda as_of, lookback, stale_grace_days=10: ("2026-12-01", "2026-12-09"),
        )
        res = asyncio.run(vp.run_verify_v2(run_date="2026-12-15", outbox_client=bucket))
        assert res["status"] == "waiting"
        assert res["reason"] == "learning_outbox_pending"
        assert res["pending_outbox_dates"] == ["2026-12-08"]
        cb_status, cb_reason = verify_job_main.classify_verify_callback_status(res, run_date="2026-12-15")
        assert cb_status == "waiting"
        assert "learning_outbox_pending" in (cb_reason or "")
        assert "2026-12-08" in (cb_reason or "")

        # Now Learning recovers and drains -> verify_v2 no longer waits.
        learning_db.fail_writes = None
        drain_ok = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
            paper_query=paper_db.query,
        )
        assert drain_ok["status"] == "drained"
        assert outbox.pending_prediction_dates_for_window(min_date="2026-12-01", max_date="2026-12-09", client=bucket) == []
    finally:
        paper_db.close()
        learning_db.close()


# ── T-A3 postclose dispatch_day calls drain_pending before launching jobs ────

def test_postclose_dispatch_day_drains_learning_outbox_before_jobs(f, monkeypatch):
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)
    storage, state, _ = prepared_pub(f)
    # Add a valid serving-publication with Phase A serving fields.
    state["metrics"].update(
        serving_predictions_count=2,
        serving_predictions_checksum="e" * 64,
        predictions_persistence="outbox",
    )
    receipt = owner.read_seal(state["run_date"], state["producer_run_id"], client=storage)
    owner.immutable(
        storage.blob(owner.prefix(state["run_date"], state["producer_run_id"]) + "/morning-input.json"),
        owner.json_bytes({"receipt": receipt, "context": state["premarket_context"]}),
    )
    pub = publication.record(state, client=storage)
    assert pub["closure"]["predictions_persistence"] == "outbox"
    assert pub["closure"]["serving_predictions_count"] == 2
    assert pub["closure"]["serving_predictions_checksum"] == "e" * 64
    postclose.enqueue(state, client=storage)

    call_order: list[str] = []
    def fake_drain(**kwargs):
        call_order.append("drain")
        return {"status": "drained", "drained_count": 1, "failed_count": 0, "pending_count": 0, "drained": [], "failed": [], "advisories": []}
    monkeypatch.setattr(outbox, "drain_pending", fake_drain)

    jobs = Jobs()
    orig_run_job = jobs.run_job
    def tracked_run_job(**kwargs):
        call_order.append("dispatch_job")
        return orig_run_job(**kwargs)
    jobs.run_job = tracked_run_job
    storage.list_blobs = lambda prefix="": [SimpleNamespace(name=k) for k, b in sorted(storage.blobs.items()) if k.startswith(prefix) and b.raw is not None]

    res = postclose.dispatch_day(
        state["premarket_context"]["trade_date"],
        jobs_client=jobs,
        client=storage,
        now=datetime(2026, 10, 2, 6, 20, tzinfo=timezone.utc),
    )
    assert res["status"] == "dispatched"
    assert res["learning_outbox_drain"]["drained_count"] == 1
    assert call_order == ["drain", "dispatch_job"]


# ── N2: l4_replan reads Paper allocation_context_manifests_v1 + GCS cold_locator ──

def test_n2_l4_replan_reads_from_paper_and_gcs_when_learning_fails(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    cold_store = cold.ColdObjects(bucket)
    monkeypatch.setattr(cold, "production_store", lambda: cold_store)

    recs, policy, history = l4_fixture()
    from services.l4_distribution_runtime import run as run_l4
    source = run_l4(recs, policy, return_history=history)[0]["_l4_portfolio_plan"]
    inputs = {"recommendations": recs, "alpha_policy": {"l4Distribution": policy}, "return_history": history, "opb_reward_ledger": []}

    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL)
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)
    learning_db.fail_writes = _capacity_error()
    try:
        # Freeze allocation_context with Learning full -> Paper + GCS succeed, Learning deferred!
        manifest = journal.freeze_snapshot(
            signal_date=source["signal_date"],
            source_run_id="run-replan",
            snapshot_kind="allocation_context",
            content={"inputs": inputs},
            query=learning_db.query,
            writer=learning_db.batch_execute,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            store=cold_store,
            outbox_client=bucket,
            now=datetime(2026, 9, 11, 0, 15, 0, tzinfo=timezone.utc),
        )
        # Seed activated L4 plan + head in Paper DB.
        paper_db.execute(
            "INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)",
            [source["plan_id"], source["signal_date"], source["policy_identity"], manifest["snapshot_id"], json.dumps(source)],
        )
        paper_db.execute("INSERT INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,?)", [source["plan_id"]])

        # Break Learning reads AND writes completely!
        def broken_learning(*a, **k):
            raise _capacity_error()
        broken_learning_ns = SimpleNamespace(query=broken_learning)

        account = deepcopy(policy["runtime"]["account"])
        account.update(
            active_plan_id=source["plan_id"],
            risk_limits={"exposure_cap": 0.8, "name_cap": 0.3, "max_positions": 2, "min_trade_value": 30000},
            fees={"buy_cost": 0.001, "sell_cost": 0.004},
        )
        published = []
        result = replan(
            plan_id=source["plan_id"],
            veto_symbols=["B"],
            reason="debate_reject",
            paper=paper_db,
            learning=broken_learning_ns,
            account_reader=lambda _: deepcopy(account),
            publisher=lambda p, s: published.append((p, s)),
            leases=LeaseDB(),
        )
        assert result["status"] == "replanned"
        assert len(published) == 1
        assert published[0][0]["weights"]["B"] == 0
    finally:
        paper_db.close()
        learning_db.close()


# ── AQ-2: Same-run memory overlay + outbox for paired_nav_daily_journal_v1 ──

def test_aq2_journal_overlay_and_outbox_with_missing_prev_receipt_fail_closed(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)
    try:
        pair_id = "pair-aq2"
        session_date = "2026-12-11"
        exec_snapshot_id = "1" * 64
        receipt_snapshot_id = journal.digest(["execution_receipt", session_date, exec_snapshot_id])
        exec_payload = {
            "snapshot_id": exec_snapshot_id,
            "session_date": session_date,
            "pair_id": pair_id,
            "candidate_checksum": "c" * 64,
            "baseline_checksum": "b" * 64,
            "execution_owner_version": "v1",
            "configuration_checksum": "d" * 64,
            "observed_at": "2026-12-11T05:35:00+00:00",
            "native_state_objects": {"baseline": "obj-b", "candidate": "obj-c"},
            "native_state_checksums": {"baseline": "e" * 64, "candidate": "f" * 64},
            "native_holding_symbols_v1": {"baseline": ["2330"], "candidate": ["2317", "2330"]},
        }
        reg_payload = {
            "pair_id": pair_id,
            "session_date": session_date,
            "candidate_checksum": "c" * 64,
            "baseline_checksum": "b" * 64,
            "execution_owner_version": "v1",
            "configuration_checksum": "d" * 64,
        }
        journal_obj = {
            "schema_version": journal.SCHEMA,
            "pair_id": pair_id,
            "session_date": session_date,
            "pair_identity": {
                "pair_id": pair_id,
                "candidate_checksum": "c" * 64,
                "baseline_checksum": "b" * 64,
                "execution_owner_version": "v1",
                "configuration_checksum": "d" * 64,
            },
            "snapshot_id": exec_snapshot_id,
            "previous_checksum": None,
            "execution_checksum": journal.digest(exec_payload),
        }
        encoded = journal.encode(journal_obj)
        checksum = journal.digest(journal_obj)

        monkeypatch.setattr(
            native_carry,
            "read_snapshot",
            lambda q, sid: {"payload": {"content": exec_payload if sid == receipt_snapshot_id else reg_payload}},
        )

        # 1. With checksum-verified same-run overlay, read_native_carry succeeds even when Learning journal table is empty!
        overlay = {
            (pair_id, session_date): {
                "pair_id": pair_id,
                "session_date": session_date,
                "snapshot_id": exec_snapshot_id,
                "previous_checksum": None,
                "payload_json": encoded,
                "payload_checksum": checksum,
            }
        }
        carry = native_carry.read_native_carry(
            pair_id=pair_id,
            signal_date=session_date,
            query=learning_db.query,
            objects=None,
            now=datetime(2026, 12, 11, 6, 0, 0, tzinfo=timezone.utc),
            holdings_only=True,
            journal_overlay=overlay,
        )
        assert carry["holdings"] == {"baseline": ["2330"], "candidate": ["2317", "2330"]}

        # 2. Tampered overlay checksum -> fail-closed!
        bad_overlay = deepcopy(overlay)
        bad_overlay[(pair_id, session_date)]["payload_checksum"] = "0" * 64
        with pytest.raises(ValueError, match="paired_native_carry_journal_gap_or_corrupt"):
            native_carry.read_native_carry(
                pair_id=pair_id,
                signal_date=session_date,
                query=learning_db.query,
                objects=None,
                now=datetime(2026, 12, 11, 6, 0, 0, tzinfo=timezone.utc),
                holdings_only=True,
                journal_overlay=bad_overlay,
            )

        # 3. Missing previous day's receipt (execution_pair exists, no journal & no overlay) -> fail-closed!
        learning_db.execute(
            "INSERT INTO paired_nav_frozen_manifests_v1(snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind) VALUES(?,?,?,?,?,?,?,?)",
            [exec_snapshot_id, "2026-12-10", pair_id, "2026-12-10T00:00:00+00:00", "a" * 64, 1, 1, "execution_pair"],
        )
        with pytest.raises(ValueError, match="paired_native_previous_session_not_materialized"):
            native_carry.read_native_carry(
                pair_id=pair_id,
                signal_date=session_date,
                query=learning_db.query,
                objects=None,
                now=datetime(2026, 12, 11, 6, 0, 0, tzinfo=timezone.utc),
                holdings_only=True,
                journal_overlay={},
            )

        # 4. Outbox enqueue + drain writes exact journal row to Learning D1.
        outbox.enqueue_daily_journal(
            pair_id=pair_id,
            session_date=session_date,
            snapshot_id=exec_snapshot_id,
            previous_checksum=None,
            payload_json=encoded,
            payload_checksum=checksum,
            error=_capacity_error(),
            client=bucket,
        )
        drain = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
        )
        assert drain["status"] == "drained"
        rows = learning_db.query("SELECT * FROM paired_nav_daily_journal_v1 WHERE pair_id=?", [pair_id])
        assert len(rows) == 1 and rows[0]["payload_checksum"] == checksum and rows[0]["payload_json"] == encoded
    finally:
        learning_db.close()


# ── N4: _published_scope + W3 OPB advisory contract ──────────────────────────

def test_n4_published_scope_and_w3_opb_advisory_contract(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    cold_store = cold.ColdObjects(bucket)
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL)
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)
    learning_db.fail_writes = _capacity_error()
    try:
        # Defer path inside _published_scope never populates phantom Learning manifest -> never raises readback_conflict.
        token = journal._published_scope.set({"snapshot_id": journal.digest(["allocation_context", "2026-12-11", "run-n4"]), "saved": None})
        try:
            manifest = journal.freeze_snapshot(
                signal_date="2026-12-11",
                source_run_id="run-n4",
                snapshot_kind="allocation_context",
                content={"inputs": {"a": 1}},
                query=learning_db.query,
                writer=learning_db.batch_execute,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
                store=cold_store,
                outbox_client=bucket,
                now=datetime(2026, 12, 11, 0, 15, 0, tzinfo=timezone.utc),
            )
            assert journal._published_scope.get()["saved"] is None
            with pytest.raises(RuntimeError, match="paired_nav_manifest_missing"):
                journal.read_snapshot(learning_db.query, manifest["snapshot_id"])
            # Reading from Paper succeeds cleanly.
            restored = journal.read_allocation_context_from_paper(paper_db.query, manifest["snapshot_id"], store=cold_store)
            assert restored["payload"]["content"] == {"inputs": {"a": 1}}
        finally:
            journal._published_scope.reset(token)

        # Static contract: daily_pipeline_v2.py serving phases do not call read_snapshot on Learning.
        dp_src = (REPO_ROOT / "ml-controller" / "graphs" / "daily_pipeline_v2.py").read_text(encoding="utf-8")
        assert "read_snapshot(" not in dp_src

        # W3 + Learning outbox advisories are classified as advisory, never critical.
        classified = dp.classify_pipeline_terminal_errors([
            "opb_pre_plan_replay:degraded",
            "learning_outbox:predictions_deferred:RuntimeError",
            "learning_outbox:allocation_context_projection_deferred:abc",
        ])
        assert classified["critical"] == []
        assert len(classified["advisory"]) == 3
    finally:
        paper_db.close()
        learning_db.close()


# ── A4-3: Local Fault-Injection End-to-End Parity Drill ──────────────────────

def test_a4_3_local_fault_injection_parity_drill(monkeypatch):
    """Normal path vs Learning-full fault+drain path produce row-for-row identical Learning & Paper state."""
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr("services.predictions_run_contract.apply_run_contract", lambda stmts, *a, **k: stmts)

    run_date = "2026-12-11"
    run_id = "drill-2026-12-11"
    stamp = datetime(2026, 12, 11, 0, 15, 0, tzinfo=timezone.utc)
    paper_ts = "2026-12-11 00:15:02"
    drain_clock = datetime(2026, 12, 11, 6, 20, 0, tzinfo=timezone.utc)

    def run_scenario(*, inject_learning_full: bool) -> dict:
        bucket = FakeGCSBucket()
        cold_store = cold.ColdObjects(bucket)
        paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp=paper_ts)
        learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL, fixed_timestamp="2026-12-11 06:20:00")
        try:
            if inject_learning_full:
                learning_db.fail_writes = _capacity_error()
            manifest = journal.freeze_snapshot(
                signal_date=run_date,
                source_run_id=run_id,
                snapshot_kind="allocation_context",
                content={"inputs": {"k": "v"}, "capture": {"status": "ok"}},
                query=learning_db.query,
                writer=learning_db.batch_execute,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
                store=cold_store,
                outbox_client=bucket,
                now=stamp,
            )
            preds, stock_id_map, _ = _make_prediction_fixture(run_date=run_date, run_id=run_id)
            monkeypatch.setattr(rec_svc, "_predictions_query", learning_db.query)
            monkeypatch.setattr(rec_svc, "_predictions_execute", learning_db.execute)
            monkeypatch.setattr(rec_svc, "_predictions_batch_execute", learning_db.batch_execute)
            serving = rec_svc.write_serving_predictions_to_paper(
                predictions=preds,
                stock_id_map=stock_id_map,
                run_date=run_date,
                producer_run_id=run_id,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
            )
            statuses: list[dict] = []
            rec_svc.write_predictions_to_d1(
                preds, stock_id_map, run_date,
                generated_at_by_stock=serving["generated_at_by_stock"],
                allow_outbox_defer=True,
                producer_run_id=run_id,
                prune_stock_ids=[1, 2],
                outbox_client=bucket,
                write_status_sink=statuses.append,
            )
            if inject_learning_full:
                assert statuses[0]["predictions_persistence"] == "outbox"
                learning_db.fail_writes = None
                drain_res = outbox.drain_pending(
                    client=bucket,
                    learning_query=learning_db.query,
                    learning_writer=learning_db.batch_execute,
                    paper_query=paper_db.query,
                    now=drain_clock,
                )
                assert drain_res["status"] == "drained"
            else:
                assert statuses[0]["predictions_persistence"] == "learning"

            return {
                "paper_manifests": paper_db.query("SELECT * FROM allocation_context_manifests_v1 ORDER BY snapshot_id", []),
                "paper_preds": paper_db.query("SELECT * FROM premarket_serving_predictions_v1 ORDER BY stock_id", []),
                "learning_manifests": learning_db.query("SELECT * FROM paired_nav_frozen_manifests_v1 ORDER BY snapshot_id", []),
                "learning_cold_objects": learning_db.query("SELECT * FROM paired_nav_cold_objects_v1 ORDER BY snapshot_id", []),
                "learning_cold_views": learning_db.query("SELECT * FROM paired_nav_cold_views_v1 ORDER BY snapshot_id, part_no", []),
                "learning_preds": learning_db.query(
                    "SELECT stock_id,model_name,generated_at,prediction_date,horizon,direction_accuracy,"
                    "forecast_data,entry_price,stop_loss,target1,target2,trade_signal,feature_version,signal_raw "
                    "FROM predictions ORDER BY stock_id, model_name",
                    [],
                ),
                "serving_checksum": serving["checksum"],
                "snapshot_id": manifest["snapshot_id"],
            }
        finally:
            paper_db.close()
            learning_db.close()

    normal = run_scenario(inject_learning_full=False)
    fault_and_drain = run_scenario(inject_learning_full=True)
    assert fault_and_drain == normal


# ── CR r2 F1: Idempotent Paper allocation_context backfill + consumer readiness ──

def test_f1_backfill_paper_allocation_manifests_idempotent_readback_and_consumers(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    cold_store = cold.ColdObjects(bucket)
    monkeypatch.setattr(cold, "production_store", lambda: cold_store)

    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL)
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL)
    try:
        # Pre-cutover legacy freeze: writes ONLY to Learning D1 + GCS cold object (paper_query/paper_writer omitted).
        pre_cutover_date = "2026-12-18"
        run_id = "run-pre-cutover-1218"
        stamp = datetime(2026, 12, 18, 0, 15, 0, tzinfo=timezone.utc)
        manifest = journal.freeze_snapshot(
            signal_date=pre_cutover_date,
            source_run_id=run_id,
            snapshot_kind="allocation_context",
            content={"inputs": {"recommendations": [{"symbol": "2330"}]}},
            query=learning_db.query,
            writer=learning_db.batch_execute,
            store=cold_store,
            now=stamp,
        )
        sid = manifest["snapshot_id"]

        # Non-allocation_context manifest must NOT be copied by backfill.
        learning_db.execute(
            "INSERT INTO paired_nav_frozen_manifests_v1(snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind) "
            "VALUES(?,?,?,?,?,?,?,?)",
            ["e" * 64, pre_cutover_date, "pair-x", stamp.isoformat(), "f" * 64, 1, 1, "execution_pair"],
        )

        # Before backfill: Paper has 0 rows; Paper consumers fail.
        assert paper_db.query("SELECT * FROM allocation_context_manifests_v1", []) == []
        with pytest.raises(RuntimeError, match="paired_nav_paper_manifest_missing"):
            journal.read_allocation_context_from_paper(paper_db.query, sid, store=cold_store)

        # Dry-run inspects without mutating Paper.
        dry = backfill_mod.backfill_paper_allocation_manifests(
            learning_query=learning_db.query,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            dry_run=True,
        )
        assert dry["status"] == "dry_run"
        assert dry["source_count"] == 1
        assert dry["to_insert_count"] == 1
        assert dry["inserted_count"] == 0
        assert paper_db.query("SELECT * FROM allocation_context_manifests_v1", []) == []

        # Live backfill writes Paper + verifies row-for-row readback + verifies GCS consumer.
        res1 = backfill_mod.backfill_paper_allocation_manifests(
            learning_query=learning_db.query,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            verify_gcs=True,
            store=cold_store,
        )
        assert res1["status"] == "backfilled"
        assert res1["source_count"] == 1
        assert res1["inserted_count"] == 1
        assert res1["verified_count"] == 1
        assert res1["gcs_verified_count"] == 1

        # Second run is idempotent (0 inserts, 1 already_present, still verified).
        res2 = backfill_mod.backfill_paper_allocation_manifests(
            learning_query=learning_db.query,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        assert res2["inserted_count"] == 0
        assert res2["already_present_count"] == 1
        assert res2["verified_count"] == 1

        # Consumer proof with Learning completely broken:
        # 1) read_allocation_context_from_paper (used by l4_replan & paired_nav_collection) succeeds!
        restored = journal.read_allocation_context_from_paper(paper_db.query, sid, store=cold_store)
        assert restored["manifest"]["snapshot_id"] == sid
        assert restored["payload"]["content"]["inputs"]["recommendations"][0]["symbol"] == "2330"

        # 2) freeze_snapshot idempotent reuse (called by paired_nav_collection) finds Paper manifest
        #    and returns ready even when Learning throws!
        def broken_learning(*a, **k):
            raise _capacity_error()
        reused = journal.freeze_snapshot(
            signal_date=pre_cutover_date,
            source_run_id=run_id,
            snapshot_kind="allocation_context",
            content={"inputs": {"recommendations": [{"symbol": "2330"}]}},
            query=broken_learning,
            writer=broken_learning,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
            store=cold_store,
            now=stamp,
        )
        assert reused["snapshot_id"] == sid
        assert reused["manifest_checksum"] == manifest["payload_checksum"]

        # Fail-closed checks:
        # (a) Missing cold object in Learning -> raises.
        orphan_id = "1" * 64
        learning_db.execute(
            "INSERT INTO paired_nav_frozen_manifests_v1(snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind) "
            "VALUES(?,?,?,?,?,?,?,?)",
            [orphan_id, "2026-12-17", "run-orphan", stamp.isoformat(), "2" * 64, 1, 1, "allocation_context"],
        )
        with pytest.raises(RuntimeError, match="backfill_allocation_context_cold_object_missing"):
            backfill_mod.backfill_paper_allocation_manifests(
                learning_query=learning_db.query,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
            )

        # (b) Checksum mismatch between Learning manifest and cold object -> raises.
        learning_db.execute(
            "INSERT INTO paired_nav_cold_objects_v1(snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            [
                orphan_id,
                "3" * 64,
                "paired-nav-cold/v1/bad.json.gz",
                128,
                1,
                "allocation_proof_v1",
                "4" * 64,
                1,
                stamp.isoformat(),
                (stamp + timedelta(days=cold.COLD_DAYS)).isoformat(),
            ],
        )
        with pytest.raises(RuntimeError, match="backfill_allocation_context_checksum_mismatch"):
            backfill_mod.backfill_paper_allocation_manifests(
                learning_query=learning_db.query,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
            )
    finally:
        paper_db.close()
        learning_db.close()


# ── CR r2 F2: Parameterized retention prune + EXPLAIN QUERY PLAN PK index SEARCH ──

def test_f2_serving_predictions_retention_prune_and_explain_query_plan():
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-20 00:15:02")
    try:
        # 1. EXPLAIN QUERY PLAN must use PK index SEARCH, never a full table SCAN.
        plan_rows = paper_db.query(
            "EXPLAIN QUERY PLAN DELETE FROM premarket_serving_predictions_v1 WHERE prediction_date < ?",
            ["2026-12-06"],
        )
        plan_details = " | ".join(str(r.get("detail") or "") for r in plan_rows)
        assert "SEARCH" in plan_details.upper(), f"expected indexed SEARCH, got: {plan_details}"
        assert "SCAN" not in plan_details.upper(), f"unexpected table SCAN: {plan_details}"

        # Seed rows across expired (< 2026-12-06), boundary (== 2026-12-06), and recent dates.
        for day, run_id in [("2026-11-30", "run-old-1"), ("2026-12-05", "run-old-2"), ("2026-12-06", "run-keep-boundary"), ("2026-12-19", "run-keep-recent")]:
            preds, stock_id_map, _ = _make_prediction_fixture(run_date=day, run_id=run_id)
            rec_svc.write_serving_predictions_to_paper(
                predictions=preds,
                stock_id_map=stock_id_map,
                run_date=day,
                producer_run_id=run_id,
                paper_query=paper_db.query,
                paper_writer=paper_db.batch_execute,
                retention_days=None,
            )
        assert sorted({r["prediction_date"] for r in paper_db.query("SELECT prediction_date FROM premarket_serving_predictions_v1", [])}) == [
            "2026-11-30", "2026-12-05", "2026-12-06", "2026-12-19"
        ]

        # 2. Integrated retention inside write_serving_predictions_to_paper (default 14 days for 2026-12-20 -> cutoff 2026-12-06).
        preds_20, stock_id_map, _ = _make_prediction_fixture(run_date="2026-12-20", run_id="run-1220")
        res = rec_svc.write_serving_predictions_to_paper(
            predictions=preds_20,
            stock_id_map=stock_id_map,
            run_date="2026-12-20",
            producer_run_id="run-1220",
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        assert res["retention_cutoff_date"] == "2026-12-06"
        remaining_dates = sorted({r["prediction_date"] for r in paper_db.query("SELECT prediction_date FROM premarket_serving_predictions_v1", [])})
        assert remaining_dates == ["2026-12-06", "2026-12-19", "2026-12-20"]

        # 3. Standalone prune helper deletes strictly < cutoff_date while retaining >= cutoff_date.
        prune_res = rec_svc.prune_premarket_serving_predictions(
            cutoff_date="2026-12-19",
            paper_writer=paper_db.batch_execute,
        )
        assert prune_res == {"cutoff_date": "2026-12-19", "status": "pruned"}
        remaining_after_prune = sorted({r["prediction_date"] for r in paper_db.query("SELECT prediction_date FROM premarket_serving_predictions_v1", [])})
        assert remaining_after_prune == ["2026-12-19", "2026-12-20"]

        with pytest.raises(ValueError, match="premarket_serving_predictions_retention_invalid"):
            rec_svc.compute_serving_predictions_cutoff_date("2026-12-20", 0)
    finally:
        paper_db.close()


# ── CR r2 F3: Deterministic same-day predictions outbox dedup (both orderings + same-run retry) ──

@pytest.mark.parametrize("run_a_id,run_b_id", [
    ("run-alpha-first", "run-zeta-second"),   # A sorts before B (Paper holds B)
    ("run-zeta-first", "run-alpha-second"),   # B sorts before A (Paper holds B)
])
def test_f3_outbox_predictions_deterministic_same_day_dedup_both_orders(monkeypatch, run_a_id, run_b_id):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr("services.predictions_run_contract.apply_run_contract", lambda stmts, *a, **k: stmts)

    run_date = "2026-12-11"
    bucket = FakeGCSBucket()
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-11 00:10:00")
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL, fixed_timestamp="2026-12-11 06:20:00")
    try:
        learning_db.fail_writes = _capacity_error()
        monkeypatch.setattr(rec_svc, "_predictions_query", learning_db.query)
        monkeypatch.setattr(rec_svc, "_predictions_execute", learning_db.execute)
        monkeypatch.setattr(rec_svc, "_predictions_batch_execute", learning_db.batch_execute)

        # Attempt 1 (run_a) writes Paper at 00:10:00 and defers to outbox.
        preds_a, stock_id_map, _ = _make_prediction_fixture(run_date=run_date, run_id=run_a_id)
        preds_a["2330"]["entry_price"] = 990.0
        serving_a = rec_svc.write_serving_predictions_to_paper(
            predictions=preds_a,
            stock_id_map=stock_id_map,
            run_date=run_date,
            producer_run_id=run_a_id,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        rec_svc.write_predictions_to_d1(
            preds_a,
            stock_id_map,
            run_date,
            generated_at_by_stock=serving_a["generated_at_by_stock"],
            allow_outbox_defer=True,
            producer_run_id=run_a_id,
            prune_stock_ids=[1, 2],
            outbox_client=bucket,
        )

        # Attempt 2 (run_b) supersedes Paper at 00:25:00 with different entry_price=1050.0 and defers to outbox.
        paper_db.fixed_timestamp = "2026-12-11 00:25:00"
        preds_b, _, _ = _make_prediction_fixture(run_date=run_date, run_id=run_b_id)
        preds_b["2330"]["entry_price"] = 1050.0
        serving_b = rec_svc.write_serving_predictions_to_paper(
            predictions=preds_b,
            stock_id_map=stock_id_map,
            run_date=run_date,
            producer_run_id=run_b_id,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        rec_svc.write_predictions_to_d1(
            preds_b,
            stock_id_map,
            run_date,
            generated_at_by_stock=serving_b["generated_at_by_stock"],
            allow_outbox_defer=True,
            producer_run_id=run_b_id,
            prune_stock_ids=[1, 2],
            outbox_client=bucket,
        )

        # Both entries exist pending in outbox for the same day.
        assert len(outbox.list_pending(client=bucket, kind=outbox.KIND_PREDICTIONS)) == 2

        # Learning recovers and drains -> REGARDLESS of blob sort order, Learning equals run_b (Paper authority)!
        learning_db.fail_writes = None
        drain = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=learning_db.batch_execute,
            paper_query=paper_db.query,
        )
        assert drain["status"] == "drained"
        assert drain["drained_count"] == 2
        statuses = {d["status"] for d in drain["drained"]}
        assert statuses == {"replayed", "superseded"}
        superseded = [d for d in drain["drained"] if d["status"] == "superseded"][0]
        assert superseded["entry_producer_run_id"] == run_a_id
        assert superseded["authoritative_producer_run_id"] == run_b_id
        assert superseded["row_count"] == 0

        # Verify Learning predictions match run_b (entry_price=1050.0, generated_at=00:25:00).
        lrows = learning_db.query(
            "SELECT stock_id, model_name, entry_price, generated_at FROM predictions WHERE prediction_date=? AND stock_id=1 AND model_name='ensemble'",
            [run_date],
        )
        assert len(lrows) == 1
        assert lrows[0]["entry_price"] == 1050.0
        assert lrows[0]["generated_at"] == "2026-12-11 00:25:00"
    finally:
        paper_db.close()
        learning_db.close()


def test_f3_same_run_retry_and_already_present_learning_dedup(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    monkeypatch.setattr("services.predictions_run_contract.apply_run_contract", lambda stmts, *a, **k: stmts)

    run_date = "2026-12-12"
    run_id = "run-same-id"
    bucket = FakeGCSBucket()
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-12 00:10:00")
    learning_db = SqliteDomainDB(LEARNING_SCHEMA_SQL, fixed_timestamp="2026-12-12 06:20:00")
    try:
        learning_db.fail_writes = _capacity_error()
        monkeypatch.setattr(rec_svc, "_predictions_query", learning_db.query)
        monkeypatch.setattr(rec_svc, "_predictions_execute", learning_db.execute)
        monkeypatch.setattr(rec_svc, "_predictions_batch_execute", learning_db.batch_execute)

        # Attempt 1 with same run_id at 00:10:00 deferred to outbox.
        preds_1, stock_id_map, _ = _make_prediction_fixture(run_date=run_date, run_id=run_id)
        preds_1["2330"]["entry_price"] = 980.0
        serving_1 = rec_svc.write_serving_predictions_to_paper(
            predictions=preds_1, stock_id_map=stock_id_map, run_date=run_date, producer_run_id=run_id,
            paper_query=paper_db.query, paper_writer=paper_db.batch_execute,
        )
        rec_svc.write_predictions_to_d1(
            preds_1, stock_id_map, run_date,
            generated_at_by_stock=serving_1["generated_at_by_stock"],
            allow_outbox_defer=True, producer_run_id=run_id, prune_stock_ids=[1, 2], outbox_client=bucket,
        )

        # Attempt 2 with SAME run_id at 00:22:00: Learning has ALREADY recovered and wrote directly!
        paper_db.fixed_timestamp = "2026-12-12 00:22:00"
        learning_db.fail_writes = None
        preds_2, _, _ = _make_prediction_fixture(run_date=run_date, run_id=run_id)
        preds_2["2330"]["entry_price"] = 1020.0
        serving_2 = rec_svc.write_serving_predictions_to_paper(
            predictions=preds_2, stock_id_map=stock_id_map, run_date=run_date, producer_run_id=run_id,
            paper_query=paper_db.query, paper_writer=paper_db.batch_execute,
        )
        rec_svc.write_predictions_to_d1(
            preds_2, stock_id_map, run_date,
            generated_at_by_stock=serving_2["generated_at_by_stock"],
            allow_outbox_defer=True, producer_run_id=run_id, prune_stock_ids=[1, 2], outbox_client=bucket,
        )

        # Draining the stale attempt-1 outbox entry must mark it 'superseded' WITHOUT touching Learning!
        write_calls = 0
        orig_batch = learning_db.batch_execute
        def counting_writer(stmts):
            nonlocal write_calls
            write_calls += 1
            return orig_batch(stmts)

        drain = outbox.drain_pending(
            client=bucket,
            learning_query=learning_db.query,
            learning_writer=counting_writer,
            paper_query=paper_db.query,
        )
        assert drain["status"] == "drained"
        assert drain["drained"][0]["status"] == "superseded"
        assert write_calls == 0

        # Learning still holds attempt 2 (1020.0, 00:22:00).
        lrow = learning_db.query(
            "SELECT entry_price, generated_at FROM predictions WHERE prediction_date=? AND stock_id=1 AND model_name='ensemble'",
            [run_date],
        )[0]
        assert lrow["entry_price"] == 1020.0
        assert lrow["generated_at"] == "2026-12-12 00:22:00"
    finally:
        paper_db.close()
        learning_db.close()


# ── CR r2 S1 + C-M3: premarket_publication Paper cross-check & premarket_pipeline wiring ──

def test_s1_premarket_publication_paper_cross_check_and_pipeline_wiring(f, monkeypatch):
    storage, state, _ = prepared_pub(f)
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-10-02 00:15:02")
    try:
        run_date = state["run_date"]
        run_id = state["producer_run_id"]
        sid = state["paired_nav_collection"]["snapshot_id"]
        preds, stock_id_map, _ = _make_prediction_fixture(
            run_date=run_date,
            run_id=run_id,
            captured_at=f"{run_date}T00:00:00+00:00",
        )
        serving = rec_svc.write_serving_predictions_to_paper(
            predictions=preds,
            stock_id_map=stock_id_map,
            run_date=run_date,
            producer_run_id=run_id,
            paper_query=paper_db.query,
            paper_writer=paper_db.batch_execute,
        )
        state["metrics"].update(
            serving_predictions_count=serving["count"],
            serving_predictions_checksum=serving["checksum"],
            predictions_persistence="outbox",
        )

        # 1. Missing Paper allocation_context_manifests_v1 row -> fails closed!
        with pytest.raises(ValueError, match="premarket_publication_paper_manifest_missing"):
            publication.record(state, client=storage, paper_query=paper_db.query)

        # Insert authoritative Paper manifest row.
        paper_db.execute(
            "INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            [sid, run_date, run_id, "allocation_context", "a" * 64, "paired-nav-cold/v1/a.json.gz", 128, 1, 1, "2026-10-02T00:15:00+00:00"],
        )

        # 2. Tamper checksum in metrics vs Paper serving predictions -> fails closed (kills C-M3)!
        bad_state = deepcopy(state)
        bad_state["metrics"]["serving_predictions_checksum"] = "0" * 64
        with pytest.raises(ValueError, match="premarket_publication_paper_predictions_mismatch"):
            publication.record(bad_state, client=storage, paper_query=paper_db.query)

        # 3. Valid Paper manifest + matching Paper serving predictions -> succeeds!
        pub = publication.record(state, client=storage, paper_query=paper_db.query)
        assert pub["closure"]["serving_predictions_checksum"] == serving["checksum"]
        assert pub["closure"]["serving_predictions_count"] == serving["count"]
        assert pub["closure"]["predictions_persistence"] == "outbox"

        # 4. Verify premarket_pipeline.resume passes paper_query into publication.record (and resolves Paper D1 when client is None).
        captured_calls: list[dict] = []
        monkeypatch.setattr(publication, "record", lambda st, *, client=None, paper_query=None: captured_calls.append({"client": client, "paper_query": paper_query}))
        resolved = owner._resolve_publication_paper_query(storage, paper_db.query)
        assert resolved == paper_db.query
        # Verify production branch (client=None, paper_query=None) resolves PAPER domain client query.
        sentinel_query = lambda sql, params=None: []
        monkeypatch.setattr("services.d1_domain_client.client_for_domain", lambda domain: SimpleNamespace(query=sentinel_query))
        assert owner._resolve_publication_paper_query(None, None) is sentinel_query
    finally:
        paper_db.close()


# ── CR r2 S2: Evidence-only serving_predictions_count=0 halts publication (Wei 12/14 AQ) ──

def test_s2_evidence_only_zero_serving_predictions_halts_publication(f):
    storage, state, _ = prepared_pub(f)
    state["metrics"].update(
        serving_predictions_count=0,
        serving_predictions_checksum=rec_svc.serving_predictions_checksum([]),
        predictions_persistence="learning",
    )
    with pytest.raises(ValueError, match="premarket_publication_serving_predictions_invalid"):
        publication.record(state, client=storage)
    assert publication.read(state["run_date"], state["producer_run_id"], client=storage) is None


# ── CR r2 S3: list_pending uses date-scoped prefixes (bounded GCS listing) ──

def test_s3_list_pending_uses_date_scoped_prefixes(monkeypatch):
    monkeypatch.setenv("GCS_BUCKET_NAME", "test-bucket")
    bucket = FakeGCSBucket()
    # Seed historical drained markers + entries far outside the requested window.
    for old_day in ("2026-01-05", "2026-06-10"):
        key = f"{outbox.OUTBOX_PREFIX}{old_day}/{outbox.KIND_PREDICTIONS}/old-run.entry.json.gz"
        bucket.objects[key] = b"old"
        bucket.objects[outbox._drained_blob_key(key)] = b"{}"

    outbox.enqueue(
        kind=outbox.KIND_PREDICTIONS,
        signal_date="2026-12-08",
        run_id="run-1208",
        entry_id="e-1208",
        payload={"prediction_date": "2026-12-08"},
        client=bucket,
    )
    bucket.list_prefixes.clear()
    dates = outbox.pending_prediction_dates_for_window(
        min_date="2026-12-07",
        max_date="2026-12-09",
        client=bucket,
    )
    assert dates == ["2026-12-08"]
    assert bucket.list_prefixes == [
        f"{outbox.OUTBOX_PREFIX}2026-12-07/{outbox.KIND_PREDICTIONS}/",
        f"{outbox.OUTBOX_PREFIX}2026-12-08/{outbox.KIND_PREDICTIONS}/",
        f"{outbox.OUTBOX_PREFIX}2026-12-09/{outbox.KIND_PREDICTIONS}/",
    ]
    assert outbox.OUTBOX_PREFIX not in bucket.list_prefixes


# ── CR r2 S6 + C-M1: write_serving_predictions_to_paper readback mismatch fail-closed ──

@pytest.mark.parametrize("tamper_mode", ["drop_row", "corrupt_entry_price"])
def test_s6_serving_predictions_paper_readback_mismatch_fail_closed(tamper_mode):
    preds, stock_id_map, _ = _make_prediction_fixture(run_date="2026-12-11", run_id="run-cm1")
    paper_db = SqliteDomainDB(PAPER_SCHEMA_SQL, fixed_timestamp="2026-12-11 00:15:02")
    try:
        orig_query = paper_db.query

        def tampered_readback_query(sql: str, params=None):
            rows = orig_query(sql, params)
            if "FROM premarket_serving_predictions_v1" in sql and "producer_run_id=?" in sql:
                if tamper_mode == "drop_row":
                    return rows[:1]
                if tamper_mode == "corrupt_entry_price":
                    mutated = [dict(r) for r in rows]
                    mutated[0]["entry_price"] = 1.23
                    return mutated
            return rows

        with pytest.raises(RuntimeError, match="premarket_serving_predictions_paper_readback_mismatch"):
            rec_svc.write_serving_predictions_to_paper(
                predictions=preds,
                stock_id_map=stock_id_map,
                run_date="2026-12-11",
                producer_run_id="run-cm1",
                paper_query=tampered_readback_query,
                paper_writer=paper_db.batch_execute,
            )
    finally:
        paper_db.close()
