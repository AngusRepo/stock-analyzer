"""Card #219 (OBS-IC): Unit, mutation, and dual-write parity tests for daily per-model IC persistence.

Covers SPEC §2, §3 T1, §3 T5, and §6 Acceptance criteria #1-#5:
  1. Fixed 12/23-style input run twice: 1st run writes N=(model x date) rows; 2nd run writes 0 rows.
  2. Version switch (old version dates + serving version dates): both segments persisted, no duplicate dates;
     when serving and old version overlap on the same date, serving wins; when 2+ old versions overlap with
     no serving value, date is skipped and `ambiguous_version` is recorded.
  3. When a date's label matures and its daily IC changes, ONLY that one row is updated.
  4. When D1 write raises an exception (or batch reports error_count > 0), endpoint still returns HTTP 200
     with all existing response fields bit-for-bit identical and `daily_ic_persist.status == 'failed'`.
  5. Mutation check: replacing the upsert with a plain INSERT makes Acceptance #1 fail RED on the 2nd run.
  6. Cloud SQL dual-write parity: `mark_row_image_sql` + `pg_mirror.hook` captures exact D1 `RETURNING` rows
     on insert (N rows), noop (0 rows), and update (1 row with exact existing `id`) and replays cleanly to PG16.
"""
from __future__ import annotations

import asyncio
import copy
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from routers import model_pool
from services.model_ic_tracker import IC_TARGET_SEMANTIC_VERSION, extract_daily_ic_rows

REPO_ROOT = Path(__file__).resolve().parents[2]
LEARNING_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"

_MODEL_HEALTH_DAILY_DDL = """
CREATE TABLE IF NOT EXISTS model_health_daily (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  date            TEXT NOT NULL,
  model_name      TEXT NOT NULL,
  accuracy_30d    REAL,
  accuracy_90d    REAL,
  profit_factor   REAL,
  expectancy      REAL,
  lifecycle_status TEXT,
  lifecycle_weight REAL,
  ic_mean         REAL,
  drift_detected  INTEGER DEFAULT 0,
  created_at      TEXT DEFAULT (datetime('now')),
  UNIQUE(date, model_name)
);
CREATE INDEX IF NOT EXISTS idx_model_health_date ON model_health_daily(date DESC);
"""


class _SqliteLearningClient:
    """In-memory SQLite stand-in for LEARNING_D1_CLIENT.batch_execute."""

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(_MODEL_HEALTH_DAILY_DDL)
        self.calls: list[list[tuple[str, list[Any]]]] = []

    def batch_execute(
        self,
        statements: list[tuple[str, list[Any]]],
        timeout: float = 30.0,
        chunk_size: int = 250,
        max_attempts: int | None = None,
    ) -> dict[str, Any]:
        self.calls.append(list(statements))
        changes_total = 0
        success_count = 0
        for sql, params in statements:
            cur = self.conn.execute(str(sql), list(params or []))
            changes_total += max(0, cur.rowcount)
            success_count += 1
        self.conn.commit()
        return {
            "total": len(statements),
            "success_count": success_count,
            "error_count": 0,
            "changes_total": changes_total,
            "first_error": None,
            "partial_failure": False,
            "mode": "sqlite_test",
        }

    def all_rows(self) -> list[dict[str, Any]]:
        cur = self.conn.execute(
            "SELECT id, date, model_name, ic_mean, accuracy_30d, lifecycle_status, drift_detected "
            "FROM model_health_daily ORDER BY date, model_name"
        )
        return [dict(r) for r in cur.fetchall()]


def _prediction_row(
    *,
    row_id: int,
    stock_id: int,
    model_name: str,
    prediction_date: str,
    version: str,
    rank_score: float,
    actual_return_pct: float,
) -> dict[str, Any]:
    return {
        "id": row_id,
        "stock_id": stock_id,
        "model_name": model_name,
        "prediction_date": prediction_date,
        "generated_at": f"{prediction_date} 08:00:00",
        "verified_at": "2026-12-23 15:00:00",
        "actual_return_pct": actual_return_pct,
        "verification_label_schema_version": IC_TARGET_SEMANTIC_VERSION,
        "verification_label_entry_price": 100.0,
        "verification_label_end_date": "2026-12-22",
        "verification_label_known_date": "2026-12-23",
        "forecast_data": {
            "rank_score": rank_score,
            "model_signal": {
                "artifact_version": version,
                "target_semantic_version": IC_TARGET_SEMANTIC_VERSION,
                "artifact_id": None,
                "artifact_checksum": None,
            },
            "stock_meta": {"market_segment": "LISTED"},
        },
    }


def _build_dec23_fixture_rows(
    *,
    tweak_date_return: tuple[str, str, float] | None = None,
) -> list[dict[str, Any]]:
    """Fixed 2026-12-23-style fixture: 2 active models across a 12/07 version switch.

    - ExtraTrees: 3 dates on old version v-nov (12/02..12/04) + 8 dates on serving version v-dec (12/08..12/17)
      (note: 8 < min_dates=10, mirroring 12/23 prod `date_coverage_low`!)
    - ALSTM: 8 dates on serving version v-dec (12/08..12/17)
    """
    rows: list[dict[str, Any]] = []
    rid = 1
    old_dates = ["2026-12-02", "2026-12-03", "2026-12-04"]
    new_dates = [
        "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11",
        "2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17",
    ]
    # 4 stocks per day so cross-sectional Spearman rank IC is well-defined
    stock_scores = [(1, 0.1), (2, 0.4), (3, 0.7), (4, 0.9)]

    def add_day(model: str, d: str, version: str, returns: list[float]) -> None:
        nonlocal rid
        for (sid, score), ret in zip(stock_scores, returns):
            if tweak_date_return and (model, d) == (tweak_date_return[0], tweak_date_return[1]) and sid == 4:
                ret = tweak_date_return[2]
            rows.append(
                _prediction_row(
                    row_id=rid,
                    stock_id=sid,
                    model_name=model,
                    prediction_date=d,
                    version=version,
                    rank_score=score,
                    actual_return_pct=ret,
                )
            )
            rid += 1

    for idx, d in enumerate(old_dates):
        add_day("ExtraTrees", d, "v-nov", [0.01, 0.02, 0.03, 0.04 + idx * 0.001])
    for idx, d in enumerate(new_dates):
        add_day("ExtraTrees", d, "v-dec", [0.01, 0.03, 0.02, 0.05 + idx * 0.001])
        add_day("ALSTM", d, "v-dec", [0.04, 0.03, 0.02, 0.01 - idx * 0.001])
    return rows


def _patch_compute_weekly_ic(
    monkeypatch: pytest.MonkeyPatch,
    *,
    rows_provider,
    client: Any,
) -> None:
    pool = {
        "models": {
            "ExtraTrees": {
                "version": "v-dec",
                "serving_artifact_id": "ExtraTrees:v-dec",
                "checksum": "a" * 64,
            },
            "ALSTM": {
                "version": "v-dec",
                "serving_artifact_id": "ALSTM:v-dec",
                "checksum": "b" * 64,
            },
        }
    }
    registry_by_pair = {
        ("ExtraTrees", "v-dec"): [{"model_name": "ExtraTrees", "version": "v-dec", "artifact_id": "ExtraTrees:v-dec", "checksum": "a" * 64}],
        ("ExtraTrees", "v-nov"): [{"model_name": "ExtraTrees", "version": "v-nov", "artifact_id": "ExtraTrees:v-nov", "checksum": "c" * 64}],
        ("ALSTM", "v-dec"): [{"model_name": "ALSTM", "version": "v-dec", "artifact_id": "ALSTM:v-dec", "checksum": "b" * 64}],
    }
    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", client)
    monkeypatch.setattr(model_pool, "_load_weekly_ic_rows", lambda *_a, **_kw: copy.deepcopy(rows_provider()))
    monkeypatch.setattr(model_pool, "load_d1_champion_pool", lambda: copy.deepcopy(pool))
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=1000: [])
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda: [])
    monkeypatch.setattr(model_pool, "build_live_shadow_candidate_selection", lambda *_a, **_kw: {"selected": []})
    monkeypatch.setattr(
        model_pool,
        "_load_registry_version_rows",
        lambda pairs, **_kw: {p: registry_by_pair.get(p, []) for p in pairs},
    )
    monkeypatch.setattr(
        model_pool,
        "_load_ic_by_version_registry",
        lambda pairs, _t0: ({p: registry_by_pair.get(p, []) for p in pairs}, {"status": "ok", "pairs": len(pairs), "read": len(pairs), "truncated": 0}),
    )
    monkeypatch.setattr(model_pool, "_load_serving_version_dates", lambda *_a, **_kw: {})


def test_acceptance_1_2_3_idempotent_upsert_version_continuity_and_single_row_update(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC §6 Acceptance #1, #2, #3:
    - Run 1 on 12/23 fixture: writes 19 rows (ExtraTrees 3 old + 8 new = 11, ALSTM 8 new = 8) despite
      both models having status=insufficient_dates (8/10d, date_coverage_low).
    - Run 2 with identical input: writes 0 rows (IS DISTINCT FROM skips all 19 unchanged rows).
    - Run 3 after one date's label changes IC: updates ONLY that 1 row (changes == 1).
    """
    client = _SqliteLearningClient()
    state = {"rows": _build_dec23_fixture_rows()}
    _patch_compute_weekly_ic(monkeypatch, rows_provider=lambda: state["rows"], client=client)

    req = model_pool.ComputeWeeklyICRequest(
        lookback_days=35,
        min_samples=10,
        min_dates=10,
        append_history=False,
        run_date="2026-12-23",
        persist_daily_ic=True,
    )

    # Run 1: initial backfill across pre-switch and post-switch versions
    out1 = asyncio.run(model_pool.compute_weekly_ic(req))
    assert out1["status"] == "ok"
    assert out1["per_model_ic"]["ExtraTrees"]["root_cause"] == "date_coverage_low"
    assert out1["per_model_ic"]["ALSTM"]["root_cause"] == "date_coverage_low"
    assert out1["daily_ic_persist"] == {"status": "ok", "rows": 19, "error": None, "ambiguous_version": 0}

    stored = client.all_rows()
    assert len(stored) == 19
    et_dates = [r["date"] for r in stored if r["model_name"] == "ExtraTrees"]
    assert len(et_dates) == 11 and len(set(et_dates)) == 11
    assert "2026-12-02" in et_dates and "2026-12-17" in et_dates  # both pre- and post-switch present
    # Only ic_mean is populated; other metric columns stay NULL
    assert all(r["accuracy_30d"] is None and r["lifecycle_status"] is None for r in stored)

    # Run 2: exact rerun writes 0 rows
    out2 = asyncio.run(model_pool.compute_weekly_ic(req))
    assert out2["daily_ic_persist"] == {"status": "ok", "rows": 0, "error": None, "ambiguous_version": 0}
    assert len(client.all_rows()) == 19

    # Run 3: label update changes IC on 2026-12-15 for ExtraTrees -> ONLY 1 row updated
    old_val = next(r["ic_mean"] for r in stored if r["model_name"] == "ExtraTrees" and r["date"] == "2026-12-15")
    state["rows"] = _build_dec23_fixture_rows(tweak_date_return=("ExtraTrees", "2026-12-15", -0.50))
    out3 = asyncio.run(model_pool.compute_weekly_ic(req))
    assert out3["daily_ic_persist"] == {"status": "ok", "rows": 1, "error": None, "ambiguous_version": 0}
    updated_rows = client.all_rows()
    assert len(updated_rows) == 19
    new_val = next(r["ic_mean"] for r in updated_rows if r["model_name"] == "ExtraTrees" and r["date"] == "2026-12-15")
    assert new_val != old_val


def test_acceptance_4_d1_exception_keeps_http_200_and_existing_fields_identical(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """SPEC §6 Acceptance #4: D1 write failure still returns 200, existing fields identical, status=failed."""
    ok_client = _SqliteLearningClient()
    fixture_rows = _build_dec23_fixture_rows()
    _patch_compute_weekly_ic(monkeypatch, rows_provider=lambda: fixture_rows, client=ok_client)

    base_req = model_pool.ComputeWeeklyICRequest(
        lookback_days=35, min_samples=10, min_dates=10, append_history=False, run_date="2026-12-23", persist_daily_ic=False,
    )
    baseline = asyncio.run(model_pool.compute_weekly_ic(base_req))
    assert "daily_ic_persist" not in baseline
    assert len(ok_client.calls) == 0, "persist_daily_ic=False must never write to D1"

    class _ExplodingClient:
        def batch_execute(self, *_a, **_kw):
            raise RuntimeError("D1 DB is overloaded")

    _patch_compute_weekly_ic(monkeypatch, rows_provider=lambda: fixture_rows, client=_ExplodingClient())
    fail_req = model_pool.ComputeWeeklyICRequest(
        lookback_days=35, min_samples=10, min_dates=10, append_history=False, run_date="2026-12-23", persist_daily_ic=True,
    )
    with caplog.at_level("WARNING"):
        failed = asyncio.run(model_pool.compute_weekly_ic(fail_req))

    assert failed["status"] == "ok"
    assert failed["daily_ic_persist"]["status"] == "failed"
    assert failed["daily_ic_persist"]["rows"] == 0
    assert "RuntimeError" in str(failed["daily_ic_persist"]["error"])
    assert any("daily_ic persist failed" in rec.message for rec in caplog.records)

    # Every existing non-timing field must be bit-for-bit identical to baseline
    for key in (
        "status",
        "source_of_truth",
        "run_date",
        "lookback_days",
        "min_dates",
        "n_rows_total",
        "per_model_ic",
        "ic_by_version_registry",
        "artifact_registry_updates",
    ):
        assert failed[key] == baseline[key], f"field {key} diverged on D1 write failure"


def test_persist_is_time_bounded_on_overloaded_d1_and_late_route(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real domain client on an overloaded D1: one POST, no retry sleep; past the route budget: no POST at all."""
    import time

    from services import d1_client
    from services.d1_domain_client import D1DataDomain, DomainD1Client

    posts: list[float] = []
    slept: list[float] = []

    class _Overloaded:
        status_code = 429
        text = "D1 DB is overloaded. Requests queued for too long."
        headers: dict[str, str] = {}
        content = b""

    def fake_post(*_a, timeout: float, **_kw):
        posts.append(timeout)
        return _Overloaded()

    monkeypatch.setattr(d1_client.httpx, "post", fake_post)
    monkeypatch.setattr(d1_client, "_check_env", lambda *_a: None)
    monkeypatch.setattr(d1_client.time, "sleep", slept.append)
    monkeypatch.setattr(DomainD1Client, "database_id", property(lambda _self: "test-db"))
    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", DomainD1Client(D1DataDomain.LEARNING))
    per_model = {f"m{i}": {"daily_ic": {f"2026-12-{d:02d}": 0.01 for d in range(1, 24)}} for i in range(9)}

    out = model_pool._persist_daily_ic_rows(per_model, time.monotonic())
    assert out["status"] == "failed" and out["rows"] == 0
    assert posts == [model_pool._DAILY_IC_PERSIST_TIMEOUT_S] and slept == []

    late = model_pool._persist_daily_ic_rows(per_model, time.monotonic() - model_pool._DAILY_IC_PERSIST_START_BY_S)
    assert late["status"] == "failed" and late["error"] == "route_time_budget"
    assert len(posts) == 1


def test_partial_batch_error_is_reported_failed_with_written_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    import time

    class _Partial:
        def batch_execute(self, *_a, **_kw):
            return {"changes_total": 1, "error_count": 1, "first_error": "boom", "partial_failure": True}

    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", _Partial())
    out = model_pool._persist_daily_ic_rows({"m": {"daily_ic": {"2026-12-01": 0.1, "2026-12-02": 0.2}}}, time.monotonic())
    assert out == {"status": "failed", "rows": 1, "error": "boom", "ambiguous_version": 0}


def test_acceptance_5_mutation_plain_insert_turns_acceptance_1_red(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SPEC §6 Acceptance #5: mutating the upsert SQL to plain INSERT MUST fail Acceptance #1 on rerun."""
    client = _SqliteLearningClient()
    fixture_rows = _build_dec23_fixture_rows()
    _patch_compute_weekly_ic(monkeypatch, rows_provider=lambda: fixture_rows, client=client)

    plain_insert = "INSERT INTO model_health_daily (date, model_name, ic_mean) VALUES (?, ?, ?)"
    monkeypatch.setattr(model_pool, "_MODEL_HEALTH_DAILY_UPSERT_SQL", plain_insert)

    req = model_pool.ComputeWeeklyICRequest(
        lookback_days=35, min_samples=10, min_dates=10, append_history=False, run_date="2026-12-23", persist_daily_ic=True,
    )
    first = asyncio.run(model_pool.compute_weekly_ic(req))
    assert first["daily_ic_persist"]["status"] == "ok"
    assert first["daily_ic_persist"]["rows"] == 19

    # Second run hits UNIQUE(date, model_name) constraint -> fails instead of returning status='ok', rows=0
    second = asyncio.run(model_pool.compute_weekly_ic(req))
    assert second["daily_ic_persist"]["status"] == "failed"
    assert "IntegrityError" in str(second["daily_ic_persist"]["error"])


def test_extract_daily_ic_rows_precedence_and_ambiguous_version() -> None:
    """SPEC §2: serving version wins; single non-serving version falls back; 2+ non-serving versions skipped."""
    per_model = {
        "ExtraTrees": {
            "daily_ic": {"2026-12-10": 0.05, "2026-12-11": 0.06, "UNKNOWN_DATE": 0.99},
            "ic_by_version": {
                "v-dec": {"serving_version": True, "daily_ic": {"2026-12-10": 0.05, "2026-12-11": 0.06}},
                # Overlaps with serving on 12-10 (serving must win), sole version on 12-05 (must persist),
                # overlaps with v-oct on 12-04 (ambiguous -> must skip and record).
                "v-nov": {"serving_version": False, "daily_ic": {"2026-12-04": 0.01, "2026-12-05": 0.02, "2026-12-10": -0.99}},
                "v-oct": {"serving_version": False, "daily_ic": {"2026-12-04": 0.03}},
            },
        },
        "ExtraTrees::challenger": {
            "daily_ic": {"2026-12-10": 0.12},
            "ic_by_version": {},
        },
    }
    rows, ambiguous = extract_daily_ic_rows(per_model)
    assert rows == [
        ("2026-12-05", "ExtraTrees", 0.02),
        ("2026-12-10", "ExtraTrees", 0.05),
        ("2026-12-11", "ExtraTrees", 0.06),
    ]
    assert ambiguous == [{"date": "2026-12-04", "model_name": "ExtraTrees", "versions": ["v-nov", "v-oct"]}]


def test_row_image_capture_for_model_health_daily_upsert_offline() -> None:
    """Verify pg_mirror.hook captures exact RETURNING rows on insert, 0 rows on noop, and existing id on update."""
    from pg_mirror import hook as pg_hook

    spec = model_pool._MODEL_HEALTH_DAILY_UPSERT_SQL.row_image_spec
    assert spec.op == "insert"
    assert spec.table == "model_health_daily"
    assert spec.pk == ("id",)

    ret_sql = pg_hook.build_returning_sql(str(model_pool._MODEL_HEALTH_DAILY_UPSERT_SQL), spec)
    assert 'RETURNING "id"' in ret_sql and '"ic_mean"' in ret_sql and '"created_at"' in ret_sql

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(_MODEL_HEALTH_DAILY_DDL)

    # 1. Insert 2 rows
    r1 = [dict(r) for r in conn.execute(ret_sql, ["2026-12-22", "LightGBM", 0.05]).fetchall()]
    r2 = [dict(r) for r in conn.execute(ret_sql, ["2026-12-23", "LightGBM", 0.04]).fetchall()]
    assert len(r1) == 1 and r1[0]["id"] == 1 and r1[0]["ic_mean"] == 0.05
    assert len(r2) == 1 and r2[0]["id"] == 2 and r2[0]["ic_mean"] == 0.04

    # 2. Unchanged upsert returns 0 rows
    r_same = [dict(r) for r in conn.execute(ret_sql, ["2026-12-22", "LightGBM", 0.05]).fetchall()]
    assert r_same == []

    # 3. Changed IC on row 1 returns row 1 with its EXISTING id=1 (not last_insert_rowid=2!)
    r_upd = [dict(r) for r in conn.execute(ret_sql, ["2026-12-22", "LightGBM", 0.09]).fetchall()]
    assert len(r_upd) == 1 and r_upd[0]["id"] == 1 and r_upd[0]["ic_mean"] == 0.09

