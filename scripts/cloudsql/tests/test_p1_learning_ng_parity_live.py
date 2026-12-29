#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-ng`) + Card #979 (P7 Query Perf):
Live SQLite vs PostgreSQL 16 row-by-row & column-by-column parity test suite covering:
  1. 100% of ALL 86 pending inventory statements + 11 secondary dynamic variants;
  2. Deterministic tie-break parity with `SET LOCAL enable_indexscan = off`;
  3. Full-row all-column write readback + ON CONFLICT / immutability trigger parity;
  4. 2-connection PG16 concurrency race tests in BOTH orderings (A->B & B->A) +
     lock-removal mutation proofs (turns RED!) using real production PG SQL constants
     for `learning:paired_nav_daily_journal:<pair_id>` and
     `learning:paired_nav_frozen_parts:<snapshot_id>` + `FOR UPDATE`;
  5. Card #979 P7 Query Perf acceptance suite:
     - `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pred_p7_r33_valid_pg` live apply;
     - 40 distinct cutoff dates comparing BOTH SQL outputs AND final P7 business verdict
       (fired, scale, negative count, chosen dates, excesses, skip notes) 1-to-1;
     - ALL 7 required edge cases (tied rows with `enable_indexscan = off`, malformed JSON,
       NULL, empty string '', Ê == cost boundary, < 5 qualifying dates, low coverage ratio);
  6. SPEC #7 SHA-256 lockfile verification.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset. Contains ZERO hardcoded workspace paths.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import re
import shutil
import subprocess
import json
import math
import os
import sqlite3
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

import psycopg
import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p1_learning_ng_sql_catalog import (  # noqa: E402
    build_ng_sha_lock_entries,
    load_all_ng_dual_sql,
    load_ng_lock_sql,
    load_ng_secondary_variants,
)
from pg_catalog_diff import assert_safe_local_test_dsn  # noqa: E402
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)


CATALOG = load_all_ng_dual_sql(REPO_ROOT)
VARIANTS = load_ng_secondary_variants(REPO_ROOT)
LOCKS = load_ng_lock_sql(REPO_ROOT)
DOMAINS: tuple[str, ...] = ("learning", "market", "paper")
SCHEMAS = {
    dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
    for dom in DOMAINS
}
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_ng_parity_sha_lock.json"
SV_COMPAT_0001 = CLOUDSQL_DIR / "pg_migrations" / "sv_compat" / "0001_fix_sqlite_datetime_and_date_precision.sql"
P7_PARTIAL_INDEX_SQL = CLOUDSQL_DIR / "pg_migrations" / "pg_only" / "0001_learning_p7_r33_partial_index.sql"
P7_LABEL_SCHEMA = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
P7_DEFAULT_POLICY = {
    "cohorts": 5,
    "minNegativeCohorts": 4,
    "excessThreshold": 0.0,
    "minPicksPerCohort": 3,
    "minPoolRowsPerCohort": 10,  # scaled for synthetic 40-cutoff test fixture; business rule formula identical
    "minVerifiedCoverage": 0.9,
    "lookbackCalendarDays": 75,
    "scaleRatio": 0.5,
}


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 parity tests!")
    assert_safe_local_test_dsn(dsn)
    return dsn


def _pg_exec_params(sql: str, params: list[Any]) -> tuple[str, list[Any]]:
    """Convert `$1, $2, ...` PG placeholders to psycopg `%s` positional placeholders (preserving repeated refs)."""
    import re

    out_params: list[Any] = []

    def _sub(m: re.Match[str]) -> str:
        idx = int(m.group(1)) - 1
        out_params.append(params[idx])
        return "%s"

    # Protect single-quoted literals while replacing $N outside quotes; escape literal '%' for psycopg
    parts = re.split(r"('(?:''|[^'])*')", sql)
    for i in range(len(parts)):
        parts[i] = parts[i].replace("%", "%%")
    for i in range(0, len(parts), 2):
        parts[i] = re.sub(r"\$(\d+)", _sub, parts[i])
    return "".join(parts), out_params


def _make_r33_json(
    *,
    role: str = "pool",
    eh: Any = 0.02,
    cost: Any = 0.005,
    artifact_id: str = "r33-roster:artA",
    semantic_version: str = "r33-roster-isotonic-v1",
    target_semantic_version: str = "five_session_relative_pool_decimal",
    signal_schema: str = "r33-ehat-round-trip-cost-signal-v1",
    horizon_bars: Any = 5,
) -> str:
    return json.dumps(
        {
            "ensemble_v2": {
                "semantic_version": semantic_version,
                "target_semantic_version": target_semantic_version,
                "forecast_horizon_bars": horizon_bars,
                "forecast_return_5bar": eh,
                "artifact_id": artifact_id,
                "r33": {"role": role},
                "signal_policy": {
                    "schema_version": signal_schema,
                    "round_trip_cost": cost,
                },
            }
        }
    )


def _evaluate_p7_verdict(
    cohorts: list[dict[str, Any]],
    policy: dict[str, Any],
    coverage_lookup,
) -> dict[str, Any]:
    """Exact Python mirror of `p7Streak.ts::selectP7Cohorts` + verdict calculation."""
    chosen: list[dict[str, Any]] = []
    skipped: list[str] = []
    for row in sorted(cohorts, key=lambda r: r["date"], reverse=True):
        if chosen and row["end_date"] >= chosen[-1]["date"]:
            continue
        picks = int(row["picks"] or 0)
        pool_n = int(row["pool_n"] or 0)
        excess = row["excess"]
        if not (picks >= policy["minPicksPerCohort"]) or excess is None or not math.isfinite(float(excess)):
            skipped.append(f"p7_cohort_skipped date={row['date']} reason=min_picks picks={picks} pool={pool_n}")
            continue
        if not (pool_n >= policy["minPoolRowsPerCohort"]):
            skipped.append(f"p7_cohort_skipped date={row['date']} reason=min_pool picks={picks} pool={pool_n}")
            continue
        total = int(coverage_lookup(row))
        if not (total > 0) or (pool_n / total) < policy["minVerifiedCoverage"]:
            skipped.append(f"p7_cohort_skipped date={row['date']} reason=coverage total={total} picks={picks} pool={pool_n}")
            continue
        chosen.append(row)
        if len(chosen) == policy["cohorts"]:
            break

    excesses = [round(float(c["excess"]), 10) for c in chosen]
    if len(chosen) < policy["cohorts"]:
        return {
            "fired": False,
            "scale": 1.0,
            "negative": None,
            "chosen_dates": [c["date"] for c in chosen],
            "excesses": excesses,
            "skipped": skipped,
        }
    neg = sum(1 for x in excesses if x < policy["excessThreshold"])
    fired = neg >= policy["minNegativeCohorts"]
    return {
        "fired": fired,
        "scale": policy["scaleRatio"] if fired else 1.0,
        "negative": neg,
        "chosen_dates": [c["date"] for c in chosen],
        "excesses": excesses,
        "skipped": skipped,
    }


def _seed_dual(sqlite_conns: dict[str, sqlite3.Connection], pg_conn: Any, domain: str, d1_sql: str, pg_sql: str, params: list[Any]) -> None:
    sqlite_conns[domain].execute(d1_sql, params)
    sqlite_conns[domain].commit()
    pg_q, pg_p = _pg_exec_params(pg_sql, params)
    with pg_conn.cursor() as cur:
        cur.execute(pg_q, pg_p)
    pg_conn.commit()


def _query_sqlite_raw(conn: sqlite3.Connection, sql: str, params: list[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.execute(sql, params)
    cols = [d[0] for d in (cur.description or ())]
    rows = cur.fetchall() if cur.description else []
    return cols, rows


@pytest.mark.live_pg
class TestP1LearningNgParityLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls.sqlite_conns: dict[str, sqlite3.Connection] = {}
        for dom in DOMAINS:
            cls.sqlite_conns[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        # Apply sv_compat 0001 precision fix
        cls.pg_conn.execute(SV_COMPAT_0001.read_text(encoding="utf-8"))
        cls.pg_conn.commit()
        # Apply Card #979 P7 partial index migration via REAL `psql -v ON_ERROR_STOP=1 -f` (CR r2 F3)
        psql_bin = shutil.which("psql") or "/opt/homebrew/opt/postgresql@16/bin/psql"
        res = subprocess.run(
            [psql_bin, cls.dsn, "-v", "ON_ERROR_STOP=1", "-f", str(P7_PARTIAL_INDEX_SQL)],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"psql -v ON_ERROR_STOP=1 -f failed: stdout={res.stdout} stderr={res.stderr}")
        cls.exercised_keys: set[str] = set()
        cls._seed_core_fixtures()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in cls.sqlite_conns.values():
            scon.close()
        cls.pg_conn.close()

    @classmethod
    def _seed_core_fixtures(cls) -> None:
        sconns = cls.sqlite_conns
        pg = cls.pg_conn
        # 1. active8_ensemble_artifacts_v1 + active8_ensemble_pointer_v1
        art_payload = json.dumps(
            {
                "model_order": ["LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer"],
                "payload_checksum": "a" * 64,
            }
        )
        for idx, (aid, state, prod_eff, created_at, cutoff, pchk) in enumerate(
            [
                ("r33-roster:prod-1", "production", 1, "2026-11-01 01:00:00", "2026-10-31", "a" * 64),
                ("r33-roster:cand-2", "candidate", 0, "2026-11-10 02:00:00", "2026-11-09", "b" * 64),
                ("r33-roster:cand-1", "candidate", 0, "2026-11-10 02:00:00", "2026-11-09", "c" * 64),
                ("r33-roster:cand-late", "candidate", 0, "2026-12-20 02:00:00", "2026-12-19", "d" * 64),
            ]
        ):
            payload = art_payload if idx == 0 else json.dumps({"payload_checksum": pchk, "model_order": ["LightGBM"]})
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO active8_ensemble_artifacts_v1(artifact_id,cohort_id,training_run_id,knowledge_cutoff_date,"
                "schema_version,payload_json,payload_checksum,base_artifact_set_checksum,validation_decision,"
                "validation_json,archive_uri,state,production_effect,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                "INSERT INTO learning.active8_ensemble_artifacts_v1(artifact_id,cohort_id,training_run_id,knowledge_cutoff_date,"
                "schema_version,payload_json,payload_checksum,base_artifact_set_checksum,validation_decision,"
                "validation_json,archive_uri,state,production_effect,created_at,updated_at) "
                "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
                [
                    aid,
                    "cohort-1",
                    "run-1",
                    cutoff,
                    "active8-oof-ensemble-serving-artifact-v1",
                    payload,
                    pchk,
                    "e" * 64,
                    "PASS",
                    '{"decision":"PASS"}',
                    "gs://bucket/art",
                    state,
                    prod_eff,
                    created_at,
                    created_at,
                ],
            )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,"
            "base_artifact_set_checksum,promoted_at,promotion_reason,promotion_evidence_json) VALUES(1,?,?,?,?,?,?,?)",
            "INSERT INTO learning.active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,"
            "base_artifact_set_checksum,promoted_at,promotion_reason,promotion_evidence_json) VALUES(1,$1,$2,$3,$4,$5,$6,$7)",
            ["r33-roster:prod-1", "cohort-1", "a" * 64, "e" * 64, "2026-11-01 02:00:00", "test", "{}"],
        )

        # 2. paired_nav_frozen_manifests_v1 (including tied frozen_at + mixed-case L4-R2: prefix for NOT ILIKE test!)
        manifests = [
            ("snap-ctx-1", "2026-11-10", "daily:2026-11-10", "2026-11-10T01:00:00Z", "1" * 64, 2, 1, "allocation_context", None),
            ("snap-ctx-2", "2026-11-10", "daily:2026-11-10-b", "2026-11-10T01:00:00Z", "2" * 64, 1, 1, "allocation_context", None),
            ("snap-ctx-l4r2-lower", "2026-11-10", "l4-r2:pairA", "2026-11-10T02:00:00Z", "3" * 64, 1, 1, "allocation_context", None),
            ("snap-ctx-l4r2-upper", "2026-11-10", "L4-R2:pairB", "2026-11-10T03:00:00Z", "4" * 64, 1, 1, "allocation_context", None),
            ("snap-alloc-1", "2026-11-10", "pair-1", "2026-11-10T01:10:00Z", "5" * 64, 1, 1, "allocation_pair", None),
            ("snap-exec-0", "2026-11-09", "pair-1", "2026-11-09T01:20:00Z", "0" * 64, 1, 1, "execution_pair", None),
            ("snap-exec-1", "2026-11-10", "pair-1", "2026-11-10T01:20:00Z", "6" * 64, 2, 1, "execution_pair", None),
            ("snap-exec-2", "2026-11-11", "pair-1", "2026-11-11T01:20:00Z", "7" * 64, 1, 1, "execution_pair", None),
            ("snap-exec-3", "2026-11-11", "pair-2", "2026-11-11T01:20:00Z", "8" * 64, 1, 1, "execution_pair", None),
            ("snap-rcpt-1", "2026-11-11", "snap-exec-1", "2026-11-11T08:00:00Z", "9" * 64, 1, 1, "execution_receipt", "snap-exec-1"),
            ("snap-rcpt-2", "2026-11-12", "snap-exec-2", "2026-11-12T08:00:00Z", "a" * 64, 1, 1, "execution_receipt", "snap-exec-2"),
            ("snap-rcpt-3", "2026-11-12", "snap-exec-3", "2026-11-12T08:00:00Z", "b" * 64, 1, 1, "execution_receipt", "snap-exec-3"),
            ("snap-rel-seed", "2026-11-09", "pair-rel", "2026-11-09T01:00:00Z", "e" * 64, 1, 1, "execution_pair", None),
        ]
        for row in manifests:
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO paired_nav_frozen_manifests_v1(snapshot_id,signal_date,source_run_id,frozen_at,"
                "payload_checksum,part_count,prospective,snapshot_kind,parent_snapshot_id) VALUES(?,?,?,?,?,?,?,?,?)",
                "INSERT INTO learning.paired_nav_frozen_manifests_v1(snapshot_id,signal_date,source_run_id,frozen_at,"
                "payload_checksum,part_count,prospective,snapshot_kind,parent_snapshot_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                list(row),
            )

        # 3. paired_nav_frozen_parts_v1
        for sid, pno, txt in [
            ("snap-ctx-1", 0, '{"a":'),
            ("snap-ctx-1", 1, '1}'),
            ("snap-exec-1", 0, '{"x":0}'),
            ("snap-exec-1", 1, '{"x":1}'),
            ("snap-exec-1", 2, '{"x":2}'),
        ]:
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO paired_nav_frozen_parts_v1(snapshot_id,part_no,payload_text) VALUES(?,?,?)",
                "INSERT INTO learning.paired_nav_frozen_parts_v1(snapshot_id,part_no,payload_text) VALUES($1,$2,$3)",
                [sid, pno, txt],
            )

        # 4. paired_nav_daily_journal_v1 (multi-day seed for pair-1 so DESC vs ASC flips fail parity immediately!)
        for pid, sdate, sid, prev, pjson, pchk in [
            ("pair-1", "2026-11-10", "snap-exec-0", None, '{"day":0}', "j0" * 32),
            ("pair-1", "2026-11-11", "snap-exec-1", "j0" * 32, '{"day":1}', "j1" * 32),
            ("pair-2", "2026-11-11", "snap-exec-3", None, '{"day":1}', "j2" * 32),
        ]:
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO paired_nav_daily_journal_v1(pair_id,session_date,snapshot_id,previous_checksum,"
                "payload_json,payload_checksum,recorded_at) VALUES(?,?,?,?,?,?,?)",
                "INSERT INTO learning.paired_nav_daily_journal_v1(pair_id,session_date,snapshot_id,previous_checksum,"
                "payload_json,payload_checksum,recorded_at) VALUES($1,$2,$3,$4,$5,$6,$7)",
                [pid, sdate, sid, prev, pjson, pchk, "2026-11-11 08:30:00"],
            )

        # 5. paired_nav_cold_objects_v1 + paired_nav_cold_views_v1 + paired_nav_hot_releases_v1
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_cold_objects_v1(snapshot_id,payload_checksum,object_key,payload_bytes,"
            "original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            "INSERT INTO learning.paired_nav_cold_objects_v1(snapshot_id,payload_checksum,object_key,payload_bytes,"
            "original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until) "
            "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            [
                "snap-exec-1",
                "6" * 64,
                "paired-nav-cold/v1/" + "6" * 64 + ".json.gz",
                1024,
                3,
                "none",
                "0" * 64,
                0,
                "2026-11-10T01:20:00Z",
                "2036-11-10T01:20:00Z",
            ],
        )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_cold_objects_v1(snapshot_id,payload_checksum,object_key,payload_bytes,"
            "original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            "INSERT INTO learning.paired_nav_cold_objects_v1(snapshot_id,payload_checksum,object_key,payload_bytes,"
            "original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until) "
            "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            [
                "snap-rel-seed",
                "e" * 64,
                "paired-nav-cold/v1/" + "e" * 64 + ".json.gz",
                512,
                1,
                "none",
                "0" * 64,
                0,
                "2026-11-09T01:00:00Z",
                "2036-11-09T01:00:00Z",
            ],
        )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_hot_releases_v1(snapshot_id,payload_checksum,approval_id) VALUES(?,?,?)",
            "INSERT INTO learning.paired_nav_hot_releases_v1(snapshot_id,payload_checksum,approval_id) VALUES($1,$2,$3)",
            ["snap-rel-seed", "e" * 64, "approval-seed"],
        )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_cold_views_v1(snapshot_id,part_no,payload_text) VALUES(?,?,?)",
            "INSERT INTO learning.paired_nav_cold_views_v1(snapshot_id,part_no,payload_text) VALUES($1,$2,$3)",
            ["snap-ctx-1", 0, '{"view":true}'],
        )

        # 6. paired_native_prestart_successions_v1, paired_nav_lifecycle_closures_v1, paired_nav_unobserved_pairs_v1
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_native_prestart_successions_v1(old_snapshot_id,new_snapshot_id,old_pair_id,new_pair_id,"
            "payload_json,payload_checksum,recorded_at) VALUES(?,?,?,?,?,?,?)",
            "INSERT INTO learning.paired_native_prestart_successions_v1(old_snapshot_id,new_snapshot_id,old_pair_id,new_pair_id,"
            "payload_json,payload_checksum,recorded_at) VALUES($1,$2,$3,$4,$5,$6,$7)",
            ["snap-old-1", "snap-new-1", "pair-old-1", "pair-new-1", '{"ok":1}', "p" * 64, "2026-11-10T00:00:00Z"],
        )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_lifecycle_closures_v1(pair_id,root_pair_id,successor_pair_id,successor_snapshot_id,"
            "transition_signal_date,final_session_date,payload_json,payload_checksum,recorded_at) VALUES(?,?,?,?,?,?,?,?,?)",
            "INSERT INTO learning.paired_nav_lifecycle_closures_v1(pair_id,root_pair_id,successor_pair_id,successor_snapshot_id,"
            "transition_signal_date,final_session_date,payload_json,payload_checksum,recorded_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            ["pair-c1", "root-1", "pair-c2", "snap-alloc-1", "2026-11-10", "2026-11-09", '{"closed":1}', "l" * 64, "2026-11-10T01:00:00Z"],
        )
        _seed_dual(
            sconns,
            pg,
            "learning",
            "INSERT INTO paired_nav_unobserved_pairs_v1(execution_snapshot_id,pair_id,session_date,payload_json,"
            "payload_checksum,recorded_at) VALUES(?,?,?,?,?,?)",
            "INSERT INTO learning.paired_nav_unobserved_pairs_v1(execution_snapshot_id,pair_id,session_date,payload_json,"
            "payload_checksum,recorded_at) VALUES($1,$2,$3,$4,$5,$6)",
            ["snap-unobs-1", "pair-u1", "2026-11-10", '{"unobs":1}', "u" * 64, "2026-11-10T10:00:00Z"],
        )

        # 7. paper.allocation_context_manifests_v1
        _seed_dual(
            sconns,
            pg,
            "paper",
            "INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,"
            "manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at,created_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            "INSERT INTO paper.allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,"
            "manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at,created_at) "
            "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
            [
                "paper-ctx-1",
                "2026-11-10",
                "daily:2026-11-10",
                "allocation_context",
                "f" * 64,
                "paired-nav-cold/v1/" + "f" * 64 + ".json.gz",
                2048,
                1,
                1,
                "2026-11-10T01:00:00Z",
                "2026-11-10 01:00:00",
            ],
        )

        # 8. dataset_snapshots (including tied business_date + created_at for legacy_rowid tie-break parity!)
        for sid, kind, bdate, tier, store, created_at in [
            ("ds-1", "d1_cold_archive", "2026-11-10", "archive", "gcs", "2026-11-10 05:00:00"),
            ("ds-2", "d1_cold_archive", "2026-11-10", "archive", "gcs", "2026-11-10 05:00:00"),
            ("ds-3", "price_hot_window", "2026-11-11", "serving", "d1", "2026-11-11 05:00:00"),
        ]:
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO dataset_snapshots(snapshot_id,kind,business_date,market_segment,schema_version,"
                "row_count,checksum,primary_store,access_tier,gcs_uri,r2_key,producer_run_id,status,metadata_json,"
                "created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                "INSERT INTO learning.dataset_snapshots(snapshot_id,kind,business_date,market_segment,schema_version,"
                "row_count,checksum,primary_store,access_tier,gcs_uri,r2_key,producer_run_id,status,metadata_json,"
                "created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                [
                    sid,
                    kind,
                    bdate,
                    None,
                    "v1",
                    100,
                    "chk-" + sid,
                    store,
                    tier,
                    "gs://b/" + sid if store == "gcs" else None,
                    None,
                    "run-1",
                    "ready",
                    "{}",
                    created_at,
                    created_at,
                ],
            )

        # 9. market.stock_prices (for datasetSnapshots multi-domain retention queries)
        for stock_id, d_str, close_px in [
            (2330, "2024-01-02", 590.0),
            (2330, "2024-01-03", 595.0),
            (2330, "2026-11-10", 1050.0),
        ]:
            _seed_dual(
                sconns,
                pg,
                "market",
                "INSERT INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)",
                "INSERT INTO market.stock_prices(stock_id,date,open,high,low,close,volume) VALUES($1,$2,$3,$4,$5,$6,$7)",
                [stock_id, d_str, close_px, close_px, close_px, close_px, 1000],
            )

        # 10. learning.predictions (small seed for catalog 86-stmt parity; P7 40-cutoff test seeds full corpus separately)
        for pid_id, sid, pdate, gen, ver, ret, end_d, fdata in [
            (101, 2330, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", 0.05, "2026-11-17", _make_r33_json(eh=0.02, cost=0.005)),
            (102, 2330, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", 0.09, "2026-11-17", _make_r33_json(eh=0.03, cost=0.005)),  # higher id wins tie!
            (103, 2317, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", -0.01, "2026-11-17", _make_r33_json(eh=0.005, cost=0.005)),  # eh == cost -> NOT pick!
            (104, 2454, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", 0.02, "2026-11-17", "{malformed r33-roster-isotonic-v1"),
            (105, 2412, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", 0.02, "2026-11-17", ""),
            (106, 2308, "2026-11-10", "2026-11-10 07:00:00", "2026-11-17 06:00:00", 0.02, "2026-11-17", None),
        ]:
            _seed_dual(
                sconns,
                pg,
                "learning",
                "INSERT INTO predictions(id,stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,"
                "verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) "
                "VALUES(?,?,'ensemble',?,?,?,?,?,?,?,?)",
                "INSERT INTO learning.predictions(id,stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,"
                "verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) "
                "VALUES($1,$2,'ensemble',$3,$4,$5,$6,$7,$8,$9,$10)",
                [pid_id, sid, pdate, gen, ver, ret, P7_LABEL_SCHEMA, end_d, end_d, fdata],
            )

    def _query_sqlite_dicts(self, domain: str, sql: str, params: list[Any]) -> list[dict[str, Any]]:
        cols, rows = _query_sqlite_raw(self.sqlite_conns[domain], sql, params)
        return [dict(zip(cols, row)) for row in rows]

    def _run_read_parity(
        self,
        key: str,
        params: list[Any],
        *,
        domain: str = "learning",
        from_variants: bool = False,
        disable_indexscan: bool = False,
        ordered: bool = True,
        allow_empty: bool = False,
    ) -> list[dict[str, Any]]:
        spec = VARIANTS[key] if from_variants else CATALOG[key]
        d1_cols, d1_tuples = _query_sqlite_raw(self.sqlite_conns[domain], spec.d1_sql, params)
        pg_q, pg_p = _pg_exec_params(spec.pg_sql, params)
        with self.pg_conn.cursor() as cur:
            if disable_indexscan:
                cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute(pg_q, pg_p)
            pg_cols = [d.name for d in (cur.description or ())]
            pg_tuples = cur.fetchall()
        self.pg_conn.commit()
        rep = compare_result_sets(
            key, d1_cols, d1_tuples, pg_cols, pg_tuples, ordered=ordered, allow_empty=allow_empty
        )
        self.assertTrue(rep.ok, f"Parity mismatch on {key}: {rep}")
        if not from_variants:
            self.exercised_keys.add(key)
        return [dict(zip(pg_cols, row)) for row in pg_tuples]

    def _run_write_parity(
        self,
        key: str,
        params: list[Any],
        verify_d1: str,
        verify_pg: str,
        verify_params: list[Any],
        *,
        domain: str = "learning",
        from_variants: bool = False,
    ) -> None:
        spec = VARIANTS[key] if from_variants else CATALOG[key]
        self.sqlite_conns[domain].execute(spec.d1_sql, params)
        self.sqlite_conns[domain].commit()
        pg_q, pg_p = _pg_exec_params(spec.pg_sql, params)
        with self.pg_conn.cursor() as cur:
            cur.execute(pg_q, pg_p)
        self.pg_conn.commit()

        d1_cols, d1_tuples = _query_sqlite_raw(self.sqlite_conns[domain], verify_d1, verify_params)
        vq, vp = _pg_exec_params(verify_pg, verify_params)
        with self.pg_conn.cursor() as cur:
            cur.execute(vq, vp)
            pg_cols = [d.name for d in (cur.description or ())]
            pg_tuples = cur.fetchall()
        self.pg_conn.commit()
        rep = compare_result_sets(f"{key}:readback", d1_cols, d1_tuples, pg_cols, pg_tuples, ordered=True, allow_empty=True)
        self.assertTrue(rep.ok, f"Write readback mismatch on {key}: {rep}")
        if not from_variants:
            self.exercised_keys.add(key)

    def test_01_all_read_statements_and_variants_live_parity(self) -> None:
        # 1. l4_r2_paired.py (2) — includes tied frozen_at + NOT ILIKE with enable_indexscan=off!
        self._run_read_parity("learning:read:7e5c5a9b9ae907a0", ["snap-ctx-1"])
        rows = self._run_read_parity("learning:read:b5220e59fd9320f9", ["2026-11-10"], disable_indexscan=True)
        self.assertEqual([r["snapshot_id"] for r in rows], ["snap-ctx-1", "snap-ctx-2"])  # L4-R2: & l4-r2: both excluded!

        # 2. paired_native_prestart.py (6 reads)
        self._run_read_parity("system_meta:read:19dfb1fea9790994", ["paired_native_prestart_successions_v1"])
        # Trigger metadata check (F1): structured pg_trigger catalog columns (name, tgenabled, tgtype, fn_def)
        spec_trg = CATALOG["system_meta:read:f7aa09b2e00f82c4"]
        d1_trgs = {r["name"]: r["sql"] for r in self._query_sqlite_dicts("learning", spec_trg.d1_sql, ["paired_native_prestart_successions_v1"])}
        pg_q, pg_p = _pg_exec_params(spec_trg.pg_sql, ["paired_native_prestart_successions_v1"])
        with self.pg_conn.cursor() as cur:
            cur.execute(pg_q, pg_p)
            pg_cols = [d.name for d in (cur.description or ())]
            pg_trg_rows = [dict(zip(pg_cols, row)) for row in cur.fetchall()]
        self.pg_conn.commit()
        pg_trgs = {r["name"]: r for r in pg_trg_rows}
        self.assertEqual(set(pg_trgs.keys()), set(d1_trgs.keys()))
        for name, row in pg_trgs.items():
            self.assertIn(row["tgenabled"], ("O", "A"))
            self.assertIn("paired_native_immutable_prestart", row["fn_def"], f"PG trigger {name} missing immutability error code")
        self.exercised_keys.add("system_meta:read:f7aa09b2e00f82c4")

        self._run_read_parity("learning:read:a052d67c69913339", ["snap-old-1"])
        self._run_read_parity("variant:prestart_succession_by_new_snapshot", ["snap-new-1"], from_variants=True)
        self._run_read_parity("learning:read:7cfb5b5af96788b5", ["snap-exec-1"])
        self._run_read_parity("learning:read:16b4c58cabf859bb", ["pair-1"], disable_indexscan=True)
        self._run_read_parity("learning:read:5133debf7236c131", ["snap-exec-1"], disable_indexscan=True)

        # 3. paired_native_runtime.py (3 reads)
        self._run_read_parity("learning:read:3072b01abc6b97f4", ["2026-11-12", "2026-11-01"])
        self._run_read_parity("learning:read:6df708337ebb112c", ["snap-rcpt-1"])
        self._run_read_parity("learning:read:8b640405758a103d", ["snap-exec-1"])

        # 4. paired_native_session.py (1 read)
        self._run_read_parity("learning:read:d049f7dc585dc449", ["pair-1", "2026-11-12"], disable_indexscan=True)

        # 5. paired_nav_chain.py (3 reads + 2 scoped variants)
        self._run_read_parity("learning:read:b2a79cfee8257fa2", ["2026-11-12", "", "", "", 50])
        self._run_read_parity("variant:chain_page_scoped_pair", ["2026-11-12", "", "", "", "pair-1", 50], from_variants=True)
        self._run_read_parity("learning:read:40a595717e167c20", ["snap-exec-1"])
        self._run_read_parity("learning:read:6142576fab593748", ["2026-11-12"])
        self._run_read_parity("variant:chain_count_scoped_pair", ["2026-11-12", "pair-1"], from_variants=True)

        # 6. paired_nav_cold.py (10 reads)
        self._run_read_parity("system_meta:read:6009fa9ba5845915", ["paired_nav_cold_objects_v1"])
        self._run_read_parity("learning:read:4cf0cf809c29ae5e", ["snap-exec-1"])
        self._run_read_parity("learning:read:d6b330171f22bb88", ["snap-ctx-1"])
        self._run_read_parity("learning:read:f4fd1567eb6b9acd", ["snap-exec-1", -1])
        self._run_read_parity("learning:read:4ef59cedae798e3b", ["snap-exec-1"])
        self._run_read_parity("learning:read:1207859b8da1decf", ["snap-exec-1"])
        self._run_read_parity("learning:read:fe8990f51d1f955e", ["snap-rel-seed"])
        self._run_read_parity("learning:read:cb0155d24f4acfa0", ["snap-exec-1"])
        self._run_read_parity("learning:read:c3e8d9cac71693c3", ["snap-exec-1", 1], disable_indexscan=True)
        self._run_read_parity("learning:read:763b0de237085f75", ["snap-ctx-1"])

        # 7. paired_nav_comparison.py (2 reads)
        self._run_read_parity("learning:read:1762e4275922500c", ["snap-ctx-1"])
        self._run_read_parity("learning:read:4dc0b9f6608e3207", ["2026-11-10"], ordered=False)

        # 8. paired_nav_journal.py (17 reads + 1 scoped variant)
        self._run_read_parity("learning:read:a417eb62407f33b5", ["snap-ctx-1"])
        self._run_read_parity("learning:read:be1f74c5005c4db9", ["snap-ctx-1"])
        self._run_read_parity("learning:read:03f622d2efdef883", ["snap-ctx-1"])
        self._run_read_parity("learning:read:92c34fe5e5e2533c", ["snap-ctx-1"])
        self._run_read_parity("learning:read:47169ec10cfe4db2", ["snap-ctx-1"])
        self._run_read_parity("paper:read:9f311cc0004d518e", ["paper-ctx-1"], domain="paper")
        self._run_read_parity("paper:read:a34eeadb11f8d72b", ["paper-ctx-1"], domain="paper")
        self._run_read_parity("learning:read:2cc1d6b55e2b69d4", ["snap-ctx-1"])
        self._run_read_parity("learning:read:e923cb164d982d6b", ["snap-ctx-1"])
        self._run_read_parity("learning:read:9e3e039085ae2731", ["snap-ctx-1"], disable_indexscan=True)
        self._run_read_parity("learning:read:c30273d27ea78f96", ["snap-ctx-1"])
        self._run_read_parity("learning:read:84407d2ee7fee0cf", ["pair-1", "2026-11-12"], disable_indexscan=True)
        self._run_read_parity("learning:read:03d7e77f52a83739", ["pair-1", "2026-11-10"], disable_indexscan=True)
        self._run_read_parity("learning:read:9662ee5c540ebab5", ["pair-1", "2026-11-11"])
        self._run_read_parity("learning:read:aa13a90290b558af", ["pair-1", "2026-11-11"])
        self._run_read_parity("learning:read:54914228a1a70370", ["2026-11-12"])
        self._run_read_parity("variant:journal_staged_receipts_scoped_pair", ["2026-11-12", "pair-1"], from_variants=True)
        self._run_read_parity("learning:read:c8bad8fc1f02cf9a", ["2026-11-12", ""])
        self._run_read_parity("learning:read:1aa384a4ea0ea218", ["2026-11-12"])

        # 9. paired_nav_l3_candidate.py (1 read — includes tied created_at with enable_indexscan=off!)
        cands = self._run_read_parity(
            "learning:read:77366e0259b5e48c", ["2026-11-11T00:00:00Z", "2026-11-11"], disable_indexscan=True
        )
        self.assertEqual([c["artifact_id"] for c in cands], ["r33-roster:cand-1", "r33-roster:cand-2"])

        # 10. paired_nav_lifecycle.py (6 reads) — F1 structured pg_trigger catalog check
        spec_lc = CATALOG["system_meta:read:4455b2b7496de21a"]
        d1_lc = {r["name"]: r["sql"] for r in self._query_sqlite_dicts("learning", spec_lc.d1_sql, ["paired_nav_lifecycle_closures_v1"])}
        pg_q, pg_p = _pg_exec_params(spec_lc.pg_sql, ["paired_nav_lifecycle_closures_v1"])
        with self.pg_conn.cursor() as cur:
            cur.execute(pg_q, pg_p)
            pg_cols = [d.name for d in (cur.description or ())]
            pg_lc_rows = [dict(zip(pg_cols, row)) for row in cur.fetchall()]
        self.pg_conn.commit()
        pg_lc = {r["name"]: r for r in pg_lc_rows}
        self.assertEqual(set(pg_lc.keys()), set(d1_lc.keys()))
        self.assertEqual(pg_lc["paired_nav_lifecycle_closures_v1"]["kind"], "table")
        self.exercised_keys.add("system_meta:read:4455b2b7496de21a")

        self._run_read_parity("learning:read:05069174129d797c", ["pair-c1", "2026-11-12"])
        self._run_read_parity("learning:read:d53064f32e75ed1a", ["root-1", "2026-11-12"])
        self._run_read_parity("learning:read:53ce4e87512e2991", ["2026-11-12"])
        self._run_read_parity("learning:read:4af30f15979dcae3", ["snap-alloc-1"])
        self._run_read_parity("learning:read:d41894e3e5804203", ["snap-exec-1"])

        # 11. paired_nav_read_cache.py (2 reads)
        self._run_read_parity("learning:read:5977343a00374fb8", ["snap-ctx-1"])
        self._run_read_parity("learning:read:7406f69bf0787c0e", ["snap-ctx-1"])

        # 12. paired_nav_unobserved.py (5 reads)
        self._run_read_parity("system_meta:read:92aca962330f0d1d", ["paired_nav_unobserved_pairs_v1"])
        self._run_read_parity("learning:read:4fd1e7133f146a37", ["snap-unobs-1"])
        self._run_read_parity("system_meta:read:02bfd768be28e0ca", ["paired_nav_unobserved_pairs_v1"])
        self._run_read_parity("learning:read:59ef8357dfbd8077", ["snap-exec-1"], disable_indexscan=True)
        self._run_read_parity("learning:read:375b3e3aa8fa0be7", ["snap-exec-1"], disable_indexscan=True)

        # 13. alphaModelRoster.ts (1 read + projected single-parse variant)
        self._run_read_parity("learning:read:8e045e4aab736b1f", [])
        # Projected variant: PG jsonb::text may add spaces after commas; compare JSON-parsed values 1-to-1!
        spec_proj = VARIANTS["variant:alpha_roster_projected"]
        d1_proj = self._query_sqlite_dicts("learning", spec_proj.d1_sql, [])
        with self.pg_conn.cursor() as cur:
            cur.execute(spec_proj.pg_sql)
            cols = [d.name for d in (cur.description or ())]
            pg_proj = [dict(zip(cols, row)) for row in cur.fetchall()]
        self.pg_conn.commit()
        self.assertEqual(len(d1_proj), len(pg_proj))
        self.assertEqual(json.loads(pg_proj[0]["model_order_json"]), json.loads(d1_proj[0]["model_order_json"]))
        self.assertEqual(
            json.loads(pg_proj[0]["inner_payload_checksum_json"]),
            json.loads(d1_proj[0]["inner_payload_checksum_json"]),
        )

        # 14. datasetSnapshots.ts (5 reads + 3 variants — includes tied business_date/created_at with enable_indexscan=off!)
        ds_rows = self._run_read_parity("learning:read:37658263dc7aaad3", [10], disable_indexscan=True)
        self.assertEqual([x["snapshot_id"] for x in ds_rows], ["ds-3", "ds-1", "ds-2"])
        self._run_read_parity(
            "variant:dataset_snapshots_list_filtered",
            ["d1_cold_archive", "2026-11-10", "archive", 10],
            from_variants=True,
            disable_indexscan=True,
        )
        self._run_read_parity("learning:read:1c89644e5c187828", ["ds-1"])
        self._run_read_parity("learning:read:6c27d10ea5d836a2", ["d1_cold_archive"], disable_indexscan=True)
        self._run_read_parity("multi_domain:read:c027cd20ec79c19f", [], domain="market")
        self._run_read_parity("variant:dataset_hot_window_learning_predictions", [], from_variants=True)
        self._run_read_parity("multi_domain:read:c082f799af019c85", ["2025-01-01"], domain="market")
        self._run_read_parity("variant:dataset_retention_stats_learning_predictions", ["2026-12-01"], from_variants=True)

        # 15. p7Streak.ts (6 reads)
        self._run_read_parity("learning:read:0c57b7e4230d1f05", [])
        self._run_read_parity("learning:read:3a887a383518669a", [])
        self._run_read_parity("learning:read:fbe79f35ec2e7633", [])
        self._run_read_parity("learning:read:94a3da09fbdb2c4c", ["2026-09-01", "2026-12-01T00:00:00Z"])
        self._run_read_parity(
            "learning:read:6ffbf525826b53cf",
            ["2026-09-01", "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z", "2026-12-01", "2026-12-01"],
            disable_indexscan=True,
        )
        self._run_read_parity(
            "learning:read:61679fe4d0b3b5e2",
            ["2026-11-10", "2026-12-01T00:00:00Z"],
            disable_indexscan=True,
        )

    def test_01b_f1_real_pg_trigger_verifiers_happy_and_negative_mutations(self) -> None:
        """CR r1 F1: invoke REAL `validate_schema_pg` & `validate_prestart_schema_pg` on live PG16 (happy + broken triggers)."""
        from p1_learning_ng_sql_catalog import _load_py_pg_namespace

        lc_ns = _load_py_pg_namespace(REPO_ROOT, "ml-controller/services/paired_nav_lifecycle.py")
        pre_ns = _load_py_pg_namespace(REPO_ROOT, "ml-controller/services/paired_native_prestart.py")
        validate_lifecycle_pg = lc_ns["validate_schema_pg"]
        validate_prestart_pg = pre_ns["validate_prestart_schema_pg"]

        def make_pg_query(conn: psycopg.Connection):
            def _q(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                q, p = _pg_exec_params(sql, params)
                with conn.cursor() as cur:
                    cur.execute(q, p)
                    cols = [d.name for d in (cur.description or ())]
                    return [dict(zip(cols, row)) for row in cur.fetchall()]
            return _q

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            q = make_pg_query(conn)
            # 1. Happy path on intact schema
            validate_lifecycle_pg(q)
            validate_prestart_pg(q)
            conn.rollback()

            # 2. Drop EACH of the 3 lifecycle triggers -> MUST raise paired_nav_lifecycle_immutability_missing
            for trg in (
                "paired_nav_lifecycle_no_update_v1",
                "paired_nav_lifecycle_no_delete_v1",
                "paired_nav_lifecycle_no_replace_v1",
            ):
                conn.execute(f"DROP TRIGGER {trg} ON learning.paired_nav_lifecycle_closures_v1")
                with self.assertRaisesRegex(RuntimeError, "paired_nav_lifecycle_immutability_missing"):
                    validate_lifecycle_pg(q)
                conn.rollback()

                # Disable trigger (`tgenabled = 'D'`) -> MUST also fail!
                conn.execute(f"ALTER TABLE learning.paired_nav_lifecycle_closures_v1 DISABLE TRIGGER {trg}")
                with self.assertRaisesRegex(RuntimeError, "paired_nav_lifecycle_immutability_missing"):
                    validate_lifecycle_pg(q)
                conn.rollback()

            # 3. Tamper lifecycle trigger function error code -> MUST fail!
            conn.execute(
                "CREATE OR REPLACE FUNCTION learning.trgfn_paired_nav_lifecycle_no_update_v1() "
                "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'wrong_code'; RETURN NEW; END; $$"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_nav_lifecycle_immutability_missing"):
                validate_lifecycle_pg(q)
            conn.rollback()

            # 3b. CR r2 Suggestion #1: WHEN (false) and UPDATE OF payload_json triggers -> MUST fail!
            conn.execute("DROP TRIGGER paired_nav_lifecycle_no_update_v1 ON learning.paired_nav_lifecycle_closures_v1")
            conn.execute(
                "CREATE TRIGGER paired_nav_lifecycle_no_update_v1 BEFORE UPDATE ON learning.paired_nav_lifecycle_closures_v1 "
                "FOR EACH ROW WHEN (false) EXECUTE FUNCTION learning.trgfn_paired_nav_lifecycle_no_update_v1()"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_nav_lifecycle_immutability_missing"):
                validate_lifecycle_pg(q)
            conn.rollback()

            conn.execute("DROP TRIGGER paired_nav_lifecycle_no_update_v1 ON learning.paired_nav_lifecycle_closures_v1")
            conn.execute(
                "CREATE TRIGGER paired_nav_lifecycle_no_update_v1 BEFORE UPDATE OF payload_json ON learning.paired_nav_lifecycle_closures_v1 "
                "FOR EACH ROW EXECUTE FUNCTION learning.trgfn_paired_nav_lifecycle_no_update_v1()"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_nav_lifecycle_immutability_missing"):
                validate_lifecycle_pg(q)
            conn.rollback()

            # 4. Drop & disable EACH of the 3 prestart triggers -> MUST raise paired_native_prestart_immutability_missing
            for trg in (
                "paired_native_prestart_no_update_v1",
                "paired_native_prestart_no_delete_v1",
                "paired_native_prestart_no_replace_v1",
            ):
                conn.execute(f"DROP TRIGGER {trg} ON learning.paired_native_prestart_successions_v1")
                with self.assertRaisesRegex(RuntimeError, "paired_native_prestart_immutability_missing"):
                    validate_prestart_pg(q)
                conn.rollback()

                conn.execute(f"ALTER TABLE learning.paired_native_prestart_successions_v1 DISABLE TRIGGER {trg}")
                with self.assertRaisesRegex(RuntimeError, "paired_native_prestart_immutability_missing"):
                    validate_prestart_pg(q)
                conn.rollback()

            # 5. Tamper prestart trigger function error code -> MUST fail!
            conn.execute(
                "CREATE OR REPLACE FUNCTION learning.trgfn_paired_native_prestart_no_delete_v1() "
                "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'wrong_code'; RETURN OLD; END; $$"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_native_prestart_immutability_missing"):
                validate_prestart_pg(q)
            conn.rollback()

            # 5b. CR r2 Suggestion #1: WHEN (false) and UPDATE OF payload_json triggers -> MUST fail!
            conn.execute("DROP TRIGGER paired_native_prestart_no_update_v1 ON learning.paired_native_prestart_successions_v1")
            conn.execute(
                "CREATE TRIGGER paired_native_prestart_no_update_v1 BEFORE UPDATE ON learning.paired_native_prestart_successions_v1 "
                "FOR EACH ROW WHEN (false) EXECUTE FUNCTION learning.trgfn_paired_native_prestart_no_update_v1()"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_native_prestart_immutability_missing"):
                validate_prestart_pg(q)
            conn.rollback()

            conn.execute("DROP TRIGGER paired_native_prestart_no_update_v1 ON learning.paired_native_prestart_successions_v1")
            conn.execute(
                "CREATE TRIGGER paired_native_prestart_no_update_v1 BEFORE UPDATE OF payload_json ON learning.paired_native_prestart_successions_v1 "
                "FOR EACH ROW EXECUTE FUNCTION learning.trgfn_paired_native_prestart_no_update_v1()"
            )
            with self.assertRaisesRegex(RuntimeError, "paired_native_prestart_immutability_missing"):
                validate_prestart_pg(q)
            conn.rollback()

    def test_02_all_15_write_statements_live_parity_and_on_conflict(self) -> None:
        # 1. paired_native_prestart.py (1 write + idempotent retry ON CONFLICT DO NOTHING)
        p_pre = ["snap-old-2", "snap-new-2", "pair-old-2", "pair-new-2", '{"ok":2}', "q" * 64, "2026-11-11T00:00:00Z"]
        v_pre = ("SELECT * FROM paired_native_prestart_successions_v1 WHERE old_snapshot_id=?",
                 "SELECT old_snapshot_id,new_snapshot_id,old_pair_id,new_pair_id,payload_json,payload_checksum,recorded_at FROM learning.paired_native_prestart_successions_v1 WHERE old_snapshot_id=$1")
        self._run_write_parity("learning:write:57832ea4d5ff09ad", p_pre, v_pre[0], v_pre[1], ["snap-old-2"])
        self._run_write_parity("learning:write:57832ea4d5ff09ad", p_pre, v_pre[0], v_pre[1], ["snap-old-2"])  # idempotent

        # 2. paired_nav_cold.py (4 writes)
        self._run_write_parity(
            "learning:write:657ef3d6089622b6",
            ["snap-ctx-2", 0, '{"v":2}'],
            "SELECT part_no,payload_text FROM paired_nav_cold_views_v1 WHERE snapshot_id=? ORDER BY part_no",
            "SELECT part_no,payload_text FROM learning.paired_nav_cold_views_v1 WHERE snapshot_id=$1 ORDER BY part_no ASC",
            ["snap-ctx-2"],
        )
        self._run_write_parity(
            "learning:write:7798b0a4b8e7b708",
            ["snap-ctx-2", "2" * 64, "paired-nav-cold/v1/" + "2" * 64 + ".json.gz", 512, 1, "full", "2" * 64, 1, "2026-11-10T01:00:00Z", "2036-11-10T01:00:00Z"],
            "SELECT * FROM paired_nav_cold_objects_v1 WHERE snapshot_id=?",
            "SELECT snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until FROM learning.paired_nav_cold_objects_v1 WHERE snapshot_id=$1",
            ["snap-ctx-2"],
        )
        # Insert release receipt FIRST (required by BEFORE DELETE trigger on paired_nav_frozen_parts_v1!)
        self._run_write_parity(
            "learning:write:34a4fd6a9550303b",
            ["snap-exec-1", "6" * 64, "approval-954ng"],
            "SELECT snapshot_id,payload_checksum,approval_id FROM paired_nav_hot_releases_v1 WHERE snapshot_id=?",
            "SELECT snapshot_id,payload_checksum,approval_id FROM learning.paired_nav_hot_releases_v1 WHERE snapshot_id=$1",
            ["snap-exec-1"],
        )
        # Delete parts 0 and 1 via json_each / jsonb_array_elements_text
        self._run_write_parity(
            "learning:write:1d07c01d1c669ab3",
            ["snap-exec-1", json.dumps([0, 1])],
            "SELECT part_no,payload_text FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? ORDER BY part_no",
            "SELECT part_no,payload_text FROM learning.paired_nav_frozen_parts_v1 WHERE snapshot_id=$1 ORDER BY part_no ASC",
            ["snap-exec-1"],
        )

        # 3. paired_nav_journal.py (6 writes: 1 paper + 5 learning)
        self._run_write_parity(
            "paper:write:7da561becc87cc38",
            ["paper-ctx-2", "2026-11-12", "daily:2026-11-12", "allocation_context", "9" * 64, "paired-nav-cold/v1/" + "9" * 64 + ".json.gz", 1024, 1, 1, "2026-11-12T01:00:00Z"],
            "SELECT snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at FROM allocation_context_manifests_v1 WHERE snapshot_id=?",
            "SELECT snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at FROM paper.allocation_context_manifests_v1 WHERE snapshot_id=$1",
            ["paper-ctx-2"],
            domain="paper",
        )
        for key, sid, srun in [
            ("learning:write:0360e73c44a78383", "snap-w-proj", "run-proj"),
            ("learning:write:4346923becc76fd8", "snap-w-cold", "run-cold"),
            ("learning:write:3eb6c773a1b24f71", "snap-w-hot", "run-hot"),
        ]:
            self._run_write_parity(
                key,
                [sid, "2026-11-15", srun, "2026-11-15T01:00:00Z", "c" * 64, 1, 1, "allocation_context", None],
                "SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?",
                "SELECT snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind,parent_snapshot_id FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id=$1",
                [sid],
            )
        self._run_write_parity(
            "learning:write:8e5f0105176c850a",
            ["snap-w-hot", 0, '{"hot":1}'],
            "SELECT part_no,payload_text FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? ORDER BY part_no",
            "SELECT part_no,payload_text FROM learning.paired_nav_frozen_parts_v1 WHERE snapshot_id=$1 ORDER BY part_no ASC",
            ["snap-w-hot"],
        )
        # materialize_pair hash-chain append (requires_lock=True)
        self._run_write_parity(
            "learning:write:0b539c208f26c8ad",
            ["pair-1", "2026-11-12", "snap-exec-2", "j1" * 32, '{"day":2}', "j3" * 32, "pair-1", "2026-11-12", "pair-1", "2026-11-12", "j1" * 32],
            "SELECT pair_id,session_date,snapshot_id,previous_checksum,payload_json,payload_checksum FROM paired_nav_daily_journal_v1 WHERE pair_id=? ORDER BY session_date",
            "SELECT pair_id,session_date,snapshot_id,previous_checksum,payload_json,payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id=$1 ORDER BY session_date ASC",
            ["pair-1"],
        )

        # 4. paired_nav_lifecycle.py (1 write)
        self._run_write_parity(
            "learning:write:7b19f625b57145a5",
            ["pair-c3", "root-2", "pair-c4", "snap-alloc-1", "2026-11-12", "2026-11-11", '{"closed":2}', "m" * 64, "2026-11-12T01:00:00Z"],
            "SELECT * FROM paired_nav_lifecycle_closures_v1 WHERE pair_id=?",
            "SELECT pair_id,root_pair_id,successor_pair_id,successor_snapshot_id,transition_signal_date,final_session_date,payload_json,payload_checksum,recorded_at FROM learning.paired_nav_lifecycle_closures_v1 WHERE pair_id=$1",
            ["pair-c3"],
        )

        # 5. paired_nav_unobserved.py (1 write)
        self._run_write_parity(
            "learning:write:b3d168cd10657be7",
            ["snap-unobs-2", "pair-u2", "2026-11-12", '{"unobs":2}', "v" * 64, "2026-11-12T10:00:00Z"],
            "SELECT * FROM paired_nav_unobserved_pairs_v1 WHERE execution_snapshot_id=?",
            "SELECT execution_snapshot_id,pair_id,session_date,payload_json,payload_checksum,recorded_at FROM learning.paired_nav_unobserved_pairs_v1 WHERE execution_snapshot_id=$1",
            ["snap-unobs-2"],
        )

        # 6. datasetSnapshots.ts (2 writes + 1 variant: INSERT OR REPLACE upsert + multi-domain DELETE)
        ds_params_v1 = ["ds-upsert", "price_hot_window", "2026-11-12", None, "v1", 50, "chk1", "d1", "serving", None, None, "run-1", "ready", "{}"]
        ds_params_v2 = ["ds-upsert", "price_hot_window", "2026-11-13", "TW", "v2", 75, "chk2", "d1", "serving", None, None, "run-2", "ready", '{"v":2}']
        v_ds = (
            "SELECT snapshot_id,kind,business_date,market_segment,schema_version,row_count,checksum,primary_store,access_tier,gcs_uri,r2_key,producer_run_id,status,metadata_json FROM dataset_snapshots WHERE snapshot_id=?",
            "SELECT snapshot_id,kind,business_date,market_segment,schema_version,row_count,checksum,primary_store,access_tier,gcs_uri,r2_key,producer_run_id,status,metadata_json FROM learning.dataset_snapshots WHERE snapshot_id=$1",
        )
        self._run_write_parity("learning:write:22e59b1866d087cf", ds_params_v1, v_ds[0], v_ds[1], ["ds-upsert"])
        self._run_write_parity("learning:write:22e59b1866d087cf", ds_params_v2, v_ds[0], v_ds[1], ["ds-upsert"])  # conflict update!

        # Multi-domain DELETE on market.stock_prices + learning.predictions
        self._run_write_parity(
            "multi_domain:write:4f1e2a0a844f3048",
            ["2024-01-03"],
            "SELECT stock_id,date,close FROM stock_prices ORDER BY stock_id,date",
            "SELECT stock_id,date,close FROM market.stock_prices ORDER BY stock_id ASC, date ASC",
            [],
            domain="market",
        )
        self._run_write_parity(
            "variant:dataset_retention_delete_learning_predictions",
            ["2020-01-01"],
            "SELECT COUNT(*) AS n FROM predictions",
            "SELECT COUNT(*) AS n FROM learning.predictions",
            [],
            domain="learning",
            from_variants=True,
        )

    def test_03_100_percent_86_statements_exercised_live(self) -> None:
        self.assertEqual(
            self.exercised_keys,
            set(CATALOG.keys()),
            f"Missing live parity keys: {sorted(set(CATALOG.keys()) - self.exercised_keys)}",
        )
        self.assertEqual(len(self.exercised_keys), 86)

    def test_04_two_conn_race_daily_journal_lock_both_orderings_and_mutation_red(self) -> None:
        """2-conn race on `learning:paired_nav_daily_journal:<pair_id>` (A->B, B->A, and lock-dropped RED proof)."""
        lock_timeout_sql = LOCKS["PAIRED_NAV_JOURNAL_LOCK_TIMEOUT_PG_SQL"]
        lock_pair_sql, _ = _pg_exec_params(LOCKS["PAIRED_NAV_JOURNAL_LOCK_DAILY_PAIR_PG_SQL"], ["race-pair"])
        insert_pg = CATALOG["learning:write:0b539c208f26c8ad"].pg_sql

        def run_race(pair_id: str, first_date: str, second_date: str, *, use_lock: bool) -> list[str]:
            # Clean any prior rows for pair_id (bypass trigger via TRUNCATE not needed — use fresh pair_id)
            lock_q, lock_p = _pg_exec_params(LOCKS["PAIRED_NAV_JOURNAL_LOCK_DAILY_PAIR_PG_SQL"], [pair_id])
            q1, p1 = _pg_exec_params(
                insert_pg,
                [pair_id, first_date, f"s-{pair_id}-1", None, '{"d":1}', "1" * 64, pair_id, first_date, pair_id, first_date, ""],
            )
            q2, p2 = _pg_exec_params(
                insert_pg,
                [pair_id, second_date, f"s-{pair_id}-2", None, '{"d":2}', "2" * 64, pair_id, second_date, pair_id, second_date, ""],
            )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            t1_locked = threading.Event()
            t2_started = threading.Event()
            errs: list[Exception] = []
            try:
                def worker2() -> None:
                    try:
                        c2.execute(lock_timeout_sql)
                        t2_started.set()
                        if use_lock:
                            c2.execute(lock_q, lock_p)
                        c2.execute(q2, p2)
                        c2.commit()
                    except Exception as exc:  # noqa: BLE001
                        errs.append(exc)
                        c2.rollback()

                c1.execute(lock_timeout_sql)
                if use_lock:
                    c1.execute(lock_q, lock_p)
                c1.execute(q1, p1)
                t1_locked.set()
                t2 = threading.Thread(target=worker2)
                t2.start()
                t2_started.wait(timeout=3)
                # Give c2 a moment to either block on advisory lock or execute unlocked against stale snapshot
                import time
                time.sleep(0.15)
                c1.commit()
                t2.join(timeout=5)
                self.assertEqual(errs, [], f"Unexpected race error: {errs}")
                with psycopg.connect(self.dsn) as chk:
                    rows = chk.execute(
                        "SELECT session_date FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = %s ORDER BY session_date ASC",
                        (pair_id,),
                    ).fetchall()
                return [r[0] for r in rows]
            finally:
                c1.close()
                c2.close()

        # Ordering A->B (2026-11-20 first, then 2026-11-19 out-of-order): WITH lock, c2 waits and sees 11-20 -> ONLY 11-20!
        self.assertEqual(run_race("race-pair-ab", "2026-11-20", "2026-11-19", use_lock=True), ["2026-11-20"])
        # Ordering B->A (2026-11-19 first, then 2026-11-20 with stale empty prev checksum): WITH lock, c2 waits and sees 11-19 -> ONLY 11-19!
        self.assertEqual(run_race("race-pair-ba", "2026-11-19", "2026-11-20", use_lock=True), ["2026-11-19"])
        # Mutation proof (dropping advisory lock): BOTH rows commit concurrently despite NOT EXISTS + prev checksum guard -> TURNS RED!
        unlocked = run_race("race-pair-nolock", "2026-11-20", "2026-11-19", use_lock=False)
        self.assertEqual(unlocked, ["2026-11-19", "2026-11-20"], "Mutation proof failed: unlocked race must corrupt hash chain!")

    def test_05_two_conn_race_frozen_parts_lock_and_for_update_both_orderings_and_mutation_red(self) -> None:
        """2-conn race on `learning:paired_nav_frozen_parts:<snapshot_id>` + `FOR UPDATE` (A->B, B->A, lock-dropped RED)."""
        cold_timeout = LOCKS["PAIRED_NAV_COLD_LOCK_TIMEOUT_PG_SQL"]
        cold_adv = LOCKS["PAIRED_NAV_COLD_LOCK_FROZEN_PARTS_PG_SQL"]
        cold_for_upd = LOCKS["RELEASE_HOT_COPY_LOCK_PARTS_FOR_UPDATE_PG_SQL"]
        cold_del = CATALOG["learning:write:1d07c01d1c669ab3"].pg_sql
        j_timeout = LOCKS["PAIRED_NAV_JOURNAL_LOCK_TIMEOUT_PG_SQL"]
        j_adv = LOCKS["PAIRED_NAV_JOURNAL_LOCK_FROZEN_PARTS_PG_SQL"]
        j_ins = CATALOG["learning:write:8e5f0105176c850a"].pg_sql

        def setup_snap(sid: str) -> None:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO learning.paired_nav_frozen_manifests_v1("
                    "snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind,parent_snapshot_id"
                    ") VALUES(%s,'2026-11-10',%s,'2026-11-10T01:00:00Z',%s,2,1,'execution_pair',NULL)",
                    (sid, sid, "a" * 64),
                )
                conn.execute(
                    "INSERT INTO learning.paired_nav_cold_objects_v1("
                    "snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until"
                    ") VALUES(%s,%s,%s,512,2,'none',%s,0,'2026-11-10T01:00:00Z','2036-11-10T01:00:00Z')",
                    (sid, "a" * 64, f"paired-nav-cold/v1/{'a'*64}.json.gz", "0" * 64),
                )
                conn.execute(
                    "INSERT INTO learning.paired_nav_frozen_parts_v1(snapshot_id,part_no,payload_text) VALUES(%s,0,'a'),(%s,1,'b')",
                    (sid, sid),
                )
                conn.execute(
                    "INSERT INTO learning.paired_nav_hot_releases_v1(snapshot_id,payload_checksum,approval_id) VALUES(%s,%s,'appr')",
                    (sid, "a" * 64),
                )

        def run_parts_race(sid: str, *, delete_first: bool, use_lock: bool) -> tuple[bool, int]:
            setup_snap(sid)
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            c2_blocked = {"finished_before_c1_commit": False}
            c2_done = threading.Event()
            try:
                ca_q, ca_p = _pg_exec_params(cold_adv, [sid])
                cf_q, cf_p = _pg_exec_params(cold_for_upd, [sid, json.dumps([0, 1])])
                cd_q, cd_p = _pg_exec_params(cold_del, [sid, json.dumps([0, 1])])
                ja_q, ja_p = _pg_exec_params(j_adv, [sid])
                ji_q, ji_p = _pg_exec_params(j_ins, [sid, 2, "c"])

                if delete_first:
                    c1.execute(cold_timeout)
                    if use_lock:
                        c1.execute(ca_q, ca_p)
                        c1.execute(cf_q, cf_p)
                    c1.execute(cd_q, cd_p)
                else:
                    c1.execute(j_timeout)
                    if use_lock:
                        c1.execute(ja_q, ja_p)
                    # Note: paired_nav_parts_retired_no_insert blocks insert when hot_releases exists;
                    # test lock serialization before write so c2 MUST wait on advisory lock!
                    c1.execute("SELECT 1")

                def run_c2() -> None:
                    try:
                        if delete_first:
                            c2.execute(j_timeout)
                            if use_lock:
                                c2.execute(ja_q, ja_p)
                            # Insert triggers retired_no_insert if hot_releases exists; catch expected abort after lock!
                            try:
                                c2.execute(ji_q, ji_p)
                            except psycopg.Error:
                                c2.rollback()
                            else:
                                c2.commit()
                        else:
                            c2.execute(cold_timeout)
                            if use_lock:
                                c2.execute(ca_q, ca_p)
                                c2.execute(cf_q, cf_p)
                            c2.execute(cd_q, cd_p)
                            c2.commit()
                    finally:
                        c2_done.set()

                t2 = threading.Thread(target=run_c2)
                t2.start()
                c2_blocked["finished_before_c1_commit"] = c2_done.wait(timeout=0.2)
                c1.commit()
                t2.join(timeout=5)
                with psycopg.connect(self.dsn) as chk:
                    rem = chk.execute(
                        "SELECT COUNT(*) FROM learning.paired_nav_frozen_parts_v1 WHERE snapshot_id = %s", (sid,)
                    ).fetchone()[0]
                return c2_blocked["finished_before_c1_commit"], rem
            finally:
                c1.close()
                c2.close()

        # Ordering A->B (delete holds advisory lock + FOR UPDATE, insert MUST block until commit)
        fin_early_ab, rem_ab = run_parts_race("race-parts-ab", delete_first=True, use_lock=True)
        self.assertFalse(fin_early_ab, "A->B: c2 MUST block on shared advisory lock until c1 commits!")
        self.assertEqual(rem_ab, 0)

        # Ordering B->A (insert holds advisory lock, delete MUST block until commit)
        fin_early_ba, rem_ba = run_parts_race("race-parts-ba", delete_first=False, use_lock=True)
        self.assertFalse(fin_early_ba, "B->A: c2 MUST block on shared advisory lock until c1 commits!")
        self.assertEqual(rem_ba, 0)

        # Mutation proof (dropping lock): c2 does NOT wait and races concurrently -> TURNS RED!
        fin_early_nolock, _ = run_parts_race("race-parts-nolock", delete_first=True, use_lock=False)
        self.assertTrue(fin_early_nolock, "Mutation proof failed: dropping lock must allow concurrent interleaving!")

    def test_05b_f2_two_conn_race_manifest_vs_orphan_archive_both_orderings_and_mutation_red(self) -> None:
        """CR r1 F2: 2-conn race between `paired_nav_journal.py` manifest INSERTs and `paired_nav_orphan_archive.py`
        `PAIRED_NAV_ORPHAN_INSERT_ARCHIVE_PG_SQL` (954-b3 real PG constant) on `learning:paired_nav_frozen_parts:<snapshot_id>`.
        """
        lock_timeout_sql = LOCKS["PAIRED_NAV_JOURNAL_LOCK_TIMEOUT_PG_SQL"]
        lock_sql = LOCKS["PAIRED_NAV_JOURNAL_LOCK_FROZEN_PARTS_PG_SQL"]
        manifest_ins_pg = CATALOG["learning:write:3eb6c773a1b24f71"].pg_sql  # FREEZE_INSERT_HOT_MANIFEST_PG_SQL
        # Real production PG constant from paired_nav_orphan_archive.py (954-b3, PR #937)
        orphan_ins_pg = (
            "INSERT INTO learning.paired_nav_orphan_archives_v1 "
            "(snapshot_id, fragment_checksum, object_key, object_bytes, fragment_count, verified_at, retain_until, approval_id) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
        )

        def seed_orphan_parts(sid: str) -> None:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO learning.paired_nav_frozen_parts_v1(snapshot_id,part_no,payload_text) VALUES(%s,0,'{\"p\":0}'),(%s,1,'{\"p\":1}')",
                    (sid, sid),
                )

        def run_manifest_orphan_race(
            sid: str, *, manifest_first: bool, lock_manifest: bool, lock_orphan: bool
        ) -> tuple[str, str, int, int]:
            seed_orphan_parts(sid)
            lk_q, lk_p = _pg_exec_params(lock_sql, [sid])
            m_q, m_p = _pg_exec_params(
                manifest_ins_pg,
                [sid, "2026-11-25", f"run-{sid}", "2026-11-25T01:00:00Z", "c" * 64, 2, 1, "execution_pair", None],
            )
            o_q, o_p = _pg_exec_params(
                orphan_ins_pg,
                [sid, "d" * 64, f"paired-nav-orphan/{sid}.json.gz", 128, 2, "2026-11-25T01:05:00Z", "2036-11-25T01:05:00Z", "appr-f2"],
            )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            res = {"c1": "ok", "c2": "ok"}
            t2_started = threading.Event()
            try:
                def exec_side(conn: psycopg.Connection, is_manifest: bool, use_lock: bool) -> str:
                    conn.execute(lock_timeout_sql)
                    if use_lock:
                        conn.execute(lk_q, lk_p)
                    try:
                        if is_manifest:
                            conn.execute(m_q, m_p)
                        else:
                            conn.execute(o_q, o_p)
                        return "ok"
                    except psycopg.Error as exc:
                        conn.rollback()
                        return str(exc)

                # Side 1 executes inside open tx (before commit)
                res["c1"] = exec_side(c1, manifest_first, lock_manifest if manifest_first else lock_orphan)

                def worker2() -> None:
                    t2_started.set()
                    out = exec_side(c2, not manifest_first, lock_orphan if manifest_first else lock_manifest)
                    res["c2"] = out
                    if out == "ok":
                        c2.commit()

                t2 = threading.Thread(target=worker2)
                t2.start()
                t2_started.wait(timeout=3)
                import time
                time.sleep(0.15)
                if res["c1"] == "ok":
                    c1.commit()
                t2.join(timeout=5)
                with psycopg.connect(self.dsn) as chk:
                    m_cnt = chk.execute(
                        "SELECT COUNT(*) FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = %s", (sid,)
                    ).fetchone()[0]
                    o_cnt = chk.execute(
                        "SELECT COUNT(*) FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = %s", (sid,)
                    ).fetchone()[0]
                return res["c1"], res["c2"], m_cnt, o_cnt
            finally:
                c1.close()
                c2.close()

        # Ordering A (manifest first, both locked): manifest commits, orphan archive blocked by trigger!
        r1, r2, mc, oc = run_manifest_orphan_race("race-f2-ab", manifest_first=True, lock_manifest=True, lock_orphan=True)
        self.assertEqual(r1, "ok")
        self.assertIn("paired_nav_orphan_source_changed", r2)
        self.assertEqual((mc, oc), (1, 0))

        # Ordering B (orphan archive first, both locked): orphan commits, manifest blocked by trigger!
        r1, r2, mc, oc = run_manifest_orphan_race("race-f2-ba", manifest_first=False, lock_manifest=True, lock_orphan=True)
        self.assertEqual(r1, "ok")
        self.assertIn("paired_nav_orphan_cannot_become_snapshot", r2)
        self.assertEqual((mc, oc), (0, 1))

        # Mutation RED proof #1 (drop manifest lock): BOTH commit -> mutual exclusion broken (1, 1)!
        r1, r2, mc, oc = run_manifest_orphan_race("race-f2-nomlock", manifest_first=True, lock_manifest=False, lock_orphan=True)
        self.assertEqual((r1, r2, mc, oc), ("ok", "ok", 1, 1), "Dropping manifest lock must reproduce F2 race!")

        # Mutation RED proof #2 (drop orphan lock): BOTH commit -> mutual exclusion broken (1, 1)!
        r1, r2, mc, oc = run_manifest_orphan_race("race-f2-noolock", manifest_first=False, lock_manifest=True, lock_orphan=False)
        self.assertEqual((r1, r2, mc, oc), ("ok", "ok", 1, 1), "Dropping orphan lock must reproduce F2 race!")

    def test_05c_f2_two_conn_race_hot_release_vs_hot_part_insert_both_orderings_and_mutation_red(self) -> None:
        """CR r1 F2 #3: 2-conn race between `paired_nav_cold.py` hot release INSERT and `paired_nav_journal.py`
        hot part INSERT on shared lock `learning:paired_nav_frozen_parts:<snapshot_id>`."""
        lock_timeout_sql = LOCKS["PAIRED_NAV_COLD_LOCK_TIMEOUT_PG_SQL"]
        lock_sql = LOCKS["PAIRED_NAV_COLD_LOCK_FROZEN_PARTS_PG_SQL"]
        rel_ins_pg = CATALOG["learning:write:34a4fd6a9550303b"].pg_sql
        part_ins_pg = CATALOG["learning:write:8e5f0105176c850a"].pg_sql

        def setup_cold_ready(sid: str) -> None:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "INSERT INTO learning.paired_nav_frozen_manifests_v1("
                    "snapshot_id,signal_date,source_run_id,frozen_at,payload_checksum,part_count,prospective,snapshot_kind,parent_snapshot_id"
                    ") VALUES(%s,'2026-11-26',%s,'2026-11-26T01:00:00Z',%s,1,1,'execution_pair',NULL)",
                    (sid, sid, "e" * 64),
                )
                conn.execute(
                    "INSERT INTO learning.paired_nav_cold_objects_v1("
                    "snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,view_kind,view_checksum,view_part_count,verified_at,retain_until"
                    ") VALUES(%s,%s,%s,256,1,'none',%s,0,'2026-11-26T01:00:00Z','2036-11-26T01:00:00Z')",
                    (sid, "e" * 64, f"paired-nav-cold/v1/{'e'*64}.json.gz", "0" * 64),
                )

        def run_rel_part_race(sid: str, *, release_first: bool, use_lock: bool) -> tuple[str, str, int, int]:
            setup_cold_ready(sid)
            lk_q, lk_p = _pg_exec_params(lock_sql, [sid])
            r_q, r_p = _pg_exec_params(rel_ins_pg, [sid, "e" * 64, "appr-rel"])
            p_q, p_p = _pg_exec_params(part_ins_pg, [sid, 0, '{"late":true}'])
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            res = {"c1": "ok", "c2": "ok"}
            t2_started = threading.Event()
            try:
                def exec_side(conn: psycopg.Connection, is_rel: bool) -> str:
                    conn.execute(lock_timeout_sql)
                    if use_lock:
                        conn.execute(lk_q, lk_p)
                    try:
                        conn.execute(r_q, r_p) if is_rel else conn.execute(p_q, p_p)
                        return "ok"
                    except psycopg.Error as exc:
                        conn.rollback()
                        return str(exc)

                res["c1"] = exec_side(c1, release_first)

                def worker2() -> None:
                    t2_started.set()
                    out = exec_side(c2, not release_first)
                    res["c2"] = out
                    if out == "ok":
                        c2.commit()

                t2 = threading.Thread(target=worker2)
                t2.start()
                t2_started.wait(timeout=3)
                import time
                time.sleep(0.15)
                if res["c1"] == "ok":
                    c1.commit()
                t2.join(timeout=5)
                with psycopg.connect(self.dsn) as chk:
                    rc = chk.execute("SELECT COUNT(*) FROM learning.paired_nav_hot_releases_v1 WHERE snapshot_id = %s", (sid,)).fetchone()[0]
                    pc = chk.execute("SELECT COUNT(*) FROM learning.paired_nav_frozen_parts_v1 WHERE snapshot_id = %s", (sid,)).fetchone()[0]
                return res["c1"], res["c2"], rc, pc
            finally:
                c1.close()
                c2.close()

        # Release first (locked): release commits, late part INSERT blocked by t002_paired_nav_parts_retired_no_insert!
        r1, r2, rc, pc = run_rel_part_race("race-f2c-ab", release_first=True, use_lock=True)
        self.assertEqual(r1, "ok")
        self.assertNotEqual(r2, "ok")
        self.assertEqual((rc, pc), (1, 0))

        # Part first (locked): serialized cleanly (both succeed in strict order, no interleaving)
        r1, r2, rc, pc = run_rel_part_race("race-f2c-ba", release_first=False, use_lock=True)
        self.assertEqual((r1, r2, rc, pc), ("ok", "ok", 1, 1))

        # Mutation RED proof (drop lock, release first): late part slips in BEFORE release commits -> (1, 1) RED!
        r1, r2, rc, pc = run_rel_part_race("race-f2c-nolock", release_first=True, use_lock=False)
        self.assertEqual((r1, r2, rc, pc), ("ok", "ok", 1, 1), "Dropping lock must allow late part insert past hot release!")

    def test_06_card_979_p7_40_cutoff_dates_and_all_edge_cases_sqlite_vs_pg16(self) -> None:
        """Card #979 mandatory acceptance: 40 distinct cutoff dates + ALL 7 edge cases + planner check."""
        # Build isolated P7 corpus in BOTH SQLite and PG16 (fresh predictions rows >= id 10000)
        d1_cohort_sql = CATALOG["learning:read:6ffbf525826b53cf"].d1_sql
        pg_cohort_full_sql = CATALOG["learning:read:6ffbf525826b53cf"].pg_sql
        d1_cov_sql = CATALOG["learning:read:61679fe4d0b3b5e2"].d1_sql
        pg_cov_sql = CATALOG["learning:read:61679fe4d0b3b5e2"].pg_sql
        pg_dates_sql = VARIANTS["variant:p7_r33_cohort_dates_pg"].pg_sql
        pg_by_date_sql = VARIANTS["variant:p7_r33_cohort_by_date_pg"].pg_sql

        # Clear small predictions seed so 40-cutoff corpus is 100% deterministic
        self.sqlite_conns["learning"].execute("DELETE FROM predictions")
        self.sqlite_conns["learning"].commit()
        self.pg_conn.execute("TRUNCATE learning.predictions")
        self.pg_conn.commit()

        # Generate 45 trading-like dates from 2026-08-03 to 2026-10-05 (every weekday)
        start = dt.date(2026, 8, 3)
        dates: list[dt.date] = []
        cur_d = start
        while len(dates) < 45:
            if cur_d.weekday() < 5:
                dates.append(cur_d)
            cur_d += dt.timedelta(days=1)

        rows_to_insert: list[tuple[Any, ...]] = []
        next_id = 10000
        for idx, pdate in enumerate(dates):
            pdate_s = pdate.isoformat()
            end_d = (pdate + dt.timedelta(days=7)).isoformat()
            gen_s = f"{pdate_s}T07:00:00Z"
            ver_s = f"{end_d} 06:21:00"
            art = "r33-roster:artA" if idx < 22 else "r33-roster:artB"

            # First 5 dates: legacy non-R33 (must be ignored completely)
            if idx < 5:
                for s in range(12):
                    rows_to_insert.append((
                        next_id, 2000 + s, "ensemble", pdate_s, gen_s, ver_s, 0.03,
                        P7_LABEL_SCHEMA, end_d, end_d, json.dumps({"ensemble_v2": {"semantic_version": "legacy-v0"}}),
                    ))
                    next_id += 1
                continue

            # Mix positive and negative excess days so 40 cutoffs hit insufficient, neutral, AND fired states!
            is_neg_day = (idx % 5 != 0)
            low_cov_day = (idx == 28)  # edge case: verification ratio 10/14 = 0.714 < 0.90!
            low_picks_day = (idx == 33)  # edge case: only 2 picks (< minPicksPerCohort=3)!

            for s in range(12):
                stock_id = 3000 + s
                is_pick = (s < 2) if low_picks_day else (s < 4)
                eh = 0.02 if is_pick else (0.005 if s == 5 else 0.001)  # s==5 tests Ê == cost boundary!
                ret = (-0.03 if is_neg_day else 0.05) if is_pick else 0.01
                rows_to_insert.append((
                    next_id, stock_id, "ensemble", pdate_s, gen_s, ver_s, ret,
                    P7_LABEL_SCHEMA, end_d, end_d, _make_r33_json(role="pool", eh=eh, cost=0.005, artifact_id=art),
                ))
                next_id += 1

            # Edge cases injected on specific dates:
            # 1) Tied (prediction_date, stock_id) with identical generated_at -> higher id wins!
            if idx == 20:
                rows_to_insert.append((
                    next_id, 3000, "ensemble", pdate_s, gen_s, ver_s, -0.05,
                    P7_LABEL_SCHEMA, end_d, end_d, _make_r33_json(role="pool", eh=0.04, cost=0.005, artifact_id=art),
                ))
                next_id += 1
                # Newer non-pool ('held') row superseding an older pool row for stock 3001!
                rows_to_insert.append((
                    next_id, 3001, "ensemble", pdate_s, f"{pdate_s}T07:05:00Z", ver_s, 0.99,
                    P7_LABEL_SCHEMA, end_d, end_d, _make_r33_json(role="held", eh=0.09, cost=0.005, artifact_id=art),
                ))
                next_id += 1

            # 2) Malformed JSON containing 'r33-roster-isotonic-v1', NULL, and empty string ''
            if idx in (15, 25, 35):
                for bad_json in ("{corrupt r33-roster-isotonic-v1", "", None):
                    rows_to_insert.append((
                        next_id, 9000 + (next_id % 100), "ensemble", pdate_s, gen_s, ver_s, 0.5,
                        P7_LABEL_SCHEMA, end_d, end_d, bad_json,
                    ))
                    next_id += 1

            # 3) Unverified pool rows on low_cov_day so coverage = 12 / 16 = 0.75 < 0.90
            if low_cov_day:
                for u in range(4):
                    rows_to_insert.append((
                        next_id, 4000 + u, "ensemble", pdate_s, gen_s, None, None,
                        P7_LABEL_SCHEMA, end_d, end_d, _make_r33_json(role="pool", eh=0.02, cost=0.005, artifact_id=art),
                    ))
                    next_id += 1

        # Bulk seed both SQLite and PG16
        d1_conn = self.sqlite_conns["learning"]
        d1_conn.executemany(
            "INSERT INTO predictions(id,stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,"
            "verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            rows_to_insert,
        )
        d1_conn.commit()
        with self.pg_conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO learning.predictions(id,stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,"
                "verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data) "
                "VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                rows_to_insert,
            )
        self.pg_conn.commit()
        with psycopg.connect(self.dsn, autocommit=True) as ac_conn:
            ac_conn.execute("VACUUM ANALYZE learning.predictions")

        # Run 40 distinct cutoff dates (from 2026-08-25 through 2026-10-18)
        cutoff_base = dt.date(2026, 8, 25)
        cutoffs = [cutoff_base + dt.timedelta(days=i) for i in range(40)]
        seen_fired = False
        seen_insufficient = False
        seen_low_cov_skip = False
        seen_low_picks_skip = False

        for c_idx, cutoff_d in enumerate(cutoffs):
            as_of_date = cutoff_d.isoformat()
            as_of_iso = f"{as_of_date}T23:59:59Z"
            since = (cutoff_d - dt.timedelta(days=P7_DEFAULT_POLICY["lookbackCalendarDays"])).isoformat()
            q_params = [since, as_of_iso, as_of_iso, as_of_date, as_of_date]

            # 1) D1 baseline
            d1_cols, d1_tuples = _query_sqlite_raw(self.sqlite_conns["learning"], d1_cohort_sql, q_params)
            d1_cohorts = [dict(zip(d1_cols, r)) for r in d1_tuples]
            d1_verdict = _evaluate_p7_verdict(
                d1_cohorts,
                P7_DEFAULT_POLICY,
                lambda row: self._query_sqlite_dicts("learning", d1_cov_sql, [row["date"], as_of_iso])[0]["total"],
            )

            # 2) PG full-range single-parse (`P7_R33_COHORT_PG_SQL` + `P7_POOL_COVERAGE_PG_SQL`)
            pg_q, pg_p = _pg_exec_params(pg_cohort_full_sql, q_params)
            with self.pg_conn.cursor() as cur:
                if c_idx % 5 == 0:
                    cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute(pg_q, pg_p)
                pg_cols = [d.name for d in (cur.description or ())]
                pg_tuples = cur.fetchall()
                pg_cohorts_full = [dict(zip(pg_cols, row)) for row in pg_tuples]
            self.pg_conn.commit()
            # Compare exact columns (date, end_date, pool_n, picks, artifacts) strictly,
            # and `excess` (AVG(picks) - AVG(pool)) within IEEE-754 float64 subtraction precision (1e-14).
            self.assertEqual(d1_cols, pg_cols)
            self.assertEqual(len(d1_tuples), len(pg_tuples))
            for r_idx, (dr, pr) in enumerate(zip(d1_tuples, pg_tuples)):
                self.assertEqual((dr[0], dr[1], dr[2], dr[3], dr[5]), (pr[0], pr[1], pr[2], pr[3], pr[5]),
                                 f"P7 cohort row {r_idx} mismatch on {as_of_date}: d1={dr} pg={pr}")
                if dr[4] is None or pr[4] is None:
                    self.assertEqual(dr[4], pr[4])
                else:
                    self.assertTrue(
                        math.isclose(float(dr[4]), float(pr[4]), rel_tol=1e-13, abs_tol=1e-15),
                        f"P7 excess mismatch on {as_of_date} row {r_idx}: d1={dr[4]} pg={pr[4]}",
                    )

            def pg_standalone_cov(row: dict[str, Any]) -> int:
                cq, cp = _pg_exec_params(pg_cov_sql, [row["date"], as_of_iso])
                with self.pg_conn.cursor() as cur:
                    cur.execute(cq, cp)
                    val = cur.fetchone()[0]
                self.pg_conn.commit()
                return int(val)

            pg_full_verdict = _evaluate_p7_verdict(pg_cohorts_full, P7_DEFAULT_POLICY, pg_standalone_cov)
            self.assertEqual(pg_full_verdict, d1_verdict, f"Full PG vs D1 verdict mismatch on {as_of_date}")

            # 3) PG Option (a)+(b) backward date-step (`P7_R33_COHORT_DATES_PG_SQL` + `P7_R33_COHORT_BY_DATE_PG_SQL`)
            dq, dp = _pg_exec_params(pg_dates_sql, q_params)
            with self.pg_conn.cursor() as cur:
                cur.execute(dq, dp)
                cand_dates = [{"date": r[0], "min_end_date": r[1]} for r in cur.fetchall()]
            self.pg_conn.commit()

            chosen_ab: list[dict[str, Any]] = []
            skipped_ab: list[str] = []
            for cand in sorted(cand_dates, key=lambda x: x["date"], reverse=True):
                if chosen_ab and cand["min_end_date"] >= chosen_ab[-1]["date"]:
                    continue
                bq, bp = _pg_exec_params(pg_by_date_sql, [cand["date"], since, as_of_iso, as_of_iso, as_of_date, as_of_date])
                with self.pg_conn.cursor() as cur:
                    cur.execute(bq, bp)
                    bcols = [d.name for d in (cur.description or ())]
                    brows = [dict(zip(bcols, row)) for row in cur.fetchall()]
                self.pg_conn.commit()
                if not brows:
                    continue
                row = brows[0]
                if chosen_ab and row["end_date"] >= chosen_ab[-1]["date"]:
                    continue
                picks = int(row["picks"] or 0)
                pool_n = int(row["pool_n"] or 0)
                excess = row["excess"]
                if not (picks >= P7_DEFAULT_POLICY["minPicksPerCohort"]) or excess is None or not math.isfinite(float(excess)):
                    skipped_ab.append(f"p7_cohort_skipped date={row['date']} reason=min_picks picks={picks} pool={pool_n}")
                    continue
                if not (pool_n >= P7_DEFAULT_POLICY["minPoolRowsPerCohort"]):
                    skipped_ab.append(f"p7_cohort_skipped date={row['date']} reason=min_pool picks={picks} pool={pool_n}")
                    continue
                total = int(row["pool_total"] or 0)
                if not (total > 0) or (pool_n / total) < P7_DEFAULT_POLICY["minVerifiedCoverage"]:
                    skipped_ab.append(f"p7_cohort_skipped date={row['date']} reason=coverage total={total} picks={picks} pool={pool_n}")
                    continue
                chosen_ab.append(row)
                if len(chosen_ab) == P7_DEFAULT_POLICY["cohorts"]:
                    break

            excesses_ab = [round(float(c["excess"]), 10) for c in chosen_ab]
            if len(chosen_ab) < P7_DEFAULT_POLICY["cohorts"]:
                pg_ab_verdict = {
                    "fired": False,
                    "scale": 1.0,
                    "negative": None,
                    "chosen_dates": [c["date"] for c in chosen_ab],
                    "excesses": excesses_ab,
                    "skipped": skipped_ab,
                }
            else:
                neg_ab = sum(1 for x in excesses_ab if x < P7_DEFAULT_POLICY["excessThreshold"])
                fired_ab = neg_ab >= P7_DEFAULT_POLICY["minNegativeCohorts"]
                pg_ab_verdict = {
                    "fired": fired_ab,
                    "scale": P7_DEFAULT_POLICY["scaleRatio"] if fired_ab else 1.0,
                    "negative": neg_ab,
                    "chosen_dates": [c["date"] for c in chosen_ab],
                    "excesses": excesses_ab,
                    "skipped": skipped_ab,
                }

            self.assertEqual(pg_ab_verdict, d1_verdict, f"Option (a)+(b) PG vs D1 verdict mismatch on {as_of_date}")
            if d1_verdict["fired"]:
                seen_fired = True
            if len(d1_verdict["chosen_dates"]) < P7_DEFAULT_POLICY["cohorts"]:
                seen_insufficient = True
            if any("reason=coverage" in s for s in d1_verdict["skipped"]):
                seen_low_cov_skip = True
            if any("reason=min_picks" in s for s in d1_verdict["skipped"]):
                seen_low_picks_skip = True

        self.assertTrue(seen_fired, "40-cutoff suite must exercise fired=True state")
        self.assertTrue(seen_insufficient, "40-cutoff suite must exercise <5 qualifying dates")
        self.assertTrue(seen_low_cov_skip, "40-cutoff suite must exercise coverage skip")
        self.assertTrue(seen_low_picks_skip, "40-cutoff suite must exercise min_picks skip")

        # Verify partial index `idx_pred_p7_r33_valid_pg` exists in live PG16 catalog
        with psycopg.connect(self.dsn) as chk:
            idx_row = chk.execute(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = 'learning' AND indexname = 'idx_pred_p7_r33_valid_pg'"
            ).fetchone()
        self.assertIsNotNone(idx_row)
        self.assertNotIn("role", idx_row[0].lower())

    def test_07_write_or_verify_parity_sha_lockfile(self) -> None:
        entries = build_ng_sha_lock_entries(REPO_ROOT)
        if os.environ.get("UPDATE_PARITY_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")

    def test_08_f3_p7_partial_index_psql_and_catalog_diff_red_proofs(self) -> None:
        """CR r2 F3: real `psql -v ON_ERROR_STOP=1 -f` + `pg_catalog_diff.py` reject missing/invalid/wrong-definition index."""
        import pg_catalog_diff as pcd
        import schema_logical as sl
        import build_pg_ddl as bpd

        psql_bin = shutil.which("psql") or "/opt/homebrew/opt/postgresql@16/bin/psql"
        logical = sl.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = bpd.load_exclusions(None)

        def run_psql_mig() -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [psql_bin, self.dsn, "-v", "ON_ERROR_STOP=1", "-f", str(P7_PARTIAL_INDEX_SQL)],
                capture_output=True,
                text=True,
            )

        def diff_kinds() -> list[str]:
            with psycopg.connect(self.dsn) as c:
                pg_cat = pcd.inspect_pg_domain_catalog(c, "learning")
            rep = pcd.diff_pg_catalog_against_logical(pg_cat, logical, exclusions=excl, check_triggers=False)
            return [d["kind"] for d in rep["diffs"]]

        try:
            # 1. Baseline intact index -> BOTH psql -f (idempotent) and pg_catalog_diff GREEN!
            self.assertEqual(run_psql_mig().returncode, 0)
            self.assertEqual(diff_kinds(), [])

            # 2. Missing index -> pg_catalog_diff RED (`missing_pg_only_index_in_pg`); psql -f recreates cleanly!
            with psycopg.connect(self.dsn, autocommit=True) as ac:
                ac.execute("DROP INDEX learning.idx_pred_p7_r33_valid_pg")
            self.assertIn("missing_pg_only_index_in_pg", diff_kinds())
            recreated = run_psql_mig()
            self.assertEqual(recreated.returncode, 0, f"Recreate via psql -f failed: {recreated.stderr}")
            self.assertEqual(diff_kinds(), [])

            # 3. Same-named index with WRONG definitions -> BOTH pg_catalog_diff AND psql -f Step 3 MUST turn RED!
            bad_defs = [
                (
                    "wrong_cols_id_only",
                    "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions (id)",
                    "index_cols_or_order_mismatch",
                ),
                (
                    "wrong_direction_asc",
                    "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions "
                    "(prediction_date ASC, stock_id, generated_at DESC NULLS LAST, id DESC) "
                    "INCLUDE (verified_at, actual_return_pct, verification_label_known_date, "
                    "verification_label_end_date, verification_label_schema_version) "
                    "WHERE model_name = 'ensemble' AND position('r33-roster-isotonic-v1' in forecast_data) > 0 "
                    "AND forecast_data IS JSON OBJECT",
                    "index_cols_or_order_mismatch",
                ),
                (
                    "wrong_include_missing_cols",
                    "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions "
                    "(prediction_date DESC, stock_id, generated_at DESC NULLS LAST, id DESC) "
                    "INCLUDE (verified_at) "
                    "WHERE model_name = 'ensemble' AND position('r33-roster-isotonic-v1' in forecast_data) > 0 "
                    "AND forecast_data IS JSON OBJECT",
                    "index_include_mismatch",
                ),
                (
                    "wrong_where_missing_is_json",
                    "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions "
                    "(prediction_date DESC, stock_id, generated_at DESC NULLS LAST, id DESC) "
                    "INCLUDE (verified_at, actual_return_pct, verification_label_known_date, "
                    "verification_label_end_date, verification_label_schema_version) "
                    "WHERE model_name = 'ensemble' AND position('r33-roster-isotonic-v1' in forecast_data) > 0",
                    "index_where_mismatch",
                ),
                (
                    "wrong_opclass",
                    "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions "
                    "(prediction_date text_pattern_ops DESC, stock_id, generated_at DESC NULLS LAST, id DESC) "
                    "INCLUDE (verified_at, actual_return_pct, verification_label_known_date, "
                    "verification_label_end_date, verification_label_schema_version) "
                    "WHERE model_name = 'ensemble' AND position('r33-roster-isotonic-v1' in forecast_data) > 0 "
                    "AND forecast_data IS JSON OBJECT",
                    "index_def_mismatch",
                ),
            ]
            for label, bad_ddl, expected_diff_kind in bad_defs:
                with psycopg.connect(self.dsn, autocommit=True) as ac:
                    ac.execute("DROP INDEX IF EXISTS learning.idx_pred_p7_r33_valid_pg")
                    ac.execute(bad_ddl)
                kinds = diff_kinds()
                self.assertIn(expected_diff_kind, kinds, f"{label}: expected {expected_diff_kind}, got {kinds}")
                bad_run = run_psql_mig()
                self.assertNotEqual(bad_run.returncode, 0, f"{label}: psql -v ON_ERROR_STOP=1 -f MUST fail Step 3!")

            # 4. Invalid index (`indisvalid = false`) -> pg_catalog_diff RED (`invalid_index_in_pg`)
            with psycopg.connect(self.dsn) as c:
                pg_cat_invalid = pcd.inspect_pg_domain_catalog(c, "learning")
            pg_cat_invalid["indexes"]["idx_pred_p7_r33_valid_pg"]["indisvalid"] = False
            inv_rep = pcd.diff_pg_catalog_against_logical(pg_cat_invalid, logical, exclusions=excl, check_triggers=False)
            inv_kinds = [d["kind"] for d in inv_rep["diffs"]]
            self.assertIn("invalid_index_in_pg", inv_kinds)
        finally:
            # Always restore valid production partial index
            with psycopg.connect(self.dsn, autocommit=True) as ac:
                ac.execute("DROP INDEX IF EXISTS learning.idx_pred_p7_r33_valid_pg")
            self.assertEqual(run_psql_mig().returncode, 0)
            self.assertEqual(diff_kinds(), [])


if __name__ == "__main__":
    unittest.main()
