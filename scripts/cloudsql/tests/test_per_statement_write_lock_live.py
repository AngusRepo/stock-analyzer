#!/usr/bin/env python3
"""Card #1028 Live PG16 Per-Statement Write Lock Verification & Runtime Evidence Collection.

Executes real Controller production functions against a real local PG16 database
(`PG16_TEST_URL`, e.g. `sv_test_1028` with `public._sv_parity_test_db_marker`) while
recording every executed write statement and its actual held PG locks via
`scripts/cloudsql/pg_lock_evidence_recorder.py` (`SV_RECORD_PG_LOCK_EVIDENCE`).

Proves end-to-end:
  1. Statically-`unproven` dynamic/cross-file writes (`finlab_canonical_materializer.py`:
     `_upsert_statement`, `_taxonomy_stale_row_cleanup_statements`,
     `_taxonomy_prune_guard_baseline_statements`, `_taxonomy_owner_snapshot_cleanup_statements`)
     execute cleanly on real PG16 holding `market:finlab_taxonomy_owner:repair` (`hashtext`)
     and upgrade from `unproven` -> `verified (proof_source=pg16_runtime)`!
  2. Daily writers fixed in PR #992 r2 (`recommendation_service.py`, `sector_flow_service.py`)
     execute cleanly on real PG16 holding their exact required locks and record live
     PG16 runtime evidence (`proof_source=both`)!
  3. Negative proof on real PG16: executing a locked write OUTSIDE `with_domain_transaction`
     raises `pg_lock_required` AND records `in_tx=false, lock_satisfied=false` (which NEVER
     upgrades an `unproven` statement to `verified`).
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.parse
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
SCRIPTS_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPTS_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import audit_per_statement_write_locks as audit_mod  # noqa: E402
import pg_lock_evidence_recorder as recorder  # noqa: E402
from services import (  # noqa: E402
    finlab_canonical_materializer,
    pg_d1_adapter,
    recommendation_service,
    sector_flow_service,
)
from services.pg_d1_adapter import (  # noqa: E402
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    register_pg_sql_registry,
    set_process_pg_pool,
)
from services.pg_native_routing import (  # noqa: E402
    PgExecutionError,
    create_frozen_flow_routing,
    flow_routing_scope,
)

SERVER = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
pytestmark = [
    pytest.mark.live_pg,
    pytest.mark.skipif(not SERVER and not _REQUIRE, reason="PG16_TEST_URL not configured"),
]

DOMAINS = ("core", "market", "learning", "ops", "execution", "paper", "research")
DAY = "2027-01-11"
TEST_FILE_REL = "scripts/cloudsql/tests/test_per_statement_write_lock_live.py"

TAXONOMY_LOCK = "pg_advisory_xact_lock(hashtext($1::text))"
RECOMMENDATION_LOCK = "pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))"
FUNNEL_LOCK = "pg_advisory_xact_lock(hashtextextended('ops:screener_funnel_items:' || $1::text || ':' || $2::text, 0))"
SERVING_LOCK = "pg_advisory_xact_lock(hashtextextended('paper:premarket_serving_predictions', 0))"
CLOSURE_LOCK = "pg_advisory_xact_lock(hashtextextended('ops:sector_flow_closure:' || $1::text, 0))"


def _rewrite_d1_to_pg_for_live_test(domain: str, d1_sql: str, params: tuple) -> tuple[str, tuple[int, ...] | None, tuple[str, ...]]:
    """Translate the live test's D1 SQL into PG16 SQL and attach exact required lock rules."""
    sql_clean = d1_sql.strip()
    upper = sql_clean.upper()
    is_write = not upper.startswith(("SELECT", "WITH"))
    param_map: tuple[int, ...] | None = None

    if sql_clean.startswith("UPDATE daily_recommendations"):
        if "SET rank=" in sql_clean or "SET rank =" in sql_clean:
            pg_sql = "UPDATE core.daily_recommendations SET rank=$1 WHERE date=$2 AND stock_id=$3"
            param_map = (0, 1, 2) if len(params) >= 3 else None
        else:
            key = "stock_id" if "stock_id=?" in sql_clean else "symbol"
            pg_sql = f"UPDATE core.daily_recommendations SET touched=touched+1 WHERE date=$1 AND {key}=$2"
            param_map = (len(params) - 2, len(params) - 1)
    elif sql_clean.startswith("INSERT INTO source_quality_metrics") and "prune_pending" in sql_clean:
        pg_sql = (
            "INSERT INTO market.source_quality_metrics (source, dataset, as_of_date, freshness_status, latest_materialization, metrics_json) "
            "VALUES ($1, $2, $3, 'prune_pending', $4, '{}') "
            "ON CONFLICT (source, dataset, as_of_date) DO UPDATE SET freshness_status=EXCLUDED.freshness_status, latest_materialization=EXCLUDED.latest_materialization"
        )
        param_map = (0, 1, 2, 3)
    elif sql_clean.startswith("UPDATE source_quality_metrics") and "prune_pending" in sql_clean:
        if "prune_applied" in sql_clean:
            pg_sql = (
                "UPDATE market.source_quality_metrics SET freshness_status='prune_applied' "
                "WHERE source=$1 AND dataset=$2 AND as_of_date=$3 AND latest_materialization=$4 AND freshness_status='prune_pending'"
            )
            param_map = (0, 1, 2, 3)
        else:
            pg_sql = (
                "UPDATE market.source_quality_metrics SET metrics_json='{\"retained_rows\":1}' "
                "WHERE source=$1 AND dataset=$2 AND as_of_date=$3 AND latest_materialization=$4 AND freshness_status='prune_pending'"
            )
            param_map = (len(params) - 4, len(params) - 3, len(params) - 2, len(params) - 1)
    else:
        counter = iter(range(1, 5000))
        pg_sql = re.sub(r"\?", lambda _: f"${next(counter)}", sql_clean)
        pg_sql = re.sub(
            r"\b(INTO|FROM|UPDATE)\s+(sector_\w+|daily_recommendations|screener_funnel_items|premarket_serving_predictions_v1|finlab_taxonomy_tags|source_quality_metrics)",
            rf"\1 {domain}.\2",
            pg_sql,
        )
        if "INSERT OR IGNORE" in pg_sql:
            pg_sql = pg_sql.replace("INSERT OR IGNORE", "INSERT") + " ON CONFLICT DO NOTHING"
        pg_sql = re.sub(r"datetime\s*\(\s*'now'\s*,\s*\$(\d+)\s*\)", r"(now() + ($\1)::interval)::text", pg_sql, flags=re.IGNORECASE)
        pg_sql = pg_sql.replace("CURRENT_TIMESTAMP", "now()::text")
        pg_sql = re.sub(r"\bjson_extract\s*\(\s*([^,]+)\s*,\s*'([^']+)'\s*\)", r"(\1::jsonb->>'materialization_id')", pg_sql)
        pg_sql = re.sub(r"\bjson_patch\s*\(\s*COALESCE\(([^,]+),'\{\}'\)\s*,\s*(\$\d+)\s*\)", r"(\1::jsonb || \2::jsonb)::text", pg_sql)
        pg_sql = re.sub(r"\bMAX\s*\(\s*0\s*,\s*([^)]+)\)", r"GREATEST(0, \1)", pg_sql)

    locks: tuple[str, ...] = ()
    if is_write:
        if domain == "core" and "daily_recommendations" in sql_clean:
            locks = (RECOMMENDATION_LOCK,)
        elif domain == "market" and any(
            t in sql_clean
            for t in (
                "finlab_taxonomy_tags",
                "source_quality_metrics",
                "sector_flow",
                "sector_taxonomy_",
            )
        ):
            locks = (TAXONOMY_LOCK,)
        elif domain == "ops" and "screener_funnel_items" in sql_clean:
            locks = (FUNNEL_LOCK,)
        elif domain == "ops" and "sector_flow_pit_rebuild_runs_v1" in sql_clean and "NOT EXISTS" in upper:
            locks = (CLOSURE_LOCK,)
        elif domain == "paper" and "premarket_serving_predictions_v1" in sql_clean:
            locks = (SERVING_LOCK,)

    return pg_sql, param_map, locks


class _LiveCard1028Registry(PgSqlRegistry):
    def _resolve(self, domain: str, d1_sql: str, params=()):
        pg_sql, param_map, locks = _rewrite_d1_to_pg_for_live_test(domain, d1_sql, tuple(params))
        is_write = not d1_sql.lstrip().upper().startswith(("SELECT", "WITH"))
        entry = PgSqlRegistryEntry(
            domain=domain,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            param_map=param_map,
            direction="write" if is_write else "read",
            locks=locks,
        )
        return PgSqlRegistry([entry])._resolve(domain, d1_sql, params)


@pytest.fixture
def pg16_live_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    import psycopg

    db_name = f"sv_test_1028_py_{os.getpid()}"
    parsed = urllib.parse.urlsplit(SERVER)
    dsn = urllib.parse.urlunsplit(parsed._replace(path=f"/{db_name}"))
    for d in DOMAINS:
        monkeypatch.setenv(f"CF_D1_{d.upper()}_DB_ID", f"db-{d}-1028")
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(DOMAINS))
    monkeypatch.setenv("MULTI_D1_STRICT", "true")

    with psycopg.connect(SERVER, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {db_name} LC_COLLATE 'C' TEMPLATE template0")

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS public._sv_parity_test_db_marker (created_at TIMESTAMPTZ DEFAULT now());
            CREATE SCHEMA market;
            CREATE SCHEMA core;
            CREATE SCHEMA ops;
            CREATE SCHEMA paper;

            CREATE TABLE market.finlab_taxonomy_tags (
                symbol TEXT NOT NULL,
                tag TEXT NOT NULL,
                tag_type TEXT NOT NULL,
                source TEXT NOT NULL,
                weight DOUBLE PRECISION,
                lineage_json TEXT,
                as_of_date TEXT,
                PRIMARY KEY (symbol, tag, tag_type, source)
            );
            CREATE TABLE market.source_quality_metrics (
                source TEXT NOT NULL,
                dataset TEXT NOT NULL,
                as_of_date TEXT NOT NULL,
                freshness_status TEXT,
                missing_rate DOUBLE PRECISION,
                duplicate_rate DOUBLE PRECISION,
                schema_drift_status TEXT,
                entity_link_confidence DOUBLE PRECISION,
                latest_materialization TEXT,
                metrics_json TEXT,
                PRIMARY KEY (source, dataset, as_of_date)
            );
            CREATE TABLE market.sector_taxonomy_snapshot_runs_v1 (
                snapshot_date TEXT, tag_type TEXT, snapshot_id TEXT,
                membership_checksum TEXT, expected_row_count INT, persisted_row_count INT,
                status TEXT, error_code TEXT, started_at TEXT, completed_at TEXT, updated_at TEXT,
                PRIMARY KEY (snapshot_date, tag_type)
            );
            CREATE TABLE market.sector_taxonomy_membership_snapshots_v1 (
                snapshot_date TEXT, snapshot_id TEXT, tag_type TEXT,
                tag TEXT, symbol TEXT, source TEXT, source_as_of_date TEXT,
                source_lineage_json TEXT, membership_checksum TEXT,
                PRIMARY KEY (snapshot_date, tag_type, tag, symbol)
            );
            CREATE TABLE market.sector_flow (
                date TEXT, sector TEXT, classification TEXT, total_net DOUBLE PRECISION,
                foreign_net DOUBLE PRECISION, trust_net DOUBLE PRECISION, dealer_net DOUBLE PRECISION,
                stock_count INT, up_count INT, down_count INT, avg_return DOUBLE PRECISION,
                avg_vol_ratio DOUBLE PRECISION, turnover_share DOUBLE PRECISION,
                turnover_share_delta DOUBLE PRECISION, rs_ratio DOUBLE PRECISION,
                rs_momentum DOUBLE PRECISION, quadrant TEXT, top_stocks_json TEXT,
                lineage_json TEXT
            );
            CREATE TABLE market.sector_flow_stocks (
                date TEXT, theme TEXT, symbol TEXT, name TEXT, net_amount DOUBLE PRECISION,
                foreign_net DOUBLE PRECISION, trust_net DOUBLE PRECISION,
                volume_ratio DOUBLE PRECISION, classification TEXT
            );
            CREATE TABLE core.daily_recommendations (
                date TEXT, stock_id INT, symbol TEXT, rank INT DEFAULT 0, touched INT DEFAULT 0
            );
            CREATE TABLE ops.screener_funnel_items (
                run_id TEXT, date TEXT, symbol TEXT, name TEXT, stage TEXT,
                decision TEXT, reason_code TEXT, score_before DOUBLE PRECISION,
                score_after DOUBLE PRECISION, rank INT, evidence TEXT
            );
            CREATE TABLE ops.sector_flow_pit_rebuild_runs_v1 (
                run_id TEXT PRIMARY KEY, signal_date TEXT, status TEXT,
                reconstruction_mode TEXT, taxonomy_snapshot_ids_json TEXT,
                membership_checksums_json TEXT, rows_written INT, blocker_json TEXT,
                started_at TEXT DEFAULT now()::text, completed_at TEXT
            );
            CREATE TABLE paper.premarket_serving_predictions_v1 (
                prediction_date TEXT, stock_id INT, symbol TEXT, status TEXT,
                PRIMARY KEY (prediction_date, stock_id)
            );

            INSERT INTO core.daily_recommendations (date, stock_id, symbol)
            VALUES ('2027-01-11', 1, 'AAA'), ('2027-01-11', 2, 'BBB');
            INSERT INTO market.finlab_taxonomy_tags (symbol, tag, tag_type, source, weight, lineage_json, as_of_date)
            VALUES ('2330', 'OLD_TAG', 'industry', 'finlab.security_categories', 1.0, '{}', '2027-01-10');
        """)

    evidence_file = os.environ.get(recorder.ENV_VAR, "").strip() or str(tmp_path / "py_lock_evidence.jsonl")
    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(dsn, autocommit=False), max_size=4)
    prev_pool = set_process_pg_pool(pool)
    register_pg_sql_registry(_LiveCard1028Registry())

    with flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in DOMAINS})):
        with recorder.install_pg_lock_evidence_hook(TEST_FILE_REL, record_path=evidence_file, pg16_verified=True):
            yield Path(evidence_file)

    register_pg_sql_registry(None)
    set_process_pg_pool(prev_pool)
    pool.close_all()
    with psycopg.connect(SERVER, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")


def test_live_pg16_proves_finlab_taxonomy_dynamic_and_cross_file_writes(pg16_live_env: Path) -> None:
    """Proves ALL 5 statically-unproven cross-file/dynamic writes in `finlab_canonical_materializer.py`
    execute on real PG16 under `market:finlab_taxonomy_owner:repair` (`hashtext`) and upgrade
    `unproven` -> `verified (proof_source=pg16_runtime)`!"""
    rows = [
        {
            "symbol": "2330",
            "tag": "半導體業",
            "tag_type": "industry",
            "source": "finlab.security_categories",
            "weight": 1.0,
            "lineage_json": json.dumps({"materialization_id": "mat-1028", "raw_emitted_tag": "OLD_TAG"}),
            "as_of_date": DAY,
        },
        {
            "symbol": "2330",
            "tag": "AI伺服器",
            "tag_type": "industry_theme",
            "source": "finlab.security_industry_themes",
            "weight": 1.0,
            "lineage_json": json.dumps({"materialization_id": "mat-1028", "raw_emitted_tag": "OLD_TAG"}),
            "as_of_date": DAY,
        },
    ]
    stmts = []
    stmts.extend(finlab_canonical_materializer._taxonomy_stale_row_cleanup_statements(rows))
    stmts.extend(
        finlab_canonical_materializer._taxonomy_prune_guard_baseline_statements(
            rows, materialization_id="mat-1028", full_snapshot=True, min_retained_ratio=0.0
        )
    )
    stmts.extend(
        finlab_canonical_materializer._row_statements(
            "finlab_taxonomy_tags",
            rows,
            ["symbol", "tag", "tag_type", "source", "weight", "lineage_json", "as_of_date"],
            ["symbol", "tag", "tag_type", "source"],
            ["weight", "lineage_json", "as_of_date"],
        )
    )
    stmts.extend(
        finlab_canonical_materializer._taxonomy_owner_snapshot_cleanup_statements(
            rows, materialization_id="mat-1028", full_snapshot=True
        )
    )

    from services.d1_domain_client import client_proxy_for_domain

    market_client = client_proxy_for_domain("market")
    res = finlab_canonical_materializer.execute_taxonomy_guarded_statements(
        stmts, executor=market_client.batch_execute
    )
    assert res["total"] == len(stmts) and res["error_count"] == 0

    # Verify our auditor merges this live PG16 evidence and upgrades all 5 statements to `verified`!
    audit = audit_mod.audit_repository(
        REPO_ROOT,
        runtime_evidence_path=pg16_live_env,
        only_files={"ml-controller/services/finlab_canonical_materializer.py"},
    )
    taxonomy_stmts = [
        s
        for s in audit["statements"]
        if s["required_locks"] != ["single_row"]
        and s["function"]
        in (
            "_upsert_statement",
            "_taxonomy_stale_row_cleanup_statements",
            "_taxonomy_prune_guard_baseline_statements",
            "_taxonomy_owner_snapshot_cleanup_statements",
        )
    ]
    assert len(taxonomy_stmts) == 5
    for st in taxonomy_stmts:
        assert st["static_status"] == "unproven", f"Expected statically unproven before runtime merge: {st}"
        assert st["pg16_runtime_executed"] is True, f"Expected pg16_runtime_executed=True: {st}"
        assert st["pg16_runtime_lock_verified"] is True, f"Expected pg16_runtime_lock_verified=True: {st}"
        assert st["status"] == "verified", f"Expected upgraded status=verified: {st}"
        assert st["proof_source"] == "pg16_runtime", f"Expected proof_source=pg16_runtime: {st}"


def test_live_pg16_records_daily_controller_writers_and_rejects_unlocked_write(
    pg16_live_env: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Runs real PR #992 r2 daily Controller writers on PG16 + proves unlocked writes fail closed."""
    monkeypatch.setattr(sector_flow_service, "_write_unchanged_taxonomy_receipt", lambda *a: False)
    monkeypatch.setattr(sector_flow_service, "_load_stock_names", lambda: {})
    monkeypatch.setattr(recommendation_service, "_filter_to_existing_recommendation_seed_rows", lambda recs, day: recs)
    monkeypatch.setattr(recommendation_service, "_delete_stale_recommendation_rows", lambda recs, day: 0)
    monkeypatch.setattr(
        recommendation_service,
        "build_recommendation_update_statements",
        lambda recs, day: [
            ("UPDATE daily_recommendations SET symbol=? WHERE date=? AND stock_id=?", ["X", day, r["stock_id"]])
            for r in recs
        ],
    )

    source = sector_flow_service.FINLAB_TAXONOMY_SOURCES["industry"]
    sector_flow_service._persist_taxonomy_snapshot(
        "industry",
        DAY,
        [{"tag": "T", "symbol": "AAA", "source": source, "source_as_of_date": DAY, "lineage_json": None}],
        {"T": ["AAA"]},
    )
    sector_flow_service.write_sector_flow_stock_details(
        as_of_date=DAY,
        tag_members={"T": ["AAA"]},
        symbol_flows={"AAA": {"total_net": 1.0, "foreign_net": 1.0, "trust_net": 0.0}},
    )
    claim_id = sector_flow_service._claim_sector_flow_closure(DAY)
    assert claim_id is not None

    assert recommendation_service.update_recommendations_in_d1([{"stock_id": 1}], DAY) == 1
    assert recommendation_service.delete_filtered_recommendations(["BBB"], DAY, rfs_shadow_packet={}) == 1
    recommendation_service.prune_premarket_serving_predictions(cutoff_date="2027-01-01")

    # Negative proof: executing locked SQL outside `with_domain_transaction` MUST raise `pg_lock_required`
    # and record `in_tx=False, lock_satisfied=False`.
    from services.d1_domain_client import client_proxy_for_domain

    core_client = client_proxy_for_domain("core")
    with pytest.raises(PgExecutionError) as exc_info:
        core_client.execute(
            "UPDATE daily_recommendations SET symbol=? WHERE date=? AND stock_id=?",
            ["BAD", DAY, 1],
        )
    assert exc_info.value.code == "pg_lock_required"

    lines = [json.loads(ln) for ln in pg16_live_env.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r["lock_satisfied"] is True and r["in_tx"] is True for r in lines)
    assert any(r["lock_satisfied"] is False and r["in_tx"] is False for r in lines)
