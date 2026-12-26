#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 2 — `956-b2`): Live SQLite vs PostgreSQL 16 row-by-row &
ALL-COLUMN write parity test suite covering 100% of ALL 95 real D1/Cloud SQL Batch 2
inventory statements (plus 2 explicitly exempted local ephemeral SQLite PRAGMAs in
`retention_history_keys.py` = 97/97 inventory statements across 26 `identity=reuse` files)
plus 1 explicit-producer branch in `strategyLearningRunState.ts` (96 PG-translated
statements, 103 branch/arity cases total), PLUS mandatory 2-connection PG 16.16 concurrency
race tests & live mutation proofs for ALL 5 standalone advisory lock groups using REAL
production PG SQL constants (zero hand-written locked opponents)!

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_b2_sql_catalog import (  # noqa: E402
    EXTRA_STRATEGY_LEARNING_KEY,
    P3_OPS_B2_SHA_LOCK_PATH,
    load_all_ops_b2_dual_sql,
    load_ops_b2_exempt_sql,
    load_ops_b2_lock_sql,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_ops_b2_dual_sql(REPO_ROOT)
EXEMPT = load_ops_b2_exempt_sql(REPO_ROOT)
LOCKS = load_ops_b2_lock_sql(REPO_ROOT)

# Declarative manifest of every case_key exercised in this live parity suite.
# Verified BOTH offline (test_p3_ops_b2_coverage_offline.py) AND at runtime here
# to equal 100% of `set(CATALOG.keys())` (103 cases covering 95 real inventory keys + 1 extra;
# the 2 local ephemeral SQLite PRAGMAs in retention_history_keys.py are explicitly exempted).
COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {
        # 1. ml-controller/routers/retrain_followup.py (4)
        "ops:write:7f512b45c6c0b495",
        "ops:read:99b87423d6446b85",
        "ops:write:6d4b053d57840d19",
        "ops:read:c0a7802bcfdba084",
        # 2. ml-controller/services/modal_app_inventory.py (1)
        "ops:write:cd42c4d1112d41d5",
        # 3. ml-controller/services/premarket_postclose.py (2)
        "ops:read:6bfe9ebb183b3aef",
        "ops:read:7269ecbe438cdc47",
        # 4. ml-controller/services/retention_history_keys.py (2 local ephemeral sqlite3 PRAGMAs: EXEMPT, CR r1 S3)
        # 5. ml-controller/services/weekly_operations.py (1)
        "ops:read:332d9c0e0840f85b",
        # 6. ml-controller/services/workers_ai_debate_budget.py (6)
        "ops:write:24fbf147bd56fe18",
        "ops:write:420b8be28f54d955",
        "ops:write:68834e6964161fa5",
        "ops:read:0d7180708928e251",
        "ops:read:763b335a03ab4ff2",
        "ops:read:fbcf9b0a076320e9",
        # 7. worker/src/lib/allocatorEvFeatureArchive.ts (10)
        "learning:read:857f6c151add91e3",
        "system_meta:read:05e649069d02e0be",
        "ops:read:029f9adfd3546ff4",
        "ops:read:66eb909135ff3064",
        "learning:read:a7555837bb2e740b",
        "ops:read:20ea220d5b5bfdfc",
        "learning:read:ddb02d231ff467bc",
        "ops:write:3b0a008868017931",
        "ops:write:c2fcd45071c0287d",
        "ops:read:17a59ad4ee6823ae",
        # 8. worker/src/lib/computeProfileEvents.ts (2)
        "ops:write:2ceb356267688376",
        "ops:write:eb0a5a73696691bd",
        # 9. worker/src/lib/controllerResearchWorkflows.ts (3)
        "ops:read:6a7516f16b1eeca4",
        "ops:read:e5182d7f7c0ee6e3",
        "market:read:f608b8e543df86dc",
        # 10. worker/src/lib/dataDomainBackfillRetirementReadiness.ts (7)
        "ops:read:204b18e2fb909ff3",
        "ops:read:0f61ec372be85e59",
        "ops:read:4da9eff309d66ef9",
        "ops:read:6647aebd8a150da0",
        "ops:read:d53957116b89fcf9",
        "ops:read:df5c2d26d4db117c",
        "ops:read:a26ee362661eb80b",
        # 11. worker/src/lib/dataDomainFormalCutover.ts (3)
        "ops:read:8fcb8a57f4d7f886",
        "ops:write:cc3bce037afb255f",
        "ops:write:60e02a5d244fd27e",
        # 12. worker/src/lib/funnelStageStrategyRows.ts (1)
        "ops:read:692399ac42123568",
        # 13. worker/src/lib/indicatorFinalizeLease.ts (2)
        "ops:read:dc735dbdd2d5f55f",
        "ops:write:578e4e1af8485479",
        # 14. worker/src/lib/indicatorShardLedger.ts (4 keys -> 6 cases)
        "ops:read:4bfe1a4231eef369::in1",
        "ops:read:4bfe1a4231eef369::in2",
        "ops:read:4bfe1a4231eef369::in3",
        "ops:write:47deee1e74dd199d",
        "ops:write:2edb2465ad3c17d9",
        "ops:read:1cd0e14c9d8c8b2b",
        # 15. worker/src/lib/learningMirrorRecorder.ts (5)
        "ops:read:678d510f1bb37108",
        "ops:write:0a847f25c6d029da",
        "ops:write:0b8e4f66d2d9e9ad",
        "ops:write:f0f31f0486077258",
        "ops:write:8e33439d843ce47c",
        # 16. worker/src/lib/legacyMigrationCursor.ts (2)
        "ops:read:de2779e78ab1b199",
        "ops:write:c45a683e755e2545",
        # 17. worker/src/lib/matureSelectionEvidenceRecovery.ts (4 keys -> 5 cases)
        "market:read:7a30edb541c89e53",
        "ops:read:e5345ebfab851ec7",
        "ops:read:2c28fa12391b96c9",
        "learning:read:b9db680449f02bf4::heads1",
        "learning:read:b9db680449f02bf4::heads2",
        # 18. worker/src/lib/pgMirrorTriggerTasks.ts (1)
        "ops:write:efb7f02e9a89ed62",
        # 19. worker/src/lib/postcloseResearch.ts (1)
        "ops:read:1d0813af3d144229",
        # 20. worker/src/lib/premarketReadinessTickets.ts (1)
        "ops:write:308e16b4dfb6130a",
        # 21. worker/src/lib/retentionArchiveDailyGuarantee.ts (2)
        "ops:read:6364b9ab70be7ac8",
        "ops:read:cb0af15ea88614d6",
        # 22. worker/src/lib/retentionEveningChainGuard.ts (3 keys -> 4 cases)
        "ops:read:5743e794712f915b::stages1",
        "ops:read:5743e794712f915b::stages5",
        "ops:write:494a2018db7f8286",
        "ops:write:358fe38e602c7af3",
        # 23. worker/src/lib/schedulerPremarketProgress.ts (1)
        "ops:read:2ae5b17a0a82067a",
        # 24. worker/src/lib/strategyLearningRunState.ts (24 inventory + 1 extra = 25)
        "ops:write:f1714bdf0ba51206",
        "ops:read:1f7277cef402583f",
        "ops:read:b25caac1a20652c1",
        "multi_domain:read:f0a08ac84d506c74",
        EXTRA_STRATEGY_LEARNING_KEY,
        "ops:write:81a2846c38eb89fd",
        "ops:read:b035d160967d57a7",
        "ops:write:1951db278888c7b0",
        "ops:write:2e632a41793bb8fb",
        "ops:write:6904585200be0de0",
        "ops:write:393dabcdf874e74d",
        "ops:write:34c80c76660ab5fc",
        "learning:read:e962523d27ef6a80",
        "ops:write:5ae5ce84709e213b",
        "ops:write:c03537e84af6e1ec",
        "ops:write:070498e61eff35d3",
        "ops:read:df1067b508f9763b",
        "ops:write:2fefde628605a924",
        "ops:read:a552ea9995be3f1f",
        "ops:write:7d39022c0aa7e3c6",
        "ops:write:c28472db191701fb",
        "ops:write:f7ee92fbb4501956",
        "ops:write:40a3e80fdbf8456e",
        "ops:write:19f7164a93bd7354",
        "ops:write:80259403e3d5a6a4",
        # 25. worker/src/monitoring/chainSubStages.ts (1)
        "ops:read:9739b73c349ad3db",
        # 26. worker/src/monitoring/schedulerTickets.ts (4 keys -> 7 cases)
        "ops:read:ceb85f033c2d2d38::statuses1",
        "ops:read:ceb85f033c2d2d38::statuses6",
        "ops:read:045d86239a234d3b",
        "ops:read:c429b7409e33a035",
        "ops:read:cf1c9c723e6939b5::dates1",
        "ops:read:cf1c9c723e6939b5::dates2",
        "ops:read:cf1c9c723e6939b5::dates11",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed; no silent skip)"
        )
    return dsn


def _full_row_verify_sqls(
    scon: sqlite3.Connection,
    domain: str,
    table: str,
    order_by: str,
) -> tuple[str, str]:
    """Read 100% of business columns from `PRAGMA table_info(table)` (zero skipped columns)
    so PG never leaks `legacy_rowid` while verifying EVERY column of EVERY row."""
    cols = [r[1] for r in scon.execute(f"PRAGMA table_info({table})").fetchall()]
    if not cols:
        raise ValueError(f"Table `{table}` has no columns in SQLite")
    col_list = ", ".join(cols)
    return (
        f"SELECT {col_list} FROM {table} ORDER BY {order_by}",
        f"SELECT {col_list} FROM {domain}.{table} ORDER BY {order_by}",
    )


def _seed_both(
    scon: sqlite3.Connection,
    pg_conn: Any,
    domain: str,
    table: str,
    columns: tuple[str, ...],
    rows: list[tuple[Any, ...]],
) -> None:
    import psycopg  # type: ignore[import-not-found]

    cols_sql = ", ".join(columns)
    q_sql = ", ".join(["?"] * len(columns))
    p_sql = ", ".join(f"${i + 1}" for i in range(len(columns)))
    s_sql = f"INSERT INTO {table} ({cols_sql}) VALUES ({q_sql})"
    pg_sql = f"INSERT INTO {domain}.{table} ({cols_sql}) VALUES ({p_sql})"
    for r in rows:
        scon.execute(s_sql, list(r))
    scon.commit()
    with psycopg.RawCursor(pg_conn) as cur:
        for r in rows:
            cur.execute(pg_sql, r)
    pg_conn.commit()


def _invoke_real_allocator_preflight_pg(live_row: dict[str, Any] | None) -> dict[str, Any]:
    """Execute the REAL exported TypeScript `allocatorForecastArchivePreflightPg` from
    `worker/src/lib/allocatorEvFeatureArchive.ts` via `tsx` (or pure Node `node:vm` fallback)
    using a live PG16 row, capturing the exact `(sql, params)` it sent to `queryFirst`."""
    ts_path = (REPO_ROOT / "worker/src/lib/allocatorEvFeatureArchive.ts").resolve()
    local_tsx = REPO_ROOT / "worker/node_modules/.bin/tsx"
    tsx_bin = str(local_tsx) if local_tsx.is_file() else shutil.which("tsx")

    if tsx_bin:
        eval_code = f"""
import {{ allocatorForecastArchivePreflightPg }} from {json.dumps(str(ts_path))};
const liveRow = {json.dumps(live_row)};
let captured = null;
(async () => {{
  try {{
    const res = await allocatorForecastArchivePreflightPg(async (sql, params) => {{
      captured = {{ sql, params: [...params] }};
      return liveRow;
    }});
    process.stdout.write(JSON.stringify({{ ok: true, result: res, captured }}));
  }} catch (err) {{
    process.stdout.write(JSON.stringify({{ ok: false, error: err && typeof err.message === 'string' ? err.message : String(err), captured }}));
  }}
}})();
"""
        proc = subprocess.run([tsx_bin, "-e", eval_code], capture_output=True, text=True, check=False)
    else:
        node_bin = shutil.which("node")
        if not node_bin:
            raise RuntimeError("Neither `tsx` nor `node` available to run allocatorForecastArchivePreflightPg")
        eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');
const src = fs.readFileSync({json.dumps(str(ts_path))}, 'utf8');
const refLine = src.split('\\n').find((l) => l.startsWith('const REFERENCE_INDEX = '));
const failLine = src.split('\\n').find((l) => l.startsWith('function fail('));
const fnStart = src.indexOf('export type AllocatorForecastPgPreflightRow');
const fnEnd = src.indexOf('/** No canonical source writes:', fnStart);
const pgStart = src.indexOf('export const ALLOCATOR_EV_FEATURE_ARCHIVE_PG_SQL');
const slice = [refLine, failLine, src.slice(fnStart, fnEnd), src.slice(pgStart)]
  .join('\\n')
  .replace(/\\bexport\\s+/g, '');
const js = mod.stripTypeScriptTypes(slice, {{ mode: 'strip' }})
  + '\\nmodule.exports = {{ allocatorForecastArchivePreflightPg }};';
const sandbox = {{ module: {{ exports: {{}} }} }};
vm.runInNewContext(js, sandbox, {{ filename: {json.dumps(str(ts_path))} }});
const liveRow = {json.dumps(live_row)};
let captured = null;
(async () => {{
  try {{
    const res = await sandbox.module.exports.allocatorForecastArchivePreflightPg(async (sql, params) => {{
      captured = {{ sql, params: [...params] }};
      return liveRow;
    }});
    process.stdout.write(JSON.stringify({{ ok: true, result: res, captured }}));
  }} catch (err) {{
    process.stdout.write(JSON.stringify({{ ok: false, error: err && typeof err.message === 'string' ? err.message : String(err), captured }}));
  }}
}})();
"""
        proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"allocatorForecastArchivePreflightPg invocation failed (rc={proc.returncode}): {proc.stderr}")
    return json.loads(proc.stdout)


def _load_pipeline_stage_lease_f2_pg_sql() -> tuple[str, str, str]:
    """Extract REAL production PG constants (`STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL`,
    `STRATEGY_LEARNING_STAGE_LOCK_PG_SQL`, and `PIPELINE_STAGE_LEASE_PG_SQL.enqueueAuthorizedTransitionPostVerify`)
    from `worker/src/lib/pipelineStageLease.ts` (local working tree once PR #904 merges, or
    `origin/gemini/card-956-p3-ops-batch1` before merge). ZERO hand-copied SQL!"""
    local_path = REPO_ROOT / "worker/src/lib/pipelineStageLease.ts"
    src = local_path.read_text(encoding="utf-8-sig") if local_path.is_file() else ""
    if "STRATEGY_LEARNING_STAGE_LOCK_PG_SQL" not in src or "enqueueAuthorizedTransitionPostVerify" not in src:
        for ref in ("origin/gemini/card-956-p3-ops-batch1", "gemini/card-956-p3-ops-batch1"):
            proc = subprocess.run(
                ["git", "-C", str(REPO_ROOT), "show", f"{ref}:worker/src/lib/pipelineStageLease.ts"],
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode == 0 and "STRATEGY_LEARNING_STAGE_LOCK_PG_SQL" in proc.stdout:
                src = proc.stdout
                break
        else:
            raise RuntimeError(
                "Could not locate updated `worker/src/lib/pipelineStageLease.ts` with "
                "`STRATEGY_LEARNING_STAGE_LOCK_PG_SQL` in local tree or `origin/gemini/card-956-p3-ops-batch1`"
            )

    m_to = re.search(r'export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL\s*=\s*"([^"]+)"', src)
    m_lk = re.search(r'export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_PG_SQL\s*=\s*\n?\s*"([^"]+)"', src)
    m_tr = re.search(
        r"enqueueAuthorizedTransitionPostVerify\s*:\s*\{\s*\n"
        r"\s*statementKey\s*:\s*'[^']+'\s*,\s*\n"
        r"\s*variant\s*:\s*'post_verify'\s*,\s*\n"
        r"\s*pgSql\s*:\s*`([\s\S]*?)`\s*,?\s*\n\s{2}\}",
        src,
    )
    if not m_to or not m_lk or not m_tr:
        raise ValueError("Failed to extract F2 lock / enqueueAuthorizedTransitionPostVerify PG SQL from pipelineStageLease.ts")
    return m_to.group(1), m_lk.group(1), m_tr.group(1)


def _truncate_both(scon: sqlite3.Connection, pg_conn: Any, domain: str, *tables: str) -> None:
    for tbl in tables:
        scon.execute(f"DELETE FROM {tbl}")
    scon.commit()
    with pg_conn.cursor() as cur:
        for tbl in tables:
            cur.execute(f"DELETE FROM {domain}.{tbl}")
    pg_conn.commit()


class TestP3OpsB2ParityAndConcurrencyLive(unittest.TestCase):
    executed_case_keys: set[str] = set()

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls._tmpdir = tempfile.TemporaryDirectory(prefix="parity_956b2_")
        tmp = Path(cls._tmpdir.name)

        cls.scons: dict[str, sqlite3.Connection] = {}
        for dom in ("ops", "learning", "market"):
            scon = bootstrap_domain_schemas_for_parity(
                dom,
                cls.pg_conn,
                repo_root=REPO_ROOT,
            )
            # Re-bootstrap into file-backed SQLite so `multi_domain` can ATTACH ops onto learning
            db_file = tmp / f"{dom}.sqlite"
            fcon = sqlite3.connect(str(db_file))
            fcon.executescript((REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8-sig"))
            fcon.commit()
            scon.close()
            cls.scons[dom] = fcon

        # Attach ops.sqlite into learning SQLite connection for cross-domain query
        cls.scons["learning"].execute(f"ATTACH DATABASE '{tmp / 'ops.sqlite'}' AS ops_attached")
        cls.scons["learning"].commit()

        cls.runners: dict[str, DualDbParityRunner] = {
            dom: DualDbParityRunner(cls.scons[dom], cls.pg_conn)
            for dom in ("ops", "learning", "market")
        }
        cls.executed_case_keys = set()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in getattr(cls, "scons", {}).values():
            scon.close()
        if hasattr(cls, "pg_conn") and cls.pg_conn is not None:
            cls.pg_conn.close()
        if hasattr(cls, "_tmpdir"):
            cls._tmpdir.cleanup()

    def setUp(self) -> None:
        self.pg_conn.rollback()

    def _run_catalog_case(
        self,
        case_key: str,
        params: tuple[Any, ...] = (),
        *,
        exec_domain: str | None = None,
        verify_table: str | None = None,
        verify_order_by: str | None = None,
        verify_d1_sql: str | None = None,
        verify_pg_sql: str | None = None,
        verify_params: tuple[Any, ...] = (),
        ordered: bool = True,
        order_by_columns: tuple[str, ...] = (),
        allow_empty: bool = False,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        boolean_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        label: str | None = None,
    ):
        spec = CATALOG[case_key]
        dom = exec_domain or (spec.domain if spec.domain in self.runners else "ops")
        scon = self.scons[dom]
        runner = self.runners[dom]

        v_d1 = verify_d1_sql
        v_pg = verify_pg_sql
        if spec.direction == "write" and not (v_d1 and v_pg):
            if not verify_table or not verify_order_by:
                raise AssertionError(f"Write case {case_key} MUST pass verify_table + verify_order_by")
            v_d1, v_pg = _full_row_verify_sqls(scon, dom, verify_table, verify_order_by)

        case = ParityCase(
            case_id=label or case_key,
            domain=dom,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=v_d1,
            verify_pg_sql=v_pg,
            verify_params=verify_params,
            ordered=ordered,
            order_by_columns=order_by_columns,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            boolean_columns=boolean_columns,
            aggregate_float_columns=aggregate_float_columns,
        )
        rep = runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity failed for {case.case_id}: {rep.to_dict()}")
        type(self).executed_case_keys.add(case_key)
        return rep

    # ── 1. retrain_followup.py (4) ───────────────────────────────────────────
    def test_01_retrain_followup(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "webhook_log")
        # Insert new webhook_log row
        self._run_catalog_case(
            "ops:write:7f512b45c6c0b495",
            ("run-rf-1", "2026-12-26T01:00:00Z", "ml-service", "retrain_followup", '{"status":"running"}', "running", "no_lock_key"),
            verify_table="webhook_log",
            verify_order_by="idempotency_key",
            label="retrain_followup.upsert:insert",
        )
        # Conflict update on same idempotency_key with distinct values across all columns
        self._run_catalog_case(
            "ops:write:7f512b45c6c0b495",
            ("run-rf-1", "2026-12-26T02:30:00Z", "ml-service-v2", "retrain_followup", '{"status":"completed","n":8}', "completed", "lock_released"),
            verify_table="webhook_log",
            verify_order_by="idempotency_key",
            label="retrain_followup.upsert:conflict_update",
        )
        self._run_catalog_case("ops:read:c0a7802bcfdba084", ("run-rf-1",))

        # Insert rebuild receipt (new + ON CONFLICT DO NOTHING)
        self._run_catalog_case(
            "ops:write:6d4b053d57840d19",
            ("run-rf-1:rebuild", "2026-12-26T03:00:00Z", '{"rebuilt":true}'),
            verify_table="webhook_log",
            verify_order_by="idempotency_key",
            label="retrain_followup.receipt:insert",
        )
        self._run_catalog_case(
            "ops:write:6d4b053d57840d19",
            ("run-rf-1:rebuild", "2026-12-26T04:00:00Z", '{"rebuilt":false}'),
            verify_table="webhook_log",
            verify_order_by="idempotency_key",
            label="retrain_followup.receipt:conflict_noop",
        )
        self._run_catalog_case("ops:read:99b87423d6446b85", ("run-rf-1:rebuild",))

    # ── 2. modal_app_inventory.py (1) ────────────────────────────────────────
    def test_02_modal_app_inventory(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "system_logs")
        # Reset AUTOINCREMENT / identity sequence so id=1 matches
        self.scons["ops"].execute("DELETE FROM sqlite_sequence WHERE name='system_logs'")
        self.scons["ops"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("ALTER SEQUENCE ops.system_logs_id_seq RESTART WITH 1")
        self.pg_conn.commit()
        self._run_catalog_case(
            "ops:write:cd42c4d1112d41d5",
            ("warn", "modal-app-inventory", "2 Modal ephemeral apps", '{"apps":2}'),
            verify_table="system_logs",
            verify_order_by="id",
            clock_columns=("created_at",),
        )

    # ── 3. premarket_postclose.py (2) ────────────────────────────────────────
    def test_03_premarket_postclose(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs", "strategy_learning_runs")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "updated_at"),
            [("2026-12-26", "post_verify_chain", "run-pc-1", "waiting", "2026-12-26 06:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "strategy_learning_runs",
            ("business_date", "canonical_run_id", "producer_run_id", "status", "updated_at"),
            [("2026-12-26", "run-pc-1", "prod-pc-1", "success", "2026-12-26 06:10:00")],
        )
        self._run_catalog_case("ops:read:6bfe9ebb183b3aef", ("2026-12-26",))
        self._run_catalog_case("ops:read:7269ecbe438cdc47", ("2026-12-26",))

    # ── 4. retention_history_keys.py (2 local ephemeral sqlite3 PRAGMAs: EXEMPT, CR r1 S3) ──
    def test_04_retention_history_keys_local_only(self) -> None:
        from services import retention_history_keys as rhk

        # Exercise actual local temp-dir sqlite3 spill behavior (proving zero D1/PG dependency)
        orig_limit = rhk.MEMORY_KEY_LIMIT
        rhk.MEMORY_KEY_LIMIT = 2
        try:
            with rhk.history_keys() as remember:
                self.assertTrue(remember(("a", 1), b"d1"))
                self.assertFalse(remember(("a", 1), b"d1"))
                self.assertTrue(remember(("b", 2), b"d2"))
                self.assertTrue(remember(("c", 3), b"d3"))  # triggers local keys.sqlite spill + PRAGMAs
                self.assertFalse(remember(("c", 3), b"d3"))
                with self.assertRaises(RuntimeError):
                    remember(("c", 3), b"conflict")
        finally:
            rhk.MEMORY_KEY_LIMIT = orig_limit

        # CR r1 S3: Both local temp-dir PRAGMAs are explicitly exempted (no fake PG SQL)
        self.assertEqual(
            sorted(EXEMPT.keys()),
            ["system_meta:read:02088d7f5e8eec2f", "system_meta:read:63f05ddb61375861"],
        )
        for exempt_item in EXEMPT.values():
            self.assertEqual(exempt_item.exemption, "local_ephemeral_sqlite_only")
            self.assertNotIn(exempt_item.statement_key, CATALOG)

    # ── 5. weekly_operations.py (1) ──────────────────────────────────────────
    def test_05_weekly_operations(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "weekly_audit_reports")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "weekly_audit_reports",
            ("id", "report_date", "report_text", "l1_json", "l2_json", "l3_json", "risk_json", "created_at"),
            [(1, "2026-12-26", "weekly report body", '{"l1":1}', '{"l2":2}', '{"l3":3}', '{"risk":0}', "2026-12-26 05:00:00")],
        )
        self._run_catalog_case("ops:read:332d9c0e0840f85b", ("2026-12-26",))

    # ── 6. workers_ai_debate_budget.py (6) ───────────────────────────────────
    def test_06_workers_ai_debate_budget(self) -> None:
        _truncate_both(
            self.scons["ops"], self.pg_conn, "ops",
            "workers_ai_debate_calls_v2", "workers_ai_debate_days_v2", "workers_ai_debate_budget_v1",
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "workers_ai_debate_budget_v1",
            ("account_id", "utc_day", "observed_neurons", "reserved_neurons", "updated_at", "last_request_neurons", "last_request_admitted"),
            [("acct-1", "2026-12-26", 120.5, 250, "2026-12-26T00:00:00Z", 250, 1)],
        )
        # DAY_SQL: insert new (picks up legacy_hold=250 from v1)
        self._run_catalog_case(
            "ops:write:24fbf147bd56fe18",
            ("acct-1", "2026-12-26", 1000.5, 1000.5, "acct-1", "2026-12-26", "2026-12-26T01:00:00Z"),
            verify_table="workers_ai_debate_days_v2",
            verify_order_by="account_id, utc_day",
            label="debate_budget.day:insert",
        )
        # DAY_SQL: conflict update (observed_neurons high-water MAX / GREATEST)
        self._run_catalog_case(
            "ops:write:24fbf147bd56fe18",
            ("acct-1", "2026-12-26", 1500.25, 999.0, "acct-1", "2026-12-26", "2026-12-26T02:00:00Z"),
            verify_table="workers_ai_debate_days_v2",
            verify_order_by="account_id, utc_day",
            label="debate_budget.day:conflict_higher",
        )
        self._run_catalog_case(
            "ops:write:24fbf147bd56fe18",
            ("acct-1", "2026-12-26", 500.0, 500.0, "acct-1", "2026-12-26", "2026-12-26T03:00:00Z"),
            verify_table="workers_ai_debate_days_v2",
            verify_order_by="account_id, utc_day",
            label="debate_budget.day:conflict_lower_kept",
        )
        # RESERVE_SQL: admitted (1500.25 + 250 + 1200 = 2950.25 <= 8000)
        self._run_catalog_case(
            "ops:write:420b8be28f54d955",
            ("req-1", 1200, "2026-12-26T03:05:00Z", "acct-1", "2026-12-26", 1200, 8000),
            verify_table="workers_ai_debate_calls_v2",
            verify_order_by="request_id",
            label="debate_budget.reserve:admitted",
        )
        # RESERVE_SQL: rejected when conservative_neurons + bound > STOP_NEURONS
        self._run_catalog_case(
            "ops:write:420b8be28f54d955",
            ("req-over", 6000, "2026-12-26T03:06:00Z", "acct-1", "2026-12-26", 6000, 8000),
            verify_table="workers_ai_debate_calls_v2",
            verify_order_by="request_id",
            allow_empty=True,
            label="debate_budget.reserve:rejected",
        )
        self._run_catalog_case("ops:read:0d7180708928e251", ("acct-1", "2026-12-26"))
        # SETTLE_SQL: first settlement succeeds
        self._run_catalog_case(
            "ops:write:68834e6964161fa5",
            (840, "2026-12-26T03:10:00Z", "req-1", "acct-1", "2026-12-26", 1200),
            verify_table="workers_ai_debate_calls_v2",
            verify_order_by="request_id",
            label="debate_budget.settle:first",
        )
        # SETTLE_SQL: second settlement is idempotent no-op (measured_neurons IS NOT NULL)
        self._run_catalog_case(
            "ops:write:68834e6964161fa5",
            (999, "2026-12-26T03:11:00Z", "req-1", "acct-1", "2026-12-26", 1200),
            verify_table="workers_ai_debate_calls_v2",
            verify_order_by="request_id",
            allow_empty=True,
            label="debate_budget.settle:idempotent_noop",
        )
        self._run_catalog_case("ops:read:763b335a03ab4ff2", ("req-1", "acct-1", "2026-12-26", 1200))
        self._run_catalog_case("ops:read:fbcf9b0a076320e9", ("acct-1", "2026-12-26"))

    # ── 7. allocatorEvFeatureArchive.ts (10) ─────────────────────────────────
    def test_07_allocator_ev_feature_archive(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "artifact_hard_references", "run_artifacts")
        _truncate_both(
            self.scons["learning"], self.pg_conn, "learning",
            "allocator_ev_feature_snapshot_staging", "allocator_ev_feature_snapshots", "allocator_ev_snapshot_runs",
        )
        guard = "prediction_before_next_executable_session_open;exact_active8_artifact_lineage;l4_trained_before_snapshot;s12_samples_before_run"
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "allocator_ev_snapshot_runs",
            ("run_id", "snapshot_date", "snapshot_source", "as_of_guard", "status", "created_at", "updated_at"),
            [
                ("run-alloc-1", "2026-12-26", "allocator_ev_asof_backfill_v2", guard, "writing", "2026-12-26 01:00:00", "2026-12-26 01:00:00"),
                ("run-alloc-2", "2026-12-26", "allocator_ev_asof_backfill_v2", guard, "ready", "2026-12-26 01:00:00", "2026-12-26 02:00:00"),
            ],
        )
        self._run_catalog_case("learning:read:857f6c151add91e3", ("run-alloc-1",))
        self._run_catalog_case("learning:read:a7555837bb2e740b", ("run-alloc-2",))

        # CR r1 F1: Preflight index check (`system_meta:read:05e649069d02e0be`)
        # Execute the REAL PG boolean `pg_index` query on live PG16 and feed the live PG16 row
        # into the REAL TypeScript `allocatorForecastArchivePreflightPg` verifier across ALL 4
        # mandatory DDL states:
        #   1. Valid partial index `(owner_id, artifact_id) WHERE owner_type='allocator_ev_forecast_run' AND active=1` -> PASS (`ready: true`)
        #   2. Missing WHERE predicate (non-partial index) -> REJECT (`allocator_forecast_active_reference_index_not_ready`)
        #   3. Reversed column order `(artifact_id, owner_id)` with WHERE -> REJECT
        #   4. Missing index (dropped) -> REJECT
        idx_name = "idx_allocator_forecast_active_refs_v1"
        s_row = self.scons["ops"].execute(CATALOG["system_meta:read:05e649069d02e0be"].d1_sql, [idx_name]).fetchone()
        self.assertIsNotNone(s_row)
        self.assertIn("artifact_hard_references", s_row[0].lower())

        pg_preflight_sql = CATALOG["system_meta:read:05e649069d02e0be"].pg_sql

        def run_pg_preflight_via_real_ts() -> dict[str, Any]:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(pg_preflight_sql, (idx_name,))
                row = cur.fetchone()
                cols = [d[0] for d in cur.description]
            self.pg_conn.commit()
            live_row = dict(zip(cols, row)) if row is not None else None
            out = _invoke_real_allocator_preflight_pg(live_row)
            self.assertEqual(out["captured"]["sql"], pg_preflight_sql)
            self.assertEqual(out["captured"]["params"], [idx_name])
            return out

        try:
            # Case 1: Valid partial index -> PASS (`ready: true`)
            valid_out = run_pg_preflight_via_real_ts()
            self.assertTrue(valid_out["ok"], f"Valid partial index must pass real PG verifier: {valid_out}")
            self.assertEqual(valid_out["result"], {"ready": True, "index": idx_name})

            # Case 2: Missing WHERE predicate -> REJECT
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DROP INDEX IF EXISTS ops.{idx_name}")
                cur.execute(f"CREATE INDEX {idx_name} ON ops.artifact_hard_references (owner_id, artifact_id)")
            self.pg_conn.commit()
            no_where_out = run_pg_preflight_via_real_ts()
            self.assertFalse(no_where_out["ok"], f"Index missing WHERE must be rejected: {no_where_out}")
            self.assertEqual(no_where_out["error"], "allocator_forecast_active_reference_index_not_ready")

            # Case 3: Reversed column order (artifact_id, owner_id) -> REJECT
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DROP INDEX IF EXISTS ops.{idx_name}")
                cur.execute(
                    f"CREATE INDEX {idx_name} ON ops.artifact_hard_references (artifact_id, owner_id) "
                    "WHERE owner_type = 'allocator_ev_forecast_run' AND active = 1"
                )
            self.pg_conn.commit()
            reversed_out = run_pg_preflight_via_real_ts()
            self.assertFalse(reversed_out["ok"], f"Reversed column order index must be rejected: {reversed_out}")
            self.assertEqual(reversed_out["error"], "allocator_forecast_active_reference_index_not_ready")

            # Case 4: Missing index -> REJECT
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DROP INDEX IF EXISTS ops.{idx_name}")
            self.pg_conn.commit()
            missing_out = run_pg_preflight_via_real_ts()
            self.assertFalse(missing_out["ok"], f"Missing index must be rejected: {missing_out}")
            self.assertEqual(missing_out["error"], "allocator_forecast_active_reference_index_not_ready")
        finally:
            # Always restore canonical valid partial index for subsequent tests
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DROP INDEX IF EXISTS ops.{idx_name}")
                cur.execute(
                    f"CREATE INDEX IF NOT EXISTS {idx_name} ON ops.artifact_hard_references (owner_id, artifact_id) "
                    "WHERE owner_type = 'allocator_ev_forecast_run' AND active = 1"
                )
            self.pg_conn.commit()

        type(self).executed_case_keys.add("system_meta:read:05e649069d02e0be")

        art_id = "artifact:allocator_ev_feature_forecast:2026-12-26:run-alloc-2:1"
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "run_artifacts",
            ("artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id",
             "r2_key", "checksum", "schema_version", "row_count", "byte_size", "created_at",
             "hard_ref_count", "checksum_verified_at", "metadata_json", "updated_at"),
            [(art_id, "ten_year_cold_archive", "ready", "allocator_ev_feature_forecast", "2026-12-26", "run-alloc-2",
              "r2/alloc/1.json", "a" * 64, "allocator-forecast-archive-v1", 2, 512, "2026-12-26 01:00:00",
              2, "2026-12-26 01:01:00", '{"src":"test"}', "2026-12-26 01:01:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "artifact_hard_references",
            ("reference_id", "artifact_id", "owner_type", "owner_id", "active", "created_at", "released_at", "updated_at"),
            [
                ("ref-1", art_id, "allocator_ev_forecast_run", "run-alloc-2", 1, "2026-12-26 01:00:00", None, "2026-12-26 01:00:00"),
                ("ref-2", art_id, "allocator_ev_forecast_run", "run-alloc-3", 1, "2026-12-26 01:00:00", None, "2026-12-26 01:00:00"),
                ("ref-rel", art_id, "allocator_ev_forecast_run", "run-alloc-old", 0, "2026-12-25 01:00:00", "2026-12-25 02:00:00", "2026-12-25 02:00:00"),
            ],
        )
        self._run_catalog_case("ops:read:029f9adfd3546ff4", ("allocator_ev_forecast_run", "run-alloc-old", art_id))
        self._run_catalog_case("ops:read:66eb909135ff3064", (art_id, "allocator_ev_feature_forecast", "allocator-forecast-archive-v1"))
        self._run_catalog_case("ops:read:20ea220d5b5bfdfc", ("run-alloc-2", "", 16))
        self._run_catalog_case("ops:read:17a59ad4ee6823ae", ("",))

        # Check json_each -> jsonb_array_elements on snapshots & staging (including invalid JSON row!)
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "allocator_ev_feature_snapshots",
            ("snapshot_date", "stock_id", "symbol", "forecast_data", "alpha_allocation", "snapshot_source", "as_of_guard", "generation_mode", "generated_at"),
            [
                ("2026-12-26", 2330, "2330", json.dumps({"artifact_id": art_id}), "{}", "allocator_ev_asof_backfill_v2", guard, "backfill", "2026-12-26 01:00:00"),
                ("2026-12-26", 2317, "2317", "NOT_VALID_JSON{{{", "{}", "allocator_ev_asof_backfill_v2", guard, "backfill", "2026-12-26 01:00:00"),
            ],
        )
        keys_json = json.dumps([
            {"snapshot_date": "2026-12-26", "stock_id": 2317, "snapshot_source": "allocator_ev_asof_backfill_v2"},
            {"snapshot_date": "2026-12-26", "stock_id": 2330, "snapshot_source": "allocator_ev_asof_backfill_v2"},
        ])
        self._run_catalog_case("learning:read:ddb02d231ff467bc", (keys_json, art_id, "run-alloc-2", art_id))

        # Release ref-1 and recompute hard_ref_count (2 -> 1), full-row check
        self._run_catalog_case(
            "ops:write:3b0a008868017931",
            ("allocator_ev_forecast_run", "run-alloc-2", art_id),
            verify_table="artifact_hard_references",
            verify_order_by="reference_id",
            clock_columns=("released_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:c2fcd45071c0287d",
            (art_id,),
            verify_table="run_artifacts",
            verify_order_by="artifact_id",
            clock_columns=("updated_at",),
        )

    # ── 8. computeProfileEvents.ts (2) ───────────────────────────────────────
    def test_08_compute_profile_events(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "compute_profile_events", "compute_efficiency_reports")
        self.scons["ops"].execute("DELETE FROM sqlite_sequence WHERE name IN ('compute_profile_events','compute_efficiency_reports')")
        self.scons["ops"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("ALTER SEQUENCE ops.compute_profile_events_id_seq RESTART WITH 1")
            cur.execute("ALTER SEQUENCE ops.compute_efficiency_reports_id_seq RESTART WITH 1")
        self.pg_conn.commit()
        self._run_catalog_case(
            "ops:write:2ceb356267688376",
            ("2026-12-26", "modal", "train-lgbm", "run-cp-1", 12.5, 11.25, 4.0, 8192, "L4", 0.42, 50000, 131, 900, 30, 0.875, '{"ok":true}'),
            verify_table="compute_profile_events",
            verify_order_by="id",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "ops:write:eb0a5a73696691bd",
            ("2026-12-26", "train-lgbm", "keep", '{"sec":20}', '{"sec":12}', '{"ic":0.08}', '{"gain":1.6}', '{"summary":"ok"}'),
            verify_table="compute_efficiency_reports",
            verify_order_by="id",
            clock_columns=("created_at",),
        )

    # ── 9. controllerResearchWorkflows.ts (3) ────────────────────────────────
    def test_09_controller_research_workflows(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs", "scheduler_execution_tickets_v1")
        _truncate_both(self.scons["market"], self.pg_conn, "market", "source_quality_metrics", "theme_signals", "stock_theme_features")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "last_error", "updated_at"),
            [("2026-12-26", "pipeline_execution", "run-crw-1", "waiting", "awaiting_premarket", "2026-12-26 00:10:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
             "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum",
             "metadata_json", "accepted_at", "expires_at", "created_at", "updated_at"),
            [("tk-crw-1", "dk-1", "tk-crw-1", "active8-oof-daily", "active8_oof_daily", "2026-12-26",
              "run-crw-1", "att-1", "logical_child", "running", "durable_queue", "c" * 64,
              "{}", "2026-12-26 00:00:00", "2026-12-27 00:00:00", "2026-12-26 00:00:00", "2026-12-26 00:00:00")],
        )
        _seed_both(
            self.scons["market"], self.pg_conn, "market", "source_quality_metrics",
            ("id", "source", "dataset", "as_of_date", "freshness_status", "missing_rate", "duplicate_rate", "schema_drift_status", "metrics_json", "created_at"),
            [
                (1, "official_rss", "ext", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":"2026-12-26T07:00:00Z"}', "2026-12-26 07:00:00"),
                (2, "company_ir_rss", "ext", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":"2026-12-26T07:00:00Z"}', "2026-12-26 07:00:00"),
                (3, "gdelt_events", "ext", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":"2026-12-26T07:00:00Z"}', "2026-12-26 07:00:00"),
                (4, "official_rss", "ext2", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":null}', "2026-12-26 06:00:00"),
                (5, "company_ir_rss", "ext2", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":null}', "2026-12-26 06:00:00"),
                (6, "gdelt_events", "ext2", "2026-12-26", "ok", 0.0, 0.0, "ok", '{"generated_at":null}', "2026-12-26 06:00:00"),
            ],
        )
        _seed_both(
            self.scons["market"], self.pg_conn, "market", "theme_signals",
            ("id", "date", "concept", "source", "score", "sentiment_avg", "evidence_count", "generated_at", "created_at"),
            [(1, "2026-12-26", "ai", "official_rss", 0.9, 0.5, 4, "2026-12-26T07:00:00Z", "2026-12-26 07:00:00")],
        )
        _seed_both(
            self.scons["market"], self.pg_conn, "market", "stock_theme_features",
            ("id", "date", "symbol", "concept", "score", "evidence_count", "generated_at", "created_at"),
            [
                (1, "2026-12-26", "2330", "ai", 0.9, 4, "2026-12-26T07:00:00Z", "2026-12-26 07:00:00"),
                (2, "2026-12-26", "2317", "ai", 0.7, 2, "2026-12-26T07:00:00Z", "2026-12-26 07:00:00"),
            ],
        )
        self._run_catalog_case("ops:read:6a7516f16b1eeca4", ("2026-12-26",))
        self._run_catalog_case("ops:read:e5182d7f7c0ee6e3", ("tk-crw-1", "run-crw-1"))
        self._run_catalog_case("market:read:f608b8e543df86dc", ("2026-12-26", "2026-12-26", "2026-12-26"))

    # ── 10. dataDomainBackfillRetirementReadiness.ts (7) ─────────────────────
    def test_10_data_domain_backfill_retirement_readiness(self) -> None:
        _truncate_both(
            self.scons["ops"], self.pg_conn, "ops",
            "maintenance_task_leases", "data_domain_backfill_cursors", "data_domain_parity_checks",
            "domain_projection_outbox", "data_domain_cutovers", "data_domain_writer_epochs",
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "maintenance_task_leases",
            ("lease_group", "task_name", "owner_id", "lease_expires_at", "acquired_at", "heartbeat_at"),
            [
                ("grp-1", "data-domain-shadow-backfill:ops", "own-1", "2099-01-01 00:00:00", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
                ("grp-2", "data-domain-shadow-backfill:paper", "own-2", "2099-01-02 00:00:00", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
                ("grp-exp", "data-domain-shadow-backfill:old", "own-3", "2020-01-01 00:00:00", "2020-01-01 00:00:00", "2020-01-01 00:00:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_backfill_cursors",
            ("domain", "table_name", "status", "rows_copied", "last_batch_rows", "updated_at"),
            [("ops", "webhook_log", "complete", 120, 0, "2026-12-26 01:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_parity_checks",
            ("check_id", "domain", "table_name", "check_kind", "status", "source_count", "target_count",
             "source_checksum", "target_checksum", "evidence_json", "checked_at"),
            [
                ("chk-1", "ops", "webhook_log", "full_table", "pass", 10, 10, "aa", "aa", "{}", "2026-12-26 02:00:00"),
                ("chk-2", "ops", "webhook_log", "full_table", "pass", 9, 9, "bb", "bb", "{}", "2026-12-25 02:00:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "domain_projection_outbox",
            ("event_id", "source_domain", "target_domain", "aggregate_type", "aggregate_id", "checksum", "status", "created_at", "updated_at"),
            [
                ("ev-1", "ops", "paper", "t", "1", "c1", "pending", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
                ("ev-2", "paper", "ops", "t", "2", "c2", "error", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
                ("ev-3", "ops", "core", "t", "3", "c3", "published", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_cutovers",
            ("domain", "status", "source_binding", "source_row_count", "target_row_count", "source_checksum", "target_checksum", "parity_checked_at", "updated_at"),
            [("ops", "complete", "DB", 100, 100, "cc", "cc", "2026-12-26T00:00:00Z", "2026-12-26 00:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_writer_epochs",
            ("domain", "epoch", "writer_state", "updated_at"),
            [("ops", 3, "cutover", "2026-12-26 00:00:00")],
        )
        self._run_catalog_case("ops:read:204b18e2fb909ff3")
        self._run_catalog_case("ops:read:0f61ec372be85e59", ("ops",))
        self._run_catalog_case("ops:read:4da9eff309d66ef9", ("ops",))
        self._run_catalog_case("ops:read:6647aebd8a150da0", ("ops", "ops"))
        self._run_catalog_case("ops:read:d53957116b89fcf9", ("ops", "ops"))
        self._run_catalog_case("ops:read:df5c2d26d4db117c", ("ops",))
        self._run_catalog_case("ops:read:a26ee362661eb80b", ("ops",))

    # ── 11. dataDomainFormalCutover.ts (3) ───────────────────────────────────
    def test_11_data_domain_formal_cutover(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        _truncate_both(
            self.scons["ops"], self.pg_conn, "ops",
            "data_domain_cutover_probe_receipts", "data_domain_cutovers", "data_domain_writer_epochs",
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_cutovers",
            ("domain", "status", "source_binding", "parity_checked_at", "updated_at"),
            [("ops", "write_cutover", "DB", "2026-12-26T01:00:00Z", "2026-12-26 01:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_writer_epochs",
            ("domain", "epoch", "writer_state", "updated_at"),
            [("ops", 7, "open", "2026-12-26 01:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_domain_cutover_probe_receipts",
            ("receipt_id", "domain", "source_epoch", "parity_checked_at", "read_write_readback_passed",
             "rollback_restore_passed", "status", "checked_at"),
            [("rcpt-1", "ops", 7, "2026-12-26T01:00:00Z", 1, 1, "passed", "2026-12-26 01:05:00")],
        )
        # Guard PASS returns '{}' on both SQLite and PG16
        self._run_catalog_case(
            "ops:read:8fcb8a57f4d7f886",
            ("ops", "write_cutover", "2026-12-26T01:00:00Z", "ops", 7, "ops", 7, "2026-12-26T01:00:00Z"),
        )
        # Guard FAIL raises JSON error on BOTH SQLite and PG16!
        bad_params = ("ops", "shadow", "2026-12-26T01:00:00Z", "ops", 7, "ops", 7, "2026-12-26T01:00:00Z")
        with self.assertRaises(sqlite3.OperationalError):
            self.scons["ops"].execute(CATALOG["ops:read:8fcb8a57f4d7f886"].d1_sql, list(bad_params)).fetchall()
        with self.assertRaises(psycopg.errors.InvalidTextRepresentation):
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(CATALOG["ops:read:8fcb8a57f4d7f886"].pg_sql, bad_params)
        self.pg_conn.rollback()

        self._run_catalog_case(
            "ops:write:cc3bce037afb255f",
            ("ops", 7),
            verify_table="data_domain_writer_epochs",
            verify_order_by="domain",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "ops:write:60e02a5d244fd27e",
            ("ops", "write_cutover", "2026-12-26T01:00:00Z"),
            verify_table="data_domain_cutovers",
            verify_order_by="domain",
            clock_columns=("updated_at",),
        )

    # ── 12. funnelStageStrategyRows.ts (1) ───────────────────────────────────
    def test_12_funnel_stage_strategy_rows(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "screener_funnel_items", "screener_funnel_runs")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "screener_funnel_runs",
            ("run_id", "date", "status", "created_at"),
            [("run-f1", "2026-12-26", "success", "2026-12-26 00:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "screener_funnel_items",
            ("id", "run_id", "date", "symbol", "stage", "decision", "reason_code", "evidence", "created_at"),
            [
                # strategy_pool_ids with duplicate + null element
                (1, "run-f1", "2026-12-26", "2330", "L2", "selected", "ok", '{"strategy_pool_ids":["s1","s2","s1",null]}', "2026-12-26 00:00:00"),
                # fallback to strategy_ids when strategy_pool_ids is null
                (2, "run-f1", "2026-12-26", "2317", "L2", "pass", "ok", '{"strategy_pool_ids":null,"strategy_ids":["s3"]}', "2026-12-26 00:00:00"),
                # archived pointer (no strategy_pool_ids / strategy_ids, schema_version matches)
                (3, "run-f1", "2026-12-26", "2454", "L2", "observe", "ok", '{"schema_version":"audit-pointer-v1","chunk":"c1"}', "2026-12-26 00:00:00"),
                # invalid JSON (must be filtered out, not error)
                (4, "run-f1", "2026-12-26", "2308", "L2", "selected", "ok", "INVALID_JSON{{{", "2026-12-26 00:00:00"),
                # NULL evidence (filtered out)
                (5, "run-f1", "2026-12-26", "2412", "L2", "selected", "ok", None, "2026-12-26 00:00:00"),
                # rejected decision (filtered out)
                (6, "run-f1", "2026-12-26", "2881", "L2", "rejected", "no", '{"strategy_pool_ids":["s9"]}', "2026-12-26 00:00:00"),
            ],
        )
        self._run_catalog_case(
            "ops:read:692399ac42123568",
            ("run-f1", "L2", "audit-pointer-v1"),
            ordered=False,
        )

    # ── 13. indicatorFinalizeLease.ts (2) ────────────────────────────────────
    def test_13_indicator_finalize_lease(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "scheduler_locks")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_locks",
            ("lock_key", "owner", "run_date", "run_id", "created_at", "expires_at"),
            [("indicator-finalize:2026-12-26:run-ind-1", "own-ind-1", "2026-12-26", "run-ind-1", "2026-12-26T00:00:00Z", "2099-01-01T00:00:00Z")],
        )
        self._run_catalog_case("ops:read:dc735dbdd2d5f55f", ("indicator-finalize:2026-12-26:run-ind-1",))
        self._run_catalog_case(
            "ops:write:578e4e1af8485479",
            ("2026-12-26T01:00:00Z", "indicator-finalize:2026-12-26:run-ind-1", "own-ind-1", "2026-12-26", "run-ind-1"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
        )

    # ── 14. indicatorShardLedger.ts (4 keys -> 6 cases) ──────────────────────
    def test_14_indicator_shard_ledger(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "scheduler_locks")
        # insertShardDone: insert new + conflict DO NOTHING
        self._run_catalog_case(
            "ops:write:47deee1e74dd199d",
            ("indicator-shard-done:2026-12-26:run-s1:0", "2026-12-26", "run-s1", "2026-12-26T00:00:00Z", "2027-01-02T00:00:00Z"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
            label="indicator_shard.done:insert_0",
        )
        self._run_catalog_case(
            "ops:write:47deee1e74dd199d",
            ("indicator-shard-done:2026-12-26:run-s1:0", "2026-12-26", "run-s1", "2026-12-26T05:00:00Z", "2027-01-05T00:00:00Z"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
            label="indicator_shard.done:conflict_noop",
        )
        self._run_catalog_case(
            "ops:write:47deee1e74dd199d",
            ("indicator-shard-done:2026-12-26:run-s1:1", "2026-12-26", "run-s1", "2026-12-26T00:01:00Z", "2027-01-02T00:01:00Z"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
            label="indicator_shard.done:insert_1",
        )
        # Dynamic builder arities 1, 2, 3
        k0 = "indicator-shard-done:2026-12-26:run-s1:0"
        k1 = "indicator-shard-done:2026-12-26:run-s1:1"
        k2 = "indicator-shard-done:2026-12-26:run-s1:2"
        self._run_catalog_case("ops:read:4bfe1a4231eef369::in1", (k0,), ordered=False)
        self._run_catalog_case("ops:read:4bfe1a4231eef369::in2", (k0, k1), ordered=False)
        self._run_catalog_case("ops:read:4bfe1a4231eef369::in3", (k0, k1, k2), ordered=False)
        # claimFinalizeOwner: insert new + conflict DO NOTHING
        self._run_catalog_case(
            "ops:write:2edb2465ad3c17d9",
            ("indicator-finalize-owner:2026-12-26:run-s1", "shard:0", "2026-12-26", "run-s1", "2026-12-26T00:02:00Z", "2027-01-02T00:02:00Z"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
            label="indicator_shard.owner:insert",
        )
        self._run_catalog_case(
            "ops:write:2edb2465ad3c17d9",
            ("indicator-finalize-owner:2026-12-26:run-s1", "shard:1", "2026-12-26", "run-s1", "2026-12-26T00:03:00Z", "2027-01-02T00:03:00Z"),
            verify_table="scheduler_locks",
            verify_order_by="lock_key",
            label="indicator_shard.owner:conflict_noop",
        )
        self._run_catalog_case("ops:read:1cd0e14c9d8c8b2b", ("indicator-finalize-owner:2026-12-26:run-s1",))

    # ── 15. learningMirrorRecorder.ts (5) ────────────────────────────────────
    def test_15_learning_mirror_recorder(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pg_mirror_outbox_parts_v1", "pg_mirror_outbox_v1")
        # Header insert new + conflict DO NOTHING
        self._run_catalog_case(
            "ops:write:0a847f25c6d029da",
            ("flush-lmr-1", "worker", "payload", '["predictions"]', None, 5, 2, "mac-1", "timeout", "2026-12-26 01:00:00"),
            verify_table="pg_mirror_outbox_v1",
            verify_order_by="flush_id",
            label="lmr.header:insert",
        )
        self._run_catalog_case(
            "ops:write:0a847f25c6d029da",
            ("flush-lmr-1", "worker-dup", "table_dirty", '["other"]', None, 9, 0, None, "connect", "2026-12-26 02:00:00"),
            verify_table="pg_mirror_outbox_v1",
            verify_order_by="flush_id",
            label="lmr.header:conflict_noop",
        )
        # Parts insert (batch + sequential) with multi-byte UTF-8 CJK text!
        self._run_catalog_case(
            "ops:write:0b8e4f66d2d9e9ad",
            ("flush-lmr-1", 0, '{"sym":"台積電"}'),
            verify_table="pg_mirror_outbox_parts_v1",
            verify_order_by="flush_id, part_no",
            label="lmr.part_batch:insert",
        )
        self._run_catalog_case(
            "ops:write:0b8e4f66d2d9e9ad",
            ("flush-lmr-1", 0, '{"sym":"IGNORED"}'),
            verify_table="pg_mirror_outbox_parts_v1",
            verify_order_by="flush_id, part_no",
            label="lmr.part_batch:conflict_noop",
        )
        self._run_catalog_case(
            "ops:write:f0f31f0486077258",
            ("flush-lmr-1", 1, '{"sym":"聯發科","n":2}'),
            verify_table="pg_mirror_outbox_parts_v1",
            verify_order_by="flush_id, part_no",
            label="lmr.part_seq:insert",
        )
        self._run_catalog_case(
            "ops:write:f0f31f0486077258",
            ("flush-lmr-1", 1, '{"sym":"IGNORED"}'),
            verify_table="pg_mirror_outbox_parts_v1",
            verify_order_by="flush_id, part_no",
            label="lmr.part_seq:conflict_noop",
        )
        # Estimate pending bytes (tests exact UTF-8 byte length on multi-byte CJK!)
        self._run_catalog_case("ops:read:678d510f1bb37108")
        # Mark state pending -> applied
        self._run_catalog_case(
            "ops:write:8e33439d843ce47c",
            ("applied", "2026-12-26 01:05:00", "flush-lmr-1"),
            verify_table="pg_mirror_outbox_v1",
            verify_order_by="flush_id",
        )

    # ── 16. legacyMigrationCursor.ts (2) ─────────────────────────────────────
    def test_16_legacy_migration_cursor(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "legacy_migration_cursors")
        # Insert new
        self._run_catalog_case(
            "ops:write:c45a683e755e2545",
            ("task-mig-1", "running", "2026-12-20", "k-10", 100, 40, None),
            verify_table="legacy_migration_cursors",
            verify_order_by="task_name",
            clock_columns=("updated_at",),
            label="legacy_cursor:insert",
        )
        # Conflict update (NULL cursor_date preserves existing, scanned/archived accumulate)
        self._run_catalog_case(
            "ops:write:c45a683e755e2545",
            ("task-mig-1", "complete", None, "k-99", 55, 12, "minor_warn"),
            verify_table="legacy_migration_cursors",
            verify_order_by="task_name",
            clock_columns=("updated_at",),
            label="legacy_cursor:conflict_update",
        )
        self._run_catalog_case("ops:read:de2779e78ab1b199", ("task-mig-1",))

    # ── 17. matureSelectionEvidenceRecovery.ts (4 keys -> 5 cases) ───────────
    def test_17_mature_selection_evidence_recovery(self) -> None:
        _truncate_both(self.scons["market"], self.pg_conn, "market", "market_trading_sessions")
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "canonical_run_heads")
        _truncate_both(
            self.scons["learning"], self.pg_conn, "learning",
            "strategy_label_matrix_v4", "strategy_label_matrix_runs_v4",
            "selection_reference_snapshots_v1", "price_horizon_labels_v1",
            "price_horizon_label_rejections_v1", "canonical_selection_labels_v4",
            "canonical_selection_label_rejections_v4",
        )
        _seed_both(
            self.scons["market"], self.pg_conn, "market", "market_trading_sessions",
            ("session_date", "source", "sample_size", "materialized_at"),
            [
                ("2026-12-18", "finlab", 1800, "2026-12-18 10:00:00"),
                ("2026-12-19", "finlab", 1800, "2026-12-19 10:00:00"),
                ("2026-12-22", "finlab", 1800, "2026-12-22 10:00:00"),
                ("2026-12-23", "finlab", 1800, "2026-12-23 10:00:00"),
                ("2026-12-24", "finlab", 1800, "2026-12-24 10:00:00"),
                ("2026-12-25", "finlab", 1800, "2026-12-25 10:00:00"),
            ],
        )
        self._run_catalog_case("market:read:7a30edb541c89e53", ("2026-12-26",))

        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "canonical_run_heads",
            ("logical_run_key", "run_id", "promoted_at", "updated_at"),
            [
                ("screener:2026-12-18:TW:production:market_screener", "prod-m1", "2026-12-18 12:00:00", "2026-12-18 12:00:00"),
                ("screener:2026-12-19:TW:production:market_screener", "prod-m2", "2026-12-19 12:00:00", "2026-12-19 12:00:00"),
            ],
        )
        self._run_catalog_case("ops:read:e5345ebfab851ec7", ("2026-12-19",))
        self._run_catalog_case("ops:read:2c28fa12391b96c9", ("2026-12-18", "2026-12-19"))

        # Seed learning tables for BOTH summary_usable=1 (prod-m1) AND summary_usable=0 live count (prod-m2)
        summary_ver = "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2"
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "strategy_label_matrix_runs_v4",
            ("producer_run_id", "signal_date", "status", "reference_candidate_count", "strategy_count",
             "expected_cell_count", "persisted_cell_count", "strategy_registry_checksum",
             "labeler_version", "reference_contract_version", "created_at", "updated_at",
             "summary_version", "summary_matrix_rows", "summary_contract_rows"),
            [
                ("prod-m1", "2026-12-18", "ready", 2, 2, 4, 4, "chk1", "lbl-v1", "ref-v1", "2026-12-18 12:00:00", "2026-12-18 12:00:00", summary_ver, 4, 4),
                ("prod-m2", "2026-12-19", "ready", 1, 2, 2, 2, "chk1", "lbl-v1", "ref-v1", "2026-12-19 12:00:00", "2026-12-19 12:00:00", None, None, None),
            ],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "selection_reference_snapshots_v1",
            ("signal_date", "symbol", "producer_run_id", "stock_id", "hard_gate_passed", "hard_gate_reason",
             "feature_available", "strategy_labeled", "strategy_selected", "selection_stage",
             "strategy_labeler_version", "strategy_registry_checksum", "feature_contract_version",
             "reference_source", "strategy_matrix_status", "created_at"),
            [
                ("2026-12-18", "2330", "prod-m1", 2330, 1, "passed", 1, 1, 1, "final", "lbl-v1", "chk1", "ref-v1", "native", "ready", "2026-12-18 12:00:00"),
                ("2026-12-18", "2317", "prod-m1", 2317, 1, "passed", 1, 1, 1, "final", "lbl-v1", "chk1", "ref-v1", "native", "ready", "2026-12-18 12:00:00"),
                ("2026-12-19", "2454", "prod-m2", 2454, 1, "passed", 1, 1, 1, "final", "lbl-v1", "chk1", "ref-v1", "native", "ready", "2026-12-19 12:00:00"),
            ],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "strategy_label_matrix_v4",
            ("signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version",
             "strategy_status", "alpha_bucket", "family_id", "production_owner", "strategy_hit", "evaluable",
             "weak_label", "affinity", "position_weight", "overlap",
             "labeler_version", "strategy_registry_checksum", "reference_contract_version", "created_at"),
            [
                ("2026-12-19", "2454", "prod-m2", "st1", "v1", "active", "mom", "f1", 1, 1, 1, 0.5, 0.8, 0.25, 0.1, "lbl-v1", "chk1", "ref-v1", "2026-12-19 12:00:00"),
                ("2026-12-19", "2454", "prod-m2", "st2", "v1", "active", "mom", "f1", 1, 0, 1, 0.2, 0.4, 0.15, 0.05, "lbl-v1", "chk1", "ref-v1", "2026-12-19 12:00:00"),
            ],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "price_horizon_labels_v1",
            ("stock_id", "price_date", "entry_date", "entry_raw_open", "entry_adjustment_factor",
             "exit_date", "exit_raw_close", "exit_adjustment_factor", "outcome_known_date", "source", "projection_version", "materialized_at"),
            [(2330, "2026-12-18", "2026-12-19", 100.0, 1.0, "2026-12-25", 105.0, 1.0, "2026-12-25", "finlab", "proj-v1", "2026-12-25 12:00:00")],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "price_horizon_label_rejections_v1",
            ("stock_id", "price_date", "entry_date", "exit_date", "rejection_reason", "source", "projection_version", "updated_at"),
            [(2317, "2026-12-18", "2026-12-19", "2026-12-25", "suspended", "finlab", "proj-v1", "2026-12-25 12:00:00")],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "canonical_selection_labels_v4",
            ("signal_date", "symbol", "label_schema_version", "producer_run_id", "entry_date", "exit_date",
             "outcome_known_date", "entry_raw_open", "exit_raw_close", "entry_adjustment_factor",
             "exit_adjustment_factor", "gross_return", "transaction_cost_bps", "absolute_return_net",
             "benchmark_return_net", "benchmark_scope", "residual_return_net", "cross_section_rank",
             "adjustment_source", "reference_contract_version", "created_at"),
            [("2026-12-18", "2330", "cs-v4", "prod-m1", "2026-12-19", "2026-12-25", "2026-12-25",
              100.0, 105.0, 1.0, 1.0, 0.05, 58.5, 0.044, 0.01, "market", 0.034, 0.9, "finlab_adj", "ref-v1", "2026-12-25 12:00:00")],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "canonical_selection_label_rejections_v4",
            ("signal_date", "symbol", "producer_run_id", "reason_code", "as_of_date", "created_at"),
            [("2026-12-18", "2317", "prod-m1", "no_price", "2026-12-25", "2026-12-25 12:00:00")],
        )
        tail_params = ("ref-v1", "lbl-v1", "lbl-p", "lbl-r", "ref-old", "lbl-old", "lbl-r", "proj-v1", "proj-v1", "cs-v4", "finlab_adj")
        self._run_catalog_case(
            "learning:read:b9db680449f02bf4::heads1",
            ("2026-12-18", "prod-m1", *tail_params),
        )
        self._run_catalog_case(
            "learning:read:b9db680449f02bf4::heads2",
            ("2026-12-18", "prod-m1", "2026-12-19", "prod-m2", *tail_params),
        )

    # ── 18. pgMirrorTriggerTasks.ts (1) ──────────────────────────────────────
    def test_18_pg_mirror_trigger_tasks(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pg_mirror_outbox_parts_v1", "pg_mirror_outbox_v1")
        self._run_catalog_case(
            "ops:write:efb7f02e9a89ed62",
            ("kv_lost:20261226:u1", '["predictions","strategy_decision_log"]', 2, "2026-12-25 00:00:00"),
            verify_table="pg_mirror_outbox_v1",
            verify_order_by="flush_id",
            label="pg_mirror_trigger:insert",
        )
        self._run_catalog_case(
            "ops:write:efb7f02e9a89ed62",
            ("kv_lost:20261226:u1", '["ignored"]', 1, "2026-12-26 00:00:00"),
            verify_table="pg_mirror_outbox_v1",
            verify_order_by="flush_id",
            label="pg_mirror_trigger:conflict_noop",
        )

    # ── 19. postcloseResearch.ts (1) ─────────────────────────────────────────
    def test_19_postclose_research(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "updated_at"),
            [
                ("2026-12-24", "pipeline_execution", "run-pr-24", "success", "2026-12-24 14:00:00"),
                ("2026-12-25", "pipeline_execution", "run-pr-25", "success", "2026-12-25 14:00:00"),
                ("2026-12-26", "pipeline_execution", "run-pr-26", "running", "2026-12-26 14:00:00"),
            ],
        )
        self._run_catalog_case("ops:read:1d0813af3d144229", ("2026-12-26",))

    # ── 20. premarketReadinessTickets.ts (1) ─────────────────────────────────
    def test_20_premarket_readiness_tickets(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs", "scheduler_execution_tickets_v1")
        chk64 = "0123456789abcdef" * 4
        pub_cursor = json.dumps({
            "output": {"ready": 1, "pending_status": "ready"},
            "input": {"signal_date": "2026-12-25", "l3_receipt": {"run_id": "l3-run-1", "checksum": chk64}},
        })
        alloc_cursor = json.dumps({
            "input": {"signal_date": "2026-12-25", "l3_receipt": {"run_id": "l3-run-1", "checksum": chk64}},
        })
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "updated_at"),
            [
                ("2026-12-26", "premarket_v3:allocate", "2026-12-26:premarket-v3", "success", alloc_cursor, "2026-12-26 00:30:00"),
                ("2026-12-26", "premarket_v3:publish:0", "2026-12-26:premarket-v3", "success", pub_cursor, "2026-12-26 00:31:00"),
                ("2026-12-26", "premarket_v3:market-health", "2026-12-26:premarket-v3", "success", "{}", "2026-12-26 00:32:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
             "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum",
             "last_summary", "metadata_json", "accepted_at", "expires_at", "created_at", "updated_at"),
            [
                ("tk-pm-1", "dk-pm-1", "tk-pm-1", "pre-market-warmup", "pre-market-warmup", "2026-12-26",
                 "run-pm-1", "att-1", "physical_root", "triggered", "scheduler_http", "d" * 64,
                 "status=pending premarket_event_chain dispatched", '{"existing":1}',
                 "2026-12-26 00:25:00", "2026-12-27 00:25:00", "2026-12-26 00:25:00", "2026-12-26 00:31:30"),
                ("tk-pm-late", "dk-pm-2", "tk-pm-late", "pre-market-warmup", "pre-market-warmup", "2026-12-26",
                 "run-pm-2", "att-1", "physical_root", "triggered", "scheduler_http", "e" * 64,
                 "status=pending premarket_event_chain dispatched", "{}",
                 "2026-12-26 00:25:00", "2026-12-27 00:25:00", "2026-12-26 00:25:00", "2026-12-26 00:50:00"),
            ],
        )
        self._run_catalog_case(
            "ops:write:308e16b4dfb6130a",
            ("2026-12-26:premarket-v3", "2026-12-26", "2026-12-26:premarket-v3"),
            verify_table="scheduler_execution_tickets_v1",
            verify_order_by="ticket_id",
            clock_columns=("completed_at", "updated_at"),
            json_columns=("metadata_json",),
        )

    # ── 21. retentionArchiveDailyGuarantee.ts (2) ────────────────────────────
    def test_21_retention_archive_daily_guarantee(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
             "scheduled_at", "run_id", "attempt_id", "ticket_kind", "status", "status_authority",
             "payload_checksum", "metadata_json", "accepted_at", "expires_at", "created_at", "updated_at"),
            [("tk-ret-1", "dk-r1", "tk-ret-1", "retention-archive-only", "retention_archive", "2026-12-26",
              "2026-12-26T22:45:00Z", "run-r1", "att-1", "physical_root", "success", "durable_queue",
              "a" * 64, "{}", "2026-12-26 22:45:00", "2026-12-27 22:45:00", "2026-12-26 22:45:00", "2026-12-26 22:46:00")],
        )
        self._run_catalog_case("ops:read:cb0af15ea88614d6", ("tk-ret-1",))
        self._run_catalog_case("ops:read:6364b9ab70be7ac8", ("retention-archive-only", "2026-12-26"))

    # ── 22. retentionEveningChainGuard.ts (3 keys -> 4 cases) ────────────────
    def test_22_retention_evening_chain_guard(self) -> None:
        _truncate_both(
            self.scons["ops"], self.pg_conn, "ops",
            "pipeline_stage_runs", "data_retention_run_items", "data_retention_runs", "data_retention_policies",
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_retention_policies",
            ("policy_id", "domain", "dataset_pattern", "hot_retention_days", "cold_retention_days",
             "archive_store", "action", "hard_reference_protected", "version", "status", "approved_reason",
             "created_at", "updated_at"),
            [("ops_funnel_hot_v1", "ops", "screener_funnel_*", 90, 3650, "r2", "archive_delete",
              1, 1, "active", "test_seed", "2026-12-26 00:00:00", "2026-12-26 00:00:00")],
        )
        stages = ("finlab_market", "finlab_sequence", "screener_v2", "post_screener_continuation", "pipeline_execution")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "last_error", "updated_at"),
            [("2026-12-26", st, "run-ec-1", "success", None, "2026-12-26 15:00:00") for st in stages],
        )
        self._run_catalog_case("ops:read:5743e794712f915b::stages1", ("2026-12-26", "pipeline_execution"), ordered=False)
        self._run_catalog_case("ops:read:5743e794712f915b::stages5", ("2026-12-26", *stages), ordered=False)

        # Insert deferred run (new + conflict DO NOTHING)
        self._run_catalog_case(
            "ops:write:494a2018db7f8286",
            ("ret-def-1", "ops_funnel_hot_v1", "2026-12-26", "deferred:stages_incomplete"),
            verify_table="data_retention_runs",
            verify_order_by="run_id",
            clock_columns=("created_at", "completed_at"),
            label="ret_guard.run:insert",
        )
        self._run_catalog_case(
            "ops:write:494a2018db7f8286",
            ("ret-def-1", "other_policy", "2026-12-27", "ignored"),
            verify_table="data_retention_runs",
            verify_order_by="run_id",
            clock_columns=("created_at", "completed_at"),
            label="ret_guard.run:conflict_noop",
        )
        # INSERT OR REPLACE item: seed row with non-null cursor_date/cursor_key/backlog_remaining/last_error
        # to prove PG ON CONFLICT DO UPDATE resets omitted columns identically to SQLite REPLACE!
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "data_retention_run_items",
            ("run_id", "dataset_id", "status", "scanned_rows", "archived_rows", "scrubbed_rows",
             "deleted_rows", "archived_bytes", "cursor_date", "cursor_key", "backlog_remaining",
             "evidence_json", "last_error", "completed_at"),
            [("ret-def-1", "ds-existing", "error", 99, 88, 77, 66, 55, "2026-12-01", "ck-old", 1,
              '{"old":1}', "old_err", "2026-12-25 00:00:00")],
        )
        self._run_catalog_case(
            "ops:write:358fe38e602c7af3",
            ("ret-def-1", "ds-new", '{"deferred":true}'),
            verify_table="data_retention_run_items",
            verify_order_by="run_id, dataset_id",
            clock_columns=("completed_at",),
            label="ret_guard.item:insert",
        )
        self._run_catalog_case(
            "ops:write:358fe38e602c7af3",
            ("ret-def-1", "ds-existing", '{"deferred":true,"replaced":1}'),
            verify_table="data_retention_run_items",
            verify_order_by="run_id, dataset_id",
            clock_columns=("completed_at",),
            label="ret_guard.item:replace_resets_omitted_cols",
        )

    # ── 23. schedulerPremarketProgress.ts (1) ────────────────────────────────
    def test_23_scheduler_premarket_progress(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "queued_at", "updated_at"),
            [
                ("2026-12-26", "premarket_v3:allocate", "2026-12-26:premarket-v3", "success",
                 '{"signal_date":"2026-12-25","l3_receipt":{"run_id":"l3-1","checksum":"' + "a" * 64 + '"}}',
                 "2026-12-26 00:10:00", "2026-12-26 00:15:00"),
                ("2026-12-26", "premarket_v3:publish:0", "2026-12-26:premarket-v3", "success",
                 '{"input":{"signal_date":"2026-12-25","l3_receipt":{"run_id":"l3-1","checksum":"' + "a" * 64 + '"}},"output":{"ready":1,"pending_status":"ready"}}',
                 "2026-12-26 00:16:00", "2026-12-26 00:17:00"),
                ("2026-12-26", "premarket_v3:market-health", "2026-12-26:premarket-v3", "success",
                 None, "2026-12-26 00:16:00", "2026-12-26 00:18:00"),
            ],
        )
        self._run_catalog_case("ops:read:2ae5b17a0a82067a", ("2026-12-26", "2026-12-26:premarket-v3"), ordered=False)

    # ── 24. strategyLearningRunState.ts (24 inventory + 1 extra = 25) ────────
    def test_24_strategy_learning_run_state(self) -> None:
        _truncate_both(
            self.scons["ops"], self.pg_conn, "ops",
            "strategy_learning_runs", "pipeline_stage_runs", "canonical_run_heads", "scheduler_execution_tickets_v1",
        )
        _truncate_both(
            self.scons["learning"], self.pg_conn, "learning",
            "selection_reference_snapshots_v1", "strategy_decision_log", "strategy_spec_registry",
        )
        # Seed canonical universe across learning + ops
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "canonical_run_heads",
            ("logical_run_key", "run_id", "promoted_at", "updated_at"),
            [("screener:2026-12-26:TW:production:market_screener", "prod-sl-1", "2026-12-26 00:00:00", "2026-12-26 00:00:00")],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "selection_reference_snapshots_v1",
            ("signal_date", "symbol", "producer_run_id", "stock_id", "hard_gate_passed", "hard_gate_reason",
             "feature_available", "strategy_labeled", "strategy_selected", "selection_stage",
             "strategy_matrix_status", "strategy_registry_checksum",
             "feature_contract_version", "reference_source", "created_at"),
            [
                ("2026-12-26", "2330", "prod-sl-1", 2330, 1, "passed", 1, 1, 1, "final", "ready", "chk1", "ref-v1", "native", "2026-12-26 00:00:00"),
                ("2026-12-26", "2317", "prod-sl-1", 2317, 1, "passed", 1, 1, 1, "final", "ready", "chk1", "ref-v1", "native", "2026-12-26 00:00:00"),
            ],
        )
        # multi_domain read (learning SQLite has ops_attached!)
        self._run_catalog_case("multi_domain:read:f0a08ac84d506c74", ("2026-12-26",), exec_domain="learning")
        # Extra explicit-producerRunId branch
        self._run_catalog_case(EXTRA_STRATEGY_LEARNING_KEY, ("prod-sl-1", "2026-12-26", "prod-sl-1"), exec_domain="learning")

        # Seed strategy_decision_log + strategy_spec_registry
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "strategy_spec_registry",
            ("strategy_id", "version", "name", "status", "owner", "alpha_bucket", "family_id", "variant_id",
             "owner_type", "promotion_status", "supported_regimes_json", "thesis", "thresholds_json",
             "candidate_policy_json", "risk_notes_json", "source_refs_json", "created_by", "created_at", "updated_at"),
            [
                ("st-1", "v1", "S1", "active", "o", "a", "f", "v", "sys", "prod", "[]", "t", "{}", "{}", "[]", "[]", "sys", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
                ("st-ret", "v1", "SR", "retired", "o", "a", "f", "v", "sys", "retired", "[]", "t", "{}", "{}", "[]", "[]", "sys", "2026-12-26 00:00:00", "2026-12-26 00:00:00"),
            ],
        )
        _seed_both(
            self.scons["learning"], self.pg_conn, "learning", "strategy_decision_log",
            ("decision_id", "date", "symbol", "strategy_id", "strategy_version", "strategy_status",
             "alpha_bucket", "matched", "reason_code", "created_at"),
            [
                ("d1", "2026-12-26", "2330", "st-1", "v1", "active", "a", 1, "matched", "2026-12-26 01:00:00"),
                ("d2", "2026-12-26", "2317", "st-1", "v1", "active", "a", 1, "matched", "2026-12-26 01:00:00"),
                ("d3", "2026-12-26", "2330", "st-ret", "v1", "retired", "a", 1, "matched", "2026-12-26 01:00:00"),
            ],
        )
        self._run_catalog_case("learning:read:e962523d27ef6a80", ("2026-12-26",))

        # initializeStrategyLearningRun: insert new + conflict same producer (MAX intent) + conflict new producer (reset)
        self._run_catalog_case(
            "ops:write:81a2846c38eb89fd",
            ("2026-12-26", "run-sl-1", "prod-sl-1", 2, 1, 2, 0),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("created_at", "updated_at"),
            label="sl.init:insert",
        )
        self._run_catalog_case(
            "ops:write:81a2846c38eb89fd",
            ("2026-12-26", "run-sl-ignored", "prod-sl-1", 2, 1, 2, 1),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("created_at", "updated_at"),
            label="sl.init:conflict_same_producer_elevates_intent",
        )
        self._run_catalog_case(
            "ops:write:81a2846c38eb89fd",
            ("2026-12-26", "run-sl-2", "prod-sl-2", 2, 1, 2, 1),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("created_at", "updated_at"),
            label="sl.init:conflict_new_producer_resets",
        )
        self._run_catalog_case("ops:read:b035d160967d57a7", ("2026-12-26",))

        # claim -> heartbeat -> releaseForRetry -> claim -> checkpoint -> claim -> complete -> defer -> claim -> complete -> policyClosure
        self._run_catalog_case(
            "ops:write:6904585200be0de0",
            ("lease-1", "+900 seconds", "2026-12-26", "run-sl-2", "", "lease-1"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:393dabcdf874e74d",
            ("+900 seconds", "2026-12-26", "run-sl-2", "lease-1"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:19f7164a93bd7354",
            ("transient_d1", "2026-12-26", "run-sl-2", "lease-1"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        # Re-claim & checkpoint
        self._run_catalog_case(
            "ops:write:6904585200be0de0",
            ("lease-2", "+900 seconds", "2026-12-26", "run-sl-2", "", "lease-2"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
            label="sl.claim:after_retry",
        )
        self._run_catalog_case(
            "ops:write:34c80c76660ab5fc",
            ("2330", 2, 2, "2026-12-26", "run-sl-2", "lease-2", ""),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        # Claim at cursor '2330' -> complete -> defer -> adopt authority!
        self._run_catalog_case(
            "ops:write:6904585200be0de0",
            ("lease-3", "+900 seconds", "2026-12-26", "run-sl-2", "2330", "lease-3"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
            label="sl.claim:cursor_2330",
        )
        self._run_catalog_case(
            "ops:write:5ae5ce84709e213b",
            (2, 2, "+900 seconds", "2026-12-26", "run-sl-2", "lease-3"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:40a3e80fdbf8456e",
            ("strategy_learning_finalize_authority_lost:old", "strategy_learning_finalize_authority_lost:old",
             "2026-12-26", "run-sl-2", "lease-3"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )

        # Seed pipeline_stage_runs & evening-chain root ticket for authority/finalize/close tests
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "lease_owner", "completed_at", "updated_at"),
            [
                ("2026-12-26", "post_verify_chain", "run-sl-3", "waiting", None, None, "2026-12-26 02:00:00"),
                ("2026-12-26", "pipeline_execution", "run-sl-3", "success", None, "2026-12-26 01:00:00", "2026-12-26 01:00:00"),
            ],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
             "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum",
             "metadata_json", "accepted_at", "expires_at", "created_at", "updated_at"),
            [("tk-ec-root", "dk-ec-1", "tk-ec-root", "evening-chain", "evening_chain", "2026-12-26",
              "run-sl-3", "att-1", "physical_root", "triggered", "durable_pipeline_stage", "f" * 64,
              "{}", "2026-12-26 00:00:00", "2026-12-27 00:00:00", "2026-12-26 00:00:00", "2026-12-26 00:00:00")],
        )
        self._run_catalog_case("ops:read:a552ea9995be3f1f", ("2026-12-26", "run-sl-3"))
        # adoptStrategyLearningPostVerifyAuthority (run-sl-2 -> run-sl-3)
        self._run_catalog_case(
            "ops:write:7d39022c0aa7e3c6",
            ("run-sl-3", "2026-12-26", "run-sl-3", "run-sl-3"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        # Claim as run-sl-3 -> recordPolicyClosure -> markFinalized -> expire lease -> reclaim -> release -> closePostVerifyStage
        self._run_catalog_case(
            "ops:write:6904585200be0de0",
            ("lease-4", "+900 seconds", "2026-12-26", "run-sl-3", "2330", "lease-4"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
            label="sl.claim:run_sl_3",
        )
        self._run_catalog_case(
            "ops:write:070498e61eff35d3",
            ("materialized", "policy_ok", "2026-12-26", "run-sl-3", "lease-4", "materialized"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("policy_closure_completed_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:c03537e84af6e1ec",
            ("2026-12-26", "run-sl-3", "lease-4"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("completed_at", "updated_at"),
        )
        # Expire finalized lease in both DBs so reclaimStrategyLearningFinalizedLease matches
        self.scons["ops"].execute("UPDATE strategy_learning_runs SET lease_expires_at='2020-01-01 00:00:00' WHERE business_date='2026-12-26'")
        self.scons["ops"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.strategy_learning_runs SET lease_expires_at='2020-01-01 00:00:00' WHERE business_date='2026-12-26'")
        self.pg_conn.commit()
        self._run_catalog_case(
            "ops:write:c28472db191701fb",
            ("+900 seconds", "2026-12-26", "run-sl-3", "lease-4"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("lease_expires_at", "updated_at"),
        )
        self._run_catalog_case(
            "ops:write:f7ee92fbb4501956",
            ("2026-12-26", "run-sl-3", "lease-4"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        # closePostVerifyStageSuccess + checkPostVerifyStageAlreadyClosed
        self._run_catalog_case(
            "ops:write:2fefde628605a924",
            ("2026-12-26", "run-sl-3"),
            verify_table="pipeline_stage_runs",
            verify_order_by="business_date, stage",
            clock_columns=("completed_at", "updated_at"),
        )
        self._run_catalog_case("ops:read:df1067b508f9763b", ("2026-12-26", "run-sl-3"))

        # Fail + propagateTerminalFailure + failureAfterWaiting reads + resumeRepaired (2-stmt batch) on 2026-12-27
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "strategy_learning_runs",
            ("business_date", "canonical_run_id", "producer_run_id", "status", "lease_owner", "lease_expires_at",
             "expected_candidates", "strategy_count", "expected_decision_rows", "updated_at"),
            [("2026-12-27", "run-err-1", "prod-err-1", "running", "lease-err", "2099-01-01 00:00:00", 5, 2, 10, "2026-12-27 01:00:00")],
        )
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "lease_owner", "updated_at"),
            [
                ("2026-12-27", "post_verify_chain", "run-err-1", "waiting", None, "2026-12-27 01:00:00"),
                ("2026-12-27", "pipeline_execution", "run-err-1", "success", None, "2026-12-27 00:30:00"),
            ],
        )
        self._run_catalog_case(
            "ops:write:80259403e3d5a6a4",
            ("strategy_learning_production_authority_denied:test", "strategy_learning_production_authority_denied:test",
             "2026-12-27", "run-err-1", "lease-err"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case("ops:read:1f7277cef402583f", ("2026-12-27",))
        self._run_catalog_case(
            "ops:write:f1714bdf0ba51206",
            ("2026-12-27", "2026-12-27", "run-err-1"),
            verify_table="pipeline_stage_runs",
            verify_order_by="business_date, stage",
            clock_columns=("completed_at", "updated_at"),
        )
        self._run_catalog_case("ops:read:b25caac1a20652c1", ("2026-12-27", "run-err-1"))
        # resumeRepairedStrategyLearningRun (stmt 1 + stmt 2, including NULL COALESCE params!)
        self._run_catalog_case(
            "ops:write:1951db278888c7b0",
            ("explicit_repair_resume:r1", None, None, None, "2026-12-27", "run-err-1", "prod-err-1"),
            verify_table="strategy_learning_runs",
            verify_order_by="business_date",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "ops:write:2e632a41793bb8fb",
            ("2026-12-27", "run-err-1", "explicit_repair_resume:r1"),
            verify_table="pipeline_stage_runs",
            verify_order_by="business_date, stage",
            clock_columns=("updated_at",),
        )

    # ── 25. monitoring/chainSubStages.ts (1) ─────────────────────────────────
    def test_25_monitoring_chain_sub_stages(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "last_error", "updated_at"),
            [
                ("2026-12-26", "finlab_progress", "run-cs-1", "success", '{"phases":[]}', None, "2026-12-26 01:00:00"),
                ("2026-12-25", "pipeline_execution", "run-cs-0", "waiting", None, "awaiting_premarket", "2026-12-25 23:00:00"),
            ],
        )
        self._run_catalog_case("ops:read:9739b73c349ad3db", ("2026-12-26", "2026-12-25"), ordered=False)

    # ── 26. monitoring/schedulerTickets.ts (4 keys -> 7 cases) ───────────────
    def test_26_monitoring_scheduler_tickets(self) -> None:
        _truncate_both(self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1")
        _seed_both(
            self.scons["ops"], self.pg_conn, "ops", "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date",
             "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum",
             "last_summary", "last_error", "metadata_json", "accepted_at", "expires_at", "created_at", "updated_at"),
            [
                ("tk-m-1", "dk-m1", "tk-m-1", "evening-chain", "evening_chain", "2026-12-26",
                 "r1", "a1", "physical_root", "error", "durable_queue", "a" * 64,
                 "summary ok", "D1 DB is overloaded on read", "{}", "2026-12-26 01:00:00", "2026-12-27 01:00:00",
                 "2026-12-26 01:00:00", "2026-12-26 02:00:00"),
                ("tk-m-2", "dk-m2", "tk-m-2", "evening-chain", "evening_chain", "2026-12-26",
                 "r2", "a2", "physical_root", "blocked", "durable_queue", "b" * 64,
                 "Requests queued for too long", "", "{}", "2026-12-26 01:00:00", "2026-12-27 01:00:00",
                 "2026-12-26 01:00:00", "2026-12-26 03:00:00"),
                ("tk-m-3", "dk-m3", "tk-m-3", "kv-config-drift", "kv_config_drift", "2026-12-26",
                 "r3", "a3", "physical_root", "success", "durable_queue", "c" * 64,
                 "kv_config_drift trading:config=match:0123456789ab", None, "{}",
                 "2026-12-26 01:00:00", "2026-12-27 01:00:00", "2026-12-26 01:00:00", "2026-12-26 04:00:00"),
                ("tk-m-4", "dk-m4", "tk-m-4", "other-job", "other", "2026-12-25",
                 "r4", "a4", "physical_root", "error", "durable_queue", "d" * 64,
                 "regular failure", "some other error", "{}", "2026-12-25 01:00:00", "2026-12-26 01:00:00",
                 "2026-12-25 01:00:00", "2026-12-26 01:30:00"),
            ],
        )
        self._run_catalog_case("ops:read:ceb85f033c2d2d38::statuses1", ("error", "2026-12-25"), ordered=False)
        self._run_catalog_case(
            "ops:read:ceb85f033c2d2d38::statuses6",
            ("error", "blocked", "running", "accepted", "queued", "triggered", "2026-12-25"),
            ordered=False,
        )
        self._run_catalog_case("ops:read:c429b7409e33a035", ("evening-chain", "2026-12-26"))
        self._run_catalog_case("ops:read:045d86239a234d3b", ("kv-config-drift", "2026-12-20"), ordered=False)

        markers = ("D1 DB is overloaded", "Requests queued for too long")
        self._run_catalog_case(
            "ops:read:cf1c9c723e6939b5::dates1",
            (*markers, *markers, "2026-12-26", "2026-12-26 00:00:00"),
            ordered=False,
        )
        self._run_catalog_case(
            "ops:read:cf1c9c723e6939b5::dates2",
            (*markers, *markers, "2026-12-25", "2026-12-26", "2026-12-26 00:00:00"),
            ordered=False,
        )
        eleven_dates = tuple(f"2026-12-{d:02d}" for d in range(19, 30))
        self._run_catalog_case(
            "ops:read:cf1c9c723e6939b5::dates11",
            (*markers, *markers, *eleven_dates, "2026-12-26 00:00:00"),
            ordered=False,
        )

    # ══════════════════════════════════════════════════════════════════════════
    # MANDATORY 2-CONNECTION PG 16.16 CONCURRENCY RACE TESTS & MUTATION PROOFS
    # (SPEC concurrency rules #1–#6 for ALL 5 advisory lock groups!)
    # ══════════════════════════════════════════════════════════════════════════

    def test_27_race_workers_ai_debate_budget_2conn_and_mutation_proof(self) -> None:
        """Lock Group 1: Two distinct request_ids racing on the same (account_id, utc_day)
        against STOP_NEURONS=8000 (1000 baseline + two 4500-neuron requests -> only 1 may win!).
        Tests A-before-B, B-before-A, simultaneous Barrier, lock_timeout, AND live mutation proof
        that removing the advisory lock causes double-admission (breaching 8,000 cap -> RED!)."""
        import psycopg  # type: ignore[import-not-found]

        _, lock_to_sql, lock_adv_sql = LOCKS["workers_ai_debate_budget"]
        reserve_pg = CATALOG["ops:write:420b8be28f54d955"].pg_sql

        def reset_day() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.workers_ai_debate_calls_v2")
                cur.execute("DELETE FROM ops.workers_ai_debate_days_v2")
                cur.execute(
                    "INSERT INTO ops.workers_ai_debate_days_v2 "
                    "(account_id, utc_day, observed_neurons, baseline_neurons, legacy_hold, updated_at) "
                    "VALUES ('acct-race', '2026-12-26', 1000.0, 1000.0, 0, '2026-12-26T00:00:00Z')"
                )
            self.pg_conn.commit()

        def run_race(use_lock: bool, order: str) -> tuple[int, int]:
            reset_day()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                results: dict[str, int] = {}
                if order == "barrier":
                    bar = threading.Barrier(2)

                    def worker(name: str, conn: Any, req_id: str) -> None:
                        with psycopg.RawCursor(conn) as cur:
                            if use_lock:
                                cur.execute(lock_to_sql)
                                bar.wait(timeout=5.0)
                                cur.execute(lock_adv_sql, ("acct-race", "2026-12-26"))
                            else:
                                bar.wait(timeout=5.0)
                            cur.execute(reserve_pg, (req_id, 4500, "2026-12-26T01:00:00Z", "acct-race", "2026-12-26", 4500, 8000))
                            rows = cur.fetchall()
                            if not use_lock:
                                bar.wait(timeout=5.0)
                            conn.commit()
                            results[name] = len(rows)

                    t1 = threading.Thread(target=worker, args=("A", c1, "req-race-A"))
                    t2 = threading.Thread(target=worker, args=("B", c2, "req-race-B"))
                    t1.start(); t2.start()
                    t1.join(timeout=10.0); t2.join(timeout=10.0)
                    return results["A"], results["B"]

                first_c, second_c = (c1, c2) if order == "A_first" else (c2, c1)
                first_id, second_id = ("req-race-A", "req-race-B") if order == "A_first" else ("req-race-B", "req-race-A")
                started = threading.Event()
                sec_res: list[int] = []

                with psycopg.RawCursor(first_c) as cur1:
                    if use_lock:
                        cur1.execute(lock_to_sql)
                        cur1.execute(lock_adv_sql, ("acct-race", "2026-12-26"))
                    cur1.execute(reserve_pg, (first_id, 4500, "2026-12-26T01:00:00Z", "acct-race", "2026-12-26", 4500, 8000))
                    r1 = len(cur1.fetchall())

                def run_second() -> None:
                    with psycopg.RawCursor(second_c) as cur2:
                        if use_lock:
                            cur2.execute(lock_to_sql)
                            started.set()
                            cur2.execute(lock_adv_sql, ("acct-race", "2026-12-26"))
                        else:
                            started.set()
                        cur2.execute(reserve_pg, (second_id, 4500, "2026-12-26T01:00:00Z", "acct-race", "2026-12-26", 4500, 8000))
                        sec_res.append(len(cur2.fetchall()))
                    second_c.commit()

                t = threading.Thread(target=run_second)
                t.start()
                started.wait(timeout=5.0)
                time.sleep(0.08)
                first_c.commit()
                t.join(timeout=10.0)
                return r1, sec_res[0]
            finally:
                c1.close()
                c2.close()

        # WITH lock: all 3 orderings admit EXACTLY 1 request (never > 1!)
        for order in ("A_first", "B_first", "barrier"):
            r1, r2 = run_race(use_lock=True, order=order)
            self.assertEqual(r1 + r2, 1, f"With advisory lock ({order}), expected exactly 1 admission, got {r1}+{r2}")

        # LIVE MUTATION PROOF: WITHOUT lock, PG READ COMMITTED admits BOTH distinct request_ids (breaching STOP_NEURONS!)
        u1, u2 = run_race(use_lock=False, order="A_first")
        self.assertEqual(u1 + u2, 2, f"Mutation proof failed: expected unlocked PG READ COMMITTED double-admission=2, got {u1}+{u2}")

        # Lock timeout proof (SPEC #4)
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_to_sql)
                cur1.execute(lock_adv_sql, ("acct-race", "2026-12-26"))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                with psycopg.RawCursor(c2) as cur2:
                    cur2.execute("SET LOCAL lock_timeout = '150ms'")
                    cur2.execute(lock_adv_sql, ("acct-race", "2026-12-26"))
            c2.rollback()
            c1.rollback()
        finally:
            c1.close()
            c2.close()

    def test_28_race_allocator_hard_ref_count_2conn_and_mutation_proof(self) -> None:
        """Lock Group 2: Two distinct owners releasing hard refs on the same artifact_id
        across 2 connections. Verifies A-before-B, B-before-A, Barrier, AND live mutation
        proof that without the advisory lock, recomputed hard_ref_count can commit stale."""
        import psycopg  # type: ignore[import-not-found]

        _, lock_to_sql, lock_adv_sql = LOCKS["allocator_ev_feature_archive"]
        rel_pg = CATALOG["ops:write:3b0a008868017931"].pg_sql
        rec_pg = CATALOG["ops:write:c2fcd45071c0287d"].pg_sql
        art_id = "artifact:allocator_ev_feature_forecast:2026-12-26:race:1"

        def reset_refs() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.artifact_hard_references WHERE artifact_id = %s", (art_id,))
                cur.execute("DELETE FROM ops.run_artifacts WHERE artifact_id = %s", (art_id,))
                cur.execute(
                    "INSERT INTO ops.run_artifacts "
                    "(artifact_id, retention_class, status, domain, business_date, producer_run_id, "
                    " r2_key, checksum, schema_version, row_count, byte_size, created_at, hard_ref_count, metadata_json, updated_at) "
                    "VALUES (%s, 'ten_year_cold_archive', 'ready', 'allocator_ev_feature_forecast', '2026-12-26', 'run-A', "
                    " 'r2/race', %s, 'allocator-forecast-archive-v1', 1, 100, '2026-12-26 00:00:00', 2, '{}', '2026-12-26 00:00:00')",
                    (art_id, "b" * 64),
                )
                cur.execute(
                    "INSERT INTO ops.artifact_hard_references "
                    "(reference_id, artifact_id, owner_type, owner_id, active, created_at, updated_at) VALUES "
                    "('ref-race-A', %s, 'allocator_ev_forecast_run', 'run-A', 1, '2026-12-26 00:00:00', '2026-12-26 00:00:00'), "
                    "('ref-race-B', %s, 'allocator_ev_forecast_run', 'run-B', 1, '2026-12-26 00:00:00', '2026-12-26 00:00:00')",
                    (art_id, art_id),
                )
            self.pg_conn.commit()

        # WITH lock: both orderings + barrier always leave hard_ref_count == 0 (exact active count)
        for order in ("A_first", "B_first", "barrier"):
            reset_refs()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                bar = threading.Barrier(2)

                def release_owner(conn: Any, owner_id: str, delay: float) -> None:
                    if delay:
                        time.sleep(delay)
                    with psycopg.RawCursor(conn) as cur:
                        cur.execute(lock_to_sql)
                        if order == "barrier":
                            bar.wait(timeout=5.0)
                        cur.execute(lock_adv_sql, (art_id,))
                        cur.execute(rel_pg, ("allocator_ev_forecast_run", owner_id, art_id))
                        cur.execute(rec_pg, (art_id,))
                    conn.commit()

                d1, d2 = (0.0, 0.04) if order == "A_first" else (0.04, 0.0) if order == "B_first" else (0.0, 0.0)
                t1 = threading.Thread(target=release_owner, args=(c1, "run-A", d1))
                t2 = threading.Thread(target=release_owner, args=(c2, "run-B", d2))
                t1.start(); t2.start()
                t1.join(timeout=10.0); t2.join(timeout=10.0)
                with self.pg_conn.cursor() as cur:
                    cur.execute("SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = %s", (art_id,))
                    cnt = cur.fetchone()[0]
                self.pg_conn.commit()
                self.assertEqual(cnt, 0, f"With lock ({order}), expected hard_ref_count=0, got {cnt}")
            finally:
                c1.close(); c2.close()

        # LIVE MUTATION PROOF (CR r1 S1: 100% REAL production PG constants, ZERO hand-written SQL!):
        # WITHOUT advisory lock, Conn1 releases ref-A (uncommitted) while Conn2 releases ref-B (uncommitted).
        # Conn1 runs real `rec_pg` (sees ref-A=0, ref-B=1 -> sets hard_ref_count=1 and commits);
        # simultaneously Conn2 runs real `rec_pg` (started BEFORE Conn1 committed -> sees ref-A=1, ref-B=0 ->
        # PG READ COMMITTED scalar subquery retains statement snapshot after EPQ -> commits stale hard_ref_count=1
        # even though BOTH ref-A and ref-B are now active=0 -> actual active count is 0!).
        reset_refs()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            started_c2_rec = threading.Event()
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(rel_pg, ("allocator_ev_forecast_run", "run-A", art_id))
                cur1.execute(rec_pg, (art_id,))  # acquires row lock on run_artifacts, sets hard_ref_count=1
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(rel_pg, ("allocator_ev_forecast_run", "run-B", art_id))

            def finish_c2_recompute() -> None:
                with psycopg.RawCursor(c2) as cur2:
                    started_c2_rec.set()
                    # Starts while c1 is uncommitted: statement snapshot sees ref-A active=1, blocks on run_artifacts row lock,
                    # then EPQ writes hard_ref_count=1 using that snapshot even after c1 commits ref-A active=0!
                    cur2.execute(rec_pg, (art_id,))
                c2.commit()

            t2 = threading.Thread(target=finish_c2_recompute)
            t2.start()
            started_c2_rec.wait(timeout=5.0)
            time.sleep(0.08)
            c1.commit()
            t2.join(timeout=10.0)
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = %s", (art_id,))
                stored_cnt = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM ops.artifact_hard_references WHERE artifact_id = %s AND active = 1", (art_id,))
                actual_cnt = cur.fetchone()[0]
            self.pg_conn.commit()
            self.assertEqual((stored_cnt, actual_cnt), (1, 0), "Mutation proof: unlocked concurrent real rel_pg+rec_pg must drift hard_ref_count=1 vs actual=0")
        finally:
            c1.close(); c2.close()

    def test_29_race_data_domain_formal_cutover_2conn_and_mutation_proof(self) -> None:
        """Lock Group 3 (CR r1 S1): Two concurrent REAL `completeDataDomainFormalCutover`
        transactions (guard + markWriterEpochCutover + markDataDomainCutoverComplete) racing on
        the same domain across 2 connections (ZERO hand-written locked opponents!)."""
        import psycopg  # type: ignore[import-not-found]

        _, lock_to_sql, lock_adv_sql = LOCKS["data_domain_formal_cutover"]
        guard_pg = CATALOG["ops:read:8fcb8a57f4d7f886"].pg_sql
        epoch_pg = CATALOG["ops:write:cc3bce037afb255f"].pg_sql
        cut_pg = CATALOG["ops:write:60e02a5d244fd27e"].pg_sql

        def reset_cutover() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.data_domain_cutover_probe_receipts WHERE domain = 'ops'")
                cur.execute("DELETE FROM ops.data_domain_cutovers WHERE domain = 'ops'")
                cur.execute("DELETE FROM ops.data_domain_writer_epochs WHERE domain = 'ops'")
                cur.execute("INSERT INTO ops.data_domain_cutovers (domain, status, source_binding, parity_checked_at, updated_at) VALUES ('ops', 'write_cutover', 'DB', '2026-12-26T01:00:00Z', '2026-12-26 01:00:00')")
                cur.execute("INSERT INTO ops.data_domain_writer_epochs (domain, epoch, writer_state, updated_at) VALUES ('ops', 9, 'open', '2026-12-26 01:00:00')")
                cur.execute("INSERT INTO ops.data_domain_cutover_probe_receipts (receipt_id, domain, source_epoch, parity_checked_at, read_write_readback_passed, rollback_restore_passed, status, checked_at) VALUES ('p-race', 'ops', 9, '2026-12-26T01:00:00Z', 1, 1, 'passed', '2026-12-26 01:05:00')")
            self.pg_conn.commit()

        # WITH lock (A_first, B_first, barrier): BOTH connections execute REAL production PG
        # constants (`guard_pg` -> `epoch_pg` -> `cut_pg`). Exactly 1 passes the 3-table guard &
        # transitions; the 2nd MUST fail at `guard_pg` with InvalidTextRepresentation!
        for order in ("A_first", "B_first", "barrier"):
            reset_cutover()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                bar = threading.Barrier(2)
                outcomes: dict[str, str] = {}

                def run_formal_cutover(name: str, conn: Any, delay: float) -> None:
                    if delay:
                        time.sleep(delay)
                    try:
                        with psycopg.RawCursor(conn) as cur:
                            cur.execute(lock_to_sql)
                            if order == "barrier":
                                bar.wait(timeout=5.0)
                            cur.execute(lock_adv_sql, ("ops",))
                            cur.execute(guard_pg, ("ops", "write_cutover", "2026-12-26T01:00:00Z", "ops", 9, "ops", 9, "2026-12-26T01:00:00Z"))
                            cur.execute(epoch_pg, ("ops", 9))
                            cur.execute(cut_pg, ("ops", "write_cutover", "2026-12-26T01:00:00Z"))
                        conn.commit()
                        outcomes[name] = "committed"
                    except psycopg.errors.InvalidTextRepresentation:
                        conn.rollback()
                        outcomes[name] = "guard_rejected"

                d1, d2 = (0.0, 0.05) if order == "A_first" else (0.05, 0.0) if order == "B_first" else (0.0, 0.0)
                t1 = threading.Thread(target=run_formal_cutover, args=("A", c1, d1))
                t2 = threading.Thread(target=run_formal_cutover, args=("B", c2, d2))
                t1.start(); t2.start()
                t1.join(timeout=10.0); t2.join(timeout=10.0)
                self.assertEqual(
                    sorted(outcomes.values()),
                    ["committed", "guard_rejected"],
                    f"With lock ({order}), expected 1 committed + 1 guard_rejected, got {outcomes}",
                )
            finally:
                c1.close(); c2.close()

        # LIVE MUTATION PROOF: WITHOUT advisory lock, two concurrent REAL `guard_pg` calls both
        # pass BEFORE either transaction commits (0 guard rejections instead of 1 -> RED!).
        reset_cutover()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(guard_pg, ("ops", "write_cutover", "2026-12-26T01:00:00Z", "ops", 9, "ops", 9, "2026-12-26T01:00:00Z"))
                g1 = cur1.fetchone()[0]
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(guard_pg, ("ops", "write_cutover", "2026-12-26T01:00:00Z", "ops", 9, "ops", 9, "2026-12-26T01:00:00Z"))
                g2 = cur2.fetchone()[0]
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(epoch_pg, ("ops", 9))
                cur1.execute(cut_pg, ("ops", "write_cutover", "2026-12-26T01:00:00Z"))
            c1.commit()
            c2.rollback()
            self.assertEqual((g1, g2), ("{}", "{}"), "Mutation proof: unlocked concurrent callers BOTH pass 3-table guard")
        finally:
            c1.close(); c2.close()

        # Lock timeout proof (SPEC #4)
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_to_sql)
                cur1.execute(lock_adv_sql, ("ops",))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                with psycopg.RawCursor(c2) as cur2:
                    cur2.execute("SET LOCAL lock_timeout = '150ms'")
                    cur2.execute(lock_adv_sql, ("ops",))
            c2.rollback()
            c1.rollback()
        finally:
            c1.close(); c2.close()

    def test_30_race_premarket_readiness_settle_2conn_and_mutation_proof(self) -> None:
        """Lock Group 4 (CR r1 S1): Two concurrent REAL `settlePremarketReadinessTickets` calls
        racing on the same `business_date` across 2 connections (ZERO hand-written locked opponents!)."""
        import psycopg  # type: ignore[import-not-found]

        _, lock_to_sql, lock_adv_sql = LOCKS["premarket_readiness_settle"]
        settle_pg = CATALOG["ops:write:308e16b4dfb6130a"].pg_sql
        chk64 = "0123456789abcdef" * 4
        pub_cursor = json.dumps({"output": {"ready": 1, "pending_status": "ready"}, "input": {"signal_date": "2026-12-25", "l3_receipt": {"run_id": "l3-r", "checksum": chk64}}})
        alloc_cursor = json.dumps({"input": {"signal_date": "2026-12-25", "l3_receipt": {"run_id": "l3-r", "checksum": chk64}}})

        def reset_pm() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.pipeline_stage_runs WHERE business_date = '2026-12-28'")
                cur.execute("DELETE FROM ops.scheduler_execution_tickets_v1 WHERE business_date = '2026-12-28'")
                cur.execute(
                    "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, updated_at) VALUES "
                    "('2026-12-28', 'premarket_v3:allocate', '2026-12-28:premarket-v3', 'success', %s, '2026-12-28 00:30:00'), "
                    "('2026-12-28', 'premarket_v3:publish:0', '2026-12-28:premarket-v3', 'success', %s, '2026-12-28 00:31:00'), "
                    "('2026-12-28', 'premarket_v3:market-health', '2026-12-28:premarket-v3', 'success', '{}', '2026-12-28 00:32:00')",
                    (alloc_cursor, pub_cursor),
                )
                cur.execute(
                    "INSERT INTO ops.scheduler_execution_tickets_v1 "
                    "(ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id, "
                    " ticket_kind, status, status_authority, payload_checksum, last_summary, metadata_json, accepted_at, expires_at, created_at, updated_at) VALUES "
                    "('tk-pm-race', 'dk-pm-race', 'tk-pm-race', 'pre-market-warmup', 'pre-market-warmup', '2026-12-28', "
                    " 'r-pm', 'a1', 'physical_root', 'triggered', 'scheduler_http', %s, "
                    " 'status=pending premarket_event_chain dispatched', '{}', '2026-12-28 00:25:00', '2026-12-29 00:25:00', '2026-12-28 00:25:00', '2026-12-28 00:31:30')",
                    ("e" * 64,),
                )
            self.pg_conn.commit()

        # WITH lock (A_first, B_first, barrier): two concurrent REAL `settlePremarketReadinessTickets`
        # calls serialize cleanly on `ops:premarket_readiness_settle:<date>`; exactly 1 updates the row!
        for order in ("A_first", "B_first", "barrier"):
            reset_pm()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                bar = threading.Barrier(2)
                counts: dict[str, int] = {}

                def run_settle(name: str, conn: Any, delay: float) -> None:
                    if delay:
                        time.sleep(delay)
                    with psycopg.RawCursor(conn) as cur:
                        cur.execute(lock_to_sql)
                        if order == "barrier":
                            bar.wait(timeout=5.0)
                        cur.execute(lock_adv_sql, ("2026-12-28",))
                        cur.execute(settle_pg, ("2026-12-28:premarket-v3", "2026-12-28", "2026-12-28:premarket-v3"))
                        counts[name] = cur.rowcount
                    conn.commit()

                d1, d2 = (0.0, 0.05) if order == "A_first" else (0.05, 0.0) if order == "B_first" else (0.0, 0.0)
                t1 = threading.Thread(target=run_settle, args=("A", c1, d1))
                t2 = threading.Thread(target=run_settle, args=("B", c2, d2))
                t1.start(); t2.start()
                t1.join(timeout=10.0); t2.join(timeout=10.0)
                self.assertEqual(sorted(counts.values()), [0, 1], f"With lock ({order}), expected [0, 1] rowcounts, got {counts}")
                with self.pg_conn.cursor() as cur:
                    cur.execute("SELECT status FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id = 'tk-pm-race'")
                    self.assertEqual(cur.fetchone()[0], "success")
                self.pg_conn.commit()
            finally:
                c1.close(); c2.close()

        # LOCK SERIALIZATION + MUTATION PROOF:
        # While Conn1 holds `ops:premarket_readiness_settle:2026-12-28`, a locked Conn2 calling
        # `settlePremarketReadinessTickets` MUST block and raise LockNotAvailable (`lock_timeout='150ms'`).
        # Mutating Conn2 by DROPPING the advisory lock lets Conn2 bypass serialization completely and
        # immediately settle the ticket while Conn1 still holds the lock -> RED!
        reset_pm()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_to_sql)
                cur1.execute(lock_adv_sql, ("2026-12-28",))
            # Locked Conn2 blocks on advisory lock -> LockNotAvailable
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                with psycopg.RawCursor(c2) as cur2:
                    cur2.execute("SET LOCAL lock_timeout = '150ms'")
                    cur2.execute(lock_adv_sql, ("2026-12-28",))
                    cur2.execute(settle_pg, ("2026-12-28:premarket-v3", "2026-12-28", "2026-12-28:premarket-v3"))
            c2.rollback()
            # Mutation proof: dropping advisory lock on Conn2 bypasses Conn1's lock & commits immediately!
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute("SET LOCAL lock_timeout = '150ms'")
                cur2.execute(settle_pg, ("2026-12-28:premarket-v3", "2026-12-28", "2026-12-28:premarket-v3"))
                unlocked_rows = cur2.rowcount
            c2.commit()
            c1.rollback()
            self.assertEqual(unlocked_rows, 1, "Mutation proof: dropping advisory lock bypasses Conn1 serialization")
        finally:
            c1.close(); c2.close()

    def test_31_race_strategy_learning_stage_2conn_and_mutation_proof(self) -> None:
        """Lock Group 5 (CR r1 S1): Cross-table race across `strategy_learning_runs` &
        `pipeline_stage_runs` on the SAME `business_date` using 100% REAL production PG constants
        (ZERO hand-written opponents!):
          - `resumeRepairedStrategyLearningRun` (2-stmt) vs `propagateTerminalFailure`
            (BOTH orderings `resume_first` / `propagate_first` + `barrier` + live unlocked
            mutation proof reproducing `(queued, error)` split-brain!)
          - Lock timeout proof (`LockNotAvailable`)."""
        import psycopg  # type: ignore[import-not-found]

        _, lock_to_sql, lock_adv_sql = LOCKS["strategy_learning_stage"]
        prop_pg = CATALOG["ops:write:f1714bdf0ba51206"].pg_sql
        res1_pg = CATALOG["ops:write:1951db278888c7b0"].pg_sql
        res2_pg = CATALOG["ops:write:2e632a41793bb8fb"].pg_sql

        def reset_resume_vs_prop() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.strategy_learning_runs WHERE business_date = '2026-12-29'")
                cur.execute("DELETE FROM ops.pipeline_stage_runs WHERE business_date = '2026-12-29'")
                cur.execute(
                    "INSERT INTO ops.strategy_learning_runs "
                    "(business_date, canonical_run_id, producer_run_id, status, last_error, lease_owner, lease_expires_at, updated_at) VALUES "
                    "('2026-12-29', 'run-r2', 'prod-r2', 'error', 'boom', NULL, NULL, '2026-12-29 01:00:00')"
                )
                cur.execute(
                    "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, lease_owner, updated_at) VALUES "
                    "('2026-12-29', 'post_verify_chain', 'run-r2', 'waiting', NULL, '2026-12-29 01:00:00'), "
                    "('2026-12-29', 'pipeline_execution', 'run-r2', 'success', NULL, '2026-12-29 00:30:00')"
                )
            self.pg_conn.commit()

        # WITH lock (resume_first, propagate_first, barrier): BOTH real production writers serialize cleanly
        for order in ("resume_first", "propagate_first", "barrier"):
            reset_resume_vs_prop()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                if order == "barrier":
                    bar = threading.Barrier(2)

                    def w_res() -> None:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(lock_to_sql)
                            bar.wait(timeout=5.0)
                            cur.execute(lock_adv_sql, ("2026-12-29",))
                            cur.execute(res1_pg, ("explicit_repair_resume:bar", None, None, None, "2026-12-29", "run-r2", "prod-r2"))
                            cur.execute(res2_pg, ("2026-12-29", "run-r2", "explicit_repair_resume:bar"))
                        c1.commit()

                    def w_prop() -> None:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(lock_to_sql)
                            bar.wait(timeout=5.0)
                            cur.execute(lock_adv_sql, ("2026-12-29",))
                            cur.execute(prop_pg, ("2026-12-29", "2026-12-29", "run-r2"))
                        c2.commit()

                    t1 = threading.Thread(target=w_res)
                    t2 = threading.Thread(target=w_prop)
                    t1.start(); t2.start(); t1.join(timeout=10.0); t2.join(timeout=10.0)
                else:
                    started = threading.Event()
                    if order == "resume_first":
                        with psycopg.RawCursor(c1) as cur1:
                            cur1.execute(lock_to_sql)
                            cur1.execute(lock_adv_sql, ("2026-12-29",))
                            cur1.execute(res1_pg, ("explicit_repair_resume:x", None, None, None, "2026-12-29", "run-r2", "prod-r2"))
                            cur1.execute(res2_pg, ("2026-12-29", "run-r2", "explicit_repair_resume:x"))

                        def run_prop() -> None:
                            with psycopg.RawCursor(c2) as cur2:
                                cur2.execute(lock_to_sql)
                                started.set()
                                cur2.execute(lock_adv_sql, ("2026-12-29",))
                                cur2.execute(prop_pg, ("2026-12-29", "2026-12-29", "run-r2"))
                            c2.commit()

                        t = threading.Thread(target=run_prop)
                        t.start(); started.wait(timeout=5.0); time.sleep(0.08); c1.commit(); t.join(timeout=10.0)
                    else:
                        with psycopg.RawCursor(c1) as cur1:
                            cur1.execute(lock_to_sql)
                            cur1.execute(lock_adv_sql, ("2026-12-29",))
                            cur1.execute(prop_pg, ("2026-12-29", "2026-12-29", "run-r2"))

                        def run_res() -> None:
                            with psycopg.RawCursor(c2) as cur2:
                                cur2.execute(lock_to_sql)
                                started.set()
                                cur2.execute(lock_adv_sql, ("2026-12-29",))
                                cur2.execute(res1_pg, ("explicit_repair_resume:y", None, None, None, "2026-12-29", "run-r2", "prod-r2"))
                                cur2.execute(res2_pg, ("2026-12-29", "run-r2", "explicit_repair_resume:y"))
                            c2.commit()

                        t = threading.Thread(target=run_res)
                        t.start(); started.wait(timeout=5.0); time.sleep(0.08); c1.commit(); t.join(timeout=10.0)

                with self.pg_conn.cursor() as cur:
                    cur.execute("SELECT status FROM ops.strategy_learning_runs WHERE business_date = '2026-12-29'")
                    sl_st = cur.fetchone()[0]
                    cur.execute("SELECT status FROM ops.pipeline_stage_runs WHERE business_date = '2026-12-29' AND stage = 'post_verify_chain'")
                    pv_st = cur.fetchone()[0]
                self.pg_conn.commit()
                # All orderings must land in a consistent pair (queued, waiting) — NEVER (queued, error)!
                self.assertEqual((sl_st, pv_st), ("queued", "waiting"), f"Split-brain detected under {order}: {(sl_st, pv_st)}")
            finally:
                c1.close(); c2.close()

        # LIVE MUTATION PROOF: WITHOUT advisory lock, Conn1 runs real `res1_pg` (learning='queued',
        # uncommitted) while Conn2 runs real `prop_pg` (sees stale learning='error' under PG READ
        # COMMITTED -> marks post_verify_chain='error'!). Both commit -> SPLIT-BRAIN `(queued, error)`!
        reset_resume_vs_prop()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(res1_pg, ("explicit_repair_resume:race", None, None, None, "2026-12-29", "run-r2", "prod-r2"))
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(prop_pg, ("2026-12-29", "2026-12-29", "run-r2"))
                prop_rows = cur2.fetchall()
            c1.commit()
            c2.commit()
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT status FROM ops.strategy_learning_runs WHERE business_date = '2026-12-29'")
                sl_st = cur.fetchone()[0]
                cur.execute("SELECT status FROM ops.pipeline_stage_runs WHERE business_date = '2026-12-29' AND stage = 'post_verify_chain'")
                pv_st = cur.fetchone()[0]
            self.pg_conn.commit()
            self.assertEqual(len(prop_rows), 1)
            self.assertEqual((sl_st, pv_st), ("queued", "error"), "Mutation proof: unlocked real res1_pg vs prop_pg causes (queued, error) split-brain!")
        finally:
            c1.close(); c2.close()

        # Lock timeout proof (SPEC #4)
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_to_sql)
                cur1.execute(lock_adv_sql, ("2026-12-29",))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                with psycopg.RawCursor(c2) as cur2:
                    cur2.execute("SET LOCAL lock_timeout = '150ms'")
                    cur2.execute(lock_adv_sql, ("2026-12-29",))
            c2.rollback()
            c1.rollback()
        finally:
            c1.close(); c2.close()

    def test_32_race_f2_reclaim_vs_pipeline_stage_lease_transition_2conn(self) -> None:
        """CR r1 F2 mandatory cross-PR 2-connection race test:
        Pits `strategyLearningRunState.ts` `reclaimStrategyLearningFinalizedLease` (`ops:write:c28472db191701fb`)
        against `pipelineStageLease.ts`'s REAL production PG constant `enqueueAuthorizedTransitionPostVerify`
        (`ops:write:ce5d773bd5ae4aee`, PR #904) sharing `ops:strategy_learning_stage:<business_date>`.

        Scenario (run-A finalized lease expired; run-B takes over `post_verify_chain`):
          1. Verifies lock constants in both files are byte-for-byte identical.
          2. BOTH locked (`reclaim_first`, `transition_first`, `barrier`): EXACTLY ONE wins (`1 + 0 = 1`),
             matching D1 serial execution — NEVER `stage='run-B'` + live `learning lease='run-A'`.
          3. Mutation proof A (drop `pipelineStageLease` lock, keep `strategyLearningRunState` lock):
             BOTH win (`1 + 1 = 2`) -> split-brain (`stage='run-B'` + live `learning lease='run-A'`) -> RED!
          4. Mutation proof B (drop `strategyLearningRunState` lock, keep `pipelineStageLease` lock):
             BOTH win (`1 + 1 = 2`) -> split-brain (`stage='run-B'` + live `learning lease='run-A'`) -> RED!"""
        import psycopg  # type: ignore[import-not-found]

        _, sl_lock_to, sl_lock_adv = LOCKS["strategy_learning_stage"]
        psl_lock_to, psl_lock_adv, transition_pg = _load_pipeline_stage_lease_f2_pg_sql()
        reclaim_pg = CATALOG["ops:write:c28472db191701fb"].pg_sql

        # 1. Exact lock parity across both production modules
        self.assertEqual(psl_lock_to, sl_lock_to)
        self.assertEqual(psl_lock_adv, sl_lock_adv)

        bdate = "2026-12-30"
        reclaim_params = ("+900 seconds", bdate, "run-A", "own-A")
        transition_params = (
            "run-B", bdate, "post_verify_chain",
            bdate, "verify_v2", "run-B",
            "success", "success",
            None, None,
            None, None,
            "run-B", "run-B", "run-B",
        )

        def reset_f2_state() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.strategy_learning_runs WHERE business_date = %s", (bdate,))
                cur.execute("DELETE FROM ops.pipeline_stage_runs WHERE business_date = %s", (bdate,))
                cur.execute(
                    "INSERT INTO ops.strategy_learning_runs "
                    "(business_date, canonical_run_id, producer_run_id, status, expected_candidates, processed_candidates, "
                    " strategy_count, expected_decision_rows, persisted_decision_rows, lease_owner, lease_expires_at, "
                    " production_authority_intent, policy_closure_status, completed_at, policy_closure_completed_at, updated_at) VALUES "
                    "(%s, 'run-A', 'prod-A', 'success', 2, 2, 1, 2, 2, 'own-A', '2020-01-01 00:00:00', "
                    " 1, 'materialized', '2026-12-30 01:00:00', '2026-12-30 01:00:00', '2026-12-30 01:00:00')",
                    (bdate,),
                )
                cur.execute(
                    "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status, lease_owner, updated_at) VALUES "
                    "(%s, 'post_verify_chain', 'run-A', 'waiting', NULL, '2026-12-30 01:00:00'), "
                    "(%s, 'verify_v2', 'run-B', 'success', NULL, '2026-12-30 01:05:00')",
                    (bdate, bdate),
                )
            self.pg_conn.commit()

        def read_f2_state() -> tuple[str, str, bool]:
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT canonical_run_id FROM ops.pipeline_stage_runs WHERE business_date = %s AND stage = 'post_verify_chain'",
                    (bdate,),
                )
                stage_run = cur.fetchone()[0]
                cur.execute(
                    "SELECT canonical_run_id, (lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')) "
                    "FROM ops.strategy_learning_runs WHERE business_date = %s",
                    (bdate,),
                )
                lr_run, lr_live = cur.fetchone()
            self.pg_conn.commit()
            return stage_run, lr_run, bool(lr_live)

        # 2. WITH BOTH LOCKS: reclaim_first, transition_first, and simultaneous barrier
        for order in ("reclaim_first", "transition_first", "barrier"):
            reset_f2_state()
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            try:
                counts: dict[str, int] = {}
                if order == "barrier":
                    bar = threading.Barrier(2)

                    def w_reclaim() -> None:
                        with psycopg.RawCursor(c1) as cur:
                            cur.execute(sl_lock_to)
                            bar.wait(timeout=5.0)
                            cur.execute(sl_lock_adv, (bdate,))
                            cur.execute(reclaim_pg, reclaim_params)
                            counts["reclaim"] = len(cur.fetchall())
                        c1.commit()

                    def w_transition() -> None:
                        with psycopg.RawCursor(c2) as cur:
                            cur.execute(psl_lock_to)
                            bar.wait(timeout=5.0)
                            cur.execute(psl_lock_adv, (bdate,))
                            cur.execute(transition_pg, transition_params)
                            counts["transition"] = len(cur.fetchall())
                        c2.commit()

                    t1 = threading.Thread(target=w_reclaim)
                    t2 = threading.Thread(target=w_transition)
                    t1.start(); t2.start(); t1.join(timeout=10.0); t2.join(timeout=10.0)
                elif order == "reclaim_first":
                    started = threading.Event()
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(sl_lock_to)
                        cur1.execute(sl_lock_adv, (bdate,))
                        cur1.execute(reclaim_pg, reclaim_params)
                        counts["reclaim"] = len(cur1.fetchall())

                    def w_transition2() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(psl_lock_to)
                            started.set()
                            cur2.execute(psl_lock_adv, (bdate,))
                            cur2.execute(transition_pg, transition_params)
                            counts["transition"] = len(cur2.fetchall())
                        c2.commit()

                    t = threading.Thread(target=w_transition2)
                    t.start(); started.wait(timeout=5.0); time.sleep(0.08); c1.commit(); t.join(timeout=10.0)
                    self.assertEqual((counts["reclaim"], counts["transition"]), (1, 0))
                else:
                    started = threading.Event()
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(psl_lock_to)
                        cur1.execute(psl_lock_adv, (bdate,))
                        cur1.execute(transition_pg, transition_params)
                        counts["transition"] = len(cur1.fetchall())

                    def w_reclaim2() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(sl_lock_to)
                            started.set()
                            cur2.execute(sl_lock_adv, (bdate,))
                            cur2.execute(reclaim_pg, reclaim_params)
                            counts["reclaim"] = len(cur2.fetchall())
                        c2.commit()

                    t = threading.Thread(target=w_reclaim2)
                    t.start(); started.wait(timeout=5.0); time.sleep(0.08); c1.commit(); t.join(timeout=10.0)
                    self.assertEqual((counts["reclaim"], counts["transition"]), (0, 1))

                self.assertEqual(counts["reclaim"] + counts["transition"], 1, f"Both locked ({order}) MUST serialize to 1 winner: {counts}")
                stage_run, lr_run, lr_live = read_f2_state()
                self.assertFalse(
                    stage_run == "run-B" and lr_run == "run-A" and lr_live,
                    f"Split-brain detected under {order}: stage={stage_run}, learning={lr_run}, live={lr_live}",
                )
            finally:
                c1.close(); c2.close()

        # 3. MUTATION PROOF A: Drop `pipelineStageLease`'s lock (only `strategyLearningRunState` locks)
        # -> BOTH succeed -> SPLIT-BRAIN (`stage='run-B'`, live `learning lease='run-A'`) -> RED!
        reset_f2_state()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(sl_lock_to)
                cur1.execute(sl_lock_adv, (bdate,))
                cur1.execute(reclaim_pg, reclaim_params)
                r_cnt = len(cur1.fetchall())
            with psycopg.RawCursor(c2) as cur2:
                # MUTATION: pipelineStageLease omits advisory lock!
                cur2.execute(transition_pg, transition_params)
                t_cnt = len(cur2.fetchall())
            c1.commit(); c2.commit()
            stage_run, lr_run, lr_live = read_f2_state()
            self.assertEqual((r_cnt, t_cnt), (1, 1), "Mutation A: dropping pipelineStageLease lock must allow double-win")
            self.assertEqual((stage_run, lr_run, lr_live), ("run-B", "run-A", True), "Mutation A must reproduce F2 split-brain")
        finally:
            c1.close(); c2.close()

        # 4. MUTATION PROOF B: Drop `strategyLearningRunState`'s lock (only `pipelineStageLease` locks)
        # -> BOTH succeed -> SPLIT-BRAIN (`stage='run-B'`, live `learning lease='run-A'`) -> RED!
        reset_f2_state()
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(psl_lock_to)
                cur1.execute(psl_lock_adv, (bdate,))
                cur1.execute(transition_pg, transition_params)
                t_cnt = len(cur1.fetchall())
            with psycopg.RawCursor(c2) as cur2:
                # MUTATION: strategyLearningRunState omits advisory lock!
                cur2.execute(reclaim_pg, reclaim_params)
                r_cnt = len(cur2.fetchall())
            c1.commit(); c2.commit()
            stage_run, lr_run, lr_live = read_f2_state()
            self.assertEqual((r_cnt, t_cnt), (1, 1), "Mutation B: dropping strategyLearningRunState lock must allow double-win")
            self.assertEqual((stage_run, lr_run, lr_live), ("run-B", "run-A", True), "Mutation B must reproduce F2 split-brain")
        finally:
            c1.close(); c2.close()

    # ── 99. Coverage & SHA-256 Lockfile Ratchet ──────────────────────────────
    def test_99_100_percent_cases_executed_and_sha_lockfile_verified(self) -> None:
        self.assertEqual(set(CATALOG.keys()), COVERED_CASE_KEYS)
        missing = sorted(COVERED_CASE_KEYS - type(self).executed_case_keys)
        self.assertEqual(missing, [], f"Cases declared but not executed live: {missing}")

        pairs: dict[str, tuple[str, str]] = {
            ck: (spec.d1_sql, spec.pg_sql) for ck, spec in CATALOG.items()
        }
        for lk_name, (_rel, to_sql, adv_sql) in sorted(LOCKS.items()):
            pairs[f"__lock__.{lk_name}.timeout"] = ("", to_sql)
            pairs[f"__lock__.{lk_name}.advisory"] = ("", adv_sql)

        if os.environ.get("UPDATE_PARITY_SHA_LOCK") == "1":
            write_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, pairs)
        errs = verify_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
