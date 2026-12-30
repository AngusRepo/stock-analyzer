#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 4 — `956-b4`): Live SQLite vs PostgreSQL 16 parity,
2-connection PG16 concurrency races (both orderings + lock-drop RED), tied-row + heap `ctid`
perturbation + seq-scan determinism (+ mutation RED), RFC 7396 `json_patch` + NULL-propagating
`min` mutation RED, real consuming-function tests, and SHA-256 lockfile verification.

Run against an ephemeral local PG16 database whose name matches `^sv_test_[a-z0-9_]+$`:
  PG_TEST_DSN='postgresql://postgres@127.0.0.1:55505/sv_test_p3_b4' \\
    WRITE_P3_OPS_B4_SHA_LOCK=1 \\
    python3 -m unittest scripts/cloudsql/tests/test_p3_ops_b4_parity_live.py -v
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Sequence

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_b4_sql_catalog import (  # noqa: E402
    P3_OPS_B4_SHA_LOCK_PATH,
    load_all_ops_b4_dual_sql,
    load_ops_b4_guard_lock_sql,
    load_ops_b4_lock_sql,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

try:
    import psycopg
except ImportError:  # pragma: no cover - allows offline test module import without psycopg
    psycopg = None  # type: ignore[assignment]


# Exact 114 case keys covering 100% of all 89 inventory statement keys across all 27 956-b4 files.
COVERED_CASE_KEYS: frozenset[str] = frozenset(
    {
        "core:read:39a2d5e609377431",
        "core:read:49931e4fecee5328",
        "learning:read:0d6c07643dcd87c4",
        "learning:read:9c2028e55ca04a55",
        "learning:read:d4e7718ec0586f47::canonical_selection_labels_v4",
        "learning:read:d4e7718ec0586f47::canonical_selection_outcomes_v1",
        "learning:read:d4e7718ec0586f47::dataset_snapshots",
        "learning:read:d4e7718ec0586f47::meta_shadow_decisions",
        "learning:read:d4e7718ec0586f47::persona_opinions",
        "learning:read:d4e7718ec0586f47::pit_factor_shadow_daily_v1",
        "learning:read:d4e7718ec0586f47::predictions",
        "learning:read:d4e7718ec0586f47::price_horizon_labels_v1",
        "learning:read:d4e7718ec0586f47::price_horizon_labels_v2",
        "learning:read:d4e7718ec0586f47::s12_replay_trade_outcomes",
        "learning:read:d4e7718ec0586f47::s12_structure_snapshots",
        "learning:read:d4e7718ec0586f47::selection_reference_snapshots_v1",
        "learning:read:d4e7718ec0586f47::strategy_candidate_contexts",
        "learning:read:d4e7718ec0586f47::strategy_decision_log",
        "learning:read:d4e7718ec0586f47::strategy_label_matrix_v4",
        "learning:read:d6a59fd08b74a2e0",
        "learning:read:e59762205412d307::in1",
        "learning:read:e59762205412d307::in3",
        "learning:read:e84336849e1ed644",
        "learning:read:edd49b7ea1116ced",
        "multi_domain:read:ff85c1be673b8830::core",
        "multi_domain:read:ff85c1be673b8830::execution",
        "multi_domain:read:ff85c1be673b8830::learning",
        "multi_domain:read:ff85c1be673b8830::market",
        "multi_domain:read:ff85c1be673b8830::ops",
        "multi_domain:read:ff85c1be673b8830::paper",
        "multi_domain:read:ff85c1be673b8830::research",
        "ops:read:04560053cabd125b",
        "ops:read:0d33d9389bc5c787",
        "ops:read:0f9a054eec845a89",
        "ops:read:195f9b8bfb96ea5d",
        "ops:read:1d2643cf53cab19f",
        "ops:read:1f330f4d2cf05076",
        "ops:read:2528e1d47755ab95",
        "ops:read:292dd2bb87ebd339",
        "ops:read:2e0d793e2cf36dc1",
        "ops:read:34c69a8608ccae3d",
        "ops:read:366ed9ad3f96ef68",
        "ops:read:366f38da65fb82de",
        "ops:read:38a60b024f5691f4",
        "ops:read:3bf9bdf146eb242e",
        "ops:read:3e3e73a193fe8aed",
        "ops:read:47b9d791acec396f",
        "ops:read:4f220ff65a50dcc5",
        "ops:read:4fd08f5cbc99617f",
        "ops:read:5887e8bad78b9daf",
        "ops:read:609a8137edc508e5",
        "ops:read:67a6ca0b3085e2b8",
        "ops:read:69e2f0379033208c",
        "ops:read:6acf512d93b94160",
        "ops:read:794338a2622e84c9::d1",
        "ops:read:794338a2622e84c9::d3",
        "ops:read:802a51df76e78cdf",
        "ops:read:835d64dca8247f16",
        "ops:read:86d274f89869792b",
        "ops:read:925c886afce4ca21",
        "ops:read:959d8607d3f3dad0",
        "ops:read:95f070d113c07665",
        "ops:read:96f15dbe1cc3ba72",
        "ops:read:a6b97f81a145a3fe",
        "ops:read:a85b7d90063be23a::d1",
        "ops:read:a85b7d90063be23a::d3",
        "ops:read:af66768b95756437",
        "ops:read:bb7e22f738b7812e",
        "ops:read:bbbc5508b085f55d",
        "ops:read:bfbf58145b48bb13",
        "ops:read:c3b7327ab9b2c16e",
        "ops:read:c47874c07ed437bf",
        "ops:read:c722d890e0ab530a",
        "ops:read:cb8eb291a52a7725",
        "ops:read:d194a3672406ffcb",
        "ops:read:d7d3b2a1ed0d11f6",
        "ops:read:d8289e44f1298f8b",
        "ops:read:e0ff4b8152e1b5f9",
        "ops:read:e457524874c4d133",
        "ops:read:e873a715f9c8ff77",
        "ops:read:ee33b05effbc4470",
        "ops:read:ee84cd3e69539333",
        "ops:read:f3be41442e993582",
        "ops:read:f77f4f66d95fc5e4",
        "ops:read:fb6269029caab6a8",
        "ops:write:0982a6eb72badc7e",
        "ops:write:0a2d95a3a03ea8da",
        "ops:write:0e528e476e88e836",
        "ops:write:1713110362d7f3b7",
        "ops:write:1f7eb178493ed353",
        "ops:write:4f33763b84e04533",
        "ops:write:50b51f094e7a6ff3",
        "ops:write:64145389b7b81eae",
        "ops:write:794c64c7f1beaf79",
        "ops:write:89fc275a60c14792",
        "ops:write:97036f9d090ae131",
        "ops:write:9c6f1135f3551eb8",
        "ops:write:a5cd437600cb50b7::rows1",
        "ops:write:a5cd437600cb50b7::rows3",
        "ops:write:a5cd437600cb50b7::rows7",
        "ops:write:aca0ca0f1e8d21f9",
        "ops:write:af4a6e8414c8e018",
        "ops:write:af7c1e0807235721",
        "ops:write:b10f547a583c9248",
        "ops:write:b3019575d2ddb655",
        "ops:write:c12c667cf9360334",
        "ops:write:dab98d6207e2c85a",
        "ops:write:df9fd521ea42cb14",
        "ops:write:e448fa7c89c36c55",
        "ops:write:eef52d20d0c07073",
        "ops:write:f439f81d3b28886c",
        "ops:write:fd183a3c85849760",
        "paper:read:e1d003376708f085",
        "system_meta:read:0945c629fcfd744a",
    }
)

_PG_DOLLAR_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_RE = re.compile(r"'((?:''|[^'])*)'")


def _pg_dollar_to_percent(pg_sql: str, params: Sequence[Any]) -> tuple[str, list[Any]]:
    """Convert `$1..$N` placeholders outside single-quoted literals to psycopg `%s`."""
    expanded: list[Any] = []
    out_parts: list[str] = []
    pos = 0
    for m in _SINGLE_QUOTED_RE.finditer(pg_sql):
        chunk = pg_sql[pos : m.start()]

        def _repl(pm: re.Match[str]) -> str:
            idx = int(pm.group(1))
            expanded.append(params[idx - 1])
            return "%s"

        out_parts.append(_PG_DOLLAR_RE.sub(_repl, chunk).replace("%", "%%").replace("%%s", "%s"))
        out_parts.append(m.group(0).replace("%", "%%"))
        pos = m.end()
    tail = pg_sql[pos:]

    def _repl_tail(pm: re.Match[str]) -> str:
        idx = int(pm.group(1))
        expanded.append(params[idx - 1])
        return "%s"

    # Protect `%` inside non-placeholder SQL, then substitute `$N` -> `%s`.
    tail_escaped = tail.replace("%", "%%")
    out_parts.append(_PG_DOLLAR_RE.sub(_repl_tail, tail_escaped))
    return "".join(out_parts), expanded


def _pg_exec(cur: Any, pg_sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    sql, bound = _pg_dollar_to_percent(pg_sql, params)
    cur.execute(sql, bound)
    if cur.description is None:
        return [], []
    cols = [d.name for d in cur.description]
    rows = [tuple(r) for r in cur.fetchall()]
    return cols, rows


def _sqlite_exec(scon: sqlite3.Connection, d1_sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = scon.execute(d1_sql, tuple(params))
    if cur.description is None:
        return [], []
    cols = [d[0] for d in cur.description]
    rows = [tuple(r) for r in cur.fetchall()]
    return cols, rows


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    """Apply sv_compat migrations (0001 precision fix + 0002 RFC 7396 json_patch)."""
    mig_dir = CLOUDSQL_DIR / "pg_migrations" / "sv_compat"
    migs = sorted(mig_dir.glob("*.sql"))
    assert any(p.name.startswith("0001_") for p in migs), "Missing sv_compat 0001 migration"
    assert any(p.name.startswith("0002_") for p in migs), "Missing sv_compat 0002 json_patch migration"
    pg_conn.commit()
    for p in migs:
        text = p.read_text(encoding="utf-8")
        pg_conn.autocommit = "pg-migrate: tx=off" in text  # CREATE INDEX CONCURRENTLY refuses a transaction block
        try:
            with pg_conn.cursor() as cur:
                cur.execute(text)
            if not pg_conn.autocommit:
                pg_conn.commit()
        finally:
            pg_conn.autocommit = False


def _dual_insert(
    scon: sqlite3.Connection,
    pg_conn: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> None:
    """Insert identical rows into SQLite and PG16 (syncing legacy_rowid when present)."""
    col_list = ", ".join(cols)
    sq_ph = ", ".join(["?"] * len(cols))
    pg_ph = ", ".join(["%s"] * len(cols))
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1 FROM information_schema.columns
             WHERE table_schema = %s AND table_name = %s AND column_name = 'legacy_rowid'
            """,
            (domain, table),
        )
        has_legacy_rowid = cur.fetchone() is not None
        for row in rows:
            if has_legacy_rowid and "legacy_rowid" not in cols:
                # Pick a strictly monotonic rowid above BOTH SQLite max(rowid) and PG max(legacy_rowid)
                s_max = scon.execute(f"SELECT COALESCE(MAX(rowid), 0) FROM {table}").fetchone()[0]
                cur.execute(f"SELECT COALESCE(MAX(legacy_rowid), 0) FROM {domain}.{table}")
                p_max = cur.fetchone()[0]
                next_rid = max(int(s_max), int(p_max)) + 1
                scon.execute(
                    f"INSERT INTO {table} (rowid, {col_list}) VALUES (?, {sq_ph})",
                    (next_rid, *row),
                )
                cur.execute(
                    f"INSERT INTO {domain}.{table} (legacy_rowid, {col_list}) VALUES (%s, {pg_ph})",
                    (next_rid, *row),
                )
                cur.execute(
                    f"SELECT setval(pg_get_serial_sequence('{domain}.{table}', 'legacy_rowid'), %s, true)",
                    (next_rid,),
                )
            else:
                scon.execute(f"INSERT INTO {table} ({col_list}) VALUES ({sq_ph})", tuple(row))
                cur.execute(
                    f"INSERT INTO {domain}.{table} ({col_list}) VALUES ({pg_ph})",
                    tuple(row),
                )
    scon.commit()
    pg_conn.commit()


def _get_test_dsn() -> str:
    return os.environ.get("PG_TEST_DSN", "").strip()


@unittest.skipUnless(
    psycopg is not None and bool(_get_test_dsn()),
    "Set PG_TEST_DSN=postgresql://postgres@127.0.0.1:<port>/sv_test_<name> with psycopg installed",
)
class TestP3OpsB4ParityLive(unittest.TestCase):
    dsn: str
    pg_conn: Any
    scons: dict[str, sqlite3.Connection]
    catalog: dict[str, Any]
    locks: dict[str, tuple[str, str, str]]
    guards: dict[str, tuple[str, str]]
    verified_cases: set[str]

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _get_test_dsn()
        assert_safe_local_test_dsn(cls.dsn)
        cls.catalog = load_all_ops_b4_dual_sql(REPO_ROOT)
        cls.locks = load_ops_b4_lock_sql(REPO_ROOT)
        cls.guards = load_ops_b4_guard_lock_sql(REPO_ROOT)
        cls.pg_conn = psycopg.connect(cls.dsn)
        cls.scons = {}
        for dom in ("ops", "learning", "core", "paper", "market", "research", "execution"):
            cls.scons[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        _apply_sv_compat_migrations(cls.pg_conn)
        cls.verified_cases = set()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in getattr(cls, "scons", {}).values():
            try:
                scon.close()
            except Exception:
                pass
        if getattr(cls, "pg_conn", None) is not None:
            try:
                cls.pg_conn.close()
            except Exception:
                pass

    def tearDown(self) -> None:
        if getattr(self.__class__, "pg_conn", None) is not None:
            try:
                self.__class__.pg_conn.rollback()
            except Exception:
                pass

    def _run_dual(
        self,
        case_key: str,
        domain: str,
        params: Sequence[Any] = (),
        *,
        ordered: bool = True,
        allow_empty: bool = False,
        clock_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
        seq_scan_pg: bool = False,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        spec = self.catalog[case_key]
        scon = self.scons[domain]
        s_cols, s_rows = _sqlite_exec(scon, spec.d1_sql, params)
        scon.commit()
        with self.pg_conn.cursor() as cur:
            if seq_scan_pg:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
            p_cols, p_rows = _pg_exec(cur, spec.pg_sql, params)
        self.pg_conn.commit()
        report = compare_result_sets(
            case_key,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
        )
        self.assertTrue(report.ok, f"Parity failed for {case_key}: {report.to_dict()}")
        self.__class__.verified_cases.add(case_key)
        return p_cols, p_rows

    def _assert_table_parity(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        order_by: str,
        *,
        where_clause: str = "",
        clock_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
    ) -> None:
        col_list = ", ".join(cols)
        where_sql = f" WHERE {where_clause}" if where_clause else ""
        s_cols, s_rows = _sqlite_exec(self.scons[domain], f"SELECT {col_list} FROM {table}{where_sql} ORDER BY {order_by}")
        with self.pg_conn.cursor() as cur:
            p_cols, p_rows = _pg_exec(cur, f"SELECT {col_list} FROM {domain}.{table}{where_sql} ORDER BY {order_by}")
        self.pg_conn.commit()
        rep = compare_result_sets(
            f"state:{domain}.{table}",
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=True,
            allow_empty=True,
            clock_columns=clock_columns,
            json_columns=json_columns,
        )
        self.assertTrue(rep.ok, f"Post-write table parity failed for {domain}.{table}: {rep.to_dict()}")

    # ------------------------------------------------------------------
    # 1. Python services (4 files / 6 stmts) + real consuming functions
    # ------------------------------------------------------------------
    def test_01_python_services_and_real_consumers(self) -> None:
        import types as _types
        from services.l1_no_new_entries import no_new_entries_evidence

        # Load real daily_capture_sources.reconcile_daily_capture_chips even when optional polars
        # is absent from the minimal PG test venv (stub only the unused GCS parquet helpers).
        if "services.daily_capture_sources" not in sys.modules:
            for _mod_name, _attrs in (
                ("services.paired_nav_journal", {"digest": lambda v: ""}),
                ("services.payload_builder", {"_read_frozen_payload_sources": lambda *a, **kw: {}}),
                (
                    "services.training_price_capture",
                    {
                        "load_training_price_capture": lambda *a, **kw: None,
                        "load_training_institutional_capture": lambda *a, **kw: None,
                        "load_training_market_cap_capture": lambda *a, **kw: None,
                    },
                ),
            ):
                if _mod_name not in sys.modules:
                    _m = _types.ModuleType(_mod_name)
                    for _k, _v in _attrs.items():
                        setattr(_m, _k, _v)
                    sys.modules[_mod_name] = _m
        from services.daily_capture_sources import CHIP_RECONCILE_EVENT_DOMAIN, reconcile_daily_capture_chips

        # 1a. daily_capture_sources.py (ops:read:e457524874c4d133)
        ev1 = json.dumps(
            {
                "business_date": "2026-12-20",
                "status": "partial_excluded",
                "attempt": 2,
                "official_absent_symbols": ["2330"],
                "excluded_symbols": ["2454"],
                "official_sha256": "a" * 64,
                "canonical_sha256": "b" * 64,
            }
        )
        ev2 = json.dumps({"business_date": "2026-12-20", "status": "unreconciled", "attempt": 3})
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "observability_events",
            ("event_id", "date", "severity", "domain", "source", "status", "title", "summary", "owner", "evidence"),
            [
                ("ev-1", "2026-12-20", "warn", CHIP_RECONCILE_EVENT_DOMAIN, "worker", "partial_excluded", "t1", "s1", "ops", ev1),
                ("ev-2", "2026-12-20", "warn", CHIP_RECONCILE_EVENT_DOMAIN, "worker", "unreconciled", "t2", "s2", "ops", ev2),
            ],
        )
        cols, rows = self._run_dual(
            "ops:read:e457524874c4d133", "ops", (CHIP_RECONCILE_EVENT_DOMAIN, "2026-12-20"), seq_scan_pg=True
        )
        self.assertEqual(len(rows), 2)
        # Feed REAL PG row into real reconcile_daily_capture_chips consumer
        latest_dict = dict(zip(cols, rows[1]))
        parsed_receipt = json.loads(latest_dict["evidence"])
        rec = reconcile_daily_capture_chips(
            chips={"2330": [], "2454": [{"date": "2026-12-20", "foreign_net": 100}]},
            prices_by_id={1: [{"date": "2026-12-20", "volume": 1000}], 2: [{"date": "2026-12-20", "volume": 1000}]},
            stocks=[{"id": 1, "symbol": "2330"}, {"id": 2, "symbol": "2454"}],
            decision_date="2026-12-20",
            receipt=parsed_receipt,
            alert_fn=lambda *_a: False,
        )
        self.assertEqual(rec["excluded_symbols"], ["2454"])
        self.assertEqual(rec["official_absent_observed"], ["2330"])

        # 1b. l1_no_new_entries.py (ops:read:47b9d791acec396f) — TIED created_at + heap ctid perturbation + seq-scan
        meta_first = json.dumps(
            {
                "strategyCandidatePool": {
                    "entry_decision": "no_new_entries",
                    "l1_empty_reason": "regime_breadth_zero",
                    "l1_seed_count": 0,
                    "regime_family": "bear",
                }
            }
        )
        meta_second = json.dumps(
            {
                "strategyCandidatePool": {
                    "entry_decision": "no_new_entries",
                    "l1_empty_reason": "later_tied_row",
                    "l1_seed_count": 0,
                    "regime_family": "volatile",
                }
            }
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "screener_funnel_runs",
            ("run_id", "date", "status", "universe_count", "candidate_count", "final_count", "metadata", "created_at"),
            [
                ("sfr-z-first", "2026-12-20", "success", 100, 0, 0, meta_first, "2026-12-20 10:00:00"),
                ("sfr-a-second", "2026-12-20", "success", 100, 0, 0, meta_second, "2026-12-20 10:00:00"),
            ],
        )
        # Perturb PG heap ctid of first row so seq-scan sees second row before first row!
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.screener_funnel_runs SET universe_count = universe_count WHERE run_id = 'sfr-z-first'")
        self.pg_conn.commit()

        cols, rows = self._run_dual("ops:read:47b9d791acec396f", "ops", ("2026-12-20",), seq_scan_pg=True)
        self.assertEqual(rows[0][0], "sfr-z-first")
        # Real Python consumer `no_new_entries_evidence`
        ev_out = no_new_entries_evidence(dict(zip(cols, rows[0])))
        self.assertIsNotNone(ev_out)
        self.assertEqual(ev_out["l1_empty_reason"], "regime_breadth_zero")

        # Mutation RED: strip legacy_rowid ASC tie-breaker under heap ctid perturbation + seq-scan -> FAILS parity!
        spec_l1 = self.catalog["ops:read:47b9d791acec396f"]
        mut_sql = spec_l1.pg_sql.replace(", legacy_rowid ASC", "")
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _, mut_rows = _pg_exec(cur, mut_sql, ("2026-12-20",))
        self.pg_conn.commit()
        self.assertNotEqual(
            mut_rows[0][0],
            rows[0][0],
            "Tie-breaker mutation RED failed: heap ctid perturbation + seq-scan MUST flip row without legacy_rowid ASC!",
        )

        # 1c. l4_replan_lease.py (3 writes: acquire, renew, release)
        self._run_dual("ops:write:dab98d6207e2c85a", "ops", ("l4-replan:1", "l4-replan-compute", "owner-1"))
        self._run_dual("ops:write:50b51f094e7a6ff3", "ops", ("l4-replan:1", "owner-1"))
        # Contested acquire by owner-2 while active -> returns 0 rows in both engines
        self._run_dual("ops:write:dab98d6207e2c85a", "ops", ("l4-replan:1", "l4-replan-compute", "owner-2"), allow_empty=True)
        self._assert_table_parity(
            "ops",
            "maintenance_task_leases",
            ("lease_group", "task_name", "owner_id", "lease_expires_at", "acquired_at", "heartbeat_at"),
            "lease_group ASC",
            clock_columns=("lease_expires_at", "acquired_at", "heartbeat_at"),
        )
        self._run_dual("ops:write:af4a6e8414c8e018", "ops", ("l4-replan:1", "owner-1"))
        self._assert_table_parity("ops", "maintenance_task_leases", ("lease_group", "owner_id"), "lease_group ASC")

        # 1d. pipeline_prediction_recovery.py (1 write)
        self._run_dual(
            "ops:write:97036f9d090ae131",
            "ops",
            ("warn", "pipeline-gpu-queue", "pipeline 2026-12-20 GPU stage queued", json.dumps({"run_date": "2026-12-20"})),
            allow_empty=True,
        )
        self._assert_table_parity(
            "ops",
            "system_logs",
            ("level", "cron_name", "message", "meta", "created_at"),
            "id ASC",
            clock_columns=("created_at",),
            json_columns=("meta",),
        )

    # ------------------------------------------------------------------
    # 2. Data domain cutover readiness & completion (12 stmts)
    # ------------------------------------------------------------------
    def test_02_data_domain_cutover_readiness_and_completion(self) -> None:
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_domain_backfill_cursors",
            ("domain", "table_name", "status", "rows_copied"),
            [("learning", "predictions", "complete", 100), ("learning", "strategy_decision_log", "complete", 50)],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_domain_parity_checks",
            ("check_id", "domain", "table_name", "check_kind", "status", "source_count", "target_count", "source_checksum", "target_checksum", "checked_at"),
            [
                ("chk-z", "learning", "strategy_decision_log", "full_table", "pass", 50, 50, "c1", "c1", "2026-12-20 12:00:00"),
                ("chk-a", "learning", "predictions", "full_table", "pass", 100, 100, "c2", "c2", "2026-12-20 12:00:00"),
                ("chk-old", "learning", "predictions", "full_table", "pass", 99, 99, "c0", "c0", "2026-12-19 12:00:00"),
            ],
        )
        # Perturb heap order in PG to prove tie-breaker `(checked_at DESC NULLS LAST, table_name ASC, legacy_rowid ASC)`
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.data_domain_parity_checks SET source_count = source_count WHERE check_id = 'chk-a'")
        self.pg_conn.commit()

        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "domain_projection_outbox",
            ("event_id", "source_domain", "target_domain", "aggregate_type", "aggregate_id", "business_date", "payload_json", "checksum", "status"),
            [
                ("ob-1", "learning", "ops", "t", "a1", "2026-12-20", "{}", "h1", "pending"),
                ("ob-2", "ops", "learning", "t", "a2", "2026-12-20", "{}", "h2", "error"),
                ("ob-3", "learning", "ops", "t", "a3", "2026-12-20", "{}", "h3", "published"),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_domain_cutovers",
            ("domain", "status", "source_binding", "target_binding", "source_row_count", "target_row_count", "source_checksum", "target_checksum", "parity_checked_at"),
            [("learning", "write_cutover", "DB", "LEARNING_DB", 150, 150, "agg1", "agg1", "2026-12-20T12:00:00Z")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_domain_writer_epochs",
            ("domain", "epoch", "writer_state"),
            [("learning", 7, "open")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_domain_cutover_probe_receipts",
            ("receipt_id", "domain", "source_epoch", "parity_checked_at", "read_write_readback_passed", "rollback_restore_passed", "status", "checked_at"),
            [
                ("pr-first", "learning", 7, "2026-12-20T12:00:00Z", 1, 1, "passed", "2026-12-20 12:05:00"),
                ("pr-second", "learning", 7, "2026-12-20T12:00:00Z", 1, 1, "passed", "2026-12-20 12:05:00"),
            ],
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.data_domain_cutover_probe_receipts SET source_epoch = source_epoch WHERE receipt_id = 'pr-first'")
        self.pg_conn.commit()

        # Readiness (7 reads)
        self._run_dual("ops:read:802a51df76e78cdf", "ops", ("learning",), ordered=False)
        self._run_dual("ops:read:835d64dca8247f16", "ops", ("learning",), seq_scan_pg=True)
        self._run_dual("ops:read:2528e1d47755ab95", "ops", ("learning", "learning"))
        self._run_dual("ops:read:ee84cd3e69539333", "ops", ("learning", "learning"))
        self._run_dual("ops:read:366ed9ad3f96ef68", "ops", ("learning",))
        self._run_dual("ops:read:fb6269029caab6a8", "ops", ("learning",), seq_scan_pg=True)
        self._run_dual("ops:read:04560053cabd125b", "ops", ("learning",))

        # Completion guard failure (both SQLite json() and PG ::json raise error!)
        guard_spec = self.catalog["ops:read:2e0d793e2cf36dc1"]
        with self.assertRaises(sqlite3.OperationalError):
            _sqlite_exec(self.scons["ops"], guard_spec.d1_sql, ("shadow", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
        with self.assertRaises(Exception):
            with self.pg_conn.cursor() as cur:
                _pg_exec(cur, guard_spec.pg_sql, ("shadow", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
        self.pg_conn.rollback()

        # Completion guard pass + 2 CAS writes + 2 readbacks
        self._run_dual("ops:read:2e0d793e2cf36dc1", "ops", ("write_cutover", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
        self._run_dual("ops:write:e448fa7c89c36c55", "ops", (7,), allow_empty=True)
        self._run_dual("ops:write:4f33763b84e04533", "ops", ("write_cutover", "2026-12-20T12:00:00Z"), allow_empty=True)
        self._run_dual("ops:read:95f070d113c07665", "ops", (), clock_columns=("updated_at",))
        self._run_dual("ops:read:959d8607d3f3dad0", "ops", (), clock_columns=("updated_at",))

    # ------------------------------------------------------------------
    # 3. Scheduler locks & leases (durableSchedulerTask, indicatorQueueDispatch, optunaQueue, s12ResearchLease)
    # ------------------------------------------------------------------
    def test_03_scheduler_locks_and_leases(self) -> None:
        # core.stocks + core.daily_recommendations for durableSchedulerTask & l1NoNewEntriesDay
        _dual_insert(
            self.scons["core"],
            self.pg_conn,
            "core",
            "stocks",
            ("id", "symbol", "name"),
            [(1, "2330", "TSMC"), (2, "2454", "MTK")],
        )
        _dual_insert(
            self.scons["core"],
            self.pg_conn,
            "core",
            "daily_recommendations",
            ("date", "stock_id", "symbol", "name", "rank", "score", "signal", "reason"),
            [("2026-12-20", 1, "2330", "TSMC", 1, 0.9, "BUY", "r1"), ("2026-12-20", 2, "2454", "MTK", 2, 0.8, "BUY", "r2")],
        )
        self._run_dual("core:read:49931e4fecee5328", "core", ("2026-12-20",))
        self._run_dual("core:read:39a2d5e609377431", "core", ("2026-12-20",))

        # durableSchedulerTask.ts (4 ops stmts)
        self._run_dual(
            "ops:write:df9fd521ea42cb14",
            "ops",
            ("durable_task_recovery:external-evidence:2026-12-20:h1:1", "durable_scheduler_lease_recovery", "2026-12-20", "run-d1", "+1200 seconds"),
        )
        self._run_dual(
            "ops:read:ee33b05effbc4470",
            "ops",
            ("durable_task_recovery:external-evidence:2026-12-20:h1:1",),
        )
        self._run_dual(
            "ops:write:0a2d95a3a03ea8da",
            "ops",
            ("durable_task_recovery:external-evidence:2026-12-20:h1:1", "durable_scheduler_lease_recovery", "run-d1"),
        )
        # Re-insert and test rollback delete
        self._run_dual(
            "ops:write:df9fd521ea42cb14",
            "ops",
            ("durable_task_recovery:external-evidence:2026-12-20:h1:2", "durable_scheduler_lease_recovery", "2026-12-20", "run-d2", "+600 seconds"),
        )
        self._run_dual(
            "ops:write:eef52d20d0c07073",
            "ops",
            ("durable_task_recovery:external-evidence:2026-12-20:h1:2", "durable_scheduler_lease_recovery", "run-d2"),
            allow_empty=True,
        )

        # indicatorQueueDispatch.ts (4 ops stmts)
        self._run_dual(
            "ops:write:c12c667cf9360334",
            "ops",
            ("indicator-dispatch:2026-12-20", "run-ind-1", "2026-12-20", "run-ind-1", "2026-12-20T01:00:00.000Z", "2026-12-20T01:02:00.000Z", "", 0),
            allow_empty=True,
        )
        self._run_dual("ops:read:3e3e73a193fe8aed", "ops", ("indicator-dispatch:2026-12-20",))
        self._run_dual(
            "ops:write:64145389b7b81eae",
            "ops",
            ("2026-12-20T01:04:00.000Z", "indicator-dispatch:2026-12-20", "run-ind-1", "2026-12-20T01:02:00.000Z"),
            allow_empty=True,
        )
        # Force replace when force=1 & previous run_id matches
        self._run_dual(
            "ops:write:c12c667cf9360334",
            "ops",
            ("indicator-dispatch:2026-12-20", "run-ind-2", "2026-12-20", "run-ind-2", "2026-12-20T01:05:00.000Z", "2026-12-20T01:07:00.000Z", "run-ind-1", 1),
            allow_empty=True,
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key"),
            [("2026-12-20", "screener_v2", "scr-run-1", "running", "cursor-1")],
        )
        self._run_dual("ops:read:195f9b8bfb96ea5d", "ops", ("2026-12-20",))

        # optunaQueue.ts (3 writes)
        self._run_dual(
            "ops:write:b3019575d2ddb655",
            "ops",
            ("optuna:run:r1", "optuna_per_regime_run", "2026-12-20", "r1", "2026-12-20T01:00:00.000Z", "2026-12-20T07:00:00.000Z"),
            allow_empty=True,
        )
        self._run_dual(
            "ops:write:0e528e476e88e836",
            "ops",
            ("optuna_per_regime_run_success", "2026-12-20T02:00:00.000Z", "optuna:run:r1"),
            allow_empty=True,
        )
        self._run_dual("ops:write:794c64c7f1beaf79", "ops", ("optuna:run:r1", "r1"), allow_empty=True)

        # s12ResearchLease.ts (4 stmts)
        self._run_dual(
            "ops:write:af7c1e0807235721",
            "ops",
            ("s12:research-market-data", "s12_research_market_data", "2026-12-20", "s12-r1", "2026-12-20T01:00:00.000Z", "2026-12-20T01:30:00.000Z"),
            allow_empty=True,
        )
        self._run_dual("ops:read:292dd2bb87ebd339", "ops", ("s12:research-market-data",))
        self._run_dual(
            "ops:write:9c6f1135f3551eb8",
            "ops",
            ("2026-12-20T02:00:00.000Z", "s12:research-market-data", "s12_research_market_data", "s12-r1", "2026-12-20T01:10:00.000Z"),
            allow_empty=True,
        )
        self._run_dual(
            "ops:write:89fc275a60c14792",
            "ops",
            ("s12:research-market-data", "s12_research_market_data", "s12-r1"),
            allow_empty=True,
        )
        self._assert_table_parity(
            "ops",
            "scheduler_locks",
            ("lock_key", "owner", "run_date", "run_id", "created_at", "expires_at"),
            "lock_key ASC",
        )

    # ------------------------------------------------------------------
    # 4. finlabStageProgress.ts & pipelineProgress.ts (+ RFC 7396 & NULL min mutation RED!)
    # ------------------------------------------------------------------
    def test_04_finlab_and_pipeline_progress_json_semantics(self) -> None:
        # 4a. finlabStageProgress.ts (ops:write:1f7eb178493ed353)
        p1 = json.dumps({"run_id": "fl-1", "run_date": "2026-12-20", "dispatch_attempt": 1, "sequence": 1, "observed_at": "2026-12-20T01:00:00Z", "phases": []})
        p2_stale = json.dumps({"run_id": "fl-1", "run_date": "2026-12-20", "dispatch_attempt": 1, "sequence": 1, "observed_at": "2026-12-20T01:01:00Z", "phases": []})
        p3_next = json.dumps({"run_id": "fl-1", "run_date": "2026-12-20", "dispatch_attempt": 1, "sequence": 2, "observed_at": "2026-12-20T01:02:00Z", "phases": []})
        p4_attempt2 = json.dumps({"run_id": "fl-1", "run_date": "2026-12-20", "dispatch_attempt": 2, "sequence": 1, "observed_at": "2026-12-20T01:03:00Z", "phases": []})
        self._run_dual("ops:write:1f7eb178493ed353", "ops", ("2026-12-20", "fl-1", "running", p1, "2026-12-20T01:00:00Z", "2026-12-20T01:00:00.000Z"))
        self._run_dual("ops:write:1f7eb178493ed353", "ops", ("2026-12-20", "fl-1", "running", p2_stale, "2026-12-20T01:00:00Z", "2026-12-20T01:01:00.000Z"), allow_empty=True)
        self._run_dual("ops:write:1f7eb178493ed353", "ops", ("2026-12-20", "fl-1", "waiting", p3_next, "2026-12-20T01:00:00Z", "2026-12-20T01:02:00.000Z"))
        self._run_dual("ops:write:1f7eb178493ed353", "ops", ("2026-12-20", "fl-1", "success", p4_attempt2, "2026-12-20T01:00:00Z", "2026-12-20T01:03:00.000Z"))

        # Malformed existing cursor_key in PG must NOT crash (guarded by sv_compat.json_valid)
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "UPDATE ops.pipeline_stage_runs SET cursor_key = '{not-valid-json' WHERE business_date = '2026-12-20' AND stage = 'finlab_progress'"
            )
            _, bad_rows = _pg_exec(
                cur,
                self.catalog["ops:write:1f7eb178493ed353"].pg_sql,
                ("2026-12-20", "fl-1", "running", p4_attempt2, "2026-12-20T01:00:00Z", "2026-12-20T01:04:00.000Z"),
            )
            self.assertEqual(bad_rows, [])
            # Restore valid row so state stays identical to SQLite
            cur.execute(
                "UPDATE ops.pipeline_stage_runs SET cursor_key = %s WHERE business_date = '2026-12-20' AND stage = 'finlab_progress'",
                (p4_attempt2,),
            )
        self.pg_conn.commit()

        # 4b. pipelineProgress.ts (ops:write:b10f547a583c9248)
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status"),
            [("2026-12-21", "pipeline_execution", "pipe-r1", "running")],
        )
        # First insert: higher phase_rank (30) with nested executions + a key to be removed via RFC 7396 null
        prog1 = json.dumps(
            {
                "phase": "seal_l2_inputs",
                "status": "running",
                "started_at": "2026-12-21T02:00:00Z",
                "phase_started_at": "2026-12-21T02:05:00Z",
                "observed_at": "2026-12-21T02:06:00Z",
                "execution_id": "exec-1",
                "completed": [{"phase": "startup", "elapsed_ms": 100, "status": "completed"}],
                "phase_rank": 30,
                "executions": {
                    "exec-1": [{"phase": "startup", "elapsed_ms": 100, "status": "completed"}],
                    "nested": {"keep": 1, "drop_me": 2},
                },
            }
        )
        self._run_dual("ops:write:b10f547a583c9248", "ops", (prog1, "2026-12-21T02:00:00Z", "2026-12-21T02:06:00.000Z", "2026-12-21", "pipe-r1"))

        # Second update: lower phase_rank (20), earlier started_at, nested RFC 7396 merge + null deletion!
        prog2 = json.dumps(
            {
                "phase": "input_prep",
                "status": "running",
                "started_at": "2026-12-21T01:55:00Z",
                "phase_started_at": "2026-12-21T01:56:00Z",
                "observed_at": "2026-12-21T02:07:00Z",
                "execution_id": "exec-2",
                "completed": [{"phase": "input_prep", "elapsed_ms": 50, "status": "completed"}],
                "phase_rank": 20,
                "executions": {
                    "exec-2": [{"phase": "input_prep", "elapsed_ms": 50, "status": "completed"}],
                    "nested": {"drop_me": None, "added": 3},
                },
            }
        )
        self._run_dual("ops:write:b10f547a583c9248", "ops", (prog2, "2026-12-21T01:55:00Z", "2026-12-21T02:07:00.000Z", "2026-12-21", "pipe-r1"))
        self._assert_table_parity(
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "started_at", "updated_at"),
            "business_date ASC, stage ASC",
            where_clause="stage IN ('pipeline_progress', 'finlab_progress')",
            json_columns=("cursor_key",),
        )
        # Verify merged JSON explicitly kept `phase="seal_l2_inputs"` (higher rank 30), took min started_at,
        # preserved `nested.keep=1`, added `nested.added=3`, AND REMOVED `nested.drop_me` (RFC 7396)!
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "SELECT cursor_key, started_at FROM ops.pipeline_stage_runs WHERE business_date = '2026-12-21' AND stage = 'pipeline_progress'"
            )
            merged_raw, merged_started = cur.fetchone()
        self.pg_conn.commit()
        merged = json.loads(merged_raw)
        self.assertEqual(merged["phase"], "seal_l2_inputs")
        self.assertEqual(merged["started_at"], "2026-12-21T01:55:00Z")
        self.assertEqual(merged_started, "2026-12-21T01:55:00Z")
        self.assertEqual(merged["executions"]["nested"], {"keep": 1, "added": 3})
        self.assertNotIn("drop_me", merged["executions"]["nested"])

        # Mutation RED #1: shallow `||` instead of RFC 7396 `sv_compat.json_patch_jsonb` FAILS parity!
        orig_execs = json.dumps({"nested": {"keep": 1, "drop_me": 2}})
        patch_execs = json.dumps({"nested": {"drop_me": None, "added": 3}})
        s_patched = self.scons["ops"].execute("SELECT json_patch(?, ?)", (orig_execs, patch_execs)).fetchall()
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT (%s::jsonb || %s::jsonb)::text", (orig_execs, patch_execs))
            pg_shallow = cur.fetchall()
        self.pg_conn.commit()
        rep_red_patch = compare_result_sets("mut_shallow_concat", ["v"], s_patched, ["v"], pg_shallow, json_columns=("v",))
        self.assertFalse(rep_red_patch.ok, "Mutation RED FAILED: shallow `||` MUST fail parity vs SQLite json_patch!")

        # NULL-propagating min(started_at) parity + Mutation RED #2 (bare LEAST fails when one side is NULL!)
        prog3_null_started = json.dumps(
            {
                "phase": "modal_prediction",
                "status": "running",
                "started_at": None,
                "phase_rank": 40,
                "execution_id": "exec-3",
                "completed": [],
                "executions": {"exec-3": []},
            }
        )
        self._run_dual("ops:write:b10f547a583c9248", "ops", (prog3_null_started, None, "2026-12-21T02:08:00.000Z", "2026-12-21", "pipe-r1"))
        self._assert_table_parity(
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "started_at", "updated_at"),
            "business_date ASC, stage ASC",
            where_clause="stage IN ('pipeline_progress', 'finlab_progress')",
            json_columns=("cursor_key",),
        )
        # Prove bare LEAST('2026-12-21T01:55:00Z', NULL) diverges from SQLite min('2026-12-21T01:55:00Z', NULL)
        s_min = self.scons["ops"].execute("SELECT min(?, ?)", ("2026-12-21T01:55:00Z", None)).fetchall()
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT LEAST(%s::text, %s::text)", ("2026-12-21T01:55:00Z", None))
            p_least = cur.fetchall()
        self.pg_conn.commit()
        self.assertEqual(s_min[0][0], None)
        self.assertIsNotNone(p_least[0][0], "Mutation RED FAILED: bare PG LEAST ignores NULL unlike SQLite min()!")

        # Legacy row without `executions` key fallback to jsonb_build_object(execution_id, completed)
        legacy_prog = json.dumps(
            {
                "phase": "startup",
                "status": "running",
                "started_at": "2026-12-21T01:00:00Z",
                "phase_rank": 0,
                "execution_id": "legacy-exec",
                "completed": [{"phase": "startup", "elapsed_ms": 10, "status": "completed"}],
            }
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "started_at", "updated_at"),
            [
                ("2026-12-22", "pipeline_execution", "pipe-r2", "running", None, None, "2026-12-22T01:00:00Z"),
                ("2026-12-22", "pipeline_progress", "pipe-r2", "running", legacy_prog, "2026-12-22T01:00:00Z", "2026-12-22T01:00:00Z"),
            ],
        )
        self._run_dual("ops:write:b10f547a583c9248", "ops", (prog1, "2026-12-22T01:10:00Z", "2026-12-22T02:06:00.000Z", "2026-12-22", "pipe-r2"))
        self._assert_table_parity(
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "started_at", "updated_at"),
            "business_date ASC, stage ASC",
            where_clause="stage IN ('pipeline_progress', 'finlab_progress')",
            json_columns=("cursor_key",),
        )

    # ------------------------------------------------------------------
    # 5. Historical screener, L1 no-new-entries, legacy evidence, premarket, research callback
    # ------------------------------------------------------------------
    def test_05_screener_legacy_evidence_premarket_and_research_callback(self) -> None:
        # canonical_run_heads + pipeline_runs + run_artifacts
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "canonical_run_heads",
            ("logical_run_key", "run_id", "promoted_at"),
            [
                ("screener:2026-12-20:TW:production:market_screener", "sfr-z-first", "2026-12-20 10:00:00"),
                ("screener:2026-12-19:TW:production:market_screener", "sfr-prev", "2026-12-19 10:00:00"),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_runs",
            ("run_id", "logical_run_key", "domain", "stage", "business_date", "input_fingerprint", "code_version", "config_version", "status", "canonical_at"),
            [("sfr-z-first", "screener:2026-12-20:TW:production:market_screener", "screener", "s", "2026-12-20", "fp", "v1", "c1", "canonical", "2026-12-20 10:00:00")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "run_artifacts",
            ("artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id", "r2_key", "checksum", "schema_version", "created_at"),
            [
                ("art-z", "ten_year_cold_archive", "ready", "screener_funnel", "2026-12-20", "sfr-z-first", "k-z", "sha256:" + "1" * 64, "screener-funnel-evidence-index-v1", "2026-12-20 10:00:00"),
                ("art-a", "ten_year_cold_archive", "ready", "screener_funnel", "2026-12-20", "sfr-z-first", "k-a", "sha256:" + "2" * 64, "screener-funnel-evidence-index-v1", "2026-12-20 10:00:00"),
            ],
        )
        # Perturb heap order so `art-a` comes AFTER `art-z` on seq-scan
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.run_artifacts SET r2_key = r2_key WHERE artifact_id = 'art-a'")
        self.pg_conn.commit()

        # historicalScreenerArtifactEvidence.ts (2 reads)
        self._run_dual("ops:read:4f220ff65a50dcc5", "ops", ("2026-12-20",), seq_scan_pg=True)
        _, art_rows = self._run_dual("ops:read:67a6ca0b3085e2b8", "ops", ("sfr-z-first", "2026-12-20"), seq_scan_pg=True)
        self.assertEqual(art_rows[0][0], "art-a")

        # Mutation RED on historicalScreenerArtifactEvidence: stripping `a.artifact_id ASC` under heap perturbation + seq-scan
        spec_hist = self.catalog["ops:read:67a6ca0b3085e2b8"]
        mut_hist = spec_hist.pg_sql.replace(", a.artifact_id ASC", "")
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _, mut_rows = _pg_exec(cur, mut_hist, ("sfr-z-first", "2026-12-20"))
        self.pg_conn.commit()
        self.assertNotEqual(mut_rows[0][0], "art-a", "Mutation RED FAILED on historicalScreenerArtifactEvidence tie-breaker!")

        # l1NoNewEntriesDay.ts (3 ops stmts; core count already verified in test_03)
        self._run_dual("ops:read:d7d3b2a1ed0d11f6", "ops", ("2026-12-20",), seq_scan_pg=True)
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status"),
            [("2026-12-20", "pipeline_execution", "pe-run-1", "success")],
        )
        self._run_dual(
            "ops:write:fd183a3c85849760",
            "ops",
            ("2026-12-20", "l1_entry_decision", "pe-run-1", json.dumps({"entry_decision": "no_new_entries", "l1_empty_reason": "empty"})),
            allow_empty=True,
        )
        self._run_dual("ops:read:366f38da65fb82de", "ops", ("l1_entry_decision", "2026-12-20"))

        # legacyEvidenceMigration.ts (2 stmts: 1 read with malformed + valid JSON + correlated latest, 1 INSERT OR IGNORE)
        long_bad_json = "{malformed" + ("x" * 280)
        long_no_art = json.dumps({"payload": "y" * 280})
        long_with_art = json.dumps({"artifact_id": "art-1", "payload": "z" * 280})
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "screener_funnel_runs",
            ("run_id", "date", "status", "universe_count", "candidate_count", "final_count", "created_at"),
            [("sfr-noncanon", "2026-12-20", "success", 10, 1, 1, "2026-12-20 08:00:00")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "screener_funnel_items",
            ("run_id", "date", "symbol", "stage", "decision", "reason_code", "evidence"),
            [
                ("sfr-noncanon", "2026-12-20", "2330", "scoring", "pass", "ok", long_bad_json),
                ("sfr-noncanon", "2026-12-20", "2454", "scoring", "pass", "ok", long_no_art),
                ("sfr-noncanon", "2026-12-20", "2317", "scoring", "pass", "ok", long_with_art),
                ("sfr-z-first", "2026-12-20", "2308", "scoring", "pass", "ok", long_no_art),
            ],
        )
        _, mig_rows = self._run_dual("ops:read:0f9a054eec845a89", "ops", (0, 50), seq_scan_pg=True)
        self.assertEqual(len(mig_rows), 2)
        self._run_dual("ops:write:1713110362d7f3b7", "ops", ("legacy-screener-item:1", "art-a", "1", json.dumps({"artifact_id": "art-a"})), allow_empty=True)
        # Duplicate INSERT OR IGNORE -> ON CONFLICT DO NOTHING
        self._run_dual("ops:write:1713110362d7f3b7", "ops", ("legacy-screener-item:1", "art-a", "1", json.dumps({"artifact_id": "art-a"})), allow_empty=True)
        self._assert_table_parity("ops", "artifact_d1_scrub_queue", ("scrub_id", "artifact_id", "target_pk_value", "status"), "scrub_id ASC")

        # legacyEvidenceResolver.ts (1 read)
        self._run_dual("ops:read:f77f4f66d95fc5e4", "ops", ("art-a",))

        # premarketEventWork.ts (2 reads: paper + ops)
        _dual_insert(
            self.scons["paper"],
            self.pg_conn,
            "paper",
            "paper_accounts",
            ("id",),
            [(1,)],
        )
        _dual_insert(
            self.scons["paper"],
            self.pg_conn,
            "paper",
            "paper_positions",
            ("account_id", "symbol", "shares", "avg_cost"),
            [(1, "2330", 1000, 900.0), (1, "2454", 0, 1200.0)],
        )
        self._run_dual("paper:read:e1d003376708f085", "paper", (1,), ordered=False)
        self._run_dual("ops:read:1d2643cf53cab19f", "ops", ("2026-12-20",))

        # premarketProducerStatus.ts (1 read)
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "persisted_count", "attempt_count"),
            [("2026-12-20", "premarket_v2:us-leading", "2026-12-20:premarket_v2:us-leading", "success", 1, 1)],
        )
        self._run_dual("ops:read:34c69a8608ccae3d", "ops", ("2026-12-20",), ordered=False)

        # researchCallbackSettlement.ts (1 read) & strategyMiningGateway.ts (2 reads with explicit 24 cols + strpos)
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "scheduler_execution_tickets_v1",
            ("ticket_id", "dedupe_key", "root_ticket_id", "scheduler_job_id", "task", "business_date", "scheduled_at", "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum", "last_summary"),
            [
                ("tkt-1", "dk-1", "tkt-1", "monthly-strategy-mining", "monthly-strategy-mining", "2026-12-20", "2026-12-20T00:00:00Z", "sched-r1", "att-1", "physical_root", "triggered", "scheduler_http", "pc1", "ok run_id=strategy-mining-20261220"),
                ("tkt-2", "dk-2", "tkt-2", "monthly-strategy-mining", "monthly-strategy-mining", "2026-12-20", "2026-12-20T00:00:00Z", "sched-r2", "att-2", "physical_root", "triggered", "scheduler_http", "pc2", "ok run_id=strategy-mining-20261220"),
                ("tkt-3", "dk-3", "tkt-3", "monthly-strategy-mining", "monthly-strategy-mining", "2026-12-20", "2026-12-20T00:00:00Z", "sched-r3", "att-3", "physical_root", "triggered", "scheduler_http", "pc3", "ok run_id=strategy-mining-20261220"),
            ],
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.scheduler_execution_tickets_v1 SET status = status WHERE ticket_id = 'tkt-1'")
        self.pg_conn.commit()
        self._run_dual("ops:read:bbbc5508b085f55d", "ops", ("tkt-1",))
        _, gw_rows = self._run_dual(
            "ops:read:f3be41442e993582", "ops", ("monthly-strategy-mining", "2026-12-20", "run_id=strategy-mining-20261220"), seq_scan_pg=True
        )
        self.assertEqual([r[0] for r in gw_rows], ["tkt-1", "tkt-2"])
        self._run_dual("ops:read:d194a3672406ffcb", "ops", ("tkt-1", "sched-r1"))

    # ------------------------------------------------------------------
    # 6. learningTenYearRetentionReadiness.ts (ALL 15 datasets + system_meta + 5 static reads)
    # ------------------------------------------------------------------
    def test_06_learning_ten_year_retention_readiness_all_15_datasets(self) -> None:
        # system_meta:read:0945c629fcfd744a (existing table + missing table)
        _, ex_rows = self._run_dual("system_meta:read:0945c629fcfd744a", "learning", ("paired_nav_cold_objects_v1",))
        self.assertEqual(ex_rows, [("paired_nav_cold_objects_v1",)])
        self._run_dual("system_meta:read:0945c629fcfd744a", "learning", ("nonexistent_table_xyz",), allow_empty=True)

        # NAV cold storage tables
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "paired_nav_frozen_manifests_v1",
            ("snapshot_id", "signal_date", "source_run_id", "frozen_at", "payload_checksum", "part_count", "prospective", "snapshot_kind"),
            [("snap-1", "2026-12-20", "sr-1", "2026-12-20T00:00:00Z", "pc1", 1, 1, "allocation_context")],
        )
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "paired_nav_cold_objects_v1",
            ("snapshot_id", "payload_checksum", "object_key", "payload_bytes", "original_part_count", "view_kind", "view_checksum", "view_part_count", "verified_at", "retain_until"),
            [("snap-1", "pc1", "obj-1", 100, 1, "full", "vc1", 1, "2026-12-20T01:00:00Z", "2036-12-20")],
        )
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "paired_nav_frozen_parts_v1",
            ("snapshot_id", "part_no", "payload_text"),
            [("snap-1", 0, "abc"), ("snap-orphan", 0, "xyz")],
        )
        self._run_dual("learning:read:9c2028e55ca04a55", "learning", ())
        self._run_dual("learning:read:edd49b7ea1116ced", "learning", ())

        # Ops retention tables
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_retention_policies",
            ("policy_id", "domain", "dataset_pattern", "hot_retention_days", "cold_retention_days", "archive_store", "action", "hard_reference_protected", "version", "status", "approved_reason"),
            [("learning_lineage_v1", "learning", "*", 120, 3650, "r2", "archive_delete", 1, 1, "active", "approved")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_retention_runs",
            ("run_id", "policy_id", "business_date", "status", "scanned_rows", "archived_rows", "deleted_rows", "completed_at"),
            [("drr-1", "learning_lineage_v1", "2026-12-20", "success", 100, 80, 80, "2026-12-20 03:00:00")],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_retention_cursors",
            ("policy_id", "dataset_id", "status", "backlog_remaining", "updated_at"),
            [("learning_lineage_v1", "hot-drain:predictions", "cycle_complete", 0, "2026-12-20 03:00:00")],
        )
        self._run_dual("ops:read:69e2f0379033208c", "ops", ())
        self._run_dual("ops:read:bfbf58145b48bb13", "ops", ())
        self._run_dual("ops:read:96f15dbe1cc3ba72", "ops", (), ordered=False)

        # ALL 15 dynamic learning_lineage_v1 datasets via real buildInspectLearningDatasetPgSql!
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "predictions",
            ("stock_id", "model_name", "generated_at", "prediction_date", "horizon"),
            [(1, "m1", "2025-01-01T00:00:00Z", "2025-01-01", 5), (1, "m1", "2026-12-20T00:00:00Z", "2026-12-20", 5)],
        )
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "pit_factor_shadow_daily_v1",
            ("signal_date", "symbol", "industry", "taxonomy_snapshot_date", "taxonomy_checksum", "residual_momentum_rank", "breadth_rank", "flow_diffusion_rank", "research_base_score", "research_shadow_score", "residual_weight", "primary_horizon_sessions", "decision_effect", "factor_contract_version"),
            [
                ("2025-05-01", "2330", "semi", "2025-05-01", "c", 0.5, 0.5, 0.5, 0.5, 0.5, 0.1, 10, "none", "v1"),
                ("2026-12-20", "2330", "semi", "2026-12-20", "c", 0.7, 0.6, 0.5, 0.8, 0.85, 0.1, 10, "none", "v1"),
            ],
        )
        for case_key in sorted(k for k in COVERED_CASE_KEYS if k.startswith("learning:read:d4e7718ec0586f47::")):
            self._run_dual(case_key, "learning", ("2026-08-01",))

    # ------------------------------------------------------------------
    # 7. pitResidualFunnelEnrichment.ts (ALL 13 stmts -> 16 cases)
    # ------------------------------------------------------------------
    def test_07_pit_residual_funnel_enrichment(self) -> None:
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "screener_funnel_items",
            ("run_id", "date", "symbol", "name", "stage", "decision", "reason_code", "score_after", "rank"),
            [
                ("sfr-z-first", "2026-12-20", "2330", "TSMC", "pit_residual_momentum_shadow_base", "observe", "base", 88.5, 1),
                ("sfr-z-first", "2026-12-20", "2454", "MTK", "pit_residual_momentum_shadow_base", "observe", "base", 82.0, 2),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "queued_at"),
            [("2026-12-20", "post_pipeline_chain", "pe-run-1", "running", "2026-12-20 06:20:00")],
        )
        self._run_dual("ops:read:d8289e44f1298f8b", "ops", ("2026-12-20", "2026-12-20"))
        self._run_dual("ops:read:c3b7327ab9b2c16e", "ops", ("sfr-z-first", "pit_residual_momentum_shadow_base"))
        self._run_dual("ops:read:5887e8bad78b9daf", "ops", ("2026-12-20", "pe-run-1"))
        self._run_dual("ops:read:c47874c07ed437bf", "ops", ("2026-12-20",))
        self._run_dual(
            "ops:read:bb7e22f738b7812e",
            "ops",
            ("2026-12-20", None, None, "pit_residual_momentum_shadow_base", "l15_ml_slate_queue"),
            seq_scan_pg=True,
        )
        self._run_dual("learning:read:e59762205412d307::in1", "learning", ("2026-12-20",), ordered=False)
        self._run_dual("learning:read:e59762205412d307::in3", "learning", ("2025-05-01", "2026-12-20", "2026-12-21"), ordered=False)
        self._run_dual("learning:read:d6a59fd08b74a2e0", "learning", ("2026-12-20",))

        # Dynamic multi-row INSERT at rows=1, 3, 7 + DELETE + count + persistReceipt
        def _row_tuple(idx: int) -> tuple[Any, ...]:
            return (
                "sfr-z-first",
                "2026-12-20",
                f"23{idx:02d}",
                f"Stock{idx}",
                "pit_residual_momentum_shadow",
                "observe",
                "pit_residual_shadow_rank_up",
                80.0 + idx,
                80.0 + idx,
                idx,
                json.dumps({"evaluationStatus": "evaluable", "idx": idx}),
            )

        for n in (1, 3, 7):
            self._run_dual("ops:write:f439f81d3b28886c", "ops", ("sfr-z-first", "pit_residual_momentum_shadow"), allow_empty=True)
            params: list[Any] = []
            for i in range(1, n + 1):
                params.extend(_row_tuple(i))
            self._run_dual(f"ops:write:a5cd437600cb50b7::rows{n}", "ops", params, allow_empty=True)
            _, cnt = self._run_dual("ops:read:a6b97f81a145a3fe", "ops", ("sfr-z-first", "pit_residual_momentum_shadow"))
            self.assertEqual(cnt, [(n,)])

        self._run_dual(
            "ops:write:aca0ca0f1e8d21f9",
            "ops",
            ("2026-12-20", "sfr-z-first", "pe-run-1", "2026-12-20", "pit_residual_momentum_shadow_base", 7, 7, "success", None),
            allow_empty=True,
        )
        self._run_dual("ops:read:cb8eb291a52a7725", "ops", ("2026-12-20", "sfr-z-first"))
        self._run_dual("ops:read:38a60b024f5691f4", "ops", ("2026-12-20", "2026-12-20"))

    # ------------------------------------------------------------------
    # 8. retentionOrphanArchives.ts (ALL 7 domain release tables + DISTINCT tie-break + retire UPDATE)
    # ------------------------------------------------------------------
    def test_08_retention_orphan_archives(self) -> None:
        for dom in ("market", "learning", "execution", "ops", "research", "paper", "core"):
            tbl = f"{dom}_retention_releases_v1"
            _dual_insert(
                self.scons[dom],
                self.pg_conn,
                dom,
                tbl,
                ("artifact_id", "checksum", "dataset_id", "row_count"),
                [(f"art-rel-{dom}", "sha256:" + "a" * 64, "ds", 10)],
            )
            _, rows = self._run_dual(f"multi_domain:read:ff85c1be673b8830::{dom}", dom, (f"art-rel-{dom}",))
            self.assertEqual(rows, [(1,)])

        # Recent failed drain artifact IDs (valid JSON + malformed JSON + duplicate artifact_id + completed_at order)
        now_day = time.strftime("%Y-%m-%d", time.gmtime())
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_retention_runs",
            ("run_id", "policy_id", "business_date", "status"),
            [
                ("orf-r1", "learning_lineage_v1", now_day, "error"),
                ("orf-r2", "learning_lineage_v1", now_day, "error"),
                ("orf-r3", "learning_lineage_v1", now_day, "error"),
                ("orf-r4", "learning_lineage_v1", now_day, "error"),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "data_retention_run_items",
            ("run_id", "dataset_id", "status", "completed_at", "evidence_json"),
            [
                ("orf-r1", "hot-drain:predictions", "error", f"{now_day} 01:00:00", json.dumps({"artifact_id": "art-orf-z"})),
                ("orf-r2", "hot-drain:predictions", "error", f"{now_day} 02:00:00", json.dumps({"artifact_id": "art-orf-a"})),
                ("orf-r3", "hot-drain:predictions", "error", f"{now_day} 03:00:00", json.dumps({"artifact_id": "art-orf-z"})),
                ("orf-r4", "hot-drain:predictions", "error", f"{now_day} 04:00:00", "{malformed-json"),
            ],
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.data_retention_run_items SET status = status WHERE run_id = 'orf-r3'")
        self.pg_conn.commit()
        _, orf_rows = self._run_dual("ops:read:e0ff4b8152e1b5f9", "ops", ("hot-drain:predictions",), seq_scan_pg=True)
        self.assertEqual([r[0] for r in orf_rows], ["art-orf-z", "art-orf-a"])

        # Read + retire UPDATE
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "run_artifacts",
            ("artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id", "r2_key", "checksum", "schema_version", "created_at"),
            [("art-orf-z", "ten_year_cold_archive", "ready", "retention_learning_lineage_v1_predictions", "2026-12-20", "orf-r1", "k-orf", "sha256:" + "9" * 64, "d1-retention-hot-window-drain-v1", "2026-12-20 01:00:00")],
        )
        self._run_dual("ops:read:af66768b95756437", "ops", ("art-orf-z",))
        self._run_dual("ops:write:0982a6eb72badc7e", "ops", ("art-orf-z",), allow_empty=True)
        self._assert_table_parity(
            "ops",
            "run_artifacts",
            ("artifact_id", "retention_class", "retain_until", "updated_at"),
            "artifact_id ASC",
            clock_columns=("retain_until", "updated_at"),
        )

    # ------------------------------------------------------------------
    # 9. strategyDecisionEvidenceRecordedHealth.ts & strategyLearningRecoveryWatchdog.ts (10 reads + tie-breaks!)
    # ------------------------------------------------------------------
    def test_09_strategy_health_and_recovery_watchdog(self) -> None:
        # Tied (signal_date, updated_at) on strategy_label_matrix_runs_v4 -> SQLite reverse index scan yields legacy_rowid DESC!
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "strategy_label_matrix_runs_v4",
            ("producer_run_id", "signal_date", "status", "reference_candidate_count", "strategy_count", "expected_cell_count", "persisted_cell_count", "strategy_registry_checksum", "labeler_version", "reference_contract_version", "created_at", "updated_at", "summary_evaluable_rows"),
            [
                ("mr-z-first", "2026-12-20", "ready", 10, 5, 50, 50, "c", "v4", "rc", "2026-12-20 01:00:00", "2026-12-20 05:00:00", 48),
                ("mr-a-second", "2026-12-20", "ready", 10, 5, 50, 50, "c", "v4", "rc", "2026-12-20 01:00:00", "2026-12-20 05:00:00", 49),
            ],
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.strategy_label_matrix_runs_v4 SET expected_cell_count = expected_cell_count WHERE producer_run_id = 'mr-a-second'")
        self.pg_conn.commit()
        _, mr_rows = self._run_dual("learning:read:0d6c07643dcd87c4", "learning", ("2026-12-20",), seq_scan_pg=True)
        self.assertEqual(mr_rows[0][0], "mr-a-second")

        # Mutation RED on strategy_label_matrix_runs_v4 tie-breaker
        spec_mr = self.catalog["learning:read:0d6c07643dcd87c4"]
        mut_mr = spec_mr.pg_sql.replace(", mr.legacy_rowid DESC", "")
        with self.pg_conn.cursor() as cur:
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")
            _, mut_mr_rows = _pg_exec(cur, mut_mr, ("2026-12-20",))
        self.pg_conn.commit()
        self.assertNotEqual(mut_mr_rows[0][0], "mr-a-second", "Mutation RED FAILED on strategy_label_matrix_runs_v4 tie-breaker!")

        # Tied (as_of_date, created_at) with different status on strategy_redundancy_artifacts_v1
        _dual_insert(
            self.scons["learning"],
            self.pg_conn,
            "learning",
            "strategy_redundancy_artifacts_v1",
            ("artifact_id", "as_of_date", "status", "source_contract", "strategy_count", "paired_date_count", "edge_count", "effective_strategy_count", "graph_json", "evidence_artifact_id", "created_at"),
            [
                ("sim-z", "2026-12-20", "pass", "c", 10, 5, 0, 10, "{}", "ev-pass", "2026-12-20 05:00:00"),
                ("sim-a", "2026-12-20", "fail", "c", 10, 5, 0, 10, "{}", "ev-fail-1", "2026-12-20 05:00:00"),
                ("sim-b", "2026-12-20", "fail", "c", 10, 5, 0, 10, "{}", "ev-fail-2", "2026-12-20 05:00:00"),
            ],
        )
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.strategy_redundancy_artifacts_v1 SET edge_count = edge_count WHERE artifact_id = 'sim-a'")
        self.pg_conn.commit()
        _, sim_rows = self._run_dual("learning:read:e84336849e1ed644", "learning", ("2026-12-20",), seq_scan_pg=True)
        self.assertEqual(sim_rows[0], ("fail", "ev-fail-1"))

        # strategy_learning_runs + post_verify_chain
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "strategy_learning_runs",
            ("business_date", "canonical_run_id", "producer_run_id", "status", "expected_candidates", "processed_candidates", "strategy_count", "expected_decision_rows", "persisted_decision_rows", "lease_owner", "lease_expires_at", "attempt_count"),
            [
                ("2026-12-10", "slr-old", "mr-0", "running", 10, 10, 5, 50, 50, "worker-0", "2020-01-01 00:00:00", 1),
                ("2026-12-18", "slr-err", "mr-1", "error", 10, 5, 5, 50, 25, None, None, 2),
                ("2026-12-19", "slr-q", "mr-2", "queued", 10, 0, 5, 50, 0, None, None, 0),
                ("2026-12-20", "slr-ok", "mr-a-second", "success", 10, 10, 5, 50, 50, None, None, 1),
                ("2026-12-21", "slr-act", "mr-3", "running", 10, 2, 5, 50, 10, "worker-live", "2099-01-01 00:00:00", 1),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "pipeline_stage_runs",
            ("business_date", "stage", "canonical_run_id", "status", "lease_owner"),
            [
                ("2026-12-10", "post_verify_chain", "slr-old", "waiting", None),
                ("2026-12-18", "post_verify_chain", "slr-err", "waiting", None),
            ],
        )
        self._run_dual("ops:read:6acf512d93b94160", "ops", ("2026-12-20",))
        self._run_dual("ops:read:86d274f89869792b", "ops", ("2026-12-20",), seq_scan_pg=True)
        self._run_dual("ops:read:925c886afce4ca21", "ops", ("2026-12-20",))
        self._run_dual("ops:read:c722d890e0ab530a", "ops", ("2026-12-18", "2026-12-21", 5), seq_scan_pg=True)
        self._run_dual("ops:read:3bf9bdf146eb242e", "ops", ("2026-12-18", 1), seq_scan_pg=True)
        self._run_dual("ops:read:4fd08f5cbc99617f", "ops", ("2026-12-25",), seq_scan_pg=True)
        self._run_dual("ops:read:609a8137edc508e5", "ops", ("2026-12-18",))
        self._run_dual("ops:read:1f330f4d2cf05076", "ops", ("2026-12-18", "2026-12-21"), ordered=False)

    # ------------------------------------------------------------------
    # 10. monitoring/capacity.ts (TW +8h midnight precision) & monitoring/chain.ts (5 cases)
    # ------------------------------------------------------------------
    def test_10_monitoring_capacity_and_chain(self) -> None:
        # TW midnight edge cases: 15:59:59Z -> same day TW; 16:00:00Z -> next day TW; .999Z clamp; +08:00; bad ts
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "storage_capacity_daily",
            ("observed_date", "domain", "binding_name", "used_bytes", "max_bytes", "utilization_pct", "status", "measurement_source", "observed_at"),
            [
                ("2026-12-20", "ops", "OPS_DB", 1000, 10000, 0.1, "healthy", "d1_result_meta_size_after", "2026-12-20 15:59:59"),
                ("2026-12-21", "ops", "OPS_DB", 1100, 10000, 0.11, "healthy", "d1_result_meta_size_after", "2026-12-20T16:00:00.999Z"),
                ("2026-12-21", "learning", "LEARNING_DB", 2000, 10000, 0.2, "healthy", "d1_result_meta_size_after", "2026-12-21T06:55:00+08:00"),
                ("2026-12-21", "market", "MARKET_DB", 3000, 10000, 0.3, "healthy", "d1_result_meta_size_after", "2026-12-20 15:59:59"),  # mismatch (TW date is 12-20!)
                ("2026-12-21", "core", "CORE_DB", 4000, 10000, 0.4, "healthy", "d1_result_meta_size_after", "not-a-timestamp"),
            ],
        )
        _, cap_rows = self._run_dual("ops:read:0d33d9389bc5c787", "ops", ("2026-12-19",), ordered=False)
        self.assertEqual(len(cap_rows), 3)

        # monitoring/chain.ts: STATE_SQL + keyedHistory (d1, d3) + keyedTimeline (d1, d3)
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "ops_chain_stage_state_v1",
            ("business_date", "chain_id", "stage_id", "status", "updated_at"),
            [
                ("2026-12-20", "daily_readiness", "z-stage", "success", "2026-12-20T10:00:00Z"),
                ("2026-12-20", "daily_readiness", "a-stage", "success", "2026-12-20T09:00:00Z"),
                ("2026-12-19", "daily_readiness", "m-stage", "success", "2026-12-19T10:00:00Z"),
                ("2026-12-18", "daily_readiness", "b-stage", "error", "2026-12-18T10:00:00Z"),
            ],
        )
        _dual_insert(
            self.scons["ops"],
            self.pg_conn,
            "ops",
            "ops_chain_stage_transitions_v1",
            ("business_date", "chain_id", "stage_id", "transition_at", "to_status"),
            [
                ("2026-12-20", "daily_readiness", "z-stage", "2026-12-20T10:00:00Z", "success"),
                ("2026-12-20", "daily_readiness", "a-stage", "2026-12-20T09:00:00Z", "running"),
                ("2026-12-19", "daily_readiness", "m-stage", "2026-12-19T10:00:00Z", "success"),
                ("2026-12-18", "daily_readiness", "b-stage", "2026-12-18T10:00:00Z", "error"),
            ],
        )
        # Perturb heap order in PG + force seq-scan to prove exact PK order parity
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE ops.ops_chain_stage_state_v1 SET status = status WHERE business_date = '2026-12-20' AND stage_id = 'z-stage'")
            cur.execute("UPDATE ops.ops_chain_stage_transitions_v1 SET summary = summary WHERE business_date = '2026-12-20' AND stage_id = 'z-stage'")
        self.pg_conn.commit()
        self._run_dual("ops:read:e873a715f9c8ff77", "ops", ("2026-12-20", "2026-12-19", "daily_readiness"), seq_scan_pg=True)
        self._run_dual("ops:read:a85b7d90063be23a::d1", "ops", ("2026-12-20", "daily_readiness"), seq_scan_pg=True)
        self._run_dual("ops:read:a85b7d90063be23a::d3", "ops", ("2026-12-18", "2026-12-19", "2026-12-20", "daily_readiness"), seq_scan_pg=True)
        self._run_dual("ops:read:794338a2622e84c9::d1", "ops", ("2026-12-20", "daily_readiness"), seq_scan_pg=True)
        self._run_dual("ops:read:794338a2622e84c9::d3", "ops", ("2026-12-18", "2026-12-19", "2026-12-20", "daily_readiness"), seq_scan_pg=True)

    # ------------------------------------------------------------------
    # 11. 2-Connection PG16 Concurrency Race Tests (ALL 3 lock groups, BOTH orderings + Lock-Drop RED!)
    # ------------------------------------------------------------------
    def test_11_two_conn_race_pipeline_progress_both_orderings_and_lock_drop_red(self) -> None:
        _, to_sql, lk_sql = self.locks["pipeline_progress"]
        _, guard_sql = self.guards["pipeline_progress_for_share"]
        prog_sql = self.catalog["ops:write:b10f547a583c9248"].pg_sql
        close_parent_sql = "UPDATE ops.pipeline_stage_runs SET status = 'success' WHERE business_date = $1 AND stage = 'pipeline_execution'"

        def _seed_day(day: str) -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.pipeline_stage_runs WHERE business_date = %s", (day,))
                cur.execute(
                    "INSERT INTO ops.pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES (%s, 'pipeline_execution', 'race-r1', 'running')",
                    (day,),
                )
            self.pg_conn.commit()

        # Ordering A: Conn 1 holds lock + FOR SHARE + writes progress; Conn 2 (close parent) blocks until Conn 1 commits.
        day_a = "2026-12-25"
        _seed_day(day_a)
        p_a = json.dumps({"phase": "input_prep", "status": "running", "started_at": "2026-12-25T01:00:00Z", "phase_rank": 20, "execution_id": "e1", "completed": [], "executions": {"e1": []}})
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        c2_done = threading.Event()
        c2_started = threading.Event()
        c2_err: list[Exception] = []
        try:
            with c1.cursor() as cur1:
                cur1.execute(to_sql)
                _pg_exec(cur1, lk_sql, (day_a,))
                _, g_rows = _pg_exec(cur1, guard_sql, (day_a, "race-r1"))
                self.assertEqual(len(g_rows), 1)
                _, w_rows = _pg_exec(cur1, prog_sql, (p_a, "2026-12-25T01:00:00Z", "2026-12-25T01:01:00Z", day_a, "race-r1"))
                self.assertEqual(len(w_rows), 1)

            def _worker_c2() -> None:
                try:
                    with c2.cursor() as cur2:
                        cur2.execute(to_sql)
                        c2_started.set()
                        _pg_exec(cur2, lk_sql, (day_a,))
                        _pg_exec(cur2, close_parent_sql, (day_a,))
                    c2.commit()
                except Exception as exc:
                    c2_err.append(exc)
                finally:
                    c2_done.set()

            t = threading.Thread(target=_worker_c2)
            t.start()
            c2_started.wait(timeout=3)
            time.sleep(0.15)
            self.assertFalse(c2_done.is_set(), "Ordering A: Conn 2 MUST block on ops:pipeline_execution_stage lock!")
            c1.commit()
            t.join(timeout=5)
            self.assertEqual(c2_err, [])
            self.assertTrue(c2_done.is_set())
        finally:
            c1.close()
            c2.close()

        # Ordering B: Conn 2 acquires lock + closes parent first; Conn 1 blocks then sees parent terminal -> 0 rows written!
        day_b = "2026-12-26"
        _seed_day(day_b)
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        c1_done = threading.Event()
        c1_started = threading.Event()
        c1_res: list[int] = []
        try:
            with c2.cursor() as cur2:
                cur2.execute(to_sql)
                _pg_exec(cur2, lk_sql, (day_b,))
                _pg_exec(cur2, close_parent_sql, (day_b,))

            def _worker_c1() -> None:
                with c1.cursor() as cur1:
                    cur1.execute(to_sql)
                    c1_started.set()
                    _pg_exec(cur1, lk_sql, (day_b,))
                    _, g_rows = _pg_exec(cur1, guard_sql, (day_b, "race-r1"))
                    _, w_rows = _pg_exec(cur1, prog_sql, (p_a, "2026-12-26T01:00:00Z", "2026-12-26T01:01:00Z", day_b, "race-r1"))
                    c1_res.extend([len(g_rows), len(w_rows)])
                c1.commit()
                c1_done.set()

            t = threading.Thread(target=_worker_c1)
            t.start()
            c1_started.wait(timeout=3)
            time.sleep(0.15)
            self.assertFalse(c1_done.is_set(), "Ordering B: Conn 1 MUST block on ops:pipeline_execution_stage lock!")
            c2.commit()
            t.join(timeout=5)
            self.assertEqual(c1_res, [0, 0], "Ordering B: After parent closed, progress guard + write MUST emit 0 rows!")
        finally:
            c1.close()
            c2.close()

        # Lock-drop RED: WITHOUT advisory lock & FOR SHARE, Conn 1 reads parent='running' BEFORE Conn 2 closes parent,
        # demonstrating non-serialized interleaving (Conn 2 does NOT block while Conn 1 holds unguarded snapshot)!
        day_red = "2026-12-27"
        _seed_day(day_red)
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        try:
            with c1.cursor() as cur1:
                cur1.execute("SELECT status FROM ops.pipeline_stage_runs WHERE business_date = %s AND stage = 'pipeline_execution'", (day_red,))
                self.assertEqual(cur1.fetchone()[0], "running")
            with c2.cursor() as cur2:
                _pg_exec(cur2, close_parent_sql, (day_red,))
            c2.commit()
            # Without lock/FOR SHARE, Conn 2 closed parent without blocking while Conn 1 still believed it was running!
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT status FROM ops.pipeline_stage_runs WHERE business_date = %s AND stage = 'pipeline_execution'", (day_red,))
                self.assertEqual(cur.fetchone()[0], "success")
            c1.rollback()
        finally:
            c1.close()
            c2.close()

    def test_12_two_conn_race_cutover_completion_both_orderings_and_lock_drop_red(self) -> None:
        _, to_sql, lk_sql = self.locks["data_domain_cutover_completion"]
        _, epoch_lk = self.guards["cutover_completion_epoch_for_update"]
        _, cut_lk = self.guards["cutover_completion_cutover_for_update"]
        _, probe_lk = self.guards["cutover_completion_probe_for_share"]
        guard_sql = self.catalog["ops:read:2e0d793e2cf36dc1"].pg_sql
        u_epoch_sql = self.catalog["ops:write:e448fa7c89c36c55"].pg_sql
        u_cut_sql = self.catalog["ops:write:4f33763b84e04533"].pg_sql

        def _reset_learning_open() -> None:
            with self.pg_conn.cursor() as cur:
                cur.execute("UPDATE ops.data_domain_writer_epochs SET epoch = 7, writer_state = 'open' WHERE domain = 'learning'")
                cur.execute("UPDATE ops.data_domain_cutovers SET status = 'write_cutover', parity_checked_at = '2026-12-20T12:00:00Z' WHERE domain = 'learning'")
            self.pg_conn.commit()

        # Ordering A: Conn 1 completes cutover under lock; Conn 2 blocks, then guard FAILS (throws invalid JSON)
        _reset_learning_open()
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        c2_started = threading.Event()
        c2_done = threading.Event()
        c2_failed = []
        try:
            with c1.cursor() as cur1:
                cur1.execute(to_sql)
                _pg_exec(cur1, lk_sql, ("learning",))
                _pg_exec(cur1, epoch_lk)
                _pg_exec(cur1, cut_lk)
                _pg_exec(cur1, probe_lk, (7, "2026-12-20T12:00:00Z"))
                _pg_exec(cur1, guard_sql, ("write_cutover", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
                _pg_exec(cur1, u_epoch_sql, (7,))
                _pg_exec(cur1, u_cut_sql, ("write_cutover", "2026-12-20T12:00:00Z"))

            def _worker_c2() -> None:
                try:
                    with c2.cursor() as cur2:
                        cur2.execute(to_sql)
                        c2_started.set()
                        _pg_exec(cur2, lk_sql, ("learning",))
                        _pg_exec(cur2, guard_sql, ("write_cutover", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
                    c2.commit()
                except Exception as exc:
                    c2.rollback()
                    c2_failed.append(str(exc))
                finally:
                    c2_done.set()

            t = threading.Thread(target=_worker_c2)
            t.start()
            c2_started.wait(timeout=3)
            time.sleep(0.15)
            self.assertFalse(c2_done.is_set(), "Ordering A: Conn 2 MUST block on ops:data_domain_formal_cutover lock!")
            c1.commit()
            t.join(timeout=5)
            self.assertEqual(len(c2_failed), 1, "Ordering A: Conn 2 guard MUST fail after Conn 1 committed!")
        finally:
            c1.close()
            c2.close()

        # Ordering B: Conn 2 (competing writer bumping epoch 7 -> 8) acquires lock first; Conn 1 blocks then guard FAILS
        _reset_learning_open()
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        c1_started = threading.Event()
        c1_done = threading.Event()
        c1_failed = []
        try:
            with c2.cursor() as cur2:
                cur2.execute(to_sql)
                _pg_exec(cur2, lk_sql, ("learning",))
                cur2.execute("UPDATE ops.data_domain_writer_epochs SET epoch = 8 WHERE domain = 'learning'")

            def _worker_c1() -> None:
                try:
                    with c1.cursor() as cur1:
                        cur1.execute(to_sql)
                        c1_started.set()
                        _pg_exec(cur1, lk_sql, ("learning",))
                        _pg_exec(cur1, guard_sql, ("write_cutover", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
                    c1.commit()
                except Exception as exc:
                    c1.rollback()
                    c1_failed.append(str(exc))
                finally:
                    c1_done.set()

            t = threading.Thread(target=_worker_c1)
            t.start()
            c1_started.wait(timeout=3)
            time.sleep(0.15)
            self.assertFalse(c1_done.is_set(), "Ordering B: Conn 1 MUST block on ops:data_domain_formal_cutover lock!")
            c2.commit()
            t.join(timeout=5)
            self.assertEqual(len(c1_failed), 1, "Ordering B: Conn 1 guard MUST fail after epoch bumped to 8!")
        finally:
            c1.close()
            c2.close()

        # Lock-drop RED: without advisory/row lock, Conn 1 passes guard while Conn 2 bumps epoch without blocking
        _reset_learning_open()
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        try:
            with c1.cursor() as cur1:
                _, g = _pg_exec(cur1, guard_sql, ("write_cutover", "2026-12-20T12:00:00Z", 7, 7, "2026-12-20T12:00:00Z"))
                self.assertEqual(g, [("{}" ,)])
            with c2.cursor() as cur2:
                cur2.execute("UPDATE ops.data_domain_writer_epochs SET epoch = 8 WHERE domain = 'learning'")
            c2.commit()
            # Conn 1 passed the guard, yet its UPDATE matches 0 rows (split-brain CAS failure!)
            with c1.cursor() as cur1:
                _pg_exec(cur1, u_epoch_sql, (7,))
                self.assertEqual(cur1.rowcount, 0)
            c1.rollback()
        finally:
            c1.close()
            c2.close()

    def test_13_two_conn_race_pit_residual_enrichment_both_orderings_and_lock_drop_red(self) -> None:
        _, to_sql, lk_sql = self.locks["pit_residual_funnel_enrichment"]
        _, row_lk = self.guards["pit_residual_funnel_items_for_update"]
        del_sql = self.catalog["ops:write:f439f81d3b28886c"].pg_sql
        ins_sql = self.catalog["ops:write:a5cd437600cb50b7::rows1"].pg_sql
        stage = "pit_residual_momentum_shadow"

        def _row(run_id: str, sym: str) -> tuple[Any, ...]:
            return (run_id, "2026-12-20", sym, "N", stage, "observe", "pit_residual_shadow_rank_up", 80.0, 80.0, 1, "{}")

        def _count(run_id: str) -> int:
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM ops.screener_funnel_items WHERE run_id = %s AND stage = %s", (run_id, stage))
                cnt = int(cur.fetchone()[0])
            self.pg_conn.commit()
            return cnt

        # Seed parent screener_funnel_runs rows to satisfy screener_funnel_items_fk1
        with self.pg_conn.cursor() as cur:
            for rid in ("race-pit-A", "race-pit-B", "race-pit-RED"):
                cur.execute(
                    "INSERT INTO ops.screener_funnel_runs (run_id, date, status, universe_count, candidate_count, final_count) VALUES (%s, '2026-12-20', 'success', 10, 1, 1) ON CONFLICT (run_id) DO NOTHING",
                    (rid,),
                )
        self.pg_conn.commit()

        # Ordering A & B with advisory lock + FOR UPDATE -> final count is EXACTLY 1 (zero duplicates!)
        for run_id, sym1, sym2 in (("race-pit-A", "2330", "2454"), ("race-pit-B", "2454", "2330")):
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM ops.screener_funnel_items WHERE run_id = %s AND stage = %s", (run_id, stage))
            self.pg_conn.commit()

            c1 = psycopg.connect(self.dsn)
            c2 = psycopg.connect(self.dsn)
            c2_started = threading.Event()
            c2_done = threading.Event()
            try:
                with c1.cursor() as cur1:
                    cur1.execute(to_sql)
                    _pg_exec(cur1, lk_sql, (run_id,))
                    _pg_exec(cur1, row_lk, (run_id, stage))
                    _pg_exec(cur1, del_sql, (run_id, stage))
                    _pg_exec(cur1, ins_sql, _row(run_id, sym1))

                def _worker_c2() -> None:
                    with c2.cursor() as cur2:
                        cur2.execute(to_sql)
                        c2_started.set()
                        _pg_exec(cur2, lk_sql, (run_id,))
                        _pg_exec(cur2, row_lk, (run_id, stage))
                        _pg_exec(cur2, del_sql, (run_id, stage))
                        _pg_exec(cur2, ins_sql, _row(run_id, sym2))
                    c2.commit()
                    c2_done.set()

                t = threading.Thread(target=_worker_c2)
                t.start()
                c2_started.wait(timeout=3)
                time.sleep(0.15)
                self.assertFalse(c2_done.is_set(), f"{run_id}: Conn 2 MUST block on ops:pit_residual_funnel_enrichment lock!")
                c1.commit()
                t.join(timeout=5)
                self.assertEqual(_count(run_id), 1, f"{run_id}: Locked concurrent enrichment MUST leave exactly 1 row!")
            finally:
                c1.close()
                c2.close()

        # Lock-drop RED: WITHOUT advisory lock on empty table, BOTH connections DELETE 0 rows and INSERT 1 row -> 2 DUPLICATE ROWS!
        run_red = "race-pit-RED"
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM ops.screener_funnel_items WHERE run_id = %s AND stage = %s", (run_red, stage))
        self.pg_conn.commit()
        c1 = psycopg.connect(self.dsn)
        c2 = psycopg.connect(self.dsn)
        try:
            with c1.cursor() as cur1:
                _pg_exec(cur1, del_sql, (run_red, stage))
                _pg_exec(cur1, ins_sql, _row(run_red, "2330"))
            with c2.cursor() as cur2:
                _pg_exec(cur2, del_sql, (run_red, stage))
                _pg_exec(cur2, ins_sql, _row(run_red, "2330"))
            c1.commit()
            c2.commit()
            self.assertEqual(_count(run_red), 2, "Lock-drop RED FAILED: unlocked concurrent enrichment MUST duplicate rows (count=2)!")
        finally:
            c1.close()
            c2.close()

    # ------------------------------------------------------------------
    # 12. Final coverage assertion + SHA-256 lockfile write/verify
    # ------------------------------------------------------------------
    def test_99_all_114_cases_verified_and_sha_lockfile(self) -> None:
        missing = COVERED_CASE_KEYS - self.__class__.verified_cases
        extra = self.__class__.verified_cases - COVERED_CASE_KEYS
        self.assertEqual(missing, set(), f"Uncovered live cases: {sorted(missing)}")
        self.assertEqual(extra, set(), f"Unexpected extra live cases: {sorted(extra)}")

        entries: dict[str, tuple[str, str]] = {k: (v.d1_sql, v.pg_sql) for k, v in self.catalog.items()}
        for lk_name, (_rel, to_sql, lk_sql) in self.locks.items():
            entries[f"lock:{lk_name}:timeout"] = ("", to_sql)
            entries[f"lock:{lk_name}:advisory"] = ("", lk_sql)
        for g_name, (_rel, g_sql) in self.guards.items():
            entries[f"guard:{g_name}"] = ("", g_sql)

        if os.environ.get("WRITE_P3_OPS_B4_SHA_LOCK") == "1":
            write_parity_sha_lockfile(P3_OPS_B4_SHA_LOCK_PATH, entries)
        diffs = verify_parity_sha_lockfile(P3_OPS_B4_SHA_LOCK_PATH, entries)
        self.assertEqual(diffs, [], f"SHA-256 lockfile mismatch: {diffs}")


if __name__ == "__main__":
    unittest.main()
