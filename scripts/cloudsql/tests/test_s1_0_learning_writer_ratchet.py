#!/usr/bin/env python3
"""S1-0 (Card #784): Offline CI ratchet & verification tests for learning writer inventory.

Runs automatically in GitHub CI (`ci/run_suite.sh`, `controller-1` shard).
Verifies:
  1. Learning writer inventory ratchet (static + dynamic writes; deleting a registered writer or
     adding an unregistered static/dynamic writer turns RED).
  2. Learning D1 binding `.exec(` / `.dump(` ratchet (§10-2; zero hits on main; synthetic
     learning `.exec(` / `.dump(` calls turn RED while RegExp `.exec(` stays GREEN).
  3. Q4 learning D1 -> PG migration pair ratchet (SPEC §3.10 / §9a Q4; green on main; adding an
     unpaired learning migration, SQLite-only PG syntax, or trigger function missing
     `SET search_path = learning, pg_temp` turns RED; valid PG counterpart turns GREEN).
  4. Runtime DDL 100% present in PG learning DDL (`build_pg_ddl.py`).
  5. Verification evidence JSON (`s1_0_verification_evidence.json`) consistency and exact path:line
     existence for Modal, native paper host, atomic population read-only, runtime DDL, node-runner
     `CF_D1_OPS_DB_ID` env, controller KV write client, and §10-5 multi-row id-less INSERTs.
  6. Per-process / per-job written table lists cover Worker, all 4 node-runner processes,
     controller service, and all 10 Cloud Run Jobs from `tools/application_job_inventory.py`.
  7. `catchup_keyrange_overrides.json` draft references only real learning tables, columns,
     indexes, and source files.
"""
from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

import scan_learning_writers as slw  # noqa: E402


def _make_synthetic_repo(tmp: Path) -> Path:
    """Create a minimal synthetic repo reusing real learning.sql + s1_exclusions.json."""
    (tmp / "worker" / "domain-schemas").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "worker" / "domain-schemas" / "learning.sql",
        tmp / "worker" / "domain-schemas" / "learning.sql",
    )
    (tmp / "scripts" / "cloudsql").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "scripts" / "cloudsql" / "s1_exclusions.json",
        tmp / "scripts" / "cloudsql" / "s1_exclusions.json",
    )
    (tmp / "worker" / "src" / "lib").mkdir(parents=True)
    return tmp


class TestS10LearningWriterRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.inventory = json.loads(slw.DEFAULT_INVENTORY_PATH.read_text(encoding="utf-8"))
        cls.evidence = json.loads(slw.DEFAULT_EVIDENCE_PATH.read_text(encoding="utf-8"))
        cls.overrides = json.loads(
            (SCRIPT_DIR / "catchup_keyrange_overrides.json").read_text(encoding="utf-8")
        )
        cls.schema_info = slw.load_learning_schema_info(REPO_ROOT)

    def test_1_inventory_ratchet_passes_on_main(self) -> None:
        res = slw.check_inventory_ratchet(REPO_ROOT)
        self.assertTrue(res["ok"], f"Inventory ratchet failed on main: {res['errors']}")
        self.assertGreaterEqual(res["live_static_count"], 280)
        self.assertEqual(self.inventory["summary"]["dynamic_unresolved_count"], 0)
        self.assertEqual(self.inventory["learning_table_count"], 145)

    def test_2_mutation_deleting_registered_writer_fails_ratchet(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mutated = json.loads(slw.DEFAULT_INVENTORY_PATH.read_text(encoding="utf-8"))
            removed = mutated["static_writers"].pop(0)
            mut_path = Path(td) / "mutated_inventory.json"
            mut_path.write_text(json.dumps(mutated), encoding="utf-8")

            res = slw.check_inventory_ratchet(REPO_ROOT, inventory_path=mut_path)
            self.assertFalse(res["ok"], "Deleting a registered writer MUST fail the ratchet")
            joined = "\n".join(res["errors"])
            self.assertIn(removed["file"], joined)
            self.assertIn(removed["table"], joined)

    def test_3_mutation_adding_unregistered_static_and_dynamic_writers_fail(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            syn = _make_synthetic_repo(Path(td))
            sample_ts = syn / "worker" / "src" / "lib" / "registeredWriter.ts"
            sample_ts.write_text(
                "export async function writeOk(db: D1Database) {\n"
                "  await db.prepare('INSERT INTO predictions (stock_id) VALUES (?)').bind(1).run()\n"
                "}\n",
                encoding="utf-8",
            )
            inv = slw.scan_learning_writers(syn, include_closures=False)
            inv_path = syn / "scripts" / "cloudsql" / "learning_writer_inventory.json"
            inv_path.write_text(json.dumps(inv), encoding="utf-8")
            self.assertTrue(slw.check_inventory_ratchet(syn, inv_path)["ok"])

            # Gitignored CI build output under ml-controller/worker-dist/ must be ignored.
            compiled_dir = syn / "ml-controller" / "worker-dist" / "src" / "lib"
            compiled_dir.mkdir(parents=True)
            (compiled_dir / "compiledWriter.js").write_text(
                "export function f(db) { return db.prepare('INSERT INTO predictions (stock_id) VALUES (?)') }\n",
                encoding="utf-8",
            )
            self.assertTrue(slw.check_inventory_ratchet(syn, inv_path)["ok"])

            # Mutation A: add an unregistered static learning writer
            rogue = syn / "worker" / "src" / "lib" / "rogueWriter.ts"
            rogue.write_text(
                "export async function sneak(db: D1Database) {\n"
                "  await db.prepare('UPDATE strategy_spec_registry SET status=? WHERE strategy_id=?').run()\n"
                "}\n",
                encoding="utf-8",
            )
            res_static = slw.check_inventory_ratchet(syn, inv_path)
            self.assertFalse(res_static["ok"])
            self.assertIn("rogueWriter.ts", "\n".join(res_static["errors"]))
            rogue.unlink()

            # Mutation B: add an unregistered dynamic SQL write
            rogue_dyn = syn / "worker" / "src" / "lib" / "rogueDynamic.ts"
            rogue_dyn.write_text(
                "export async function sneakDyn(db: D1Database, tbl: string) {\n"
                "  await db.prepare(`DELETE FROM ${tbl} WHERE id = ?`).bind(1).run()\n"
                "}\n",
                encoding="utf-8",
            )
            res_dyn = slw.check_inventory_ratchet(syn, inv_path)
            self.assertFalse(res_dyn["ok"])
            self.assertIn("Unresolved dynamic SQL write", "\n".join(res_dyn["errors"]))

    def test_4_forbidden_learning_d1_exec_dump_zero_on_main_and_mutation_fails(self) -> None:
        main_hits = slw.scan_forbidden_learning_d1_methods(REPO_ROOT)
        self.assertEqual(main_hits, [], f"Forbidden .exec/.dump on learning D1 found: {main_hits}")

        with tempfile.TemporaryDirectory() as td:
            syn = _make_synthetic_repo(Path(td))
            # Safe file: RegExp .exec() must NOT trigger false positives.
            safe_ts = syn / "worker" / "src" / "lib" / "safeRegex.ts"
            safe_ts.write_text(
                "const DATE_RE = /^(\\d{4})-(\\d{2})-(\\d{2})$/\n"
                "export function parseDate(s: string) {\n"
                "  const m1 = DATE_RE.exec(s)\n"
                "  const m2 = /foo(\\d+)/.exec(s)\n"
                "  return [m1, m2]\n"
                "}\n",
                encoding="utf-8",
            )
            self.assertEqual(slw.scan_forbidden_learning_d1_methods(syn), [])

            # Mutation 1: direct env.LEARNING_DB.exec(...)
            bad1 = syn / "worker" / "src" / "lib" / "badExecDirect.ts"
            bad1.write_text(
                "export async function bad(env: any) { return env.LEARNING_DB.exec('DELETE FROM predictions') }\n",
                encoding="utf-8",
            )
            hits1 = slw.scan_forbidden_learning_d1_methods(syn)
            self.assertEqual(len(hits1), 1)
            self.assertEqual(hits1[0]["method"], "exec")
            bad1.unlink()

            # Mutation 2: aliased variable + .dump()
            bad2 = syn / "worker" / "src" / "lib" / "badDumpAliased.ts"
            bad2.write_text(
                "export async function bad(env: any) {\n"
                "  const learningDb = databaseForDataDomain(env, 'learning')\n"
                "  await learningDb.exec('VACUUM')\n"
                "  return learningDb.dump()\n"
                "}\n",
                encoding="utf-8",
            )
            hits2 = slw.scan_forbidden_learning_d1_methods(syn)
            self.assertEqual({h["method"] for h in hits2}, {"exec", "dump"})

    def test_5_q4_learning_migration_pg_pairs_green_and_mutations_fail(self) -> None:
        res_main = slw.check_learning_migration_pg_pairs(REPO_ROOT)
        self.assertTrue(res_main["ok"], f"Q4 migration ratchet failed on main: {res_main['errors']}")
        self.assertEqual(res_main["baseline_count"], 83)
        self.assertEqual(res_main["missing_pg_counterparts"], [])

        with tempfile.TemporaryDirectory() as td:
            syn = Path(td)
            d1_dir = syn / "worker" / "domain-migrations" / "learning"
            pg_dir = syn / "scripts" / "cloudsql" / "pg_migrations" / "learning"
            shutil.copytree(REPO_ROOT / "worker" / "domain-migrations" / "learning", d1_dir)
            pg_dir.mkdir(parents=True)
            manifest_path = syn / "scripts" / "cloudsql" / "learning_pg_migration_manifest.json"
            shutil.copy2(slw.DEFAULT_MIGRATION_MANIFEST_PATH, manifest_path)

            # Mutation A: add a new learning D1 migration WITHOUT a PG counterpart -> FAIL
            new_d1 = d1_dir / "0085_test_new_index.sql"
            new_d1.write_text(
                "CREATE INDEX IF NOT EXISTS idx_test_q4 ON predictions(prediction_date);\n",
                encoding="utf-8",
            )
            res_missing = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertFalse(res_missing["ok"])
            self.assertEqual(res_missing["missing_pg_counterparts"], ["0085_test_new_index.sql"])

            # Mutation B: add PG counterpart with SQLite-only syntax -> FAIL
            new_pg = pg_dir / "0085_test_new_index.sql"
            new_pg.write_text(
                "CREATE TABLE learning.bad_tbl (id INTEGER PRIMARY KEY AUTOINCREMENT);\n",
                encoding="utf-8",
            )
            res_sqlite = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertFalse(res_sqlite["ok"])
            self.assertIn("AUTOINCREMENT", "\n".join(res_sqlite["errors"]))

            # Mutation C: add trigger function without SET search_path = learning, pg_temp -> FAIL
            new_pg.write_text(
                "CREATE OR REPLACE FUNCTION learning.trg_bad() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;\n",
                encoding="utf-8",
            )
            res_sp = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertFalse(res_sp["ok"])
            self.assertIn("SET search_path = learning, pg_temp", "\n".join(res_sp["errors"]))

            # Valid PG counterpart (with search_path on trigger function) -> PASS
            new_pg.write_text(
                "CREATE INDEX IF NOT EXISTS idx_test_q4 ON learning.predictions(prediction_date);\n"
                "CREATE OR REPLACE FUNCTION learning.trg_ok() RETURNS TRIGGER LANGUAGE plpgsql "
                "SET search_path = learning, pg_temp AS $$ BEGIN RETURN NEW; END; $$;\n",
                encoding="utf-8",
            )
            res_valid = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertTrue(res_valid["ok"], f"Valid Q4 PG migration failed: {res_valid['errors']}")

    def test_6_runtime_ddl_100_percent_in_pg_ddl(self) -> None:
        ddl_res = slw.verify_runtime_ddl_in_pg_ddl(REPO_ROOT)
        self.assertTrue(ddl_res["all_present_in_pg_ddl"], f"Missing runtime DDL in PG: {ddl_res['missing_from_pg']}")
        self.assertGreaterEqual(ddl_res["worker_create_objects"], 36)
        self.assertGreaterEqual(ddl_res["worker_alter_columns"], 6)
        self.assertEqual(ddl_res["missing_from_pg"], [])

    def test_7_verification_evidence_json_complete_and_citations_exist(self) -> None:
        vers = self.evidence["verifications"]
        self.assertFalse(vers["modal_runtime_learning_writes"]["writes_learning_at_runtime"])
        self.assertFalse(vers["native_paper_host_learning_writes"]["writes_learning_d1"])
        self.assertTrue(vers["atomic_population_read_only"]["is_read_only_on_learning"])
        self.assertFalse(vers["atomic_population_read_only"]["escalation_to_sa_required"])
        self.assertTrue(vers["runtime_ddl_in_pg_ddl"]["all_present_in_pg_ddl"])
        self.assertTrue(vers["node_runner_ops_d1_env"]["has_ops_d1_env_in_deploy_and_node"])
        self.assertFalse(vers["controller_kv_write_client"]["has_existing_kv_write_client"])
        self.assertEqual(vers["multi_row_idless_inserts_s10_5"]["rowid_alias_multi_row_idless_sites"], [])

        # Every file:line citation must reference an existing file in the repo.
        path_re = re.compile(r"((?:worker|ml-controller|ml-service|scripts|tools|deploy_ml_controller)[^\s(),]*?\.(?:ts|py|sh|sql|json)):(\d+)")
        cited_count = 0
        for key, block in vers.items():
            if not isinstance(block, dict):
                continue
            for item in block.get("evidence", []):
                for m in path_re.finditer(item):
                    rel_path, line_no = m.group(1), int(m.group(2))
                    full = REPO_ROOT / rel_path
                    self.assertTrue(full.is_file(), f"Evidence citation missing file: {rel_path} (in {key})")
                    line_count = len(full.read_text(encoding="utf-8-sig", errors="replace").splitlines())
                    self.assertLessEqual(line_no, line_count, f"Line out of range: {rel_path}:{line_no}")
                    cited_count += 1
        self.assertGreaterEqual(cited_count, 20)

    def test_8_process_table_lists_cover_worker_node_runners_and_all_application_jobs(self) -> None:
        import application_job_inventory as aji  # type: ignore[import-not-found]

        ptl = self.inventory["process_table_lists"]
        self.assertIn("worker", ptl)
        self.assertGreater(len(ptl["worker"]["tables"]), 40)
        for nr in ("node:screener", "node:s12", "node:atomic", "node:native_paper"):
            self.assertIn(nr, ptl)
        self.assertFalse(ptl["node:atomic"]["runtime_learning_writes_possible"])
        self.assertFalse(ptl["node:native_paper"]["runtime_learning_writes_possible"])
        self.assertGreater(len(ptl["node:screener"]["tables"]), 15)
        self.assertGreater(len(ptl["node:s12"]["tables"]), 5)

        self.assertIn("controller:service", ptl)
        for job_name in aji.application_jobs():
            key = f"controller:{job_name}"
            self.assertIn(key, ptl, f"Missing process_table_lists entry for Cloud Run job {job_name}")

    def test_9_retention_writers_explicitly_tagged_for_stage3(self) -> None:
        ret = self.inventory["retention_writers"]
        files = {r["file"] for r in ret}
        for expected in (
            "worker/src/lib/retentionExactRows.ts",
            "worker/src/lib/retentionSourceRelease.ts",
            "worker/src/lib/retentionPredictionColdStats.ts",
            "worker/src/lib/retentionS12ReplayRelease.ts",
            "worker/src/lib/learningReleasedDateFloor.ts",
            "worker/src/lib/auditJsonArchive.ts",
            "ml-controller/services/oof_hot_archive.py",
            "ml-controller/services/paired_nav_cold.py",
            "ml-controller/services/paired_nav_orphan_archive.py",
        ):
            self.assertIn(expected, files, f"Missing retention tag for {expected}")

    def test_10_catchup_keyrange_overrides_valid_against_learning_schema(self) -> None:
        tables = self.overrides["tables"]
        self.assertGreaterEqual(len(tables), 11)
        path_re = re.compile(r"((?:worker|ml-controller|scripts|tools)/[^\s():]+):(\d+)")
        for tbl, spec in tables.items():
            self.assertIn(tbl, self.schema_info["tables"], f"Override table not in learning schema: {tbl}")
            self.assertEqual(spec["catchup_class"], "full")
            col = spec["window_column"]
            self.assertIn(col, self.schema_info["columns_by_table"][tbl], f"Invalid window_column {tbl}.{col}")
            self.assertTrue(spec["supporting_indexes"], f"Missing supporting_indexes for {tbl}")
            for idx_name in spec["supporting_indexes"]:
                if idx_name.startswith("PRIMARY KEY"):
                    continue
                self.assertIn(idx_name.lower(), self.schema_info["indexes_by_name"], f"Unknown index {idx_name}")
                self.assertEqual(
                    self.schema_info["indexes_by_name"][idx_name.lower()]["table"].lower(),
                    tbl,
                    f"Index {idx_name} does not belong to {tbl}",
                )
            self.assertTrue(spec["where_evidence"], f"Missing where_evidence for {tbl}")
            for ev in spec["where_evidence"]:
                m = path_re.search(ev)
                self.assertIsNotNone(m, f"where_evidence lacks path:line citation: {ev}")
                assert m is not None
                self.assertTrue((REPO_ROOT / m.group(1)).is_file(), f"Cited file missing: {m.group(1)}")


if __name__ == "__main__":
    unittest.main()
