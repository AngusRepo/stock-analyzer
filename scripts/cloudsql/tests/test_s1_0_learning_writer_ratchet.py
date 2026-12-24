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
import sqlite3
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

    def test_1_inventory_and_evidence_ratchets_pass_live_on_main(self) -> None:
        res = slw.check_inventory_ratchet(REPO_ROOT, include_closures=True)
        self.assertTrue(res["ok"], f"Inventory ratchet failed on main: {res['errors']}")
        self.assertGreater(res["live_static_count"], 0)
        live_inv = res["live_inventory"]
        self.assertEqual(live_inv["summary"]["dynamic_unresolved_count"], 0)

        # CR F5: table-by-table set comparison against live schema (zero hardcoded table count).
        live_schema_tables = set(self.schema_info["tables"])
        self.assertGreater(len(live_schema_tables), 0)
        written_tables = set(live_inv["written_learning_tables"])
        unwritten_tables = set(live_inv["unwritten_learning_tables"])
        self.assertTrue(written_tables.isdisjoint(unwritten_tables))
        self.assertEqual(written_tables | unwritten_tables, live_schema_tables)
        self.assertEqual(live_inv["learning_table_count"], len(live_schema_tables))
        committed_tables = set(self.inventory["written_learning_tables"]) | set(
            self.inventory["unwritten_learning_tables"]
        )
        self.assertEqual(committed_tables, live_schema_tables)

        ev_res = slw.check_verification_evidence_ratchet(
            REPO_ROOT,
            live_inventory=live_inv,
        )
        self.assertTrue(ev_res["ok"], f"Verification evidence ratchet failed on main: {ev_res['errors']}")

    def test_2_mutation_deleting_registered_writer_or_tampering_closures_fails_ratchet(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # 2a. Deleting a registered static writer MUST fail.
            mutated = json.loads(slw.DEFAULT_INVENTORY_PATH.read_text(encoding="utf-8"))
            removed = mutated["static_writers"].pop(0)
            mut_path = Path(td) / "mutated_inventory.json"
            mut_path.write_text(json.dumps(mutated), encoding="utf-8")

            res = slw.check_inventory_ratchet(REPO_ROOT, inventory_path=mut_path, include_closures=True)
            self.assertFalse(res["ok"], "Deleting a registered writer MUST fail the ratchet")
            joined = "\n".join(res["errors"])
            self.assertIn(removed["file"], joined)
            self.assertIn(removed["table"], joined)

            # 2b. CR F2: tampering committed `process_table_lists` MUST fail live closure check.
            mutated_ptl = json.loads(slw.DEFAULT_INVENTORY_PATH.read_text(encoding="utf-8"))
            mutated_ptl["process_table_lists"]["node:s12"]["tables"].pop(0)
            ptl_path = Path(td) / "mutated_ptl_inventory.json"
            ptl_path.write_text(json.dumps(mutated_ptl), encoding="utf-8")
            res_ptl = slw.check_inventory_ratchet(REPO_ROOT, inventory_path=ptl_path, include_closures=True)
            self.assertFalse(res_ptl["ok"], "Tampering process_table_lists MUST fail live ratchet")
            self.assertIn("process_table_lists[node:s12].tables drift", "\n".join(res_ptl["errors"]))

            # 2c. CR F2: tampering committed `s1_0_verification_evidence.json` MUST fail live evidence ratchet.
            mutated_ev = json.loads(slw.DEFAULT_EVIDENCE_PATH.read_text(encoding="utf-8"))
            mutated_ev["verifications"]["atomic_population_read_only"]["is_read_only_on_learning"] = False
            ev_path = Path(td) / "mutated_evidence.json"
            ev_path.write_text(json.dumps(mutated_ev), encoding="utf-8")
            res_ev = slw.check_verification_evidence_ratchet(REPO_ROOT, evidence_path=ev_path)
            self.assertFalse(res_ev["ok"], "Tampering verification evidence MUST fail live ratchet")
            self.assertIn("atomic_population_read_only.is_read_only_on_learning", "\n".join(res_ev["errors"]))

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
            inv = slw.scan_learning_writers(syn, include_closures=True)
            inv_path = syn / "scripts" / "cloudsql" / "learning_writer_inventory.json"
            inv_path.write_text(json.dumps(inv), encoding="utf-8")
            self.assertTrue(slw.check_inventory_ratchet(syn, inv_path, include_closures=True)["ok"])

            # Gitignored CI build output under ml-controller/worker-dist/ must be ignored.
            compiled_dir = syn / "ml-controller" / "worker-dist" / "src" / "lib"
            compiled_dir.mkdir(parents=True)
            (compiled_dir / "compiledWriter.js").write_text(
                "export function f(db) { return db.prepare('INSERT INTO predictions (stock_id) VALUES (?)') }\n",
                encoding="utf-8",
            )
            self.assertTrue(slw.check_inventory_ratchet(syn, inv_path, include_closures=True)["ok"])

            # Mutation A: add an unregistered static learning writer
            rogue = syn / "worker" / "src" / "lib" / "rogueWriter.ts"
            rogue.write_text(
                "export async function sneak(db: D1Database) {\n"
                "  await db.prepare('UPDATE strategy_spec_registry SET status=? WHERE strategy_id=?').run()\n"
                "}\n",
                encoding="utf-8",
            )
            res_static = slw.check_inventory_ratchet(syn, inv_path, include_closures=True)
            self.assertFalse(res_static["ok"])
            self.assertIn("rogueWriter.ts", "\n".join(res_static["errors"]))
            rogue.unlink()

            # Mutation B: add an unregistered template-literal dynamic SQL write
            rogue_dyn = syn / "worker" / "src" / "lib" / "rogueDynamic.ts"
            rogue_dyn.write_text(
                "export async function sneakDyn(db: D1Database, tbl: string) {\n"
                "  await db.prepare(`DELETE FROM ${tbl} WHERE id = ?`).bind(1).run()\n"
                "}\n",
                encoding="utf-8",
            )
            res_dyn = slw.check_inventory_ratchet(syn, inv_path, include_closures=True)
            self.assertFalse(res_dyn["ok"])
            self.assertIn("Unresolved dynamic SQL write", "\n".join(res_dyn["errors"]))
            rogue_dyn.unlink()

            # Mutation C: string concatenation dynamic SQL write (`'DELETE FROM ' + tbl`)
            rogue_concat = syn / "worker" / "src" / "lib" / "rogueConcat.ts"
            rogue_concat.write_text(
                "export async function sneakConcat(db: D1Database, tbl: string) {\n"
                "  await db.prepare('DELETE FROM ' + tbl + ' WHERE id = ?').bind(1).run()\n"
                "}\n",
                encoding="utf-8",
            )
            res_concat = slw.check_inventory_ratchet(syn, inv_path, include_closures=True)
            self.assertFalse(res_concat["ok"])
            self.assertIn("<concat>", "\n".join(res_concat["errors"]))
            rogue_concat.unlink()

            # Mutation D: exact (file, verb, table) site exemption MUST NOT exempt new writes in the same file.
            rev_ts = syn / "worker" / "src" / "lib" / "dataDomainControlRevision.ts"
            rev_ts.write_text(
                "export async function sneakInExemptFile(db: D1Database) {\n"
                "  await db.prepare('INSERT INTO data_domain_control_revisions (k) VALUES (?)').run()\n"
                "  await db.prepare('UPDATE strategy_spec_registry SET status=? WHERE strategy_id=?').run()\n"
                "}\n",
                encoding="utf-8",
            )
            rev_scan = slw.scan_learning_writers(syn, include_closures=False)
            rev_rows = [r for r in rev_scan["static_writers"] if r["file"] == "worker/src/lib/dataDomainControlRevision.ts"]
            by_tbl = {r["table"]: r["writes_learning_db"] for r in rev_rows}
            self.assertFalse(by_tbl["data_domain_control_revisions"])
            self.assertTrue(by_tbl["strategy_spec_registry"])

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
            bad2.unlink()

            # Mutation 3: destructured `const { LEARNING_DB } = env`, renamed destructuring,
            # parameter destructuring, and TS non-null assertion `env.LEARNING_DB!.exec(`.
            bad3 = syn / "worker" / "src" / "lib" / "badDestructureAndNonNull.ts"
            bad3.write_text(
                "export async function f1(env: any) {\n"
                "  const { LEARNING_DB } = env\n"
                "  await LEARNING_DB.exec('VACUUM')\n"
                "}\n"
                "export async function f2(env: any) {\n"
                "  const { LEARNING_DB: ldb } = env\n"
                "  return ldb!.dump()\n"
                "}\n"
                "export async function f3({ LEARNING_DB }: any) {\n"
                "  return LEARNING_DB.exec('SELECT 1')\n"
                "}\n"
                "export async function f4(env: any) {\n"
                "  return env.LEARNING_DB!.exec('DELETE FROM predictions')\n"
                "}\n",
                encoding="utf-8",
            )
            hits3 = slw.scan_forbidden_learning_d1_methods(syn)
            self.assertEqual(len(hits3), 4, f"Expected 4 destructured/non-null violations, got: {hits3}")
            self.assertEqual({h["method"] for h in hits3}, {"exec", "dump"})

    def test_5_q4_learning_migration_pg_pairs_green_and_mutations_fail(self) -> None:
        manifest_data = json.loads(slw.DEFAULT_MIGRATION_MANIFEST_PATH.read_text(encoding="utf-8"))
        res_main = slw.check_learning_migration_pg_pairs(REPO_ROOT)
        self.assertTrue(res_main["ok"], f"Q4 migration ratchet failed on main: {res_main['errors']}")
        self.assertEqual(res_main["baseline_count"], len(manifest_data["baseline_migrations"]))
        self.assertGreaterEqual(res_main["baseline_count"], 83)
        self.assertEqual(res_main["missing_pg_counterparts"], [])

        with tempfile.TemporaryDirectory() as td:
            syn = Path(td)
            d1_dir = syn / "worker" / "domain-migrations" / "learning"
            pg_dir = syn / "scripts" / "cloudsql" / "pg_migrations" / "learning"
            shutil.copytree(REPO_ROOT / "worker" / "domain-migrations" / "learning", d1_dir)
            src_pg_dir = REPO_ROOT / slw.DEFAULT_PG_MIGRATIONS_REL
            if src_pg_dir.is_dir():
                shutil.copytree(src_pg_dir, pg_dir)
            else:
                pg_dir.mkdir(parents=True)
            manifest_path = syn / "scripts" / "cloudsql" / "learning_pg_migration_manifest.json"
            shutil.copy2(slw.DEFAULT_MIGRATION_MANIFEST_PATH, manifest_path)

            # Pre-mutation: copied repo state (including any compliant post-0084 PG pairs) MUST pass.
            res_pre = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertTrue(res_pre["ok"], f"Pre-mutation copied repo failed: {res_pre['errors']}")
            self.assertEqual(res_pre["missing_pg_counterparts"], [])

            # Mutation A: add a new learning D1 migration WITHOUT a PG counterpart -> FAIL
            probe_name = "9999_cr_probe.sql"
            new_d1 = d1_dir / probe_name
            new_d1.write_text(
                "CREATE INDEX IF NOT EXISTS idx_test_q4 ON predictions(prediction_date);\n",
                encoding="utf-8",
            )
            res_missing = slw.check_learning_migration_pg_pairs(syn, manifest_path)
            self.assertFalse(res_missing["ok"])
            self.assertEqual(res_missing["missing_pg_counterparts"], [probe_name])

            # Mutation B: add PG counterpart with SQLite-only syntax -> FAIL
            new_pg = pg_dir / probe_name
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
        self.assertGreater(ddl_res["worker_create_objects"], 0)
        self.assertGreater(ddl_res["worker_alter_columns"], 0)
        self.assertEqual(ddl_res["missing_from_pg"], [])

    def test_7_verification_evidence_live_recompute_and_citations_exist(self) -> None:
        # CR F2: assert against LIVE recomputed evidence, not just committed JSON.
        live_ev = slw.build_verification_evidence(REPO_ROOT)
        vers = live_ev["verifications"]
        modal = vers["modal_runtime_learning_writes"]
        self.assertFalse(modal["writes_learning_at_runtime"])
        self.assertEqual(modal["writes_learning_at_runtime_confidence"], "inferred_static_only")
        self.assertGreater(modal["mounted_scope_reachable_writer_files_count"], 0)
        self.assertEqual(modal["services_imports_with_d1_write"], [])
        self.assertEqual(modal["opaque_services_module_refs"], [])
        self.assertTrue(modal["residual_risks"])
        self.assertTrue(any("d1_client.py" in r for r in modal["residual_risks"]))
        self.assertEqual(
            len(modal["mounted_scope_writer_modules_audit"]),
            modal["mounted_scope_reachable_writer_files_count"],
        )

        self.assertFalse(vers["native_paper_host_learning_writes"]["writes_learning_d1"])
        self.assertTrue(vers["atomic_population_read_only"]["is_read_only_on_learning"])
        self.assertFalse(vers["atomic_population_read_only"]["escalation_to_sa_required"])
        self.assertTrue(vers["runtime_ddl_in_pg_ddl"]["all_present_in_pg_ddl"])
        self.assertIn("只比名稱，沒比欄位定義", vers["runtime_ddl_in_pg_ddl"]["confidence_label_zh"])
        self.assertTrue(vers["node_runner_ops_d1_env"]["has_ops_d1_env_in_deploy_and_node"])
        self.assertFalse(vers["controller_kv_write_client"]["has_existing_kv_write_client"])
        self.assertEqual(vers["multi_row_idless_inserts_s10_5"]["rowid_alias_multi_row_idless_sites"], [])

        # All 7 verification items MUST carry explicit confidence labels (`【已證實` or `【推論】`).
        for key, block in vers.items():
            label = block.get("confidence_label_zh", "")
            self.assertTrue(
                label.startswith("【已證實") or label.startswith("【推論】"),
                f"Verification item `{key}` missing confidence_label_zh: {label!r}",
            )
        dyn_review = vers["multi_row_idless_inserts_s10_5"]["dynamic_multi_row_rowid_alias_review"]
        self.assertTrue(
            any(r["file"] == "worker/src/lib/dataDomainShadowBackfill.ts" and not r["omits_rowid_alias_pk"] for r in dyn_review)
        )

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

        # CR F1 mutation: module-style `from services import writer_mod` calling a D1 writer MUST fail.
        with tempfile.TemporaryDirectory() as td:
            syn = _make_synthetic_repo(Path(td))
            (syn / "ml-service" / "app").mkdir(parents=True)
            (syn / "ml-controller" / "services").mkdir(parents=True)
            (syn / "ml-controller" / "routers").mkdir(parents=True)
            (syn / "ml-controller" / "routers" / "finlab.py").write_text(
                'D1_PROXY_DOMAIN_TABLE_WHITELIST = {"ops": []}\nD1_PROXY_ALLOWED_DOMAINS = ("ops",)\n',
                encoding="utf-8",
            )
            (syn / "ml-controller" / "services" / "rogue_writer.py").write_text(
                "def do_write():\n"
                "    d1_client.execute('INSERT INTO predictions (stock_id) VALUES (?)', ['2330'])\n",
                encoding="utf-8",
            )
            (syn / "ml-service" / "app" / "caller.py").write_text(
                "from services import rogue_writer as rw\n"
                "def run():\n"
                "    return rw.do_write()\n",
                encoding="utf-8",
            )
            mut_modal = slw._verify_modal_runtime(
                syn,
                writer_files={"ml-controller/services/rogue_writer.py"},
            )
            self.assertTrue(
                mut_modal["writes_learning_at_runtime"],
                "Module-style `from services import rogue_writer` calling D1 write MUST be detected",
            )
            self.assertTrue(
                any(s["symbol"] == "do_write" for s in mut_modal["services_imports_with_d1_write"]),
                f"Expected do_write in services_imports_with_d1_write, got: {mut_modal['services_imports_with_d1_write']}",
            )

    def test_8_process_table_lists_cover_worker_node_runners_and_all_application_jobs(self) -> None:
        import application_job_inventory as aji  # type: ignore[import-not-found]

        live_inv = slw.scan_learning_writers(REPO_ROOT, include_closures=True)
        ptl = live_inv["process_table_lists"]
        self.assertIn("worker", ptl)
        self.assertGreater(len(ptl["worker"]["tables"]), 0)
        for nr in ("node:screener", "node:s12", "node:atomic", "node:native_paper"):
            self.assertIn(nr, ptl)
        self.assertFalse(ptl["node:atomic"]["runtime_learning_writes_possible"])
        self.assertFalse(ptl["node:native_paper"]["runtime_learning_writes_possible"])
        self.assertGreater(len(ptl["node:screener"]["tables"]), 0)
        self.assertGreater(len(ptl["node:s12"]["tables"]), 0)

        self.assertIn("controller:service", ptl)
        for job_name in aji.application_jobs():
            key = f"controller:{job_name}"
            self.assertIn(key, ptl, f"Missing process_table_lists entry for Cloud Run job {job_name}")

        # Dynamic sql_features audit: retentionExactRows.ts:47 must report with_cte + rowid_predicate + returning.
        ret_exact = [
            r for r in live_inv["dynamic_writers"]
            if r["file"] == "worker/src/lib/retentionExactRows.ts" and r["verb"] == "DELETE FROM"
        ]
        self.assertEqual(len(ret_exact), 1)
        self.assertTrue(
            {"with_cte", "rowid_predicate", "json_funcs", "returning"}.issubset(set(ret_exact[0]["sql_features"])),
            f"Missing expected dynamic sql_features on retentionExactRows.ts: {ret_exact[0]['sql_features']}",
        )

    def test_9_retention_writers_explicitly_tagged_and_16_tables_derived_from_source(self) -> None:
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

        # Derive the 16 exact-delete learning tables directly from retentionArchiveOnly.ts.
        ao_src = (REPO_ROOT / "worker/src/lib/retentionArchiveOnly.ts").read_text(encoding="utf-8")
        derived = sorted(
            set(
                re.findall(
                    r"(?:tableSource|archiveOnlyTableSource)\(\s*['\"]learning['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]",
                    ao_src,
                )
            )
        )
        self.assertEqual(
            derived,
            sorted(slw.RETENTION_EXACT_DELETE_LEARNING_TABLES),
            "RETENTION_EXACT_DELETE_LEARNING_TABLES drifted from worker/src/lib/retentionArchiveOnly.ts",
        )

    def test_10_catchup_keyrange_overrides_valid_and_zero_scan_in_sqlite_explain(self) -> None:
        # 1. Full schema, PK exact columns, citation ±3-line table-name proximity, rewrite-cap floor,
        #    daily_window_days=28 (8 late-maturing tables), and zero stale 20-session wording.
        ov_res = slw.validate_catchup_keyrange_overrides(REPO_ROOT)
        self.assertTrue(ov_res["ok"], f"catchup_keyrange_overrides validation failed: {ov_res['errors']}")

        tables = self.overrides["tables"]
        self.assertGreaterEqual(len(tables), 20)

        # Verify expected window_days & daily_window_days on the 8 late-maturing tables (Card #784 SA 12/22).
        for tbl in (
            "price_horizon_labels_v2",
            "price_horizon_label_rejections_v2",
            "canonical_selection_outcomes_v1",
        ):
            self.assertEqual(tables[tbl]["window_days"], 127)
            self.assertEqual(tables[tbl]["daily_window_days"], 28)
        for tbl in (
            "price_horizon_labels_v1",
            "price_horizon_label_rejections_v1",
            "canonical_selection_labels_v4",
            "canonical_selection_label_rejections_v4",
        ):
            self.assertEqual(tables[tbl]["window_days"], 190)
            self.assertEqual(tables[tbl]["daily_window_days"], 28)
        self.assertEqual(tables["meta_shadow_decisions"]["window_days"], 365)
        self.assertEqual(tables["meta_shadow_decisions"]["daily_window_days"], 28)

        # 2. SQLite EXPLAIN QUERY PLAN: MUST use SEARCH with 0 full-table SCANs on all 20 tables.
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(
                (REPO_ROOT / "worker/domain-schemas/learning.sql").read_text(encoding="utf-8")
            )
            for tbl, spec in tables.items():
                col = spec["window_column"]
                mode = spec["window_mode"]
                if mode == "date_lookback_dual_partial_index":
                    sql = (
                        f"SELECT * FROM {tbl} WHERE counterfactual_reward IS NULL AND {col} >= ? "
                        f"UNION ALL "
                        f"SELECT * FROM {tbl} WHERE counterfactual_reward IS NOT NULL AND {col} >= ?"
                    )
                    params: tuple[object, ...] = ("2026-12-01", "2026-12-01")
                elif mode == "horizon_date_lookback":
                    sql = f"SELECT * FROM {tbl} WHERE horizon_days IN (3, 5, 10) AND {col} >= ?"
                    params = ("2026-12-01",)
                elif mode == "cohort_keyrange":
                    sql = f"SELECT * FROM {tbl} WHERE {col} = ?"
                    params = ("cohort_test",)
                else:
                    sql = f"SELECT * FROM {tbl} WHERE {col} >= ?"
                    params = ("2026-12-01",)
                plan = [row[3] for row in conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]
                self.assertFalse(
                    any(step.startswith(f"SCAN {tbl}") for step in plan),
                    f"Catchup query for {tbl} causes full table SCAN: {plan}",
                )
                self.assertTrue(
                    any(step.startswith(f"SEARCH {tbl}") for step in plan),
                    f"Catchup query for {tbl} missing index SEARCH: {plan}",
                )
        finally:
            conn.close()

        # 3. Mutations: bad citation line (table name absent nearby), undersized window_days (< rewrite cap),
        #    and truncated PK column list MUST all fail `validate_catchup_keyrange_overrides`.
        with tempfile.TemporaryDirectory() as td:
            # Mutation A: wrong line number with no table name nearby -> FAIL
            mut_bad_line = json.loads(slw.DEFAULT_OVERRIDES_PATH.read_text(encoding="utf-8"))
            mut_bad_line["tables"]["strategy_label_matrix_v4"]["where_evidence"][4] = (
                "worker/src/lib/strategyLearning.ts:10 (bad shifted line)"
            )
            p_line = Path(td) / "bad_line.json"
            p_line.write_text(json.dumps(mut_bad_line), encoding="utf-8")
            r_line = slw.validate_catchup_keyrange_overrides(REPO_ROOT, overrides_path=p_line)
            self.assertFalse(r_line["ok"], "Wrong citation line without table name nearby MUST fail")
            self.assertIn("strategy_label_matrix_v4", "\n".join(r_line["errors"]))

            # Mutation B: window_days smaller than programmatic rewrite cap -> FAIL
            mut_small_win = json.loads(slw.DEFAULT_OVERRIDES_PATH.read_text(encoding="utf-8"))
            mut_small_win["tables"]["price_horizon_labels_v2"]["window_days"] = 35
            mut_small_win["tables"]["canonical_selection_labels_v4"]["window_days"] = 127
            mut_small_win["tables"]["meta_shadow_decisions"]["window_days"] = 180
            p_win = Path(td) / "small_win.json"
            p_win.write_text(json.dumps(mut_small_win), encoding="utf-8")
            r_win = slw.validate_catchup_keyrange_overrides(REPO_ROOT, overrides_path=p_win)
            self.assertFalse(r_win["ok"], "window_days below programmatic rewrite cap MUST fail")
            joined_win = "\n".join(r_win["errors"])
            self.assertIn("price_horizon_labels_v2", joined_win)
            self.assertIn("canonical_selection_labels_v4", joined_win)
            self.assertIn("meta_shadow_decisions", joined_win)

            # Mutation C: missing 4th PK column on canonical_selection_labels_v4 -> FAIL
            mut_pk = json.loads(slw.DEFAULT_OVERRIDES_PATH.read_text(encoding="utf-8"))
            mut_pk["tables"]["canonical_selection_labels_v4"]["supporting_indexes"][0] = (
                "PRIMARY KEY (signal_date, symbol, producer_run_id)"
            )
            p_pk = Path(td) / "bad_pk.json"
            p_pk.write_text(json.dumps(mut_pk), encoding="utf-8")
            r_pk = slw.validate_catchup_keyrange_overrides(REPO_ROOT, overrides_path=p_pk)
            self.assertFalse(r_pk["ok"], "Truncated PRIMARY KEY column list MUST fail")
            self.assertIn("PRIMARY KEY mismatch", "\n".join(r_pk["errors"]))

    def test_11_pg_mirror_pg_side_sql_allowed_and_learning_d1_write_forbidden(self) -> None:
        self.assertEqual(slw.scan_pg_mirror_forbidden_learning_d1_writes(REPO_ROOT), [])

        with tempfile.TemporaryDirectory() as td:
            syn = _make_synthetic_repo(Path(td))
            inv = slw.scan_learning_writers(syn, include_closures=True)
            inv_path = syn / "scripts" / "cloudsql" / "learning_writer_inventory.json"
            inv_path.write_text(json.dumps(inv), encoding="utf-8")

            pg_dir = syn / "ml-controller" / "pg_mirror"
            pg_dir.mkdir(parents=True)

            # Valid PG-side SQL + OPS D1 write + learning D1 SELECT reader MUST pass both ratchets.
            (pg_dir / "valid_mirror.py").write_text(
                "def apply_pg(cur, schema, table):\n"
                '    cur.execute(f\'INSERT INTO "{schema}"."{table}" (id) VALUES (%s)\', [1])\n'
                '    cur.execute(f\'DELETE FROM "{schema}"."applied_flush_v1" WHERE applied_at <= %s\', ["2026-12-01"])\n'
                "def write_ops():\n"
                "    ops = DomainD1Client(D1DataDomain.OPS)\n"
                '    ops.execute("INSERT OR IGNORE INTO pg_mirror_outbox_v1 (flush_id) VALUES (?)", ["f1"])\n'
                "class LearningReader:\n"
                "    def read(self):\n"
                "        cli = DomainD1Client(D1DataDomain.LEARNING)\n"
                '        return cli.query("SELECT * FROM predictions WHERE prediction_date >= ?", ["2026-12-01"])\n',
                encoding="utf-8",
            )
            inv_res = slw.check_inventory_ratchet(syn, inv_path, include_closures=True)
            self.assertTrue(inv_res["ok"], f"PG-side SQL in pg_mirror should pass inventory ratchet: {inv_res['errors']}")
            self.assertGreaterEqual(inv_res["live_pg_mirror_pg_side_sql_count"], 2)
            self.assertEqual(slw.scan_pg_mirror_forbidden_learning_d1_writes(syn), [])

            # Mutation 1: direct learning D1 client `.execute()` -> FAIL
            rogue = pg_dir / "rogue_d1_write.py"
            rogue.write_text(
                "def bad():\n"
                '    DomainD1Client(D1DataDomain.LEARNING).execute("DELETE FROM predictions")\n',
                encoding="utf-8",
            )
            v1 = slw.scan_pg_mirror_forbidden_learning_d1_writes(syn)
            self.assertTrue(
                any(v["kind"] == "pg_mirror_learning_d1_write_method" for v in v1),
                f"Expected pg_mirror_learning_d1_write_method, got: {v1}",
            )

            # Mutation 2: aliased learning client `.batch_execute()` -> FAIL
            rogue.write_text(
                "def bad():\n"
                "    cli = client_for_domain(D1DataDomain.LEARNING)\n"
                '    cli.batch_execute([("DELETE FROM predictions", [])])\n',
                encoding="utf-8",
            )
            v2 = slw.scan_pg_mirror_forbidden_learning_d1_writes(syn)
            self.assertTrue(
                any(v["kind"] == "pg_mirror_learning_d1_write_method" for v in v2),
                f"Expected pg_mirror_learning_d1_write_method, got: {v2}",
            )

            # Mutation 3: unscoped `d1_client.execute(...)` -> FAIL
            rogue.write_text(
                "def bad():\n"
                '    d1_client.execute("DELETE FROM predictions")\n',
                encoding="utf-8",
            )
            v3 = slw.scan_pg_mirror_forbidden_learning_d1_writes(syn)
            self.assertEqual(len(v3), 1)
            self.assertEqual(v3[0]["kind"], "pg_mirror_unscoped_d1_client_write")

            # Mutation 4: raw `_post` with `CF_D1_LEARNING_DB_ID` + SQL DML -> FAIL
            rogue.write_text(
                "def bad(env):\n"
                '    db_id = env["CF_D1_LEARNING_DB_ID"]\n'
                '    d1_client._post({"sql": "DELETE FROM predictions WHERE id = 1"}, database_id=db_id)\n',
                encoding="utf-8",
            )
            v4 = slw.scan_pg_mirror_forbidden_learning_d1_writes(syn)
            self.assertTrue(any(v["kind"] == "pg_mirror_learning_scope_sql_dml" for v in v4), f"Got: {v4}")


if __name__ == "__main__":
    unittest.main()
