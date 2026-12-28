#!/usr/bin/env python3
"""X-2 (Card #945): Offline CI writer inventory & owner-matrix ratchet for `execution` domain."""
from __future__ import annotations

import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import scan_domain_writers as sdw  # noqa: E402

DOMAIN = "execution"
SAMPLE_TABLE_A = "broker_execution_intents"
SAMPLE_TABLE_B = "risk_audit_log"


def _make_synthetic_repo(tmp: Path) -> Path:
    (tmp / "worker" / "domain-schemas").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "worker" / "domain-schemas" / f"{DOMAIN}.sql",
        tmp / "worker" / "domain-schemas" / f"{DOMAIN}.sql",
    )
    (tmp / "scripts" / "cloudsql").mkdir(parents=True)
    shutil.copy2(
        REPO_ROOT / "scripts" / "cloudsql" / "s1_exclusions.json",
        tmp / "scripts" / "cloudsql" / "s1_exclusions.json",
    )
    (tmp / "worker" / "src" / "lib").mkdir(parents=True)
    return tmp


class TestX2ExecutionWriterRatchet(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.closures = sdw.compute_runtime_closures(REPO_ROOT)
        cls.inv_path = REPO_ROOT / "scripts" / "cloudsql" / sdw.DOMAIN_BINDING_META[DOMAIN]["inventory_file"]
        cls.schema_info = sdw.load_domain_schema_info(REPO_ROOT, DOMAIN)

    def test_1_live_inventory_and_owner_matrix_ratchet_pass_on_main(self) -> None:
        res = sdw.check_domain_inventory_ratchet(REPO_ROOT, DOMAIN, include_closures=True, closures=self.closures)
        self.assertTrue(res["ok"], f"{DOMAIN} inventory ratchet failed: {res['errors']}")
        live_inv = res["live_inventory"]
        self.assertEqual(live_inv["summary"]["dynamic_unresolved_count"], 0)
        self.assertEqual(res["forbidden_exec_dump_count"], 0)
        self.assertEqual(
            set(live_inv["written_domain_tables"]) | set(live_inv["unwritten_domain_tables"]),
            self.schema_info["tables"],
        )
        om_res = sdw.check_owner_matrix_ratchet(
            REPO_ROOT, DOMAIN, closures=self.closures, live_inventory=live_inv
        )
        self.assertTrue(om_res["ok"], f"{DOMAIN} owner matrix ratchet failed: {om_res['errors']}")

    def test_2_mutation_deleting_registered_writer_or_tampering_closures_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            mutated = json.loads(self.inv_path.read_text(encoding="utf-8"))
            removed = mutated["static_writers"].pop(0)
            mut_path = Path(td) / f"mutated_{DOMAIN}_inventory.json"
            mut_path.write_text(json.dumps(mutated), encoding="utf-8")

            res = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, DOMAIN, inventory_path=mut_path, include_closures=True, closures=self.closures
            )
            self.assertFalse(res["ok"], f"Deleting a registered {DOMAIN} writer MUST fail ratchet")
            joined = "\n".join(res["errors"])
            self.assertIn(removed["file"], joined)
            self.assertIn(removed["table"], joined)

            mutated_ptl = json.loads(self.inv_path.read_text(encoding="utf-8"))
            target_proc = next(p for p, rec in mutated_ptl["process_table_lists"].items() if rec.get("tables"))
            mutated_ptl["process_table_lists"][target_proc]["tables"].pop(0)
            ptl_path = Path(td) / f"mutated_ptl_{DOMAIN}.json"
            ptl_path.write_text(json.dumps(mutated_ptl), encoding="utf-8")
            res_ptl = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, DOMAIN, inventory_path=ptl_path, include_closures=True, closures=self.closures
            )
            self.assertFalse(res_ptl["ok"], f"Tampering {DOMAIN} process_table_lists MUST fail ratchet")
            self.assertIn(f"{DOMAIN}.process_table_lists[{target_proc}].tables drift", "\n".join(res_ptl["errors"]))

    def test_3_mutation_unregistered_static_dynamic_and_forbidden_exec_dump_fail(self) -> None:
        binding = sdw.DOMAIN_BINDING_META[DOMAIN]["ts_binding"]
        with tempfile.TemporaryDirectory() as td:
            syn = _make_synthetic_repo(Path(td))
            (syn / "worker" / "src" / "lib" / "registeredWriter.ts").write_text(
                f"export async function ok(db: D1Database) {{ await db.prepare('INSERT INTO {SAMPLE_TABLE_A} (id) VALUES (?)').run() }}\n",
                encoding="utf-8",
            )
            inv = sdw.scan_domain_writers(syn, DOMAIN, include_closures=False)
            inv_path = syn / "scripts" / "cloudsql" / sdw.DOMAIN_BINDING_META[DOMAIN]["inventory_file"]
            inv_path.write_text(json.dumps(inv), encoding="utf-8")
            self.assertTrue(sdw.check_domain_inventory_ratchet(syn, DOMAIN, inv_path, include_closures=False)["ok"])

            rogue = syn / "worker" / "src" / "lib" / "rogueWriter.ts"
            rogue.write_text(
                f"export async function bad(db: D1Database) {{ await db.prepare('UPDATE {SAMPLE_TABLE_B} SET x=1').run() }}\n",
                encoding="utf-8",
            )
            res_static = sdw.check_domain_inventory_ratchet(syn, DOMAIN, inv_path, include_closures=False)
            self.assertFalse(res_static["ok"])
            self.assertIn("rogueWriter.ts", "\n".join(res_static["errors"]))
            rogue.unlink()

            rogue_dyn = syn / "worker" / "src" / "lib" / "rogueDyn.ts"
            rogue_dyn.write_text(
                "export async function bad(db: D1Database, tbl: string) { await db.prepare(`DELETE FROM ${tbl} WHERE id=?`).run() }\n",
                encoding="utf-8",
            )
            res_dyn = sdw.check_domain_inventory_ratchet(syn, DOMAIN, inv_path, include_closures=False)
            self.assertFalse(res_dyn["ok"])
            self.assertIn("Unresolved dynamic SQL write", "\n".join(res_dyn["errors"]))
            rogue_dyn.unlink()

            safe_re = syn / "worker" / "src" / "lib" / "safeRegex.ts"
            safe_re.write_text("const R = /^(\\d+)$/; export const f = (s: string) => R.exec(s)\n", encoding="utf-8")
            self.assertEqual(sdw.scan_forbidden_domain_d1_methods(syn, DOMAIN), [])

            bad_exec = syn / "worker" / "src" / "lib" / "badExec.ts"
            bad_exec.write_text(
                f"export async function bad(env: any) {{ await env.{binding}.exec('VACUUM'); const d = databaseForDataDomain(env, '{DOMAIN}'); return d.dump() }}\n",
                encoding="utf-8",
            )
            hits = sdw.scan_forbidden_domain_d1_methods(syn, DOMAIN)
            self.assertEqual({h["method"] for h in hits}, {"exec", "dump"})


if __name__ == "__main__":
    unittest.main()
