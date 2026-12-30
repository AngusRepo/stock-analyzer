#!/usr/bin/env python3
"""Offline tests for Card #965 Cloud SQL-only paper migration + P5 rollback guard + routing switcher."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_paper_rollback_guard as guard  # noqa: E402
import pg_native_routing_switch as switcher  # noqa: E402
from pg_mirror_activate import FileKVStore  # noqa: E402


def _all_revoked_privileges(
    *,
    override: tuple[str, str, Any] | None = None,
    extra_rows: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for role in guard.CANONICAL_WORKER_ROLES:
        for priv in guard.WRITE_PRIVILEGES:
            has_priv: Any = False
            if override and override[0] == role and override[1] == priv:
                has_priv = override[2]
            rows.append(
                {
                    "grantee": role,
                    "table_schema": "paper",
                    "table_name": guard.SNAPSHOT_TABLE_NAME,
                    "privilege_type": priv,
                    "has_privilege": has_priv,
                }
            )
    if extra_rows:
        rows.extend(extra_rows)
    return rows


class TestP5PaperRollbackGuard(unittest.TestCase):
    def test_paper_pg_migration_exists_pure_pg16_and_zero_d1_counterpart(self) -> None:
        pg_mig = SCRIPT_DIR / "pg_migrations" / "paper" / "0001_paper_kv_outage_snapshot.sql"
        self.assertTrue(pg_mig.is_file(), "Cloud SQL-only paper migration missing")
        sql = pg_mig.read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS paper.paper_kv_outage_snapshots_v1", sql)
        for col in (
            "trade_date",
            "payload_json",
            "payload_sha256",
            "captured_at",
            "updated_at",
            "invalidated_at",
            "invalidated_reason",
            "outage_alerted_at",
            "stale_alerted_at",
            "recovered_alerted_at",
            "lease_owner",
            "lease_expires_at",
            "pending_cooldowns_json",
        ):
            self.assertIn(col, sql, f"Missing required column {col}")
        for forbidden in ("AUTOINCREMENT", "WITHOUT ROWID", "PRAGMA", "INSERT OR", "datetime('now')"):
            self.assertNotIn(forbidden, sql)

        d1_paper_dir = REPO_ROOT / "worker" / "domain-migrations" / "paper"
        for f in d1_paper_dir.glob("*.sql"):
            text = f.read_text(encoding="utf-8")
            self.assertNotIn("db_engine_owner_v1", text, f"Forbidden D1 table in {f}")
            self.assertNotIn("paper_kv_outage_snapshots_v1", text, f"Snapshot table must be Cloud SQL only: {f}")

    def test_verification_query_uses_has_table_privilege_and_recursive_memberships(self) -> None:
        queries = guard.build_verification_queries("2026-12-26")
        priv_sql = queries["privilege_query"]["sql"]
        self.assertIn("has_table_privilege", priv_sql)
        self.assertIn("pg_auth_members", priv_sql)
        self.assertNotIn("information_schema.role_table_grants", priv_sql)
        self.assertEqual(queries["privilege_query"]["params"], [["sv_trade", "sv_worker_bg"], ["sv_trade", "sv_worker_bg"]])

    def test_verify_rollback_preconditions_blocks_missing_invalidation_or_write_privs(self) -> None:
        today = guard.current_tw_date()
        # 1. Valid rollback preconditions (explicit has_privilege=False for all canonical roles & write privs) -> ok=True
        ok_res = guard.verify_rollback_preconditions(
            trade_date=today,
            snapshot_rows=[{"trade_date": today, "invalidated_at": f"{today}T06:00:00.000Z"}],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=True,
            today_tw=today,
        )
        self.assertTrue(ok_res["ok"], f"Expected ok=True, got: {ok_res}")
        self.assertEqual(ok_res["invalidated_snapshot_dates"], [today])

        # 2. Missing snapshot invalidation -> FAIL CLOSED
        no_inv = guard.verify_rollback_preconditions(
            trade_date=today,
            snapshot_rows=[{"trade_date": today, "invalidated_at": None}],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=True,
            today_tw=today,
        )
        self.assertFalse(no_inv["ok"])
        self.assertTrue(any("active_cloudsql_snapshot_not_invalidated" in e for e in no_inv["errors"]))

        # 3. Worker still has UPDATE privilege (direct or inherited) -> FAIL CLOSED
        still_writable = guard.verify_rollback_preconditions(
            trade_date=today,
            snapshot_rows=[{"trade_date": today, "invalidated_at": f"{today}T06:00:00.000Z"}],
            role_privileges=_all_revoked_privileges(override=("sv_trade", "UPDATE", True)),
            writes_stopped_confirmed=True,
            today_tw=today,
        )
        self.assertFalse(still_writable["ok"])
        self.assertTrue(any("worker_cloudsql_write_privilege_remaining" in e for e in still_writable["errors"]))

        # 4. Empty role_privileges [] (e.g. unrelated account / missing proof) -> FAIL CLOSED!
        empty_privs = guard.verify_rollback_preconditions(
            trade_date=today,
            snapshot_rows=[{"trade_date": today, "invalidated_at": f"{today}T06:00:00.000Z"}],
            role_privileges=[],
            writes_stopped_confirmed=True,
            today_tw=today,
        )
        self.assertFalse(empty_privs["ok"])
        self.assertTrue(any("missing_role_privilege_proof" in e for e in empty_privs["errors"]))

        # 5. Writes not confirmed stopped -> FAIL CLOSED
        not_stopped = guard.verify_rollback_preconditions(
            trade_date=today,
            snapshot_rows=[{"trade_date": today, "invalidated_at": f"{today}T06:00:00.000Z"}],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=False,
            today_tw=today,
        )
        self.assertFalse(not_stopped["ok"])
        self.assertTrue(any("writes_not_stopped" in e for e in not_stopped["errors"]))

    def test_cr_r1_7_and_r2_s4_bypasses_are_all_blocked(self) -> None:
        today = guard.current_tw_date()
        base_valid = {
            "trade_date": today,
            "writes_stopped_confirmed": True,
            "snapshot_rows": [{"trade_date": today, "invalidated_at": f"{today}T06:00:00Z"}],
            "role_privileges": _all_revoked_privileges(),
        }
        self.assertTrue(guard.verify_rollback_preconditions_from_payload(base_valid, today_tw=today)["ok"])

        # Bypass A: omitted snapshot_rows or role_privileges or writes_stopped_confirmed
        for field in ("snapshot_rows", "role_privileges", "writes_stopped_confirmed", "trade_date"):
            payload = dict(base_valid)
            del payload[field]
            res = guard.verify_rollback_preconditions_from_payload(payload, today_tw=today)
            self.assertFalse(res["ok"], f"Missing required field {field} MUST fail closed")
            self.assertTrue(any(f"missing_required_field:{field}" in e for e in res["errors"]))

        # Bypass B: writes_stopped_confirmed is string "false", "true", int 1, or None
        for bad_bool in ("false", "true", 1, 0, None, "1", []):
            payload = {**base_valid, "writes_stopped_confirmed": bad_bool}
            res = guard.verify_rollback_preconditions_from_payload(payload, today_tw=today)
            self.assertFalse(res["ok"], f"writes_stopped_confirmed={bad_bool!r} MUST fail closed")
            self.assertTrue(any("writes_not_stopped" in e for e in res["errors"]))

        # Bypass C: overriding worker_roles in input file to bogus or subset roles
        for bad_roles in (["nobody"], ["sv_trade"], ["sv_trade", "sv_worker_bg", "extra_role"], []):
            payload = {**base_valid, "worker_roles": bad_roles}
            res = guard.verify_rollback_preconditions_from_payload(payload, today_tw=today)
            self.assertFalse(res["ok"], f"worker_roles={bad_roles!r} override MUST fail closed")
            self.assertTrue(
                any("worker_roles_override_forbidden" in e or "worker_roles_empty" in e for e in res["errors"])
            )

        # Bypass D: legacy/malformed privilege row omitting has_privilege or using string "false"
        bad_priv_payload = {
            **base_valid,
            "role_privileges": _all_revoked_privileges(override=("sv_worker_bg", "DELETE", "false")),
        }
        res_bad_priv = guard.verify_rollback_preconditions_from_payload(bad_priv_payload, today_tw=today)
        self.assertFalse(res_bad_priv["ok"])
        self.assertTrue(any("invalid_has_privilege_type" in e for e in res_bad_priv["errors"]))

        # Bypass E (CR r2 Suggestion 4): future or past trade_date MUST be rejected!
        for bad_date in ("2099-12-31", "2020-01-01"):
            future_payload = {
                **base_valid,
                "trade_date": bad_date,
                "snapshot_rows": [{"trade_date": bad_date, "invalidated_at": f"{bad_date}T06:00:00Z"}],
            }
            res_date = guard.verify_rollback_preconditions_from_payload(future_payload, today_tw=today)
            self.assertFalse(res_date["ok"], f"Non-today trade_date={bad_date} MUST fail closed")
            self.assertTrue(any("trade_date_not_today" in e for e in res_date["errors"]))

        # Bypass F (CR r2 Suggestion 4): empty snapshot_rows [] without explicit strict bool proof MUST fail closed!
        empty_rows_payload = {**base_valid, "snapshot_rows": []}
        res_empty = guard.verify_rollback_preconditions_from_payload(empty_rows_payload, today_tw=today)
        self.assertFalse(res_empty["ok"], "Empty snapshot_rows [] without explicit proof MUST fail closed")
        self.assertTrue(any("missing_today_snapshot_proof" in e for e in res_empty["errors"]))

        # String "true" is NOT accepted for no_snapshot_row_for_today_verified
        res_str_proof = guard.verify_rollback_preconditions_from_payload(
            {**empty_rows_payload, "no_snapshot_row_for_today_verified": "true"},
            today_tw=today,
        )
        self.assertFalse(res_str_proof["ok"])

        # Strict boolean True proof IS accepted when today has 0 snapshot rows
        res_verified_empty = guard.verify_rollback_preconditions_from_payload(
            {**empty_rows_payload, "no_snapshot_row_for_today_verified": True},
            today_tw=today,
        )
        self.assertTrue(res_verified_empty["ok"], f"Verified empty today snapshot should pass, got: {res_verified_empty}")

    def test_cli_plan_and_check_json(self) -> None:
        today = guard.current_tw_date()
        sql, params = guard.build_invalidation_sql(today)
        self.assertIn("UPDATE paper.paper_kv_outage_snapshots_v1", sql)
        self.assertEqual(params, ["p5_rollback_to_d1", today])

        revokes = guard.build_revoke_worker_write_sql()
        self.assertEqual(len(revokes), 2)
        self.assertTrue(any("REVOKE INSERT, UPDATE, DELETE, TRUNCATE" in s and "sv_trade" in s for s in revokes))

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "readback.json"
            p.write_text(
                json.dumps(
                    {
                        "trade_date": today,
                        "writes_stopped_confirmed": True,
                        "snapshot_rows": [{"trade_date": today, "invalidated_at": f"{today}T06:00:00Z"}],
                        "role_privileges": _all_revoked_privileges(),
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 0)

            # Omitted fields -> exit 1
            p.write_text(json.dumps({"trade_date": today, "writes_stopped_confirmed": True}), encoding="utf-8")
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 1)

            # String "false" -> exit 1
            p.write_text(
                json.dumps(
                    {
                        "trade_date": today,
                        "writes_stopped_confirmed": "false",
                        "snapshot_rows": [{"trade_date": today, "invalidated_at": f"{today}T06:00:00Z"}],
                        "role_privileges": _all_revoked_privileges(),
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 1)

    def test_routing_cutover_tool_enforces_p5_rollback_guard(self) -> None:
        today = guard.current_tw_date()
        with tempfile.TemporaryDirectory() as td:
            kv_file = Path(td) / "kv.json"
            kv = FileKVStore(kv_file)
            kv.put_json(
                "db:routing:v1:paper",
                {"mode": "pg_native", "updated_at": f"{today}T00:00:00Z", "release_ref": "base"},
            )

            # 1. Attempt to flip paper back to d1_only WITHOUT guard readback -> REJECTED, KV untouched!
            rc_no_guard = switcher.main([
                "switch",
                "--domain", "paper",
                "--mode", "d1_only",
                "--release-ref", "rollback-sha",
                "--kv-file", str(kv_file),
                "--execute",
            ])
            self.assertEqual(rc_no_guard, 1)
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "pg_native")

            # 2. Attempt with FAILED guard readback (un-invalidated snapshot) -> REJECTED, KV untouched!
            bad_rb = Path(td) / "bad_rb.json"
            bad_rb.write_text(
                json.dumps({
                    "trade_date": today,
                    "writes_stopped_confirmed": True,
                    "snapshot_rows": [{"trade_date": today, "invalidated_at": None}],
                    "role_privileges": _all_revoked_privileges(),
                }),
                encoding="utf-8",
            )
            rc_bad = switcher.main([
                "switch",
                "--domain", "paper",
                "--mode", "d1_only",
                "--release-ref", "rollback-sha",
                "--kv-file", str(kv_file),
                "--trade-date", today,
                "--rollback-readback-json", str(bad_rb),
                "--execute",
            ])
            self.assertEqual(rc_bad, 1)
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "pg_native")

            # 3. Attempt with VALID guard readback -> SUCCEEDS, KV flipped to d1_only!
            good_rb = Path(td) / "good_rb.json"
            good_rb.write_text(
                json.dumps({
                    "trade_date": today,
                    "writes_stopped_confirmed": True,
                    "snapshot_rows": [{"trade_date": today, "invalidated_at": f"{today}T06:00:00Z"}],
                    "role_privileges": _all_revoked_privileges(),
                }),
                encoding="utf-8",
            )
            rc_ok = switcher.main([
                "switch",
                "--domain", "paper",
                "--mode", "d1_only",
                "--release-ref", "rollback-sha",
                "--kv-file", str(kv_file),
                "--trade-date", today,
                "--rollback-readback-json", str(good_rb),
                "--execute",
            ])
            self.assertEqual(rc_ok, 0)
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "d1_only")

    def test_cr_r2_must4_refuses_switching_paper_to_pg_before_exit_sql_migrated(self) -> None:
        """CR r2 必修 4 & SPEC 2026-12-26 更正 #5: block db:routing:v1:paper -> pg before Card #953 migrates paper exit SQL."""
        with tempfile.TemporaryDirectory() as td:
            kv_file = Path(td) / "kv.json"
            kv = FileKVStore(kv_file)
            kv.put_json(
                "db:routing:v1:paper",
                {"mode": "d1_only", "updated_at": "2026-12-29T00:00:00Z", "release_ref": "base"},
            )

            # 1. Against REAL repo all_sql_inventory.json (where paper exit SQL is still pending):
            # MUST reject ALL pg modes (`pg`, `pg_native`, `pg_only`), both dry-run and --execute!
            for pg_mode in ("pg", "pg_native", "pg_only"):
                res_dry = switcher.switch_domain_routing(
                    domain="paper",
                    target_mode=pg_mode,
                    release_ref="cutover-sha",
                    kv=kv,
                    execute=False,
                )
                self.assertFalse(res_dry["ok"], f"Dry-run switch paper->{pg_mode} MUST be blocked before exit SQL PG migration")
                self.assertTrue(any("paper_exit_sql_not_migrated_to_pg" in e for e in res_dry["errors"]))
                self.assertTrue(any("paper_exit_file_not_migrated_to_pg:worker/src/lib/paperExitTasks.ts" in e for e in res_dry["errors"]))

                rc_exec = switcher.main([
                    "switch",
                    "--domain", "paper",
                    "--mode", pg_mode,
                    "--release-ref", "cutover-sha",
                    "--kv-file", str(kv_file),
                    "--execute",
                ])
                self.assertEqual(rc_exec, 1)
                self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "d1_only")

            # 2. Non-paper domain (e.g. execution) is NOT blocked by paper exit SQL guard
            res_exec_dom = switcher.switch_domain_routing(
                domain="execution",
                target_mode="pg_native",
                release_ref="cutover-sha",
                kv=kv,
                execute=False,
            )
            self.assertTrue(res_exec_dom["ok"], f"Non-paper domain should not be blocked, got: {res_exec_dom}")

            # 3. Synthetic inventory where ALL paper & exit SQL statements are migrated_verified -> ALLOWED!
            ready_inv = Path(td) / "ready_inventory.json"
            ready_inv.write_text(
                json.dumps({
                    "summary": {
                        "by_domain": {
                            "paper": {
                                "total": 4,
                                "pg_native_migrated_verified": 4,
                                "pg_native_pending": 0,
                            }
                        }
                    },
                    "statements": [
                        {"file": f, "domain": "paper", "pg_native_status": "migrated_verified"}
                        for f in switcher.PAPER_EXIT_SQL_FILES
                    ],
                }),
                encoding="utf-8",
            )
            res_ready = switcher.switch_domain_routing(
                domain="paper",
                target_mode="pg_native",
                release_ref="cutover-sha",
                kv=kv,
                execute=True,
                inventory_path=ready_inv,
            )
            self.assertTrue(res_ready["ok"], f"Fully migrated paper inventory should pass, got: {res_ready}")
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "pg_native")

    def test_runbook_documents_mandatory_order(self) -> None:
        runbook = REPO_ROOT / "docs" / "runbooks" / "paper-cloudsql-rollback-p5.md"
        self.assertTrue(runbook.is_file())
        txt = runbook.read_text(encoding="utf-8")
        self.assertIn("Pre-Cutover Guard", txt)
        rollback_section = txt[txt.find("## Mandatory Rollback Sequence"):]
        inv_pos = rollback_section.find("paper_kv_outage_snapshots_v1")
        revoke_pos = rollback_section.find("REVOKE INSERT, UPDATE, DELETE")
        switcher_pos = rollback_section.find("pg_native_routing_switch.py")
        self.assertGreater(inv_pos, 0)
        self.assertGreater(revoke_pos, inv_pos)
        self.assertGreater(switcher_pos, revoke_pos)


if __name__ == "__main__":
    unittest.main()
