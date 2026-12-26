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
        # 1. Valid rollback preconditions (explicit has_privilege=False for all canonical roles & write privs) -> ok=True
        ok_res = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00.000Z"}],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=True,
        )
        self.assertTrue(ok_res["ok"], f"Expected ok=True, got: {ok_res}")
        self.assertEqual(ok_res["invalidated_snapshot_dates"], ["2026-12-26"])

        # 2. Missing snapshot invalidation -> FAIL CLOSED
        no_inv = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": None}],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=True,
        )
        self.assertFalse(no_inv["ok"])
        self.assertTrue(any("active_cloudsql_snapshot_not_invalidated" in e for e in no_inv["errors"]))

        # 3. Worker still has UPDATE privilege (direct or inherited) -> FAIL CLOSED
        still_writable = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00.000Z"}],
            role_privileges=_all_revoked_privileges(override=("sv_trade", "UPDATE", True)),
            writes_stopped_confirmed=True,
        )
        self.assertFalse(still_writable["ok"])
        self.assertTrue(any("worker_cloudsql_write_privilege_remaining" in e for e in still_writable["errors"]))

        # 4. Empty role_privileges [] (e.g. unrelated account / missing proof) -> FAIL CLOSED!
        empty_privs = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00.000Z"}],
            role_privileges=[],
            writes_stopped_confirmed=True,
        )
        self.assertFalse(empty_privs["ok"])
        self.assertTrue(any("missing_role_privilege_proof" in e for e in empty_privs["errors"]))

        # 5. Writes not confirmed stopped -> FAIL CLOSED
        not_stopped = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[],
            role_privileges=_all_revoked_privileges(),
            writes_stopped_confirmed=False,
        )
        self.assertFalse(not_stopped["ok"])
        self.assertTrue(any("writes_not_stopped" in e for e in not_stopped["errors"]))

    def test_cr_r1_7_bypasses_are_all_blocked(self) -> None:
        base_valid = {
            "trade_date": "2026-12-26",
            "writes_stopped_confirmed": True,
            "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00Z"}],
            "role_privileges": _all_revoked_privileges(),
        }
        self.assertTrue(guard.verify_rollback_preconditions_from_payload(base_valid)["ok"])

        # Bypass A: omitted snapshot_rows or role_privileges or writes_stopped_confirmed
        for field in ("snapshot_rows", "role_privileges", "writes_stopped_confirmed", "trade_date"):
            payload = dict(base_valid)
            del payload[field]
            res = guard.verify_rollback_preconditions_from_payload(payload)
            self.assertFalse(res["ok"], f"Missing required field {field} MUST fail closed")
            self.assertTrue(any(f"missing_required_field:{field}" in e for e in res["errors"]))

        # Bypass B: writes_stopped_confirmed is string "false", "true", int 1, or None
        for bad_bool in ("false", "true", 1, 0, None, "1", []):
            payload = {**base_valid, "writes_stopped_confirmed": bad_bool}
            res = guard.verify_rollback_preconditions_from_payload(payload)
            self.assertFalse(res["ok"], f"writes_stopped_confirmed={bad_bool!r} MUST fail closed")
            self.assertTrue(any("writes_not_stopped" in e for e in res["errors"]))

        # Bypass C: overriding worker_roles in input file to bogus or subset roles
        for bad_roles in (["nobody"], ["sv_trade"], ["sv_trade", "sv_worker_bg", "extra_role"], []):
            payload = {**base_valid, "worker_roles": bad_roles}
            res = guard.verify_rollback_preconditions_from_payload(payload)
            self.assertFalse(res["ok"], f"worker_roles={bad_roles!r} override MUST fail closed")
            self.assertTrue(
                any("worker_roles_override_forbidden" in e or "worker_roles_empty" in e for e in res["errors"])
            )

        # Bypass D: legacy/malformed privilege row omitting has_privilege or using string "false"
        bad_priv_payload = {
            **base_valid,
            "role_privileges": _all_revoked_privileges(override=("sv_worker_bg", "DELETE", "false")),
        }
        res_bad_priv = guard.verify_rollback_preconditions_from_payload(bad_priv_payload)
        self.assertFalse(res_bad_priv["ok"])
        self.assertTrue(any("invalid_has_privilege_type" in e for e in res_bad_priv["errors"]))

    def test_cli_plan_and_check_json(self) -> None:
        sql, params = guard.build_invalidation_sql("2026-12-26")
        self.assertIn("UPDATE paper.paper_kv_outage_snapshots_v1", sql)
        self.assertEqual(params, ["p5_rollback_to_d1", "2026-12-26"])

        revokes = guard.build_revoke_worker_write_sql()
        self.assertEqual(len(revokes), 2)
        self.assertTrue(any("REVOKE INSERT, UPDATE, DELETE, TRUNCATE" in s and "sv_trade" in s for s in revokes))

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "readback.json"
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-26",
                        "writes_stopped_confirmed": True,
                        "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00Z"}],
                        "role_privileges": _all_revoked_privileges(),
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 0)

            # Omitted fields -> exit 1
            p.write_text(json.dumps({"trade_date": "2026-12-26", "writes_stopped_confirmed": True}), encoding="utf-8")
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 1)

            # String "false" -> exit 1
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-26",
                        "writes_stopped_confirmed": "false",
                        "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00Z"}],
                        "role_privileges": _all_revoked_privileges(),
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 1)

    def test_routing_cutover_tool_enforces_p5_rollback_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kv_file = Path(td) / "kv.json"
            kv = FileKVStore(kv_file)
            kv.put_json(
                "db:routing:v1:paper",
                {"mode": "pg_native", "updated_at": "2026-12-26T00:00:00Z", "release_ref": "base"},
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
                    "trade_date": "2026-12-26",
                    "writes_stopped_confirmed": True,
                    "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": None}],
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
                "--trade-date", "2026-12-26",
                "--rollback-readback-json", str(bad_rb),
                "--execute",
            ])
            self.assertEqual(rc_bad, 1)
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "pg_native")

            # 3. Attempt with VALID guard readback -> SUCCEEDS, KV flipped to d1_only!
            good_rb = Path(td) / "good_rb.json"
            good_rb.write_text(
                json.dumps({
                    "trade_date": "2026-12-26",
                    "writes_stopped_confirmed": True,
                    "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00Z"}],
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
                "--trade-date", "2026-12-26",
                "--rollback-readback-json", str(good_rb),
                "--execute",
            ])
            self.assertEqual(rc_ok, 0)
            self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "d1_only")

    def test_runbook_documents_mandatory_order(self) -> None:
        runbook = REPO_ROOT / "docs" / "runbooks" / "paper-cloudsql-rollback-p5.md"
        self.assertTrue(runbook.is_file())
        txt = runbook.read_text(encoding="utf-8")
        inv_pos = txt.find("paper_kv_outage_snapshots_v1")
        revoke_pos = txt.find("REVOKE INSERT, UPDATE, DELETE")
        switcher_pos = txt.find("pg_native_routing_switch.py")
        self.assertGreater(inv_pos, 0)
        self.assertGreater(revoke_pos, inv_pos)
        self.assertGreater(switcher_pos, revoke_pos)


if __name__ == "__main__":
    unittest.main()
