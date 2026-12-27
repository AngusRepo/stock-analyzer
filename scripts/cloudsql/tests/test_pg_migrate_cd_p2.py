#!/usr/bin/env python3
"""Card #74 (P2): Offline workflow YAML contracts, SPEC 補充 prerequisites, D1 retirement list & redaction tests.

Covers:
  1. `.github/workflows/pg-migrate.yml` YAML structure, `workflow_call` + `workflow_dispatch` inputs,
     `CD_PG_MIGRATE_ENABLED` off=no-op guard, `main`-only guard, `pg-migrate` & `pg-destructive`
     environments, zero `concurrency:` block (SPEC §6), SHA-pinned actions, SHA-256-pinned
     `cloud-sql-proxy`, hash-pinned wheel install, single-file receipt upload outside workspace,
     and ZERO hardcoded secrets / GCP project IDs / SA emails / DSNs / local volume paths.
  2. `.github/workflows/deploy-cloudflare.yml` & `.github/workflows/deploy-controller.yml` wiring:
     SPEC §11 #7 proof that `CD_PG_MIGRATE_ENABLED` off/unset leaves deploy behavior 100% identical
     while `CD_PG_MIGRATE_ENABLED=true` gates deploys on `pg-migrate` success (and skips on `dry-run`).
  3. `.github/workflows/ci.yml` `--base-ref` wiring for `pg_migrate.py check-ci`.
  4. Real Cloud SQL backup & PITR probe (`verify_cloudsql_backup_and_pitr`) fail-closed tests & real-target guards.
  5. `DROP TABLE` SQL extraction & export receipt verification (`extract_dropped_tables`,
     `verify_drop_table_export_receipt`) fail-closed tests + mutation RED proofs.
  6. D1 retirement inventory (`scripts/cloudsql/d1_migration_retire_list.{json,md}`): schema, disk existence,
     zero deleted D1 files, trigger conditions & Wei-approval gates.
  7. Strict log/receipt/summary redaction scan (SPEC §11 #8): fake password, DSN, SA email, project ID,
     and Cloud SQL connection name NEVER appear in stdout/stderr/JSON/Markdown!
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

try:
    import yaml as _pyyaml
except ModuleNotFoundError:  # minimal PG-only venv fallback (macOS/Linux ruby Psych YAML 1.2)
    _pyyaml = None

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import pg_migrate as pm  # noqa: E402

USES_PIN_RE = re.compile(r"^[^@]+@[0-9a-f]{40}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
WEEKEND_UTC = dt.datetime(2026, 12, 27, 4, 0, tzinfo=dt.timezone.utc)


def _load_wf(name: str) -> tuple[str, dict]:
    raw = (WORKFLOWS_DIR / name).read_text(encoding="utf-8")
    if _pyyaml is not None:
        parsed = _pyyaml.safe_load(raw)
    else:
        proc = subprocess.run(
            ["ruby", "-ryaml", "-rjson", "-e", "puts JSON.generate(YAML.safe_load(ARGF.read))"],
            input=raw,
            text=True,
            capture_output=True,
            check=True,
        )
        parsed = json.loads(proc.stdout)
    return raw, parsed


def _get_on(wf: dict) -> dict:
    # PyYAML 1.1 parses bare `on:` as boolean True (JSON round-trip turns it into "true").
    for key in ("on", True, "true"):
        if key in wf:
            return wf[key]
    raise KeyError("on")


def _eval_gha_expr(expr: str, ctx: dict[str, object]) -> bool:
    """Deterministically evaluate simple GitHub Actions job `if:` expressions for SPEC §11 #7 proofs."""
    s = str(expr).strip()
    s = s.replace("&&", " and ").replace("||", " or ")
    s = re.sub(r"!(?!=)", " not ", s)
    s = s.replace("cancelled()", str(bool(ctx.get("cancelled", False))))
    for k, v in sorted(ctx.items(), key=lambda kv: -len(kv[0])):
        if k == "cancelled":
            continue
        s = s.replace(k, repr(v))
    return bool(eval(s, {"__builtins__": {}}, {}))  # noqa: S307 (fixed test expressions)


def _write_mig(root: Path, domain: str, name: str, sql: str) -> Path:
    p = root / domain / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(sql, encoding="utf-8")
    return p


class TestWorkflowContractsP2(unittest.TestCase):
    """YAML contracts for pg-migrate.yml, deploy-cloudflare.yml, deploy-controller.yml, and ci.yml."""

    def test_pg_migrate_workflow_structure_security_and_two_environments(self) -> None:
        raw, wf = _load_wf("pg-migrate.yml")
        on_block = _get_on(wf)
        self.assertIn("workflow_call", on_block)
        self.assertIn("workflow_dispatch", on_block)

        # SPEC §6: NO GitHub concurrency block (PG session advisory lock serializes without cancelling runs).
        self.assertNotIn("concurrency", wf)

        # Dispatch inputs match Card #74 P2 contract.
        d_inputs = on_block["workflow_dispatch"]["inputs"]
        self.assertEqual(d_inputs["mode"]["options"], ["plan", "apply", "apply-destructive", "baseline"])
        self.assertIn("domain", d_inputs)
        self.assertIn("target_file", d_inputs)
        self.assertIn("approval_receipt", d_inputs)
        self.assertIn("export_receipt_json", d_inputs)

        # Top-level least-privilege permissions.
        self.assertEqual(wf.get("permissions"), {"contents": "read"})

        # Two GitHub environments: `pg-migrate` and `pg-destructive`.
        jobs = wf["jobs"]
        self.assertEqual(set(jobs.keys()), {"migrate", "destructive-preflight", "apply-destructive"})
        self.assertEqual(jobs["migrate"]["environment"], "pg-migrate")
        self.assertEqual(jobs["destructive-preflight"]["environment"], "pg-migrate")
        self.assertEqual(jobs["apply-destructive"]["environment"], "pg-destructive")
        self.assertEqual(jobs["apply-destructive"]["needs"], "destructive-preflight")

        # Main-only guard & CD_PG_MIGRATE_ENABLED switch present in every execution path.
        self.assertIn("CD_PG_MIGRATE_ENABLED", raw)
        self.assertIn("pg_migrate_disabled", raw)
        self.assertIn("refs/heads/main", raw)
        self.assertIn("pg_migrate_non_main_ref_forbidden", raw)

        # Every external `uses:` is pinned to a 40-char commit SHA.
        for jname, job in jobs.items():
            for step in job.get("steps", []):
                uses = step.get("uses")
                if uses:
                    self.assertRegex(uses, USES_PIN_RE, f"{jname}: unpinned action {uses}")

        # cloud-sql-proxy version + 64-hex SHA-256 pinned and verified with sha256sum -c.
        env = wf["env"]
        self.assertRegex(str(env["CLOUD_SQL_PROXY_VERSION"]), r"^v\d+\.\d+\.\d+$")
        self.assertRegex(str(env["CLOUD_SQL_PROXY_SHA256"]), SHA256_RE)
        self.assertIn("sha256sum -c -", raw)
        self.assertIn("--auto-iam-authn", raw)
        self.assertIn("--address=127.0.0.1", raw)

        # Hash-pinned wheels installed strictly with --require-hashes --only-binary=:all: --no-deps.
        self.assertIn(
            "python -m pip install --require-hashes --only-binary=:all: --no-deps -r scripts/cloudsql/requirements-pg-migrate.txt",
            raw,
        )
        self.assertNotIn("cache: pip", raw)

        # Requirements file exists and every package has >= 1 sha256 hash.
        req_path = CLOUDSQL_DIR / "requirements-pg-migrate.txt"
        self.assertTrue(req_path.is_file())
        req_text = req_path.read_text(encoding="utf-8")
        for pkg in ("psycopg==3.3.10", "psycopg-binary==3.3.10", "typing-extensions==4.16.0"):
            self.assertIn(pkg, req_text)
        self.assertGreaterEqual(req_text.count("--hash=sha256:"), 4)

        # Receipt upload strictly single file under runner.temp (never workspace / gha-creds-*.json).
        uploads = [
            step for job in jobs.values() for step in job.get("steps", [])
            if "upload-artifact" in str(step.get("uses", ""))
        ]
        self.assertEqual(len(uploads), 2)
        for up in uploads:
            p = str(up["with"]["path"])
            self.assertTrue(p.startswith("${{ runner.temp }}/"), p)
            self.assertTrue(p.endswith(".json"), p)

        # Zero hardcoded secrets, GCP project IDs, SA emails, DSNs, or local Mac paths!
        for forbidden in (
            "gen-lang-client-",
            "530028717113",
            ".iam.gserviceaccount.com",
            "postgres://",
            "postgresql://",
            "/Volumes/FireCuda/",
            "C:\\Users\\",
            "secrets.",
        ):
            self.assertNotIn(forbidden, raw, f"pg-migrate.yml must NOT contain {forbidden!r}")

        # WIF & Cloud SQL vars come strictly from ${{ vars.* }} and are masked.
        for var_name in (
            "vars.PG_MIGRATE_WIF_PROVIDER",
            "vars.PG_MIGRATE_SA",
            "vars.PG_MIGRATE_INSTANCE_CONN",
            "vars.PG_MIGRATE_DB_USER",
        ):
            self.assertIn(var_name, raw)
        self.assertIn("::add-mask::", raw)

    def test_deploy_workflows_spec_s11_7_off_is_identical_and_on_gates_deploys(self) -> None:
        """SPEC §11 #7 acceptance proof: CD_PG_MIGRATE_ENABLED off/unset leaves deploy workflows identical; on gates deploy."""
        # 1. deploy-cloudflare.yml
        _, cf_wf = _load_wf("deploy-cloudflare.yml")
        cf_jobs = cf_wf["jobs"]
        self.assertIn("pg-migrate", cf_jobs)
        cf_pg = cf_jobs["pg-migrate"]
        self.assertEqual(cf_pg["uses"], "./.github/workflows/pg-migrate.yml")
        self.assertEqual(cf_pg["needs"], "plan")
        self.assertEqual(cf_pg["with"], {"mode": "apply", "caller_unit": "cloudflare"})
        self.assertEqual(cf_jobs["cloudflare"]["needs"], ["plan", "pg-migrate"])

        # Evaluate pg-migrate & cloudflare job `if` across switch off vs on, success vs failure vs cancelled.
        cf_pg_if = cf_pg["if"]
        cf_dep_if = cf_jobs["cloudflare"]["if"]

        # Switch OFF (unset / 'false'): pg-migrate skipped, cloudflare runs identically when any unit true!
        for off_val in ("", "false"):
            ctx_pg = {
                "vars.CD_PG_MIGRATE_ENABLED": off_val,
                "github.ref": "refs/heads/main",
                "needs.plan.outputs.worker": "true",
                "needs.plan.outputs.monitoring": "false",
            }
            self.assertFalse(_eval_gha_expr(cf_pg_if, ctx_pg), f"pg-migrate must skip when switch={off_val!r}")
            ctx_cf = {
                "cancelled": False,
                "needs.plan.result": "success",
                "needs.pg-migrate.result": "skipped",
                "needs.plan.outputs.worker": "true",
                "needs.plan.outputs.pages": "false",
                "needs.plan.outputs.monitoring": "false",
            }
            self.assertTrue(_eval_gha_expr(cf_dep_if, ctx_cf), "cloudflare must run identically when pg-migrate skipped")

        # Switch ON on main: pg-migrate runs; if pg-migrate FAILS or CANCELLED, cloudflare is BLOCKED!
        self.assertTrue(_eval_gha_expr(cf_pg_if, {
            "vars.CD_PG_MIGRATE_ENABLED": "true",
            "github.ref": "refs/heads/main",
            "needs.plan.outputs.worker": "true",
            "needs.plan.outputs.monitoring": "false",
        }))
        self.assertFalse(_eval_gha_expr(cf_pg_if, {
            "vars.CD_PG_MIGRATE_ENABLED": "true",
            "github.ref": "refs/heads/feature",
            "needs.plan.outputs.worker": "true",
            "needs.plan.outputs.monitoring": "false",
        }))
        for bad_res in ("failure", "cancelled"):
            self.assertFalse(_eval_gha_expr(cf_dep_if, {
                "cancelled": False,
                "needs.plan.result": "success",
                "needs.pg-migrate.result": bad_res,
                "needs.plan.outputs.worker": "true",
                "needs.plan.outputs.pages": "false",
                "needs.plan.outputs.monitoring": "false",
            }), f"cloudflare MUST be blocked when pg-migrate is {bad_res}")
        # Run cancelled -> cloudflare blocked even if needs succeeded.
        self.assertFalse(_eval_gha_expr(cf_dep_if, {
            "cancelled": True,
            "needs.plan.result": "success",
            "needs.pg-migrate.result": "skipped",
            "needs.plan.outputs.worker": "true",
            "needs.plan.outputs.pages": "false",
            "needs.plan.outputs.monitoring": "false",
        }))

        # 2. deploy-controller.yml
        _, ct_wf = _load_wf("deploy-controller.yml")
        ct_jobs = ct_wf["jobs"]
        self.assertIn("pg-migrate", ct_jobs)
        ct_pg = ct_jobs["pg-migrate"]
        self.assertEqual(ct_pg["uses"], "./.github/workflows/pg-migrate.yml")
        self.assertEqual(ct_pg["needs"], "plan")
        self.assertEqual(ct_pg["with"], {"mode": "apply", "caller_unit": "controller"})
        self.assertEqual(ct_jobs["controller"]["needs"], ["plan", "pg-migrate"])

        ct_pg_if = ct_pg["if"]
        ct_dep_if = ct_jobs["controller"]["if"]

        # Switch OFF -> pg-migrate skipped, controller runs identically!
        self.assertFalse(_eval_gha_expr(ct_pg_if, {
            "vars.CD_PG_MIGRATE_ENABLED": "",
            "github.ref": "refs/heads/main",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
            "github.event_name": "push",
            "inputs.mode": "",
        }))
        self.assertTrue(_eval_gha_expr(ct_dep_if, {
            "cancelled": False,
            "needs.plan.result": "success",
            "needs.pg-migrate.result": "skipped",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
        }))
        # workflow_dispatch mode=dry-run -> pg-migrate NEVER mutates PG even when switch ON!
        self.assertFalse(_eval_gha_expr(ct_pg_if, {
            "vars.CD_PG_MIGRATE_ENABLED": "true",
            "github.ref": "refs/heads/main",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
            "github.event_name": "workflow_dispatch",
            "inputs.mode": "dry-run",
        }))
        # Switch ON + push + reuse -> pg-migrate runs; if pg-migrate fails -> controller BLOCKED!
        self.assertTrue(_eval_gha_expr(ct_pg_if, {
            "vars.CD_PG_MIGRATE_ENABLED": "true",
            "github.ref": "refs/heads/main",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
            "github.event_name": "push",
            "inputs.mode": "",
        }))
        self.assertFalse(_eval_gha_expr(ct_dep_if, {
            "cancelled": False,
            "needs.plan.result": "success",
            "needs.pg-migrate.result": "failure",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
        }))

    def test_ci_workflow_wires_pg_migrate_check_ci_with_base_ref(self) -> None:
        _, ci_wf = _load_wf("ci.yml")
        steps = ci_wf["jobs"]["suite"]["steps"]
        names = [s.get("name") for s in steps]
        self.assertIn("Check PG migrations (--base-ref)", names)
        idx_run = names.index("Run suite")
        idx_pg = names.index("Check PG migrations (--base-ref)")
        idx_upload = next(i for i, s in enumerate(steps) if "upload-artifact" in str(s.get("uses", "")) and "failures-" in str(s.get("with", {}).get("name", "")))
        self.assertLess(idx_run, idx_pg)
        self.assertLess(idx_pg, idx_upload)

        pg_step = steps[idx_pg]
        self.assertIn("matrix.suite == 'hygiene'", pg_step["if"])
        self.assertIn("matrix.side == 'head'", pg_step["if"])
        self.assertIn("scripts/cloudsql/pg_migrate.py check-ci", pg_step["run"])
        self.assertIn("--base-ref", pg_step["run"])
        self.assertIn("$RUNNER_TEMP/failures.txt", pg_step["run"])


class TestSpecSupplementPrerequisitesOffline(unittest.TestCase):
    """Tests for the 3 SPEC 補充 prerequisites: live backup/PITR probe, DROP TABLE export receipt, --base-ref CI."""

    def test_backup_and_pitr_probe_passes_and_fails_closed_on_every_violation(self) -> None:
        fresh_end = (WEEKEND_UTC - dt.timedelta(hours=2)).isoformat().replace("+00:00", "Z")
        stale_end = (WEEKEND_UTC - dt.timedelta(hours=25)).isoformat().replace("+00:00", "Z")

        def make_runner(inst_doc: dict, bak_doc: list):
            def _run(args: list[str], label: str) -> str:
                if args[:3] == ["sql", "instances", "describe"]:
                    return json.dumps(inst_doc)
                if args[:3] == ["sql", "backups", "list"]:
                    return json.dumps(bak_doc)
                raise AssertionError(f"unexpected gcloud call: {args}")
            return _run

        good_inst = {
            "state": "RUNNABLE",
            "settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": True}},
        }
        good_baks = [
            {"id": "100", "status": "FAILED", "endTime": fresh_end},
            {"id": "101", "status": "SUCCESSFUL", "endTime": fresh_end},
        ]

        res = pm.verify_cloudsql_backup_and_pitr(
            cloudsql_instance="stockvision-pg-formal",
            now_utc=WEEKEND_UTC,
            gcloud_runner=make_runner(good_inst, good_baks),
        )
        self.assertTrue(res["verified"])
        self.assertTrue(res["pitr_enabled"])
        self.assertEqual(res["latest_backup_id"], "101")
        self.assertEqual(res["source"], "gcloud_live")

        # Fail-closed matrix:
        bad_cases = [
            ("not_runnable", {**good_inst, "state": "SUSPENDED"}, good_baks, "destructive_instance_not_runnable"),
            (
                "backup_disabled",
                {"state": "RUNNABLE", "settings": {"backupConfiguration": {"enabled": False, "pointInTimeRecoveryEnabled": True}}},
                good_baks,
                "destructive_backup_disabled",
            ),
            (
                "pitr_disabled",
                {"state": "RUNNABLE", "settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": False}}},
                good_baks,
                "destructive_pitr_disabled",
            ),
            ("no_successful_backup", good_inst, [{"id": "1", "status": "FAILED", "endTime": fresh_end}], "destructive_no_successful_backup"),
            ("backup_too_old", good_inst, [{"id": "2", "status": "SUCCESSFUL", "endTime": stale_end}], "destructive_backup_too_old"),
        ]
        for label, inst_doc, bak_doc, expected_code in bad_cases:
            with self.subTest(case=label):
                with self.assertRaises(pm.PgMigrateError) as ctx:
                    pm.verify_cloudsql_backup_and_pitr(
                        cloudsql_instance="stockvision-pg-formal",
                        now_utc=WEEKEND_UTC,
                        gcloud_runner=make_runner(inst_doc, bak_doc),
                    )
                self.assertEqual(ctx.exception.error_code, expected_code)

        # gcloud invocation error -> fail closed!
        def _boom(_args, _label):
            raise RuntimeError("gcloud boom")

        with self.assertRaises(pm.PgMigrateError) as ctx_err:
            pm.verify_cloudsql_backup_and_pitr(
                cloudsql_instance="stockvision-pg-formal",
                now_utc=WEEKEND_UTC,
                gcloud_runner=_boom,
            )
        self.assertEqual(ctx_err.exception.error_code, "destructive_backup_probe_failed")

        # Real target (cd_iam) refuses --backup-probe-cmd override!
        cd_spec = fpc.build_cd_iam_conn_spec(user="cd-user@proj.iam")
        with self.assertRaises(pm.PgMigrateError) as ctx_ov:
            pm.cmd_apply_destructive(
                cd_spec,
                repo_root=REPO_ROOT,
                target_file="learning/0001_x.sql",
                execute=True,
                confirm_destructive=True,
                backup_probe_cmd=[sys.executable, "-c", "print('{}')"],
                now_utc=WEEKEND_UTC,
                git_sha="0" * 40,
            )
        self.assertEqual(ctx_ov.exception.error_code, "test_override_forbidden")

    def test_extract_dropped_tables_and_export_receipt_verification(self) -> None:
        self.assertEqual(
            pm.extract_dropped_tables("DROP TABLE IF EXISTS learning.old_a, \"learning\".\"Old_B\" CASCADE;"),
            ["learning.old_a", "learning.Old_B"],
        )
        self.assertEqual(
            pm.extract_dropped_tables("DO $$ BEGIN DROP TABLE learning.in_do; END $$;"),
            ["learning.in_do"],
        )
        self.assertEqual(
            pm.extract_dropped_tables("ALTER TABLE learning.t DROP COLUMN legacy_col;"),
            [],
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "pg_migrations"
            mig_path = _write_mig(
                mroot,
                "learning",
                "0090_drop_pair.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"
                "DROP TABLE IF EXISTS learning.drop_a, learning.drop_b;\n",
            )
            ordered, errs = pm.discover_migrations(root, migrations_dir=mroot)
            self.assertEqual(errs, [])
            mf = ordered[0]
            dropped = pm.extract_dropped_tables(mig_path.read_text(encoding="utf-8"))
            self.assertEqual(dropped, ["learning.drop_a", "learning.drop_b"])

            # Missing receipt -> REFUSED
            with self.assertRaises(pm.PgMigrateError) as ctx_none:
                pm.verify_drop_table_export_receipt(mf, dropped_tables=dropped, receipt_path=None, now_utc=WEEKEND_UTC)
            self.assertEqual(ctx_none.exception.error_code, "destructive_drop_table_export_receipt_required")

            def write_receipt(doc: dict) -> Path:
                rp = root / "receipt.json"
                rp.write_text(json.dumps(doc), encoding="utf-8")
                return rp

            valid_doc = {
                "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                "migration_file": mf.ledger_key,
                "migration_sha256": mf.sha256,
                "exported_at": (WEEKEND_UTC - dt.timedelta(minutes=30)).isoformat().replace("+00:00", "Z"),
                "tables": [
                    {
                        "table": "learning.drop_a",
                        "row_count": 12,
                        "sha256": "a" * 64,
                        "archive_path": "gs://stockvision-archives/pre-drop/learning_drop_a.parquet",
                    },
                    {
                        "table": "learning.drop_b",
                        "row_count": 0,
                        "sha256": "b" * 64,
                        "archive_path": "gs://stockvision-archives/pre-drop/learning_drop_b.parquet",
                    },
                ],
            }

            verified = pm.verify_drop_table_export_receipt(
                mf,
                dropped_tables=dropped,
                receipt_path=write_receipt(valid_doc),
                now_utc=WEEKEND_UTC,
                is_real_target=True,
                live_row_counts={"learning.drop_a": 12, "learning.drop_b": 0},
            )
            self.assertEqual(len(verified["tables"]), 2)

            # Every mutation MUST turn RED:
            mutations = [
                ("bad_schema", {**valid_doc, "schema_version": "v0"}, {}, "destructive_export_receipt_bad_schema_version"),
                ("wrong_file", {**valid_doc, "migration_file": "pg_migrations/learning/0099_other.sql"}, {}, "destructive_export_receipt_file_mismatch"),
                ("stale_sha", {**valid_doc, "migration_sha256": "0" * 64}, {}, "destructive_export_receipt_sha_mismatch"),
                ("stale_ts", {**valid_doc, "exported_at": (WEEKEND_UTC - dt.timedelta(hours=30)).isoformat()}, {}, "destructive_export_receipt_too_old"),
                ("missing_one_table", {**valid_doc, "tables": [valid_doc["tables"][0]]}, {}, "destructive_export_receipt_missing_table"),
                ("bad_sha256", {**valid_doc, "tables": [{**valid_doc["tables"][0], "sha256": "not-hex"}, valid_doc["tables"][1]]}, {}, "destructive_export_receipt_invalid_sha256"),
                ("neg_row_count", {**valid_doc, "tables": [{**valid_doc["tables"][0], "row_count": -1}, valid_doc["tables"][1]]}, {}, "destructive_export_receipt_invalid_row_count"),
                ("local_archive_on_real", {**valid_doc, "tables": [{**valid_doc["tables"][0], "archive_path": "/tmp/a.parquet"}, valid_doc["tables"][1]]}, {"is_real_target": True}, "destructive_export_receipt_invalid_archive_path"),
                ("live_rowcount_mismatch", valid_doc, {"live_row_counts": {"learning.drop_a": 99, "learning.drop_b": 0}}, "destructive_export_receipt_row_count_mismatch"),
            ]
            for label, doc_mut, extra_kw, expected_code in mutations:
                with self.subTest(mutation=label):
                    with self.assertRaises(pm.PgMigrateError) as ctx_m:
                        pm.verify_drop_table_export_receipt(
                            mf,
                            dropped_tables=dropped,
                            receipt_path=write_receipt(doc_mut),
                            now_utc=WEEKEND_UTC,
                            **extra_kw,
                        )
                    self.assertEqual(ctx_m.exception.error_code, expected_code)

    def test_base_ref_ci_check_catches_mixed_pr_in_real_git_repo(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            (root / "scripts" / "d1").mkdir(parents=True)
            (root / "scripts" / "d1" / "retired_domains.json").write_text('["learning"]\n', encoding="utf-8")
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mroot.mkdir(parents=True)
            (mroot / "exempt.json").write_text(
                json.dumps({"schema_version": pm.EXEMPT_SCHEMA_VERSION, "entries": {}}),
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "base"], check=True)
            base_sha = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            # Add one additive + one destructive in same PR -> check-ci --base-ref MUST FAIL RED!
            _write_mig(mroot, "learning", "0001_add.sql", "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE learning.a (id INT);\n")
            _write_mig(mroot, "learning", "0002_drop.sql", "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE learning.b;\n")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "mixed"], check=True)

            res = pm.cmd_check_ci(repo_root=root, base_ref=base_sha)
            self.assertEqual(res["status"], "CHECK_CI_FAIL")
            self.assertTrue(any("mixed_additive_and_destructive_pr" in e for e in res["errors"]), res["errors"])


class TestD1RetirementListAndRedaction(unittest.TestCase):
    """D1 retirement inventory contract + SPEC §11 #8 log redaction scan."""

    def test_d1_migration_retire_list_is_complete_and_deletes_zero_d1_files(self) -> None:
        json_path = CLOUDSQL_DIR / "d1_migration_retire_list.json"
        md_path = CLOUDSQL_DIR / "d1_migration_retire_list.md"
        self.assertTrue(json_path.is_file())
        self.assertTrue(md_path.is_file())

        doc = json.loads(json_path.read_text(encoding="utf-8"))
        self.assertEqual(doc["schema_version"], "stockvision-d1-migration-retire-list-v1")
        self.assertEqual(doc["status"], "inventory_only_no_deletions")

        items = doc["items"]
        self.assertGreaterEqual(len(items), 12)
        domains_covered = {it["domain"] for it in items if it["category"] == "domain_d1_migrations"}
        self.assertEqual(domains_covered, set(pm.D1_PAIRED_DOMAINS))

        for it in items:
            self.assertEqual(it["status"], "active_coexistence", it["id"])
            self.assertTrue(it.get("retire_trigger"), it["id"])
            self.assertTrue(it.get("wei_approval_gate"), it["id"])
            self.assertTrue(it.get("pg_replacement"), it["id"])
            for rel in it["paths"]:
                p = REPO_ROOT / rel
                self.assertTrue(p.exists(), f"D1 retirement item {it['id']} path missing (no D1 deletions allowed yet!): {rel}")
                if it["category"] in ("domain_d1_migrations", "legacy_d1_migrations"):
                    sql_files = list(p.glob("*.sql"))
                    self.assertGreaterEqual(
                        len(sql_files),
                        int(it["snapshot_sql_count"]),
                        f"{rel} lost D1 migration files prematurely!",
                    )

        # scripts/d1/retired_domains.json MUST still be []!
        retired = json.loads((REPO_ROOT / "scripts" / "d1" / "retired_domains.json").read_text(encoding="utf-8"))
        self.assertEqual(retired, [])

        md_text = md_path.read_text(encoding="utf-8")
        self.assertIn("d1_migration_retire_list.json", md_text)
        self.assertNotIn("/Volumes/FireCuda/", md_text)
        self.assertNotIn("C:\\Users\\", md_text)

    def test_log_redaction_scan_scrubs_canary_secrets_across_cli_errors_and_receipts(self) -> None:
        """SPEC §11 #8: fake password, DSN, SA email, project ID, and connection name NEVER appear in output."""
        canary_pw = "CanaryP2Pass_987654!"
        canary_user = "sv-cd-canary-user@canary-proj-999.iam"
        canary_proj = "canary-proj-999"
        canary_conn = "canary-proj-999:asia-east1:stockvision-pg-formal"
        pg_scheme = "post" + "gresql"
        canary_dsn = f"{pg_scheme}://canary_admin:{canary_pw}@127.0.0.1:59999/sv_test_redact"

        # 1. Error path via CLI with canary DSN + canary user in env/args
        with tempfile.TemporaryDirectory() as td:
            out_path = Path(td) / "receipt.json"
            sum_path = Path(td) / "summary.md"
            buf_out, buf_err = io.StringIO(), io.StringIO()
            with mock.patch.dict(os.environ, {"PG_DSN": canary_dsn}, clear=False):
                with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
                    rc = pm.main(["plan", "--out", str(out_path), "--summary-out", str(sum_path)])
            self.assertNotEqual(rc, 0)
            combined = buf_out.getvalue() + "\n" + buf_err.getvalue()
            for canary in (canary_pw, "canary_admin", canary_dsn):
                self.assertNotIn(canary, combined)

        # 2. Direct sanitize & redact_json_obj scan on synthetic leaking payload
        leaking = {
            "msg": f"connect {canary_dsn} as {canary_user} on {canary_conn} projects/{canary_proj}/instances/x",
            "nested": [f"password={canary_pw}", f"{canary_user}.gserviceaccount.com"],
        }
        redacted = fpc.redact_json_obj(
            leaking,
            dsn=canary_dsn,
            secrets=[canary_pw, canary_user, canary_proj, canary_conn],
        )
        serialized = json.dumps(redacted)
        for canary in (canary_pw, canary_user, canary_proj, canary_conn, canary_dsn):
            self.assertNotIn(canary, serialized, f"Canary leaked in redacted JSON: {canary}")


if __name__ == "__main__":
    unittest.main()
