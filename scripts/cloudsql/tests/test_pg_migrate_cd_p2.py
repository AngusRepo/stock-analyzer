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
    for k in ("github.event_name", "inputs.mode", "vars.CD_PG_MIGRATE_ENABLED", "needs.pg-migrate.outputs.status"):
        if k not in ctx:
            s = s.replace(k, repr(""))  # GitHub evaluates an absent context value as ''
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
        self.assertIn("push", on_block)
        self.assertEqual(on_block["push"]["branches"], ["main"])
        self.assertEqual(on_block["push"]["paths"], ["scripts/cloudsql/pg_migrations/**"])
        self.assertIn("workflow_call", on_block)
        self.assertIn("workflow_dispatch", on_block)

        # SPEC §6: NO GitHub concurrency block (PG session advisory lock serializes without cancelling runs).
        self.assertNotIn("concurrency", wf)

        # Dispatch inputs match Card #74 P2 + SA 12/28 #5 contract (baseline removed from workflow).
        d_inputs = on_block["workflow_dispatch"]["inputs"]
        self.assertEqual(d_inputs["mode"]["options"], ["plan", "apply", "apply-destructive"])
        self.assertNotIn("commit_sha", d_inputs)
        self.assertNotIn("BASELINE_COMMIT", raw)
        self.assertNotIn('elif [ "$MODE" = "baseline" ]', raw)
        self.assertIn("domain", d_inputs)
        self.assertIn("target_file", d_inputs)
        self.assertIn("approval_receipt", d_inputs)
        self.assertIn("export_receipt_json", d_inputs)

        # Top-level least-privilege permissions; destructive jobs add `actions: read` for live service version checks.
        self.assertEqual(wf.get("permissions"), {"contents": "read"})

        # Two GitHub environments: `pg-migrate` and `pg-destructive`.
        jobs = wf["jobs"]
        self.assertEqual(set(jobs.keys()), {"migrate", "destructive-preflight", "apply-destructive"})
        self.assertEqual(jobs["migrate"]["environment"], "pg-migrate")
        self.assertEqual(jobs["destructive-preflight"]["environment"], "pg-migrate")
        self.assertEqual(jobs["destructive-preflight"]["permissions"]["actions"], "read")
        self.assertEqual(jobs["apply-destructive"]["environment"], "pg-destructive")
        self.assertEqual(jobs["apply-destructive"]["permissions"]["actions"], "read")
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
        ):
            self.assertNotIn(forbidden, raw, f"pg-migrate.yml must NOT contain {forbidden!r}")

        # Identities come from environment secrets: a step log prints its env before `::add-mask::` can run.
        self.assertNotRegex(raw, r"vars\.PG_MIGRATE_(?:WIF_PROVIDER|SA|INSTANCE_CONN|DB_USER|CHECK_USER)\b")
        # SA 12/28 #1: single CD DB account only — CHECK_USER / PG_MIGRATE_CHECK_USER must be completely removed!
        self.assertNotIn("PG_MIGRATE_CHECK_USER", raw)
        self.assertNotIn("CHECK_USER", raw)
        # hashFiles() ignores files outside GITHUB_WORKSPACE, so it must not decide a runner.temp upload.
        self.assertNotRegex(raw, r"if:.*hashFiles")
        self.assertNotIn("${{ inputs.export_receipt_json }}", raw)
        for var_name in (
            "secrets.PG_MIGRATE_WIF_PROVIDER",
            "secrets.PG_MIGRATE_SA",
            "secrets.PG_MIGRATE_INSTANCE_CONN",
            "secrets.PG_MIGRATE_DB_USER",
        ):
            self.assertIn(var_name, raw)
        self.assertIn("::add-mask::", raw)

    def test_called_from_a_push_runs_the_migrate_job_only(self) -> None:
        """In a called workflow `github.event_name` is the caller's event (`push`), never `workflow_call`."""
        raw, wf = _load_wf("pg-migrate.yml")
        self.assertNotRegex(raw, r"github\.event_name [!=]= 'workflow_call'")
        cases = [
            # event, caller_unit, mode -> migrate, destructive
            ("push", "", "", True, False),  # SA 12/28 #6: direct migration-only push on main
            ("push", "cloudflare", "apply", True, False),
            ("workflow_dispatch", "controller", "apply", True, False),
            ("workflow_dispatch", "", "plan", True, False),
            ("workflow_dispatch", "", "apply-destructive", False, True),
            ("workflow_dispatch", "cloudflare", "apply-destructive", True, False),  # the gate step then refuses it
        ]
        for event, caller, mode, run_migrate, run_destructive in cases:
            ctx = {
                "github.event_name": event,
                "github.ref": "refs/heads/main",
                "inputs.caller_unit": caller,
                "inputs.mode": mode,
                "vars.CD_PG_MIGRATE_ENABLED": "true",
            }
            with self.subTest(event=event, caller=caller, mode=mode):
                jobs = wf["jobs"]
                self.assertEqual(_eval_gha_expr(jobs["migrate"]["if"], ctx), run_migrate)
                for name in ("destructive-preflight", "apply-destructive"):
                    self.assertEqual(_eval_gha_expr(jobs[name]["if"], ctx), run_destructive, name)

        off = {"github.event_name": "push", "inputs.caller_unit": "", "inputs.mode": "", "vars.CD_PG_MIGRATE_ENABLED": ""}
        self.assertFalse(_eval_gha_expr(wf["jobs"]["migrate"]["if"], off), "switch off: a push must not start the environment")

        # SA 12/28 #6: direct push to scripts/cloudsql/pg_migrations/** resolves MODE=apply & CALLER_UNIT=push!
        mig_env = wf["jobs"]["migrate"]["env"]
        self.assertIn("github.event_name == 'push' && 'apply' || 'plan'", str(mig_env["MODE"]))
        self.assertIn("github.event_name == 'push' && 'push' || 'dispatch'", str(mig_env["CALLER_UNIT"]))

    def test_destructive_run_stops_unless_its_environment_has_reviewers(self) -> None:
        _, wf = _load_wf("pg-migrate.yml")
        self.assertEqual(wf["jobs"]["apply-destructive"]["environment"], "pg-destructive")
        self.assertEqual(wf["jobs"]["apply-destructive"]["needs"], "destructive-preflight")
        script = next(s for s in wf["jobs"]["destructive-preflight"]["steps"] if s.get("name", "").startswith("Guard switch"))["run"]
        for label, fake_gh, expected in (
            ("one reviewer", "echo 1", 0),
            ("no reviewer", "echo 0", 1),
            ("missing environment", "echo '{\"status\":\"404\"}'; exit 1", 1),
            ("no answer", "exit 0", 1),
        ):
            with self.subTest(label), tempfile.TemporaryDirectory() as td:
                gh = Path(td) / "gh"
                gh.write_text(f"#!/bin/bash\n{fake_gh}\n", encoding="utf-8")
                gh.chmod(0o755)
                env = {
                    **os.environ,
                    "PATH": f"{td}:{os.environ['PATH']}",
                    "ENABLED": "true",
                    "GITHUB_REF": "refs/heads/main",
                    "GITHUB_REPOSITORY": "o/r",
                    "TARGET_FILE": "learning/1.sql",
                    "APPROVAL_RECEIPT": "x",
                }
                self.assertEqual(subprocess.run(["bash", "-c", script], env=env, capture_output=True).returncode, expected)

    def test_push_run_still_applies_when_main_moved_without_touching_migrations(self) -> None:
        """A later merge that leaves pg_migrations/ alone starts no push run, so skipping here would lose the file."""
        _, wf = _load_wf("pg-migrate.yml")
        script = next(s for s in wf["jobs"]["migrate"]["steps"] if s.get("id") == "tip")["run"]
        for later, caller, expected in (
            ("docs/x.md", "push", "current=true"),
            ("scripts/cloudsql/pg_migrations/learning/0002.sql", "push", "current=false"),
            ("docs/x.md", "cloudflare", "current=false"),
        ):
            with self.subTest(later=later, caller=caller), tempfile.TemporaryDirectory() as td:
                origin, clone = Path(td) / "origin", Path(td) / "clone"
                git = ["git", "-C", str(origin), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
                subprocess.run(["git", "init", "-q", "-b", "main", str(origin)], check=True)
                subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "a"], check=True)
                subprocess.run(["git", "clone", "-q", str(origin), str(clone)], check=True)
                sha = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
                path = origin / later
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("x\n", encoding="utf-8")
                subprocess.run([*git, "add", "-A"], check=True)
                subprocess.run([*git, "commit", "-qm", "b"], check=True)
                out = Path(td) / "out"
                env = {**os.environ, "GITHUB_SHA": sha, "GITHUB_OUTPUT": str(out), "RUNNER_TEMP": td, "CALLER_UNIT": caller, "MODE": "apply"}
                subprocess.run(["bash", "-c", script], cwd=clone, env=env, check=True, capture_output=True)
                self.assertEqual(out.read_text(encoding="utf-8").strip(), expected)

    def test_switch_on_but_migration_never_ran_blocks_the_deploy(self) -> None:
        base = {
            "cancelled": False,
            "needs.plan.result": "success",
            "needs.plan.outputs.worker": "true",
            "needs.plan.outputs.pages": "false",
            "needs.plan.outputs.monitoring": "false",
            "needs.plan.outputs.controller": "true",
            "needs.plan.outputs.identity": "reuse",
            "github.event_name": "push",
            "inputs.mode": "",
        }
        for wf_name, job in (("deploy-cloudflare.yml", "cloudflare"), ("deploy-controller.yml", "controller")):
            expr = _load_wf(wf_name)[1]["jobs"][job]["if"]
            for switch, result, status, expected in (
                ("true", "skipped", "", False),
                ("true", "success", "", False),
                ("true", "success", "PLAN_OK", True),
                ("", "skipped", "", True),
            ):
                ctx = {**base, "vars.CD_PG_MIGRATE_ENABLED": switch, "needs.pg-migrate.result": result,
                       "needs.pg-migrate.outputs.status": status}
                with self.subTest(wf=wf_name, switch=switch, result=result, status=status):
                    self.assertEqual(_eval_gha_expr(expr, ctx), expected)
        # Pages-only deploys and controller dry-runs skip the migration on purpose.
        cf = _load_wf("deploy-cloudflare.yml")[1]["jobs"]["cloudflare"]["if"]
        ct = _load_wf("deploy-controller.yml")[1]["jobs"]["controller"]["if"]
        on = {**base, "vars.CD_PG_MIGRATE_ENABLED": "true", "needs.pg-migrate.result": "skipped", "needs.pg-migrate.outputs.status": ""}
        self.assertTrue(_eval_gha_expr(cf, {**on, "needs.plan.outputs.worker": "false", "needs.plan.outputs.pages": "true"}))
        self.assertTrue(_eval_gha_expr(ct, {**on, "github.event_name": "workflow_dispatch", "inputs.mode": "dry-run"}))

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

    def test_real_target_never_accepts_hand_typed_backup_flags(self) -> None:
        with (
            mock.patch.object(pm, "_require_real_target_guards"),
            mock.patch.object(pm, "verify_cloudsql_backup_and_pitr", side_effect=LookupError("live probe")) as probe,
            self.assertRaises(LookupError),
        ):
            pm.cmd_apply_destructive(
                fpc.build_cd_iam_conn_spec(user="cd-user@proj.iam"),
                repo_root=REPO_ROOT,
                target_file="learning/0090_drop.sql",
                execute=True,
                confirm_destructive=True,
                pitr_enabled=True,
                backup_verified_at=WEEKEND_UTC.isoformat(),
                now_utc=WEEKEND_UTC,
            )
        self.assertEqual(probe.call_args.kwargs["cloudsql_instance"], fpc.FORMAL_INSTANCE_ALLOWLIST)

    def test_extract_dropped_tables_and_export_receipt_verification(self) -> None:
        self.assertEqual(
            pm.extract_dropped_tables("DROP TABLE IF EXISTS learning.old_a, \"learning\".\"Old_B\";"),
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
        # Tables can also go without a DROP TABLE this check could list: refuse, or no export receipt is asked for.
        for hidden in (
            "DROP TABLE learning.old_a CASCADE;",
            "DROP SCHEMA research CASCADE;",
            "DO $$ BEGIN DROP SCHEMA research CASCADE; END $$;",
            "DROP OWNED BY sv_owner;",
            "DO $$ BEGIN EXECUTE 'DROP TABLE learning.t'; END $$;",
        ):
            with self.subTest(hidden=hidden), self.assertRaises(pm.PgMigrateError) as ctx_hidden:
                pm.extract_dropped_tables(hidden)
            self.assertEqual(ctx_hidden.exception.error_code, "unlisted_drop_table_target")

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

            import hashlib

            arc_a = root / "learning_drop_a.parquet"
            arc_b = root / "learning_drop_b.parquet"
            arc_a.write_bytes(b"parquet-payload-drop-a-12-rows")
            arc_b.write_bytes(b"")
            sha_a = hashlib.sha256(arc_a.read_bytes()).hexdigest()
            sha_b = hashlib.sha256(arc_b.read_bytes()).hexdigest()
            size_a = arc_a.stat().st_size
            size_b = arc_b.stat().st_size

            valid_doc = {
                "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                "migration_file": mf.ledger_key,
                "migration_sha256": mf.sha256,
                "exported_at": (WEEKEND_UTC - dt.timedelta(minutes=30)).isoformat().replace("+00:00", "Z"),
                "tables": [
                    {
                        "table": "learning.drop_a",
                        "row_count": 12,
                        "size_bytes": size_a,
                        "sha256": sha_a,
                        "archive_path": "gs://stockvision-archives/pre-drop/learning_drop_a.parquet",
                    },
                    {
                        "table": "learning.drop_b",
                        "row_count": 0,
                        "size_bytes": size_b,
                        "sha256": sha_b,
                        "archive_path": "gs://stockvision-archives/pre-drop/learning_drop_b.parquet",
                    },
                ],
            }

            archive_map = {
                "learning.drop_a": {"exists": True, "size_bytes": size_a, "sha256": sha_a},
                "learning.drop_b": {"exists": True, "size_bytes": size_b, "sha256": sha_b},
            }

            verified = pm.verify_drop_table_export_receipt(
                mf,
                dropped_tables=dropped,
                receipt_path=write_receipt(valid_doc),
                now_utc=WEEKEND_UTC,
                is_real_target=True,
                live_row_counts={"learning.drop_a": 12, "learning.drop_b": 0},
                archive_verifier=lambda tbl, _uri: archive_map[tbl],
            )
            self.assertEqual(len(verified["tables"]), 2)
            self.assertTrue(all(t["archive_verified"] for t in verified["tables"]))

            # Local file:// read-only verification works on test DSNs and catches real file size/sha256 tampering!
            file_doc = {
                **valid_doc,
                "tables": [
                    {**valid_doc["tables"][0], "archive_path": f"file://{arc_a}"},
                    {**valid_doc["tables"][1], "archive_path": f"file://{arc_b}"},
                ],
            }
            v_file = pm.verify_drop_table_export_receipt(
                mf,
                dropped_tables=dropped,
                receipt_path=write_receipt(file_doc),
                now_utc=WEEKEND_UTC,
                is_real_target=False,
                live_row_counts={"learning.drop_a": 12, "learning.drop_b": 0},
            )
            self.assertTrue(all(t["archive_verified"] for t in v_file["tables"]))

            # Real GCS path (describe + streaming cat via gcloud): verifies existence, size_bytes, and sha256!
            class _FakeProc:
                def __init__(self, payload: bytes, rc: int = 0) -> None:
                    self._buf = io.BytesIO(payload)
                    self.stdout = self._buf
                    self.stderr = io.BytesIO(b"")
                    self._rc = rc

                def wait(self, timeout: int = 300) -> int:
                    return self._rc

                def kill(self) -> None:
                    pass

            import io

            payload_by_uri = {
                "gs://stockvision-archives/pre-drop/learning_drop_a.parquet": arc_a.read_bytes(),
                "gs://stockvision-archives/pre-drop/learning_drop_b.parquet": arc_b.read_bytes(),
            }
            with mock.patch.object(
                subprocess,
                "Popen",
                side_effect=lambda cmd, **_kw: _FakeProc(payload_by_uri[cmd[3]]),
            ):
                v_gcs = pm.verify_drop_table_export_receipt(
                    mf,
                    dropped_tables=dropped,
                    receipt_path=write_receipt(valid_doc),
                    now_utc=WEEKEND_UTC,
                    is_real_target=True,
                    live_row_counts={"learning.drop_a": 12, "learning.drop_b": 0},
                    gcloud_runner=lambda args, _lbl: json.dumps({"size": str(len(payload_by_uri[args[3]]))}),
                )
                self.assertTrue(all(t["archive_verified"] for t in v_gcs["tables"]))

            # Every mutation MUST turn RED (and NEVER leak gs:// URIs in errors!):
            ok_av = {"archive_verifier": lambda tbl, _uri: archive_map[tbl]}
            mutations = [
                ("bad_schema", {**valid_doc, "schema_version": "v0"}, ok_av, "destructive_export_receipt_bad_schema_version"),
                ("wrong_file", {**valid_doc, "migration_file": "pg_migrations/learning/0099_other.sql"}, ok_av, "destructive_export_receipt_file_mismatch"),
                ("stale_sha", {**valid_doc, "migration_sha256": "0" * 64}, ok_av, "destructive_export_receipt_sha_mismatch"),
                ("stale_ts", {**valid_doc, "exported_at": (WEEKEND_UTC - dt.timedelta(hours=30)).isoformat()}, ok_av, "destructive_export_receipt_too_old"),
                ("missing_one_table", {**valid_doc, "tables": [valid_doc["tables"][0]]}, ok_av, "destructive_export_receipt_missing_table"),
                ("bad_sha256", {**valid_doc, "tables": [{**valid_doc["tables"][0], "sha256": "not-hex"}, valid_doc["tables"][1]]}, ok_av, "destructive_export_receipt_invalid_sha256"),
                ("neg_row_count", {**valid_doc, "tables": [{**valid_doc["tables"][0], "row_count": -1}, valid_doc["tables"][1]]}, ok_av, "destructive_export_receipt_invalid_row_count"),
                ("missing_size_bytes", {**valid_doc, "tables": [{k: v for k, v in valid_doc["tables"][0].items() if k != "size_bytes"}, valid_doc["tables"][1]]}, ok_av, "destructive_export_receipt_invalid_size_bytes"),
                ("neg_size_bytes", {**valid_doc, "tables": [{**valid_doc["tables"][0], "size_bytes": -5}, valid_doc["tables"][1]]}, ok_av, "destructive_export_receipt_invalid_size_bytes"),
                ("local_archive_on_real", {**valid_doc, "tables": [{**valid_doc["tables"][0], "archive_path": f"file://{arc_a}"}, valid_doc["tables"][1]]}, {"is_real_target": True}, "destructive_export_receipt_invalid_archive_path"),
                ("live_rowcount_mismatch", valid_doc, {**ok_av, "live_row_counts": {"learning.drop_a": 99, "learning.drop_b": 0}}, "destructive_export_receipt_row_count_mismatch"),
                ("archive_missing", valid_doc, {"archive_verifier": lambda _t, _u: {"exists": False, "size_bytes": 0, "sha256": ""}}, "destructive_export_archive_missing"),
                ("archive_size_mismatch", valid_doc, {"archive_verifier": lambda tbl, _u: {**archive_map[tbl], "size_bytes": archive_map[tbl]["size_bytes"] + 1}}, "destructive_export_archive_size_mismatch"),
                ("archive_sha256_mismatch", valid_doc, {"archive_verifier": lambda tbl, _u: {**archive_map[tbl], "sha256": "f" * 64}}, "destructive_export_archive_sha256_mismatch"),
                ("file_missing_real_fs", {**file_doc, "tables": [{**file_doc["tables"][0], "archive_path": f"file://{root}/nonexistent.parquet"}, file_doc["tables"][1]]}, {}, "destructive_export_archive_missing"),
                ("file_size_mismatch_real_fs", {**file_doc, "tables": [{**file_doc["tables"][0], "size_bytes": size_a + 1}, file_doc["tables"][1]]}, {}, "destructive_export_archive_size_mismatch"),
                ("file_sha_mismatch_real_fs", {**file_doc, "tables": [{**file_doc["tables"][0], "sha256": "e" * 64}, file_doc["tables"][1]]}, {}, "destructive_export_archive_sha256_mismatch"),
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
                    self.assertNotIn("gs://", str(ctx_m.exception))

    def test_live_service_version_and_sql_manifest_gate_before_drop_table(self) -> None:
        """SA 12/28 #2 & #3: read live versions of worker/monitoring/controller/gateway (for EVERY domain),
        check their SQL manifests at those exact commits, and fail closed if in use or unreadable."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            inv_path = root / "scripts" / "cloudsql" / "all_sql_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            (root / "Dockerfile.execution-gateway").write_text(
                "FROM python:3.11-slim\n"
                "COPY ml-controller/services/broker_execution_repository.py /app/services/broker_execution_repository.py\n"
                "COPY ml-controller/services/predictions_run_contract.py /app/services/predictions_run_contract.py\n",
                encoding="utf-8",
            )

            # Commit 1: all 4 services (worker, monitoring, controller, gateway) reference `learning.old_debate`
            inv_v1 = {
                "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                "statements": [
                    {"file": "worker/src/routes/debate.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["old_debate"]},
                    {"file": "worker/src/monitoring/modelOps.ts", "runtime": "monitoring_worker", "domain": "learning", "domains": ["learning"], "tables": ["old_debate"]},
                    {"file": "ml-controller/services/debate_repo.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["old_debate"]},
                    {"file": "ml-controller/services/predictions_run_contract.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["old_debate"]},
                    {"file": "ml-controller/services/broker_execution_repository.py", "runtime": "controller", "domain": "execution", "domains": ["execution"], "tables": ["old_exec_tbl"]},
                ],
            }
            inv_path.write_text(json.dumps(inv_v1), encoding="utf-8")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v1-in-use"], check=True)
            sha_v1 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            # Commit 2: `old_debate` removed from ALL services (only unrelated table remains)
            inv_v2 = {
                "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                "statements": [
                    {"file": "worker/src/routes/health.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                    {"file": "worker/src/monitoring/modelOps.ts", "runtime": "monitoring_worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                    {"file": "ml-controller/services/active_repo.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                ],
            }
            inv_path.write_text(json.dumps(inv_v2), encoding="utf-8")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v2-clean"], check=True)
            sha_v2 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            all_v2 = {"worker": sha_v2, "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v2}

            # All 4 live at v2 -> PASSES!
            ok = pm.verify_live_services_not_using_dropped_tables(
                root,
                dropped_tables=["learning.old_debate"],
                live_service_versions=all_v2,
            )
            self.assertTrue(ok["verified"])
            self.assertEqual(ok["services"], all_v2)

            # If ANY single one of the 4 services (including gateway for non-execution!) is still on v1 -> BLOCKED!
            for stale_svc in ("worker", "monitoring", "controller", "gateway"):
                versions = {**all_v2, stale_svc: sha_v1}
                with self.subTest(stale_svc=stale_svc), self.assertRaises(pm.PgMigrateError) as ctx_use:
                    pm.verify_live_services_not_using_dropped_tables(
                        root,
                        dropped_tables=["learning.old_debate"],
                        live_service_versions=versions,
                    )
                self.assertEqual(ctx_use.exception.error_code, "destructive_table_still_in_use_live")
                self.assertIn(stale_svc, str(ctx_use.exception))

            # If ANY required service version (including gateway for non-execution!) is missing/invalid -> BLOCKED!
            for bad_label, bad_versions in (
                ("missing_monitoring", {"worker": sha_v2, "controller": sha_v2, "gateway": sha_v2}),
                ("missing_gateway_non_exec", {"worker": sha_v2, "monitoring": sha_v2, "controller": sha_v2}),
                ("empty_worker", {"worker": "", "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v2}),
                ("short_sha_worker", {"worker": sha_v2[:12], "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v2}),
                ("sha39_controller", {"worker": sha_v2, "monitoring": sha_v2, "controller": sha_v2[:39], "gateway": sha_v2}),
                ("unknown_commit", {"worker": sha_v2, "monitoring": sha_v2, "controller": "f" * 40, "gateway": sha_v2}),
            ):
                with self.subTest(bad=bad_label), self.assertRaises(pm.PgMigrateError) as ctx_unk:
                    pm.verify_live_services_not_using_dropped_tables(
                        root,
                        dropped_tables=["learning.old_debate"],
                        live_service_versions=bad_versions,
                    )
                self.assertEqual(ctx_unk.exception.error_code, "destructive_live_version_unknown")

            # Dropping an `execution.*` table ALSO checks gateway!
            with self.assertRaises(pm.PgMigrateError) as ctx_gw:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["execution.old_exec_tbl"],
                    live_service_versions={"worker": sha_v2, "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v1},
                )
            self.assertEqual(ctx_gw.exception.error_code, "destructive_table_still_in_use_live")

            # Fallback to owner_matrix_<domain>.csv when all_sql_inventory.json is absent at commit!
            inv_path.unlink()
            om_path = root / "scripts" / "cloudsql" / "owner_matrix_learning.csv"
            om_path.write_text(
                "domain,table,writer_runtimes,reader_runtimes,writer_files\n"
                "learning,old_debate,worker,monitoring_worker;controller,worker/src/a.ts\n",
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v3-owner-matrix-in-use"], check=True)
            sha_v3 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            with self.assertRaises(pm.PgMigrateError) as ctx_om:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["learning.old_debate"],
                    live_service_versions={"worker": sha_v3, "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v2},
                )
            self.assertEqual(ctx_om.exception.error_code, "destructive_table_still_in_use_live")

            # Neither all_sql_inventory.json nor owner_matrix_<domain>.csv -> FAIL CLOSED!
            om_path.unlink()
            (root / "dummy.txt").write_text("x\n", encoding="utf-8")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v4-no-manifest"], check=True)
            sha_v4 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            with self.assertRaises(pm.PgMigrateError) as ctx_miss:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["learning.old_debate"],
                    live_service_versions={"worker": sha_v4, "monitoring": sha_v2, "controller": sha_v2, "gateway": sha_v2},
                )
            self.assertEqual(ctx_miss.exception.error_code, "destructive_sql_manifest_missing")

            # Real target forbids --live-service-versions-json override!
            with self.assertRaises(pm.PgMigrateError) as ctx_real:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["learning.old_debate"],
                    is_real_target=True,
                    live_service_versions=all_v2,
                )
            self.assertEqual(ctx_real.exception.error_code, "test_override_forbidden")

    def test_unreadable_or_silent_sql_manifest_never_means_unused(self) -> None:
        ok = {"file": "worker/src/a.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["x"]}
        inv = "scripts/cloudsql/all_sql_inventory.json"
        matrix = "scripts/cloudsql/owner_matrix_learning.csv"
        cases = {
            "tables is a string": {inv: json.dumps({"statements": [{**ok, "tables": "old"}]})},
            "tables missing": {inv: json.dumps({"statements": [ok, {"file": "b.ts", "runtime": "worker"}]})},
            "row is not an object": {inv: json.dumps({"statements": [ok, "old"]})},
            "unknown runtime": {inv: json.dumps({"statements": [ok, {**ok, "runtime": "new_service"}]})},
            "service has no statement": {inv: json.dumps({"statements": [{**ok, "runtime": "controller"}]})},
            "matrix has no row for the table": {matrix: "domain,table,writer_runtimes,reader_runtimes,writer_files\nlearning,x,worker,,a.ts\n"},
            "matrix has no runtime columns": {matrix: "domain,table\nlearning,old\n"},
        }
        for name, files in cases.items():
            with (
                self.subTest(case=name),
                mock.patch.object(pm, "_git_show_text", side_effect=lambda _root, _rev, rel, files=files: files.get(rel)),
                mock.patch.object(pm.afs, "_run_git", return_value=(0, "a" * 40, "")),
                self.assertRaises(pm.PgMigrateError) as ctx,
            ):
                pm.check_commit_sql_manifest_for_tables(Path("."), "a" * 40, service="worker", dropped_tables=["learning.old"])
            self.assertEqual(ctx.exception.error_code, "destructive_sql_manifest_missing")

    def test_monitoring_live_version_refuses_when_latest_deploy_not_success(self) -> None:
        """SA 12/28 #1: monitoring live version is inferred from deploy-cloudflare.yml, but MUST refuse
        if the latest deploy run (or any intervening cloudflare job) did not conclude success."""
        sha_good = "a" * 40
        sha_older = "b" * 40

        def _make_fake_mod(runs: list[dict], jobs_by_run: dict[int, list[dict]]) -> object:
            class _FakeDeployUnits:
                WORKFLOW = "deploy-cloudflare.yml"
                MONITORING_SYNC_JOB = "cloudflare"
                MONITORING_SYNC_STEP = "Verify monitoring Worker"
                SYNC_SCAN_RUNS = 50

                @staticmethod
                def gh(path: str) -> dict:
                    if "/actions/workflows/" in path:
                        return {"workflow_runs": runs}
                    for rid, jlist in jobs_by_run.items():
                        if f"/actions/runs/{rid}/jobs" in path:
                            return {"jobs": jlist}
                    return {"jobs": []}

            return _FakeDeployUnits()

        ok_cf_job = {
            "name": "cloudflare",
            "status": "completed",
            "conclusion": "success",
            "steps": [{"name": "Verify monitoring Worker", "conclusion": "success"}],
        }
        failed_cf_job = {
            "name": "cloudflare",
            "status": "completed",
            "conclusion": "failure",
            "steps": [{"name": "Verify monitoring Worker", "conclusion": "failure"}],
        }
        skipped_cf_job = {"name": "cloudflare", "status": "completed", "conclusion": "skipped", "steps": []}

        with mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "AngusRepo/stock-analyzer"}, clear=False):
            # 1. Latest run failed -> REFUSED (even though older run succeeded!)
            mod_fail = _make_fake_mod(
                runs=[
                    {"id": 202, "run_number": 202, "status": "completed", "conclusion": "failure", "head_sha": sha_good},
                    {"id": 201, "run_number": 201, "status": "completed", "conclusion": "success", "head_sha": sha_older},
                ],
                jobs_by_run={202: [failed_cf_job], 201: [ok_cf_job]},
            )
            with mock.patch.object(pm, "_load_repo_tool_module", return_value=mod_fail):
                with self.assertRaises(pm.PgMigrateError) as ctx_fail:
                    pm.fetch_live_service_versions(["monitoring"], repo_root=REPO_ROOT)
            self.assertEqual(ctx_fail.exception.error_code, "destructive_live_version_unknown")

            # 2. Latest run still in_progress -> REFUSED!
            mod_prog = _make_fake_mod(
                runs=[
                    {"id": 203, "run_number": 203, "status": "in_progress", "conclusion": None, "head_sha": sha_good},
                    {"id": 201, "run_number": 201, "status": "completed", "conclusion": "success", "head_sha": sha_older},
                ],
                jobs_by_run={201: [ok_cf_job]},
            )
            with mock.patch.object(pm, "_load_repo_tool_module", return_value=mod_prog):
                with self.assertRaises(pm.PgMigrateError) as ctx_prog:
                    pm.fetch_live_service_versions(["monitoring"], repo_root=REPO_ROOT)
            self.assertEqual(ctx_prog.exception.error_code, "destructive_live_version_unknown")

            # 3. Latest run skipped cloudflare (doc-only push = success), but previous run failed cloudflare -> REFUSED!
            mod_intervening = _make_fake_mod(
                runs=[
                    {"id": 204, "run_number": 204, "status": "completed", "conclusion": "success", "head_sha": sha_good},
                    {"id": 202, "run_number": 202, "status": "completed", "conclusion": "failure", "head_sha": sha_good},
                    {"id": 201, "run_number": 201, "status": "completed", "conclusion": "success", "head_sha": sha_older},
                ],
                jobs_by_run={204: [skipped_cf_job], 202: [failed_cf_job], 201: [ok_cf_job]},
            )
            with mock.patch.object(pm, "_load_repo_tool_module", return_value=mod_intervening):
                with self.assertRaises(pm.PgMigrateError) as ctx_int:
                    pm.fetch_live_service_versions(["monitoring"], repo_root=REPO_ROOT)
            self.assertEqual(ctx_int.exception.error_code, "destructive_live_version_unknown")

            # 4. Latest run completed/success and Verify monitoring Worker succeeded -> PASSES!
            mod_ok = _make_fake_mod(
                runs=[
                    {"id": 205, "run_number": 205, "status": "completed", "conclusion": "success", "head_sha": sha_good},
                    {"id": 201, "run_number": 201, "status": "completed", "conclusion": "success", "head_sha": sha_older},
                ],
                jobs_by_run={205: [ok_cf_job], 201: [ok_cf_job]},
            )
            with mock.patch.object(pm, "_load_repo_tool_module", return_value=mod_ok):
                resolved = pm.fetch_live_service_versions(["monitoring"], repo_root=REPO_ROOT)
            self.assertEqual(resolved, {"monitoring": sha_good})

        # Runbook documents manual deploy/rollback prerequisite before dropping tables.
        runbook = (REPO_ROOT / "docs" / "runbooks" / "cd-monitoring-worker.md").read_text(encoding="utf-8")
        self.assertIn("apply-destructive", runbook)
        self.assertIn("Verify monitoring Worker", runbook)

    def test_source_fulltext_search_blocks_manifest_gap_and_requires_receipt_ack(self) -> None:
        """SA 12/28 #1-#4: full-text table search across live Worker, monitoring, controller, gateway (every domain),
        scripts/, tools/, and freqtrade/scripts/ runs alongside the SQL manifest check; unacknowledged hits block
        with file:line, confirmed hits MUST record {file, line, commit, reason}, and receipt ack NEVER overrides
        a SQL manifest hit."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)

            # Manifest intentionally has 0 mentions of `paper_order_sizing_v1` (mimicking dynamic SQL gap!)
            inv_path = root / "scripts" / "cloudsql" / "all_sql_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            inv_clean = {
                "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                "statements": [
                    {"file": "worker/src/routes/health.ts", "runtime": "worker", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                    {"file": "worker/src/monitoring/ops.ts", "runtime": "monitoring_worker", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                    {"file": "ml-controller/services/repo.py", "runtime": "controller", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                ],
            }
            inv_path.write_text(json.dumps(inv_clean), encoding="utf-8")

            # Add real source hits across Worker, monitoring, controller, scripts/, tools/, and freqtrade/scripts/!
            for rel, content in (
                ("worker/src/lib/paperEntryTasks.ts", "// line 1\nconst sql = 'INSERT INTO paper_order_sizing_v1 VALUES (?)';\n"),
                ("worker/src/monitoring/checkSizing.ts", "// line 1\n// line 2\nconst note = 'paper_order_sizing_v1';\n"),
                ("ml-controller/services/sizing_audit.py", "TBL = 'paper_order_sizing_v1'\n"),
                ("scripts/backfill_sizing.py", "# line 1\nTARGET = 'paper_order_sizing_v1'\n"),
                ("tools/audit_sizing.py", "x = 1\ny = 2\nLEGACY = 'paper_order_sizing_v1'\n"),
                ("freqtrade/scripts/validate_sizing.py", "SQL = 'SELECT * FROM paper_order_sizing_v1'\n"),
            ):
                p = root / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(content, encoding="utf-8")

            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v1-manifest-clean-but-source-has-hits"], check=True)
            sha_v1 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            versions = {"worker": sha_v1, "monitoring": sha_v1, "controller": sha_v1, "gateway": sha_v1}

            # 1. Without receipt acknowledgement -> BLOCKED with file:line for every scope (incl. freqtrade/scripts)!
            with self.assertRaises(pm.PgMigrateError) as ctx_hit:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["paper.paper_order_sizing_v1"],
                    live_service_versions=versions,
                )
            self.assertEqual(ctx_hit.exception.error_code, "destructive_table_source_ref_found")
            err_msg = str(ctx_hit.exception)
            for expected_ref in (
                "worker/src/lib/paperEntryTasks.ts:2",
                "worker/src/monitoring/checkSizing.ts:3",
                "ml-controller/services/sizing_audit.py:1",
                "scripts/backfill_sizing.py:2",
                "tools/audit_sizing.py:3",
                "freqtrade/scripts/validate_sizing.py:1",
            ):
                self.assertIn(expected_ref, err_msg)

            # 2. Partial acknowledgement (missing freqtrade/scripts/validate_sizing.py:1) -> STILL BLOCKED!
            partial_acks = [
                {"file": "worker/src/lib/paperEntryTasks.ts", "line": 2, "commit": sha_v1, "reason": "verified dead code"},
                {"file": "worker/src/monitoring/checkSizing.ts", "line": 3, "commit": sha_v1, "reason": "comment only"},
                {"file": "ml-controller/services/sizing_audit.py", "line": 1, "commit": sha_v1, "reason": "unused constant"},
                {"file": "scripts/backfill_sizing.py", "line": 2, "commit": sha_v1, "reason": "retired one-off script"},
                {"file": "tools/audit_sizing.py", "line": 3, "commit": sha_v1, "reason": "historical audit only"},
            ]
            with self.assertRaises(pm.PgMigrateError) as ctx_partial:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["paper.paper_order_sizing_v1"],
                    live_service_versions=versions,
                    acknowledged_source_refs=partial_acks,
                )
            self.assertEqual(ctx_partial.exception.error_code, "destructive_table_source_ref_found")
            self.assertIn("freqtrade/scripts/validate_sizing.py:1", str(ctx_partial.exception))

            # 3. Missing/invalid commit, blank reason, or invalid line in acknowledgement -> REFUSED!
            for bad_ack in (
                [{"file": "tools/audit_sizing.py", "line": 3, "reason": "missing commit"}],
                [{"file": "tools/audit_sizing.py", "line": 3, "commit": "", "reason": "empty commit"}],
                [{"file": "tools/audit_sizing.py", "line": 3, "commit": "main", "reason": "non-sha commit"}],
                [{"file": "tools/audit_sizing.py", "line": 3, "commit": "abc12", "reason": "too short sha"}],
                [{"file": "tools/audit_sizing.py", "line": 3, "commit": sha_v1, "reason": "   "}],
                [{"file": "tools/audit_sizing.py", "line": "3", "commit": sha_v1, "reason": "valid"}],
                [{"file": "tools/audit_sizing.py", "line": 0, "commit": sha_v1, "reason": "valid"}],
            ):
                with self.subTest(bad_ack=bad_ack), self.assertRaises(pm.PgMigrateError) as ctx_bad_ack:
                    pm.parse_acknowledged_source_refs(bad_ack)
                self.assertEqual(ctx_bad_ack.exception.error_code, "destructive_export_receipt_invalid_source_ref_ack")

            # 4. Complete receipt acknowledgement (with required commit) -> PASSES and records acknowledged_count!
            full_acks = [
                *partial_acks,
                {"file": "freqtrade/scripts/validate_sizing.py", "line": 1, "commit": sha_v1, "reason": "offline backtest script only"},
            ]
            ok = pm.verify_live_services_not_using_dropped_tables(
                root,
                dropped_tables=["paper.paper_order_sizing_v1"],
                live_service_versions=versions,
                acknowledged_source_refs=full_acks,
            )
            self.assertTrue(ok["verified"])
            self.assertTrue(ok["source_search"]["verified"])
            self.assertEqual(ok["source_search"]["acknowledged_count"], 6)

            # 5. Gateway live commit full-text search runs for EVERY domain (non-execution `learning.*` too)!
            (root / "Dockerfile.execution-gateway").write_text(
                "FROM python:3.11-slim\n"
                "COPY ml-controller/execution_gateway_app.py /app/execution_gateway_app.py\n"
                "COPY ml-controller/services/predictions_run_contract.py /app/services/predictions_run_contract.py\n",
                encoding="utf-8",
            )
            (root / "ml-controller" / "execution_gateway_app.py").write_text(
                "LINE1 = 1\nGW_TBL = 'old_exec_shadow'\n",
                encoding="utf-8",
            )
            (root / "ml-controller" / "services" / "predictions_run_contract.py").write_text(
                "LINE1 = 1\nSQL = 'SELECT * FROM old_pred_shadow'\n",
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v2-gateway-source-hit"], check=True)
            sha_v2 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            for drop_tbl, expected_file in (
                ("execution.old_exec_shadow", "ml-controller/execution_gateway_app.py:2"),
                ("learning.old_pred_shadow", "ml-controller/services/predictions_run_contract.py:2"),
            ):
                with self.subTest(gateway_drop=drop_tbl), self.assertRaises(pm.PgMigrateError) as ctx_gw:
                    pm.verify_live_services_not_using_dropped_tables(
                        root,
                        dropped_tables=[drop_tbl],
                        live_service_versions={"worker": sha_v1, "monitoring": sha_v1, "controller": sha_v1, "gateway": sha_v2},
                    )
                self.assertEqual(ctx_gw.exception.error_code, "destructive_table_source_ref_found")
                self.assertIn(expected_file, str(ctx_gw.exception))
                self.assertIn(f"gateway@{sha_v2[:12]}", str(ctx_gw.exception))

            # 6. Mutual non-replacement: when manifest STILL references the table, full receipt ack MUST STILL BLOCK!
            inv_in_use = {
                **inv_clean,
                "statements": [
                    *inv_clean["statements"],
                    {"file": "worker/src/lib/paperEntryTasks.ts", "runtime": "worker", "domain": "paper", "domains": ["paper"], "tables": ["paper_order_sizing_v1"]},
                ],
            }
            inv_path.write_text(json.dumps(inv_in_use), encoding="utf-8")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v3-manifest-still-in-use"], check=True)
            sha_v3 = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            with self.assertRaises(pm.PgMigrateError) as ctx_both:
                pm.verify_live_services_not_using_dropped_tables(
                    root,
                    dropped_tables=["paper.paper_order_sizing_v1"],
                    live_service_versions={"worker": sha_v3, "monitoring": sha_v1, "controller": sha_v1, "gateway": sha_v1},
                    acknowledged_source_refs=full_acks,
                )
            self.assertEqual(ctx_both.exception.error_code, "destructive_table_still_in_use_live")

    def _source_repo(self, root: Path, *versions: dict[str, bytes]) -> list[str]:
        git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        shas = []
        for files in versions:
            for rel, content in files.items():
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                (root / rel).write_bytes(content)
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v"], check=True)
            shas.append(subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip())
        return shas

    def _source_search(self, root: Path, versions: dict[str, str], acks: list[dict] | None = None) -> dict:
        return pm.search_live_source_refs_for_tables(
            root, verified_shas=versions, dropped_tables=["paper.old_tbl"], acknowledged_source_refs=acks
        )

    def test_source_search_reads_every_line_that_names_the_table(self) -> None:
        lib = "worker/src/lib/a.ts"
        for label, files in {
            "escaped newline": {lib: b"q('SELECT 1 FROM\\nold_tbl')\n"},
            "escaped tab": {lib: b"q('SELECT 1 FROM\\told_tbl')\n"},
            "form feed": {lib: b"x\x0cFROM old_tbl\n"},
            "U+2028": {lib: "x\u2028FROM old_tbl\n".encode()},
            "not UTF-8": {lib: b"\xff\xfe old_tbl \xe5\n"},
            "NUL byte": {lib: b"a\0b\nFROM old_tbl\n"},
            "marked binary": {".gitattributes": b"*.ts binary\n", lib: b"FROM old_tbl\n"},
            "file name with space": {"tools/a b.py": b"FROM old_tbl\n"},
        }.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as td:
                (sha,) = self._source_repo(Path(td), files)
                with self.assertRaises(pm.PgMigrateError) as ctx:
                    self._source_search(Path(td), {"worker": sha, "monitoring": sha, "controller": sha})
                self.assertEqual(ctx.exception.error_code, "destructive_table_source_ref_found")
        with tempfile.TemporaryDirectory() as td:
            (sha,) = self._source_repo(Path(td), {lib: b"FROM old_tbl_v2 JOIN my_old_tbl\n"})
            with self.assertRaises(pm.PgMigrateError) as ctx:
                self._source_search(Path(td), {"worker": "f" * 40})
            self.assertEqual(ctx.exception.error_code, "destructive_source_search_failed")
            self.assertEqual(self._source_search(Path(td), {"worker": sha})["hit_count"], 0)

    def test_source_search_covers_shared_lib_bundled_by_older_services(self) -> None:
        """The controller image and the monitoring Worker bundle worker/src/lib at their own, older commit."""
        with tempfile.TemporaryDirectory() as td:
            old, new = self._source_repo(
                Path(td), {"worker/src/lib/a.ts": b"FROM old_tbl\n"}, {"worker/src/lib/a.ts": b"gone\n"}
            )
            self.assertTrue(self._source_search(Path(td), {"worker": new, "monitoring": new, "controller": new})["verified"])
            for behind in ("monitoring", "controller"):
                with self.subTest(behind), self.assertRaises(pm.PgMigrateError) as ctx:
                    self._source_search(Path(td), {"worker": new, "monitoring": new, "controller": new, behind: old})
                self.assertIn(f"worker/src/lib/a.ts:1 (paper.old_tbl) [{behind}@{old[:12]}]", str(ctx.exception))

    def test_acknowledgement_covers_the_text_it_was_written_for(self) -> None:
        """SA 12/28 #1: commit is REQUIRED in every ack; even when all services move to a new commit
        together, an ack pointing to an older commit (or omitting commit) MUST block."""
        lib = "worker/src/lib/a.ts"
        with tempfile.TemporaryDirectory() as td:
            old, new = self._source_repo(Path(td), {lib: b"// about old_tbl\n"}, {lib: b"q('DELETE FROM old_tbl')\n"})
            ack = {"file": lib, "line": 1, "reason": "comment only"}
            same_old = {"worker": old, "monitoring": old, "controller": old, "gateway": old}
            same_new = {"worker": new, "monitoring": new, "controller": new, "gateway": new}
            # Omitting `commit` is REFUSED even when all services are at the same commit.
            with self.assertRaises(pm.PgMigrateError) as ctx_no_commit:
                self._source_search(Path(td), same_old, [ack])
            self.assertEqual(ctx_no_commit.exception.error_code, "destructive_export_receipt_invalid_source_ref_ack")
            # Valid commit matches exact reviewed text at `old`.
            self.assertTrue(self._source_search(Path(td), same_old, [{**ack, "commit": old}])["verified"])
            # When ALL live services move together to `new` (changed line text), ack for `old` MUST block!
            with self.assertRaises(pm.PgMigrateError) as ctx_all_moved:
                self._source_search(Path(td), same_new, [{**ack, "commit": old}])
            self.assertEqual(ctx_all_moved.exception.error_code, "destructive_table_source_ref_found")
            # Mixed live commits: ack for `old` alone blocks; ack covering both `old` and `new` passes.
            mixed = {"worker": new, "monitoring": old, "controller": old, "gateway": old}
            with self.assertRaises(pm.PgMigrateError) as ctx_mixed:
                self._source_search(Path(td), mixed, [{**ack, "commit": old}])
            self.assertEqual(ctx_mixed.exception.error_code, "destructive_table_source_ref_found")
            both = [{**ack, "commit": old}, {**ack, "commit": new, "reason": "dead code"}]
            self.assertTrue(self._source_search(Path(td), mixed, both)["verified"])
            # Non-SHA or unknown commit is rejected / does not acknowledge.
            with self.assertRaises(pm.PgMigrateError):
                pm.parse_acknowledged_source_refs([{**ack, "commit": "main"}])
            with self.assertRaises(pm.PgMigrateError) as ctx_unk_commit:
                self._source_search(Path(td), same_old, [{**ack, "commit": "f" * 40}])
            self.assertEqual(ctx_unk_commit.exception.error_code, "destructive_table_source_ref_found")

    def test_source_search_includes_freqtrade_scripts_and_non_utf8_commit_ack(self) -> None:
        """SA 12/28 #4 & #1: freqtrade/scripts is scanned, and commit-pinned ack works cleanly even on non-UTF-8 lines."""
        with tempfile.TemporaryDirectory() as td:
            (sha,) = self._source_repo(
                Path(td),
                {
                    "freqtrade/scripts/validate_vs_paper.py": b"SELECT * FROM old_tbl\n",
                    "tools/non_utf8_note.py": b"\xff\xfe note about old_tbl \xe5\n",
                },
            )
            versions = {"worker": sha, "monitoring": sha, "controller": sha, "gateway": sha}
            with self.assertRaises(pm.PgMigrateError) as ctx:
                self._source_search(Path(td), versions)
            self.assertEqual(ctx.exception.error_code, "destructive_table_source_ref_found")
            self.assertIn("freqtrade/scripts/validate_vs_paper.py:1 (paper.old_tbl)", str(ctx.exception))
            self.assertIn("tools/non_utf8_note.py:1 (paper.old_tbl)", str(ctx.exception))
            ok = self._source_search(
                Path(td),
                versions,
                [
                    {"file": "freqtrade/scripts/validate_vs_paper.py", "line": 1, "commit": sha, "reason": "offline backtest"},
                    {"file": "tools/non_utf8_note.py", "line": 1, "commit": sha, "reason": "legacy binary comment"},
                ],
            )
            self.assertTrue(ok["verified"])
            self.assertEqual(ok["acknowledged_count"], 2)
            md = pm.render_safe_summary({"command": "inspect-destructive", "status": "INSPECT_DESTRUCTIVE_OK", "live_services": {"services": versions, "source_search": ok}})
            self.assertIn(f"`freqtrade/scripts/validate_vs_paper.py:1@{sha[:12]}` offline backtest", md)

    def test_every_unacknowledged_reference_is_listed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            (sha,) = self._source_repo(Path(td), {"tools/a.py": b"old_tbl\n" * 40})
            with self.assertRaises(pm.PgMigrateError) as ctx:
                self._source_search(Path(td), {"worker": sha, "monitoring": sha, "controller": sha})
            for line in range(1, 41):
                self.assertIn(f"tools/a.py:{line} (paper.old_tbl)", str(ctx.exception))

    def test_outside_window_message_includes_manual_rerun_instructions(self) -> None:
        """SA 12/28 #4: weekday outside-window failure MUST instruct operator to manually rerun inside window."""
        # Monday 10:00 Asia/Taipei (= 02:00 UTC) -> outside 15:05-21:30 window.
        mon_morning_utc = dt.datetime(2026, 12, 28, 2, 0, tzinfo=dt.timezone.utc)
        with self.assertRaises(pm.PgMigrateError) as ctx:
            pm._require_window(mon_morning_utc, allow_outside_window=False)
        self.assertEqual(ctx.exception.error_code, "outside_pg_migrate_window")
        msg = str(ctx.exception)
        self.assertIn("時段內請手動重跑", msg)
        self.assertIn("pg-migrate", msg)
        self.assertIn("mode=apply", msg)
        self.assertIn("Re-run failed jobs", msg)

        # Destructive command outside window instructs mode=apply-destructive (not mode=apply).
        with self.assertRaises(pm.PgMigrateError) as ctx_d:
            pm._require_window(mon_morning_utc, allow_outside_window=False, destructive=True)
        self.assertEqual(ctx_d.exception.error_code, "outside_pg_migrate_window")
        msg_d = str(ctx_d.exception)
        self.assertIn("時段內請手動重跑", msg_d)
        self.assertIn("mode=apply-destructive", msg_d)
        self.assertNotIn("mode=apply,", msg_d)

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
