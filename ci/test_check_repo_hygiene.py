#!/usr/bin/env python3
"""Unit tests for ci/check_repo_hygiene.py (stdlib unittest, runs in CI hygiene)."""
from __future__ import annotations

import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import check_repo_hygiene as hygiene

REPO_ROOT = Path(__file__).resolve().parent.parent


def _write(root: Path, rel: str, content: str = "") -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


def _git(root: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _make_clean_repo(root: Path) -> None:
    _write(
        root,
        "AGENTS.md",
        "# Repo Router\n\n- Ops: [docs/runbooks/ops.md](docs/runbooks/ops.md)\n",
    )
    _write(root, "README.md", "# Repo\n")
    _write(root, "docs/runbooks/ops.md", "# Ops Runbook\n")
    _write(root, "config/kv/manifest.json", '{"version": 1}\n')
    _write(root, "worker/migrations/0001_init.sql", "CREATE TABLE t(id INT);\n")
    _write(root, "worker/bootstrap/schema.production.snapshot.sql", "CREATE TABLE t(id INT);\n")


class RepoHygieneTests(unittest.TestCase):
    def test_clean_snapshot_passes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            self.assertEqual(hygiene.run_all_checks(root), [])

    def test_blocks_plan_archive_screenshots_and_respects_audit_whitelist(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            # Forbidden plan/report basenames & prefixes
            _write(root, "task_plan.md", "# stale plan\n")
            _write(root, "progress.md", "# stale progress\n")
            _write(root, "SESSION_HANDOFF_2026_12_18.md", "# handoff\n")
            _write(root, "osv-report.json", "{}\n")
            _write(root, "osv-report-after.html", "<html></html>\n")
            _write(root, "docs/plans/foo.md", "# plan\n")
            _write(root, "docs/releases/2026-10-01.md", "# release note\n")
            # Images: gif & png blocked outside frontend assets, allowed inside public/ & src/assets/
            _write(root, "docs/pr-shot.png", "png")
            _write(root, "docs/demo.gif", "gif")
            _write(root, "frontend/public/ok-asset.png", "png")
            _write(root, "frontend/src/assets/ok-anim.gif", "gif")
            # Duplicate editor launch.json
            _write(root, "frontend/.claude/launch.json", "{}\n")
            # Dynamic audits/ whitelist: contract + test refs allowed; unreferenced blocked
            _write(
                root,
                "data/feature_registry/pit_availability_contract_v1.json",
                '{"evidence": {"e1": {"path": "audits/pit-cert-20261028/e1.json"}}}\n',
            )
            _write(root, "audits/pit-cert-20261028/e1.json", "{}\n")
            _write(
                root,
                "ml-controller/tests/test_cross_env.py",
                'EVIDENCE = "audits/r33-colab-shadow-a/report.md"\n',
            )
            _write(root, "audits/r33-colab-shadow-a/report.md", "# ok\n")
            _write(root, "audits/unreferenced-20261218/scratch.md", "# rogue\n")

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("plan-archive-block: forbidden tracked plan/report file: task_plan.md", joined)
            self.assertIn("plan-archive-block: forbidden tracked plan/report file: progress.md", joined)
            self.assertIn("plan-archive-block: forbidden tracked plan/report file: SESSION_HANDOFF_2026_12_18.md", joined)
            self.assertIn("plan-archive-block: forbidden tracked plan/report file: osv-report.json", joined)
            self.assertIn("plan-archive-block: forbidden tracked plan/report file: osv-report-after.html", joined)
            self.assertIn("plan-archive-block: forbidden tracked archive/plan path: docs/plans/foo.md", joined)
            self.assertIn("plan-archive-block: forbidden tracked archive/plan path: docs/releases/2026-10-01.md", joined)
            self.assertIn("pr-screenshot-block: committed image outside frontend assets: docs/pr-shot.png", joined)
            self.assertIn("pr-screenshot-block: committed image outside frontend assets: docs/demo.gif", joined)
            self.assertNotIn("ok-asset.png", joined)
            self.assertNotIn("ok-anim.gif", joined)
            self.assertIn("editor-config-dedup: duplicate .claude/launch.json: frontend/.claude/launch.json", joined)
            self.assertNotIn("audits/pit-cert-20261028/e1.json", joined)
            self.assertNotIn("audits/r33-colab-shadow-a/report.md", joined)
            self.assertIn("audit-unreferenced-file: audits/unreferenced-20261218/scratch.md", joined)

    def test_blocks_windows_dev_paths_and_stale_agents_directives(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            _write(
                root,
                "AGENTS.md",
                "# Router\n- [ops](docs/runbooks/ops.md)\n- Update `task_plan.md` and run `wiki_tool.py finish-task`\n",
            )
            _write(root, "docs/runbooks/ops.md", "cd C:\\Users\\Wei\\Desktop\\CloudCode\n")

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("agents-no-plan-directive: task_plan.md", joined)
            self.assertIn("agents-no-stale-loop: wiki_tool.py", joined)
            self.assertIn("agents-no-stale-loop: finish-task", joined)
            self.assertIn("no-windows-dev-paths: docs/runbooks/ops.md", joined)

    def test_agents_router_dead_md_link_separate_budgets_and_runbooks_only(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            # Per Wei Q3: only docs/runbooks/*.md requires AGENTS.md link
            _write(root, "docs/runbooks/unlinked.md", "# Unlinked Runbook\n")
            _write(root, "docs/other.md", "# Other doc (exempt)\n")
            _write(root, "ml-controller/tests/fixtures/sample.md", "# Fixture (exempt)\n")
            _write(root, "scripts/r33_colab/poller/INSTALL_RUNBOOK.md", "# Non-runbooks dir (exempt)\n")
            # Separate test for markdown-link dead link + bytes-only overflow (<=120 lines, >8192 bytes)
            long_line = "x" * 2000
            _write(
                root,
                "AGENTS.md",
                "\n".join([
                    "# Router",
                    "- [ops](docs/runbooks/ops.md)",
                    "- [broken md](docs/missing_md_link.md)",
                    "- `docs/missing_bt.md`",
                    long_line,
                    long_line,
                    long_line,
                    long_line,
                    long_line,
                ]) + "\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("agents-router-budget: AGENTS.md bytes", joined)
            self.assertNotIn("agents-router-budget: AGENTS.md lines", joined)
            self.assertIn("agents-router-dead-link: AGENTS.md links missing path: docs/missing_md_link.md", joined)
            self.assertIn("agents-router-dead-link: AGENTS.md references missing path: docs/missing_bt.md", joined)
            self.assertIn("agents-router-unlinked-doc: docs/runbooks/unlinked.md", joined)
            self.assertNotIn("docs/other.md", joined)
            self.assertNotIn("sample.md", joined)
            self.assertNotIn("INSTALL_RUNBOOK.md", joined)

            # Separate test for lines-only overflow (>120 lines, <=8192 bytes)
            many_lines = "\n".join(f"- {i}" for i in range(125))
            _write(root, "AGENTS.md", f"# Router\n- [ops](docs/runbooks/ops.md)\n- [u](docs/runbooks/unlinked.md)\n{many_lines}\n")
            findings2 = hygiene.run_all_checks(root)
            joined2 = "\n".join(findings2)
            self.assertIn("agents-router-budget: AGENTS.md lines", joined2)
            self.assertNotIn("agents-router-budget: AGENTS.md bytes", joined2)

    def test_d1_migration_contract_and_exact_identifier_match(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            _write(root, "worker/migrations/README.md", "# prose\n")
            _write(root, "worker/migrations/schema.production.snapshot.sql", "SELECT 1;\n")
            _write(root, "worker/domain-migrations/paper/notes.txt", "bad\n")
            _write(
                root,
                "worker/src/lib/dataDomainRegistry.ts",
                "export const TABLES = ['paper_orders_v2', 'paper_registered_ok'];\n",
            )
            # 'paper' must NOT match substring of 'paper_orders_v2' (M4 bug fix)
            _write(root, "worker/migrations/0123_short_name.sql", "CREATE TABLE paper (id INT);\n")
            _write(root, "worker/migrations/0124_registered.sql", "CREATE TABLE paper_registered_ok (id INT);\n")
            for i in range(hygiene.FROZEN_FLAT_WORKER_MIGRATION_COUNT + 1):
                _write(root, f"worker/migration_{i:03d}.sql", "SELECT 1;\n")

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("d1-migration-contract: non-ordered file in worker/migrations/: worker/migrations/README.md", joined)
            self.assertIn("d1-migration-contract: non-ordered file in worker/domain-migrations/: worker/domain-migrations/paper/notes.txt", joined)
            self.assertIn("d1-migration-contract: schema.production.snapshot.sql must stay in worker/bootstrap/", joined)
            self.assertIn("d1-migration-contract: flat worker/migration_*.sql grew to", joined)
            self.assertIn("d1-domain-registry: table 'paper' in worker/migrations/0123_short_name.sql", joined)
            self.assertNotIn("paper_registered_ok", joined)

    def test_kv_manifest_schema_deploy_and_wrangler_guards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            _write(root, "config/kv/leaked_values.json", '{"secret": 1}\n')
            _write(root, "config/kv/manifest.json", "{invalid json\n")
            _write(root, "worker/src/bad.ts", 'const k = "ml:regime_config";\n')
            # Trailing "# never mind" must NOT bypass wrangler-remote-file-guard (M4 fix)
            _write(
                root,
                "scripts/rogue_deploy.sh",
                "ALLOW_NON_MAIN_PRODUCTION_DEPLOY=1\n"
                "wrangler d1 execute db --remote --file foo.sql # never mind\n",
            )
            # Full-line comment, trailing comment mentioning wrangler, and prose warning BEFORE wrangler must pass
            _write(
                root,
                "scripts/safe_doc.sh",
                "# applying via wrangler d1 execute db --remote --file foo.sql requires go\n"
                "echo ok # do not use wrangler d1 execute db --remote --file foo.sql\n"
                "echo done # wrangler d1 execute db --remote --file foo.sql\n",
            )
            _write(
                root,
                "docs/runbooks/ops.md",
                "# Ops\nDo not run `wrangler d1 execute db --remote --file foo.sql`.\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("kv-no-plaintext-values: unexpected file in config/kv/: config/kv/leaked_values.json", joined)
            self.assertIn("kv-manifest-schema: invalid JSON in config/kv/manifest.json", joined)
            self.assertIn("deprecated-kv-key: deprecated ml:regime_config referenced in worker/src/bad.ts", joined)
            self.assertIn("deploy-safety-guard: ALLOW_NON_MAIN_PRODUCTION_DEPLOY outside approved wrappers: scripts/rogue_deploy.sh", joined)
            # Stable failure ID without line number
            self.assertIn("wrangler-remote-file-guard: scripts/rogue_deploy.sh", findings)
            self.assertNotIn("safe_doc.sh", joined)
            self.assertNotIn("ops.md", joined)

            # Non-object JSON array in manifest.json also fails schema check
            _write(root, "config/kv/manifest.json", "[]\n")
            findings2 = hygiene.run_all_checks(root)
            self.assertIn("kv-manifest-schema: config/kv/manifest.json must be a JSON object", findings2)

    def test_modal_adhoc_lint_integration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            # In CI, `.ci-tools` only sparse-checkouts `ci/` while cwd is the checked-out repo root.
            candidates = [
                REPO_ROOT / "tools/modal_adhoc_lint.py",
                Path.cwd() / "tools/modal_adhoc_lint.py",
            ]
            linter_src = next((p for p in candidates if p.is_file()), None)
            if linter_src is None:
                self.fail(f"tools/modal_adhoc_lint.py not found in {[str(p) for p in candidates]}")
            (root / "tools").mkdir(parents=True, exist_ok=True)
            shutil.copy2(linter_src, root / "tools/modal_adhoc_lint.py")
            _write(
                root,
                "tools/adhoc_bad_20261218.py",
                'import modal\napp = modal.App("stockvision-ml")\n',
            )
            _write(
                root,
                "tools/adhoc_good_20261218.py",
                'import modal\napp = modal.App("adhoc-good-20261218")\n',
            )
            findings = hygiene.run_all_checks(root)
            self.assertTrue(
                any(f.startswith("modal-adhoc-lint: tools/adhoc_bad_20261218.py [") for f in findings),
                f"Expected modal-adhoc-lint finding, got: {findings}",
            )
            # Ensure no line numbers in failure ID
            for f in findings:
                if f.startswith("modal-adhoc-lint:"):
                    self.assertNotRegex(f, r"\.py:\d+")
            self.assertFalse(any("adhoc_good_20261218.py" in f for f in findings))

    def test_git_mode_ignores_untracked_and_diff_mode_protects_old_open_prs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _git(root, "init", "-b", "main")
            _git(root, "config", "user.email", "test@example.com")
            _git(root, "config", "user.name", "Test")

            # M0: legacy baseline with pre-existing violations (like pre-#766 main)
            _make_clean_repo(root)
            _write(root, "task_plan.md", "# legacy plan\n")
            _write(root, "docs/runbooks/legacy.md", "# legacy unlinked runbook\n")
            _write(root, "AGENTS.md", "# Old\nC:\\Users\\Wei\\Desktop\\CloudCode\n" + "\n".join(f"- {i}" for i in range(130)) + "\n")
            _git(root, "add", ".")
            _git(root, "commit", "-m", "M0 legacy baseline")

            # Fork an old open PR from M0 BEFORE main cleans up
            _git(root, "checkout", "-b", "pr-old-feature")
            _write(root, "worker/src/feature.ts", "export const x = 1;\n")
            _git(root, "add", "worker/src/feature.ts")
            _git(root, "commit", "-m", "old PR touches only feature.ts")

            # Main merges the cleanup PR (M1)
            _git(root, "checkout", "main")
            (root / "task_plan.md").unlink()
            _write(root, "AGENTS.md", "# Router\n- [ops](docs/runbooks/ops.md)\n- [legacy](docs/runbooks/legacy.md)\n")
            _git(root, "add", "-A")
            _git(root, "commit", "-m", "M1 cleanup merged to main")

            # Verify git ls-files ignores untracked forbidden files on clean main
            _write(root, "progress.md", "# untracked local scratch\n")
            self.assertEqual(hygiene.run_all_checks(root), [])
            (root / "progress.md").unlink()

            # Switch back to old open PR (which STILL has M0's task_plan.md & old AGENTS.md!)
            # Diff mode vs main uses merge-base(main, HEAD) = M0 -> ZERO false failures!
            _git(root, "checkout", "pr-old-feature")
            self.assertEqual(hygiene.run_all_checks(root, base_ref="main"), [])

            # Now the old PR itself introduces a NEW violation -> CAUGHT immediately!
            _write(root, "docs/runbooks/pr_new.md", "# New unlinked runbook\n")
            _write(root, "plans/new_plan.md", "# New tracked plan\n")
            _git(root, "add", "docs/runbooks/pr_new.md", "plans/new_plan.md")
            _git(root, "commit", "-m", "old PR adds new violations")
            diff_findings = hygiene.run_all_checks(root, base_ref="main")
            joined = "\n".join(diff_findings)
            self.assertIn("agents-router-unlinked-doc: docs/runbooks/pr_new.md", joined)
            self.assertIn("plan-archive-block: forbidden tracked archive/plan path: plans/new_plan.md", joined)
            # Pre-existing untouched M0 files MUST still not fire
            self.assertNotIn("task_plan.md", joined)
            self.assertNotIn("docs/runbooks/legacy.md", joined)

            # Verify CLI stderr summary prints explicit mode, base_ref, and scanned file count (M2)
            cli_diff = subprocess.run(
                ["python3", str(Path(hygiene.__file__).resolve()), str(root), "--base-ref", "main"],
                capture_output=True,
                text=True,
            )
            self.assertEqual(cli_diff.returncode, 1)
            self.assertIn("mode=diff base_ref=main files=3", cli_diff.stderr)
            self.assertNotIn("mode=diff", cli_diff.stdout)

            _git(root, "checkout", "main")
            cli_full = subprocess.run(
                ["python3", str(Path(hygiene.__file__).resolve()), str(root)],
                capture_output=True,
                text=True,
            )
            self.assertEqual(cli_full.returncode, 0)
            self.assertIn("mode=full files=", cli_full.stderr)
            self.assertEqual(cli_full.stdout.strip(), "")

    def test_blocks_miniflare_sync_proxy_while_allowing_local_and_workerd_bindings(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)
            # Clean files: node:sqlite createLocalBindings, workerdD1 createWorkerdBindings, and comments
            _write(
                root,
                "worker/src/lib/okLocal.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "const mf = createLocalBindings({ d1Databases: ['DB'], kvNamespaces: ['KV'], r2Buckets: ['R2'] })\n"
                "const db = await mf.getD1Database('DB')\n"
                "const kv = await mf.getKVNamespace('KV')\n"
                "const r2 = await mf.getR2Bucket('R2')\n",
            )
            _write(
                root,
                "worker/src/lib/okWorkerd.test.ts",
                "// Never call mf.getD1Database('DB') or getPlatformProxy()\n"
                "import { createWorkerdBindings } from './workerdD1.testSupport'\n"
                "const wb = createWorkerdBindings({ d1Databases: ['DB'] })\n"
                "const db = wb.getD1('DB')\n",
            )
            _write(
                root,
                "worker/src/lib/okParity.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "import { createWorkerdBindings } from './workerdD1.testSupport'\n"
                "const realWb = createWorkerdBindings({ d1Databases: ['DB'] })\n"
                "const localMf = createLocalBindings({ d1Databases: ['DB'] })\n"
                "const realDb = realWb.getD1('DB')\n"
                "const localDb = await localMf.getD1Database('DB')\n",
            )
            self.assertEqual(hygiene.run_all_checks(root), [])

            # Forbidden: direct Miniflare proxy in test, testSupport, tools test, .mf.get*, and getPlatformProxy
            _write(
                root,
                "worker/src/lib/badD1.test.ts",
                "import { Miniflare } from 'miniflare'\n"
                "const mf = new Miniflare({ modules: true, script: '', d1Databases: ['DB'] })\n"
                "const db = await mf.getD1Database('DB')\n",
            )
            _write(
                root,
                "worker/src/monitoring/badSupport.testSupport.ts",
                "import { startFixture } from './monitoringFixture.testSupport'\n"
                "const fx = await startFixture()\n"
                "const kv = await fx.mf.getKVNamespace('KV')\n",
            )
            _write(
                root,
                "tools/badTool.test.ts",
                "import { Miniflare } from 'miniflare'\n"
                "const mf = new Miniflare({ modules: true, script: '', r2Buckets: ['R2'] })\n"
                "const r2 = await mf.getR2Bucket('R2')\n",
            )
            _write(
                root,
                "worker/src/lib/badPlatform.test.ts",
                "import { getPlatformProxy } from 'wrangler'\n"
                "const proxy = await getPlatformProxy()\n",
            )
            _write(
                root,
                "worker/src/lib/badDestructure.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "import { createWorkerdBindings } from './workerdD1.testSupport'\n"
                "const { mf: realMf } = createWorkerdBindings({ d1Databases: ['DB'] })\n"
                "const db = await realMf.getD1Database('DB')\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/badD1.test.ts calls .getD1Database(", joined)
            self.assertIn("createLocalBindings", joined)
            self.assertIn("createWorkerdBindings", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/monitoring/badSupport.testSupport.ts calls .getKVNamespace(", joined)
            self.assertIn("miniflare-sync-proxy: tools/badTool.test.ts calls .getR2Bucket(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/badPlatform.test.ts calls getPlatformProxy(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/badDestructure.test.ts calls .getD1Database(", joined)
            self.assertNotIn("okLocal.test.ts", joined)
            self.assertNotIn("okWorkerd.test.ts", joined)
            self.assertNotIn("okParity.test.ts", joined)

            # Removing the bad files returns to green
            for bad in (
                "worker/src/lib/badD1.test.ts",
                "worker/src/monitoring/badSupport.testSupport.ts",
                "tools/badTool.test.ts",
                "worker/src/lib/badPlatform.test.ts",
                "worker/src/lib/badDestructure.test.ts",
            ):
                (root / bad).unlink()
            self.assertEqual(hygiene.run_all_checks(root), [])

    def test_blocks_miniflare_sync_proxy_bypass_a_mixed_local_and_fixture_alias(self) -> None:
        """Card #835 bypass (a): file imports createLocalBindings + startFixture, aliases fx.mf to m (or shadows mf)."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)

            # Exact PR #762 CR bypass (a): same file imports createLocalBindings + startFixture, aliases fx.mf
            _write(
                root,
                "worker/src/lib/bypassA.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "import { startFixture } from '../monitoring/monitoringFixture.testSupport'\n"
                "const localMf = createLocalBindings({ d1Databases: ['DB'] })\n"
                "const localDb = await localMf.getD1Database('DB')\n"
                "const fx = await startFixture()\n"
                "const m = fx.mf\n"
                "const badDb = await m.getD1Database('DB')\n",
            )
            # Bypass (a) variant: shadows the same variable name `mf` in a later block
            _write(
                root,
                "worker/src/lib/bypassAShadow.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "import { startFixture } from '../monitoring/monitoringFixture.testSupport'\n"
                "async function t1() {\n"
                "  const mf = createLocalBindings({ d1Databases: ['DB'] })\n"
                "  await mf.getD1Database('DB')\n"
                "}\n"
                "async function t2() {\n"
                "  const fx = await startFixture()\n"
                "  const mf = fx.mf\n"
                "  await mf.getD1Database('DB')\n"
                "}\n",
            )
            # Bypass (a) variant: destructuring assignment + optional chaining + method tear-off
            _write(
                root,
                "worker/src/lib/bypassAVariants.test.ts",
                "import { createLocalBindings } from './sqliteTestHarness.testSupport'\n"
                "import { createWorkerdBindings } from './workerdD1.testSupport'\n"
                "const wb = createWorkerdBindings({ d1Databases: ['DB'] })\n"
                "const local = createLocalBindings({ d1Databases: ['DB'] })\n"
                "await local.getD1Database('DB')\n"
                "const m = wb.mf\n"
                "await m?.getKVNamespace('KV')\n"
                "const fn = m.getR2Bucket\n"
                "await fn('R2')\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassA.test.ts calls .getD1Database(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassAShadow.test.ts calls .getD1Database(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassAVariants.test.ts calls .getKVNamespace(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassAVariants.test.ts calls .getR2Bucket(", joined)

    def test_blocks_miniflare_sync_proxy_bypass_b_external_helper_without_miniflare_import(self) -> None:
        """Card #835 bypass (b): test gets Miniflare from another testSupport helper without importing miniflare."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)

            # Exact PR #762 CR bypass (b): no miniflare import, no createLocalBindings
            _write(
                root,
                "worker/src/lib/bypassB.test.ts",
                "import { makeMf } from './rogueHelper.testSupport'\n"
                "const m = await makeMf()\n"
                "const db = await m.getD1Database('DB')\n",
            )
            # Bypass (b) variants: inline await call, bracket access, destructured proxy method, spoofed import
            _write(
                root,
                "worker/src/lib/bypassBInline.test.ts",
                "import { makeMf } from './rogueHelper.testSupport'\n"
                "const db = await (await makeMf()).getD1Database('DB')\n"
                "const kv = await (await makeMf())['getKVNamespace']('KV')\n"
                "const { getR2Bucket } = await makeMf()\n"
                "await getR2Bucket('R2')\n",
            )
            _write(
                root,
                "worker/src/lib/bypassBSpoof.test.ts",
                "import { makeMf as createLocalBindings } from './rogueHelper.testSupport'\n"
                "const mf = createLocalBindings()\n"
                "const kv = await mf.getKVNamespace('KV')\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassB.test.ts calls .getD1Database(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassBInline.test.ts calls .getD1Database(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassBInline.test.ts calls .getKVNamespace(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassBInline.test.ts calls .getR2Bucket(", joined)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/bypassBSpoof.test.ts calls .getKVNamespace(", joined)

    def test_blocks_new_miniflare_outside_allowlist_and_preserves_safe_patterns(self) -> None:
        """Card #835: new Miniflare( / miniflare value imports require allowlist; regex+comment & aliased local pass."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)

            # Clean controls:
            # 1) Allowlisted new Miniflare file using dispatchFetch only -> passes
            _write(
                root,
                "worker/src/lib/nativePaperWorkerd.test.ts",
                "import { Miniflare } from 'miniflare'\n"
                "const mf = new Miniflare({ modules: true, script: '', d1Databases: ['DB'] })\n"
                "await mf.dispatchFetch('http://localhost/test')\n",
            )
            # 2) Regex literal containing odd quotes/backticks before JSDoc mentioning new Miniflare / getD1Database
            _write(
                root,
                "worker/src/lib/okRegexComment.testSupport.ts",
                'const RE = /(?:"((?:[^"]|"")+)"|`((?:[^`]|``)+)`)/g\n'
                "/** Drop-in for `new Miniflare({ d1Databases: ['DB'] })` and `mf.getD1Database('DB')` */\n"
                "export const ok = RE\n",
            )
            # 3) Aliased createLocalBindings from sqliteTestHarness.testSupport -> passes
            _write(
                root,
                "worker/src/lib/okAliasedLocal.test.ts",
                "import { createLocalBindings as makeLocal } from './sqliteTestHarness.testSupport'\n"
                "const local = makeLocal({ d1Databases: ['DB'] })\n"
                "const db = await local.getD1Database('DB')\n",
            )
            # 4) Type-only import from miniflare -> passes
            _write(
                root,
                "worker/src/lib/okTypeOnly.testSupport.ts",
                "import type { Miniflare } from 'miniflare'\n"
                "export type MfRef = Miniflare\n",
            )
            self.assertEqual(hygiene.run_all_checks(root), [])

            # Non-allowlisted new Miniflare helper (even without calling .getD1Database inside the helper)
            _write(
                root,
                "worker/src/lib/rogueHelper.testSupport.ts",
                "import { Miniflare } from 'miniflare'\n"
                "export const makeMf = () => new Miniflare({ modules: true, script: '', d1Databases: ['DB'] })\n",
            )
            # Non-allowlisted aliased miniflare value import in tools testSupport
            _write(
                root,
                "tools/rogueAlias.testSupport.ts",
                "import { Miniflare as MF } from 'miniflare'\n"
                "export const makeMf = () => new MF({ modules: true, script: '' })\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("miniflare-sync-proxy: worker/src/lib/rogueHelper.testSupport.ts calls new Miniflare(", joined)
            self.assertIn("miniflare-sync-proxy: tools/rogueAlias.testSupport.ts imports miniflare", joined)
            self.assertNotIn("nativePaperWorkerd.test.ts", joined)
            self.assertNotIn("okRegexComment.testSupport.ts", joined)
            self.assertNotIn("okAliasedLocal.test.ts", joined)
            self.assertNotIn("okTypeOnly.testSupport.ts", joined)

            # Even an allowlisted new Miniflare file must still turn red if it calls .getD1Database(
            _write(
                root,
                "worker/src/lib/nativePaperWorkerd.test.ts",
                "import { Miniflare } from 'miniflare'\n"
                "const mf = new Miniflare({ modules: true, script: '', d1Databases: ['DB'] })\n"
                "const db = await mf.getD1Database('DB')\n",
            )
            findings_allowlisted_proxy = hygiene.run_all_checks(root)
            self.assertTrue(
                any(
                    "miniflare-sync-proxy: worker/src/lib/nativePaperWorkerd.test.ts calls .getD1Database(" in f
                    for f in findings_allowlisted_proxy
                ),
                f"Expected allowlisted file proxy call to fail, got: {findings_allowlisted_proxy}",
            )

    def test_p9_windows_portability_blocks_bad_examples_and_accepts_guarded_controls(self) -> None:
        """Card #960: static guard catches unguarded POSIX mode checks and hardcoded path delimiters/separators."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_clean_repo(root)

            # ── Clean controls (must PASS) ──
            _write(
                root,
                "worker/src/lib/okPortable.test.ts",
                "import assert from 'node:assert/strict'\n"
                "import fs from 'node:fs'\n"
                "import path from 'node:path'\n"
                "import { fileURLToPath } from 'node:url'\n"
                "const ROOT = fileURLToPath(new URL('../../', import.meta.url))\n"
                "const rel = path.relative(ROOT, file).replace(/\\\\/g, '/')\n"
                "const env = { PYTHONPATH: [ROOT, process.env.PYTHONPATH].filter(Boolean).join(path.delimiter) }\n"
                "const httpPath = new URL('https://example.com/api/health').pathname\n"
                "if (process.platform !== 'win32') {\n"
                "  const mode = fs.statSync(spoolPath).mode & 0o777\n"
                "  assert.equal(mode, 0o600)\n"
                "}\n"
                "function helper(p: string, platform = process.platform) {\n"
                "  if (platform === 'win32') return false\n"
                "  assert.equal(fs.statSync(p).mode & 0o777, 0o600)\n"
                "  return true\n"
                "}\n"
                "// Comment mentioning fs.statSync(x).mode & 0o777 and PYTHONPATH: [a, b].join(':') must not trigger\n",
            )
            _write(
                root,
                "ml-controller/tests/test_ok_portable.py",
                "import os\nimport stat\nimport sys\n\n"
                "def test_guarded(tmp_path):\n"
                "    env = {'PYTHONPATH': os.pathsep.join([str(tmp_path), 'b'])}\n"
                "    if sys.platform != 'win32':\n"
                "        assert stat.S_IMODE(tmp_path.stat().st_mode) == 0o700\n",
            )
            _write(
                root,
                "ml-controller/tests/test_ok_skipif.py",
                "import os\nimport pytest\n\n"
                "pytestmark = pytest.mark.skipif(os.name == 'nt', reason='linux only')\n\n"
                "def test_linux_only(tmp_path):\n"
                "    assert tmp_path.stat().st_mode & 0o777 == 0o700\n",
            )
            self.assertEqual(hygiene.run_all_checks(root), [])

            # ── Bad examples (EVERY one must turn RED) ──
            # 1) Card #960 exact failure: unguarded 0600 mode check (even after '{bad-json' + an earlier guarded helper!)
            _write(
                root,
                "worker/src/lib/badMode.test.ts",
                "const broken = JSON.parse('{bad-json')\n"
                "function guardedHelper(p: string) {\n"
                "  if (process.platform === 'win32') return false\n"
                "  assert.equal(fs.statSync(p).mode & 0o777, 0o600)\n"
                "  return true\n"
                "}\n"
                "test('unguarded', () => {\n"
                "  try {\n"
                "    const mode = fs.statSync(spoolPath).mode & 0o777\n"
                "    assert.equal(mode, 0o600)\n"
                "  } finally {}\n"
                "})\n",
            )
            # 2) Card #653/#712/#833 exact failure: multiline PYTHONPATH joined with ':'
            _write(
                root,
                "worker/src/lib/badPythonpath.test.ts",
                "const env = {\n"
                "  ...process.env,\n"
                "  PYTHONPATH: [\n"
                "    resolve(process.cwd(), '..'),\n"
                "    process.env.PYTHONPATH,\n"
                "  ].filter(Boolean).join(':'),\n"
                "}\n",
            )
            # 3) Card #653 exact failure: new URL(..., import.meta.url).pathname
            _write(
                root,
                "worker/src/lib/badUrlPathname.test.ts",
                "const WORKER_ROOT = new URL('../../', import.meta.url).pathname\n",
            )
            # 4) Hardcoded '/' separator assertion on OS path without normalizing '\'
            _write(
                root,
                "worker/src/lib/badSlashSep.test.ts",
                "assert.equal(path.relative(root, file), 'src/lib/foo.ts')\n",
            )
            # 5) Python unguarded st_mode / S_IMODE assertion
            _write(
                root,
                "ml-controller/tests/test_bad_perm.py",
                "import stat\n\n"
                "def test_perm(tmp_path):\n"
                "    assert stat.S_IMODE(tmp_path.stat().st_mode) == 0o700\n",
            )
            # 6) Python hardcoded ':' in PYTHONPATH
            _write(
                root,
                "ml-controller/tests/test_bad_pythonpath.py",
                "def test_env(tmp_path):\n"
                "    env = {'PYTHONPATH': f'{tmp_path}:/extra'}\n"
                "    assert env\n",
            )

            findings = hygiene.run_all_checks(root)
            joined = "\n".join(findings)
            self.assertIn("p9-win-portability: worker/src/lib/badMode.test.ts unguarded POSIX file mode check", joined)
            self.assertIn("p9-win-portability: worker/src/lib/badPythonpath.test.ts hardcoded ':' delimiter in PYTHONPATH/PATH", joined)
            self.assertIn("p9-win-portability: worker/src/lib/badUrlPathname.test.ts uses new URL(..., import.meta.url).pathname", joined)
            self.assertIn("p9-win-portability: worker/src/lib/badSlashSep.test.ts hardcoded '/' separator on OS path", joined)
            self.assertIn("p9-win-portability: ml-controller/tests/test_bad_perm.py unguarded POSIX st_mode/S_IMODE assertion", joined)
            self.assertIn("p9-win-portability: ml-controller/tests/test_bad_pythonpath.py hardcoded ':' delimiter in PYTHONPATH/PATH", joined)
            self.assertNotIn("okPortable.test.ts", joined)
            self.assertNotIn("test_ok_portable.py", joined)
            self.assertNotIn("test_ok_skipif.py", joined)


if __name__ == "__main__":
    unittest.main()
