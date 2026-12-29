#!/usr/bin/env python3
"""Deterministic repo hygiene, AST, and doc-governance linter.

Wired into `ci/run_suite.sh` (`hygiene` suite). Supports:
  - Diff mode (`--base-ref <git-ref>`): scans only files added/modified relative
    to merge-base so existing open PRs never fail on untouched historical files.
  - Full mode (no `--base-ref`): scans all tracked files (or filesystem walk
    when `.git` is absent).

Output contract:
  - stdout: one stable failure ID per line (no line numbers, no summary line)
  - stderr: human-readable failure count summary
  - exit 0 on pass, exit 1 on findings
"""
from __future__ import annotations

import argparse
import ast
import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path

# Plan/archive directories banned from git tracking (audits/ uses contract/test whitelist).
FORBIDDEN_DIR_PREFIXES = (
    "plans/",
    "archive/",
    "archives/",
    "docs/plans/",
    "docs/releases/",
    "handoff_docs/",
)

# Running plan / session-log filenames banned from git tracking.
FORBIDDEN_BASENAMES = {
    "task_plan.md",
    "progress.md",
    "findings.md",
}
FORBIDDEN_BASENAME_RE = re.compile(
    r"^(?:SESSION_HANDOFF.*\.md|osv-report(?:-(?:before|after))?\.(?:json|html))$",
    re.IGNORECASE,
)

# Committed image assets are allowed under frontend public/ and src/assets/.
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
ALLOWED_IMAGE_PREFIXES = (
    "frontend/public/",
    "frontend/src/assets/",
)

# Test-pinned historical docs & #566-deferred docs excluded from legacy-path scans.
TEST_PINNED_LEGACY_DOCS = {
    "OSV_REMEDIATION_RESULT.md",
    "worker/runbook_direction_correct_skipped_repair_2026_06_22.md",
    "worker/runbook_morning_setup_p0_p7_post_deploy_validation_2026_06_23.md",
    "ml-service/benchmark_results/evening_chain_rerun_20260615/report_20260615_v1_vs_rerun.md",
}

# Deferred to board#566 (awaiting prod apply_pending.sql verification before removal).
DEFERRED_AUDIT_PREFIXES = (
    "audits/finlab-adj1106-20261130/",
)

VENDOR_DOC_PREFIXES = (
    "ml-service/vendor/",
    "ml-service/app/vendor/",
)

# Frozen count of legacy flat worker/migration_*.sql files (replaces worker/migrations/README.md).
FROZEN_FLAT_WORKER_MIGRATION_COUNT = 112
ORDERED_MIGRATION_RE = re.compile(r"^\d{4}_[a-z0-9_]+\.sql$")

# Only these files may reference ALLOW_NON_MAIN_PRODUCTION_DEPLOY.
ALLOWED_NON_MAIN_DEPLOY_REFS = {
    "deploy_ml_controller.sh",
    "scripts/deploy_worker_with_provenance.mjs",
    "scripts/deploy_pages_with_provenance.mjs",
    "ml-controller/tests/test_gcp_runtime_identity_contract.py",
    "ml-controller/tests/test_production_provenance_contract.py",
    "AGENTS.md",
    "ci/check_repo_hygiene.py",
    "ci/test_check_repo_hygiene.py",
}

# Hardcoded developer Windows paths banned in active markdown docs.
WINDOWS_DEV_PATH_PATTERNS = (
    re.compile(r"C:\\Users\\", re.IGNORECASE),
    re.compile(r"C:/Users/", re.IGNORECASE),
    re.compile(r"\$env:OBSIDIAN_WIKI_VAULT_PATH"),
    re.compile(r"\.venv\\Scripts\\python\.exe", re.IGNORECASE),
)

# Banned agent instructions that tell models to maintain tracked plan files or append PR summaries.
BANNED_AGENTS_DIRECTIVE_PATTERNS = (
    (re.compile(r"\btask_plan\.md\b"), "agents-no-plan-directive: task_plan.md"),
    (re.compile(r"\bprogress\.md\b"), "agents-no-plan-directive: progress.md"),
    (re.compile(r"\bwiki_tool\.py\b"), "agents-no-stale-loop: wiki_tool.py"),
    (re.compile(r"\bfinish-task\b"), "agents-no-stale-loop: finish-task"),
)

# Root router budget for AGENTS.md.
MAX_AGENTS_LINES = 120
MAX_AGENTS_BYTES = 8192

# Markdown link and backticked repo path extractors.
MD_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)#\s]+)\)")
BACKTICK_PATH_RE = re.compile(
    r"`((?:docs|scripts|tools|config|infra|ml-controller|ml-service|shioaji-proxy|worker|ci|\.github|\.claude)/[A-Za-z0-9._/\-]+\.(?:md|py|json|sh|mjs|toml))`"
)

# Executable wrangler remote --file pattern (requires prohibition words BEFORE wrangler, never after).
WRANGLER_REMOTE_FILE_RE = re.compile(r"wrangler(?:@\d+)?[^\n]*--remote\s+--file", re.IGNORECASE)
PROHIBITION_BEFORE_WRANGLER_RE = re.compile(
    r"(?:\bdo\s+not\b|\bdon't\b|\bnever\b|\bavoid\b|禁止|不可|不要|勿)",
    re.IGNORECASE,
)

# Audits path extractor for contract/test whitelist derivation.
AUDIT_PATH_REF_RE = re.compile(r"""["'`](audits/[A-Za-z0-9._/\-]+)["'`]""")

# Miniflare synchronous proxy guard (board#67, Card #835): forbid Node-side proxy binding access
# (SynchronousFetcher -> Atomics.wait -> assert(message?.id === id) under CI contention).
# Policy is default-deny:
#   1. `getPlatformProxy(` is always forbidden in target test/testSupport files.
#   2. `new Miniflare(` and value imports of `'miniflare'` are allowed only in
#      `ALLOWED_NEW_MINIFLARE_FILES` (workerd dispatchFetch infrastructure & parity tests).
#   3. `.getD1Database(` / `.getKVNamespace(` / `.getR2Bucket(` (including optional chaining,
#      bracket access, destructuring, and method tear-off) are allowed ONLY on standalone
#      variables exclusively initialized from `createLocalBindings(...)` imported from
#      `sqliteTestHarness.testSupport`.
ALLOWED_MINIFLARE_PROXY_FILES: set[str] = set()
ALLOWED_NEW_MINIFLARE_FILES: set[str] = {
    "worker/src/lib/workerdD1.testSupport.ts",
    "worker/src/lib/workerdD1.testSupport.test.ts",
    "worker/src/lib/nativePaperWorkerd.test.ts",
}
MINIFLARE_PLATFORM_PROXY_RE = re.compile(r"\bgetPlatformProxy\s*\(")
MINIFLARE_NEW_CTOR_RE = re.compile(r"\bnew\s+Miniflare\s*\(")
MINIFLARE_VALUE_IMPORT_RE = re.compile(
    r"""(?:\b(?:import|export)\s+(?!type\b)(?:[^{;\n]*\{[^}]*\}\s*|[^{;\n]*\b)from\s+['"]miniflare['"]|\b(?:import|require)\s*\(\s*['"]miniflare['"]\s*\))"""
)
MINIFLARE_PROXY_ACCESS_RE = re.compile(r"(?:\?\.|\.)\s*(getD1Database|getKVNamespace|getR2Bucket)\b")
MINIFLARE_PROXY_BRACKET_RE = re.compile(r"""\[\s*['"`](getD1Database|getKVNamespace|getR2Bucket)['"`]\s*\]""")
MINIFLARE_PROXY_DESTRUCTURE_RE = re.compile(
    r"(?<!:)\s*\{[^}]*\b(getD1Database|getKVNamespace|getR2Bucket)\b[^}]*\}\s*=(?![=>])"
)
LOCAL_BINDINGS_IMPORT_RE = re.compile(
    r"""\bimport\s+(?!type\b)\{([^}]*)\}\s*from\s*['"][^'"]*sqliteTestHarness\.testSupport(?:\.[jt]s)?['"]"""
)
TS_REGEX_PREV_KEYWORDS = {
    "return",
    "throw",
    "case",
    "in",
    "of",
    "typeof",
    "void",
    "delete",
    "new",
    "yield",
    "await",
    "else",
    "do",
    "export",
    "default",
}

# GitHub approval-API guard (board#192 PR A, SPEC §5.2): repo code under ci/, tools/, scripts/, .github/
# must NEVER call GitHub deployment or PR approval endpoints/commands on Wei's behalf.
APPROVAL_GUARD_PREFIXES = (
    "ci/",
    "tools/",
    "scripts/",
    ".github/",
)
ALLOWED_APPROVAL_GUARD_FILES = {
    "ci/check_repo_hygiene.py",
    "ci/test_check_repo_hygiene.py",
}
GITHUB_APPROVAL_API_PATTERNS = (
    (re.compile(r"\bpending_deployments\b"), "pending_deployments"),
    (re.compile(r"\bgh\s+run\s+review\b"), "gh run review"),
    (re.compile(r"\bgh\s+pr\s+review\b[^\n]*(?:--approve\b|\s-a\b)"), "gh pr review --approve"),
    (re.compile(r"\bdeployment_protection_rule\b"), "deployment_protection_rule"),
    (
        re.compile(r"\b(?:approveDeployments|addPullRequestReview|submitPullRequestReview)\b"),
        "GraphQL approval mutation",
    ),
    (re.compile(r"/pulls/[^\s\"'`]+/reviews\b"), "/pulls/.../reviews"),
    (
        re.compile(
            r"/reviews\b[^\n]*(?:\bAPPROVE\b|--approve\b|state\s*[:=]\s*['\"]?approved\b)",
            re.IGNORECASE,
        ),
        "/reviews approval",
    ),
    (
        re.compile(r"(?:\bAPPROVE\b|--approve\b)[^\n]*/reviews\b", re.IGNORECASE),
        "/reviews approval",
    ),
)

WALK_SKIP_DIRS = {
    ".git",
    "node_modules",
    ".venv",
    "__pycache__",
    ".pytest_cache",
    ".wrangler",
    "dist",
    ".uv-cache",
}


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def list_repo_files(root: Path) -> list[str]:
    """Return sorted repo-relative POSIX paths (git-tracked if .git exists, else filesystem walk)."""
    if (root / ".git").exists():
        proc = subprocess.run(
            ["git", "-C", str(root), "ls-files"],
            capture_output=True,
            text=True,
            check=True,
        )
        return sorted(p for p in proc.stdout.splitlines() if p and (root / p).exists())

    paths: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in WALK_SKIP_DIRS)
        rel_dir = Path(dirpath).relative_to(root)
        for name in filenames:
            rel = (rel_dir / name).as_posix() if str(rel_dir) != "." else name
            paths.append(rel)
    return sorted(paths)


def list_changed_files(root: Path, base_ref: str) -> list[str]:
    """Return sorted tracked files added/modified/copied/renamed since merge-base(base_ref, HEAD)."""
    mb = subprocess.run(
        ["git", "-C", str(root), "merge-base", base_ref, "HEAD"],
        capture_output=True,
        text=True,
    )
    anchor = mb.stdout.strip() if mb.returncode == 0 and mb.stdout.strip() else base_ref
    diff = subprocess.run(
        ["git", "-C", str(root), "diff", "--name-only", "--diff-filter=ACMR", anchor],
        capture_output=True,
        text=True,
        check=True,
    )
    tracked = set(list_repo_files(root))
    return sorted(p for p in diff.stdout.splitlines() if p and p in tracked)


def load_whitelisted_audit_paths(root: Path, all_files: list[str]) -> set[str]:
    """Derive allowed `audits/*` paths dynamically from PIT contracts and tracked tests."""
    allowed: set[str] = set()

    # 1. Dynamically parse data/feature_registry/pit_availability_contract*.json evidence[*].path
    for rel in all_files:
        if rel.startswith("data/feature_registry/") and rel.endswith(".json"):
            try:
                data = json.loads(_read_text(root / rel))
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict) and isinstance(data.get("evidence"), dict):
                for entry in data["evidence"].values():
                    if isinstance(entry, dict) and isinstance(entry.get("path"), str):
                        allowed.add(entry["path"].lstrip("./"))

    # 2. Scan tracked test files for explicit audits/... evidence references
    for rel in all_files:
        lower = rel.lower()
        if not (
            "/tests/" in f"/{lower}"
            or lower.endswith((".test.ts", ".test.tsx", ".spec.ts"))
            or Path(lower).name.startswith("test_")
        ):
            continue
        if rel == "ci/test_check_repo_hygiene.py":
            continue
        text = _read_text(root / rel)
        for match in AUDIT_PATH_REF_RE.findall(text):
            allowed.add(match)

    return allowed


def check_plan_archive_and_screenshots(
    root: Path,
    all_files: list[str],
    scoped_files: list[str],
) -> list[str]:
    findings: list[str] = []
    allowed_audits: set[str] | None = None

    for rel in scoped_files:
        lower = rel.lower()
        name = Path(rel).name
        if any(lower.startswith(prefix) for prefix in FORBIDDEN_DIR_PREFIXES):
            findings.append(f"plan-archive-block: forbidden tracked archive/plan path: {rel}")
        if lower.startswith("audits/"):
            if not any(lower.startswith(p) for p in DEFERRED_AUDIT_PREFIXES):
                if allowed_audits is None:
                    allowed_audits = load_whitelisted_audit_paths(root, all_files)
                if rel not in allowed_audits:
                    findings.append(
                        f"audit-unreferenced-file: {rel} is not referenced by any contract or test"
                    )
        if name.lower() in FORBIDDEN_BASENAMES or FORBIDDEN_BASENAME_RE.match(name):
            findings.append(f"plan-archive-block: forbidden tracked plan/report file: {rel}")
        if Path(rel).suffix.lower() in IMAGE_EXTS and not any(
            lower.startswith(p) for p in ALLOWED_IMAGE_PREFIXES
        ):
            findings.append(
                f"pr-screenshot-block: committed image outside frontend assets: {rel}"
            )
        if name == "launch.json" and rel != ".claude/launch.json" and ".claude/" in lower:
            findings.append(f"editor-config-dedup: duplicate .claude/launch.json: {rel}")
    return findings


def check_docs_windows_paths(root: Path, scoped_files: list[str]) -> list[str]:
    findings: list[str] = []
    for rel in scoped_files:
        if not rel.endswith(".md"):
            continue
        if rel in TEST_PINNED_LEGACY_DOCS or any(rel.startswith(p) for p in VENDOR_DOC_PREFIXES):
            continue
        text = _read_text(root / rel)
        for pat in WINDOWS_DEV_PATH_PATTERNS:
            if pat.search(text):
                findings.append(f"no-windows-dev-paths: {rel} matches {pat.pattern}")
                break
    return findings


def check_agents_router(
    root: Path,
    all_files: list[str],
    scoped_files: list[str],
    diff_mode: bool,
) -> list[str]:
    findings: list[str] = []
    file_set = set(all_files)
    scoped_set = set(scoped_files)
    agents_path = root / "AGENTS.md"

    scoped_runbooks = [
        rel for rel in scoped_files if rel.startswith("docs/runbooks/") and rel.endswith(".md")
    ]
    check_agents_body = (not diff_mode) or ("AGENTS.md" in scoped_set)

    if not check_agents_body and not scoped_runbooks:
        return []
    if not agents_path.exists():
        return ["agents-router: missing AGENTS.md"]

    raw_bytes = agents_path.read_bytes()
    text = raw_bytes.decode("utf-8", errors="replace")
    lines = text.splitlines()

    referenced: set[str] = set()
    for target in MD_LINK_RE.findall(text):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        clean = target.lstrip("./")
        referenced.add(clean)
        if check_agents_body and clean not in file_set and not (root / clean).exists():
            findings.append(f"agents-router-dead-link: AGENTS.md links missing path: {clean}")

    for target in BACKTICK_PATH_RE.findall(text):
        referenced.add(target)
        if check_agents_body and target not in file_set and not (root / target).exists():
            findings.append(f"agents-router-dead-link: AGENTS.md references missing path: {target}")

    if check_agents_body:
        if len(lines) > MAX_AGENTS_LINES:
            findings.append(
                f"agents-router-budget: AGENTS.md lines {len(lines)} > {MAX_AGENTS_LINES}"
            )
        if len(raw_bytes) > MAX_AGENTS_BYTES:
            findings.append(
                f"agents-router-budget: AGENTS.md bytes {len(raw_bytes)} > {MAX_AGENTS_BYTES}"
            )
        for pat, rule_id in BANNED_AGENTS_DIRECTIVE_PATTERNS:
            if pat.search(text):
                findings.append(f"{rule_id}: forbidden directive in AGENTS.md")

    # Per Wei Q3: unlinked-doc enforcement applies ONLY to docs/runbooks/*.md.
    for rel in scoped_runbooks:
        if rel not in referenced:
            findings.append(f"agents-router-unlinked-doc: {rel} is not linked from AGENTS.md")

    return findings


def check_d1_migration_contract(
    root: Path,
    all_files: list[str],
    scoped_files: list[str],
) -> list[str]:
    findings: list[str] = []
    scoped_flat = []
    new_monolithic_migs = []

    for rel in scoped_files:
        if rel.startswith("worker/migrations/"):
            name = Path(rel).name
            if name == "schema.production.snapshot.sql":
                findings.append(
                    "d1-migration-contract: schema.production.snapshot.sql must stay in worker/bootstrap/"
                )
            elif not ORDERED_MIGRATION_RE.match(name):
                findings.append(
                    f"d1-migration-contract: non-ordered file in worker/migrations/: {rel}"
                )
            else:
                seq = int(name[:4])
                if seq >= 123:
                    new_monolithic_migs.append(rel)
        elif rel.startswith("worker/domain-migrations/"):
            name = Path(rel).name
            if not ORDERED_MIGRATION_RE.match(name):
                findings.append(
                    f"d1-migration-contract: non-ordered file in worker/domain-migrations/: {rel}"
                )
        elif re.fullmatch(r"worker/migration_[^/]+\.sql", rel):
            scoped_flat.append(rel)

    if scoped_flat:
        total_flat = [f for f in all_files if re.fullmatch(r"worker/migration_[^/]+\.sql", f)]
        if len(total_flat) > FROZEN_FLAT_WORKER_MIGRATION_COUNT:
            findings.append(
                f"d1-migration-contract: flat worker/migration_*.sql grew to {len(total_flat)} "
                f"(frozen at {FROZEN_FLAT_WORKER_MIGRATION_COUNT})"
            )

    # Guard against unregistered tables in new monolithic migrations (>= 0123).
    # Uses exact quoted-identifier matching (fixes M4 substring false negative).
    registry_path = root / "worker/src/lib/dataDomainRegistry.ts"
    if new_monolithic_migs and registry_path.exists():
        reg_text = _read_text(registry_path)
        table_re = re.compile(
            r"CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+[`\"\[\]]?([A-Za-z0-9_]+)",
            re.IGNORECASE,
        )
        for rel in new_monolithic_migs:
            sql_text = _read_text(root / rel)
            for tbl in table_re.findall(sql_text):
                exact_ident = re.compile(
                    rf"""['"`]{re.escape(tbl)}['"`]""",
                    re.IGNORECASE,
                )
                if not exact_ident.search(reg_text):
                    findings.append(
                        f"d1-domain-registry: table '{tbl}' in {rel} is not registered in "
                        "worker/src/lib/dataDomainRegistry.ts"
                    )
    return findings


def _is_wrangler_remote_file_violation(line: str, ext: str) -> bool:
    """Return True if line contains an executable `wrangler ... --remote --file` command.

    Full-line shell comments are ignored; inline comments after the command (e.g.
    `# never mind`) cannot suppress detection. Only prose warnings with a
    prohibition phrase BEFORE `wrangler` are exempted.
    """
    stripped = line.lstrip()
    if ext in {".sh", ".ps1"} and stripped.startswith("#"):
        return False

    # Strip inline shell comment before checking for prohibitions.
    check_line = line.split("#", 1)[0] if ext in {".sh", ".ps1"} else line
    match = WRANGLER_REMOTE_FILE_RE.search(check_line)
    if not match:
        return False

    prefix = check_line[: match.start()]
    if PROHIBITION_BEFORE_WRANGLER_RE.search(prefix):
        return False
    return True


def check_kv_and_deploy_guards(root: Path, scoped_files: list[str]) -> list[str]:
    findings: list[str] = []
    code_exts = {".py", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".sh", ".ps1"}

    for rel in scoped_files:
        if rel.startswith("config/kv/") and rel not in {"config/kv/manifest.json", "config/kv/README.md"}:
            findings.append(f"kv-no-plaintext-values: unexpected file in config/kv/: {rel}")
        if rel == "config/kv/manifest.json":
            try:
                manifest = json.loads(_read_text(root / rel))
                if not isinstance(manifest, dict):
                    findings.append("kv-manifest-schema: config/kv/manifest.json must be a JSON object")
            except json.JSONDecodeError:
                findings.append("kv-manifest-schema: invalid JSON in config/kv/manifest.json")

    for rel in scoped_files:
        ext = Path(rel).suffix.lower()
        if rel in TEST_PINNED_LEGACY_DOCS or any(rel.startswith(p) for p in VENDOR_DOC_PREFIXES):
            continue
        if ext not in code_exts and ext != ".md":
            continue
        text = _read_text(root / rel)

        if ext in code_exts and rel not in {"ci/check_repo_hygiene.py", "ci/test_check_repo_hygiene.py"}:
            if "ml:regime_config" in text:
                findings.append(f"deprecated-kv-key: deprecated ml:regime_config referenced in {rel}")

        if "ALLOW_NON_MAIN_PRODUCTION_DEPLOY" in text and rel not in ALLOWED_NON_MAIN_DEPLOY_REFS:
            findings.append(
                f"deploy-safety-guard: ALLOW_NON_MAIN_PRODUCTION_DEPLOY outside approved wrappers: {rel}"
            )

        if ext in {".md", ".sh", ".ps1"} and rel not in {"ci/check_repo_hygiene.py", "ci/test_check_repo_hygiene.py"}:
            if any(_is_wrangler_remote_file_violation(line, ext) for line in text.splitlines()):
                # Stable ID without line number so unrelated edits never churn CI IDs.
                findings.append(f"wrangler-remote-file-guard: {rel}")

    return findings


def check_modal_adhoc_scripts(
    root: Path,
    scoped_files: list[str],
    diff_mode: bool,
) -> list[str]:
    """Run tools/modal_adhoc_lint.py AST checks on tracked adhoc*.py scripts."""
    findings: list[str] = []
    linter_path = root / "tools/modal_adhoc_lint.py"
    if not linter_path.exists():
        return []

    adhoc_py = [rel for rel in scoped_files if re.search(r"(?:^|/)adhoc[^/]*\.py$", rel)]
    check_linter_ast = (not diff_mode) or ("tools/modal_adhoc_lint.py" in set(scoped_files)) or bool(adhoc_py)
    if check_linter_ast:
        try:
            ast.parse(_read_text(linter_path), filename=str(linter_path))
        except SyntaxError:
            return ["modal-adhoc-lint: syntax error in tools/modal_adhoc_lint.py"]

    if not adhoc_py:
        return findings

    spec = importlib.util.spec_from_file_location("modal_adhoc_lint", linter_path)
    if spec is None or spec.loader is None:
        return ["modal-adhoc-lint: unable to load tools/modal_adhoc_lint.py"]
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    for rel in adhoc_py:
        for rule, _line, _msg in mod.lint_file(root / rel):
            # Stable ID without line number.
            findings.append(f"modal-adhoc-lint: {rel} [{rule}]")
    return findings


def _strip_ts_comments(text: str) -> str:
    """Replace // and /* */ comments with spaces while respecting TS strings, templates, and regex literals."""
    out: list[str] = []
    n = len(text)
    i = 0
    can_regex = True
    # Track nested `{`: True means `${...}` inside a template literal, False means ordinary block/object.
    brace_stack: list[bool] = []

    def _consume_template_body(start_idx: int) -> int:
        nonlocal can_regex
        j = start_idx + 1
        while j < n:
            if text[j] == "\\":
                j += 2
                continue
            if text[j] == "`":
                j += 1
                out.append(text[start_idx:j])
                can_regex = False
                return j
            if text[j] == "$" and j + 1 < n and text[j + 1] == "{":
                j += 2
                out.append(text[start_idx:j])
                brace_stack.append(True)
                can_regex = True
                return j
            j += 1
        out.append(text[start_idx:j])
        return j

    while i < n:
        ch = text[i]
        if ch in " \t\r\n":
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            out.append(" ")
            i += 2
            while i < n and text[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "*":
            out.append(" ")
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                if text[i] == "\n":
                    out.append("\n")
                i += 1
            if i + 1 < n:
                i += 2
            continue
        if ch == "/" and can_regex:
            start = i
            i += 1
            in_class = False
            while i < n and text[i] != "\n":
                c = text[i]
                if c == "\\":
                    i += 2
                    continue
                if c == "[":
                    in_class = True
                elif c == "]":
                    in_class = False
                elif c == "/" and not in_class:
                    i += 1
                    while i < n and text[i].isalpha():
                        i += 1
                    break
                i += 1
            out.append(text[start:i])
            can_regex = False
            continue
        if ch in ('"', "'"):
            start = i
            quote = ch
            i += 1
            while i < n and text[i] != "\n":
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == quote:
                    i += 1
                    break
                i += 1
            out.append(text[start:i])
            can_regex = False
            continue
        if ch == "`":
            i = _consume_template_body(i)
            continue
        if ch == "{":
            brace_stack.append(False)
            out.append(ch)
            can_regex = True
            i += 1
            continue
        if ch == "}":
            if brace_stack and brace_stack.pop():
                i = _consume_template_body(i)
                continue
            out.append(ch)
            can_regex = True
            i += 1
            continue
        if ch.isalpha() or ch in ("_", "$"):
            start = i
            i += 1
            while i < n and (text[i].isalnum() or text[i] in ("_", "$")):
                i += 1
            word = text[start:i]
            out.append(word)
            can_regex = word in TS_REGEX_PREV_KEYWORDS
            continue
        if ch.isdigit():
            start = i
            i += 1
            while i < n and (text[i].isalnum() or text[i] in ("_", ".")):
                i += 1
            out.append(text[start:i])
            can_regex = False
            continue
        out.append(ch)
        can_regex = ch not in (")", "]")
        i += 1

    return "".join(out)


def _is_miniflare_proxy_target(rel: str) -> bool:
    if rel.startswith("worker/src/") and (rel.endswith(".test.ts") or rel.endswith(".testSupport.ts")):
        return True
    if rel.startswith("tools/") and (rel.endswith(".test.ts") or rel.endswith(".testSupport.ts")):
        return True
    return False


def _find_safe_local_bindings_vars(code: str) -> set[str]:
    """Return identifiers exclusively bound to createLocalBindings(...) imported from sqliteTestHarness.testSupport."""
    fn_names: set[str] = set()
    for m in LOCAL_BINDINGS_IMPORT_RE.finditer(code):
        for part in m.group(1).split(","):
            part = part.strip()
            if not part or part.startswith("type "):
                continue
            as_m = re.match(r"^createLocalBindings(?:\s+as\s+([A-Za-z_$][\w$]*))?$", part)
            if as_m:
                fn_names.add(as_m.group(1) or "createLocalBindings")
    if not fn_names:
        return set()

    local_call_re = re.compile(rf"^(?:{'|'.join(re.escape(n) for n in sorted(fn_names))})\s*\(")
    local_vars: set[str] = set()
    tainted_vars: set[str] = set()

    # 1. Declarations (including complex type annotations): const/let/var x[: T] = rhs
    for m in re.finditer(r"\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*(?::[^=\n;]+)?=(?![=>])", code):
        var = m.group(1)
        rhs = code[m.end():].lstrip()
        if local_call_re.match(rhs):
            local_vars.add(var)
        else:
            tainted_vars.add(var)

    # 2. Bare, comma-separated, or compound assignments: x = rhs / x ??= rhs (excluding obj.x = and ==/!=/<=/=>)
    for m in re.finditer(
        r"(?<![.\w$])([A-Za-z_$][\w$]*)\s*(?:(?:\|\||&&|\?\?|[+\-*/%&|^])?=(?![=>]))",
        code,
    ):
        var = m.group(1)
        eq_idx = m.end() - 1
        if eq_idx > 0 and code[eq_idx - 1] in ("!", "<", ">", "="):
            continue
        rhs = code[m.end():].lstrip()
        if local_call_re.match(rhs):
            local_vars.add(var)
        else:
            tainted_vars.add(var)

    # 3. Object / array destructuring bindings (both declarations and destructuring assignments)
    for m in re.finditer(r"(?<!:)\s*\{([^}]*)\}\s*(?::[^=\n;]+)?=(?![=>])", code):
        for item in m.group(1).split(","):
            item = item.strip()
            if not item:
                continue
            item = item.split("=", 1)[0].strip()
            if item.startswith("..."):
                item = item[3:].strip()
            elif ":" in item:
                item = item.rsplit(":", 1)[1].strip()
            if re.match(r"^[A-Za-z_$][\w$]*$", item):
                tainted_vars.add(item)
    for m in re.finditer(r"(?<!:)\s*\[([^\]]*)\]\s*(?::[^=\n;]+)?=(?![=>])", code):
        for item in m.group(1).split(","):
            item = item.split("=", 1)[0].strip().lstrip(".")
            if re.match(r"^[A-Za-z_$][\w$]*$", item):
                tainted_vars.add(item)

    # 4. for (... of/in ...) loop bindings
    for m in re.finditer(r"\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s+(?:of|in)\b", code):
        tainted_vars.add(m.group(1))

    # 5. Function and arrow parameter bindings
    for m in re.finditer(
        r"(?:\bfunction(?:\s+[A-Za-z_$][\w$]*)?\s*|\basync\s+)?\(([^()\n]*)\)\s*(?::[^={\n]+)?(?:\{|=>)",
        code,
    ):
        for item in m.group(1).split(","):
            item = item.split("=", 1)[0].split(":", 1)[0].strip().lstrip(".")
            if re.match(r"^[A-Za-z_$][\w$]*$", item):
                tainted_vars.add(item)
    for m in re.finditer(r"(?<![.\w$])([A-Za-z_$][\w$]*)\s*=>", code):
        tainted_vars.add(m.group(1))

    return local_vars - tainted_vars


def check_miniflare_sync_proxy(root: Path, scoped_files: list[str]) -> list[str]:
    """Forbid Node-side Miniflare synchronous proxy calls in worker/tools tests (board#67, Card #835)."""
    findings: list[str] = []
    guidance = (
        "use createLocalBindings (node:sqlite, no real D1 meta) "
        "or createWorkerdBindings (dispatchFetch, real D1 meta/EXPLAIN)"
    )

    for rel in scoped_files:
        if not _is_miniflare_proxy_target(rel) or rel in ALLOWED_MINIFLARE_PROXY_FILES:
            continue
        code = _strip_ts_comments(_read_text(root / rel))
        hit_actions: list[str] = []

        if MINIFLARE_PLATFORM_PROXY_RE.search(code):
            hit_actions.append("calls getPlatformProxy(")

        if rel not in ALLOWED_NEW_MINIFLARE_FILES:
            if MINIFLARE_NEW_CTOR_RE.search(code):
                hit_actions.append("calls new Miniflare(")
            elif MINIFLARE_VALUE_IMPORT_RE.search(code):
                hit_actions.append("imports miniflare")

        safe_local_vars = _find_safe_local_bindings_vars(code)

        for m in MINIFLARE_PROXY_ACCESS_RE.finditer(code):
            prefix = code[:m.start()].rstrip()
            id_m = re.search(r"([A-Za-z_$][\w$]*)$", prefix)
            is_safe = False
            if id_m:
                before_id = prefix[:id_m.start()].rstrip()
                if not before_id.endswith(".") and id_m.group(1) in safe_local_vars:
                    is_safe = True
            if not is_safe:
                hit_actions.append(f"calls .{m.group(1)}(")

        for m in MINIFLARE_PROXY_BRACKET_RE.finditer(code):
            hit_actions.append(f"calls .{m.group(1)}(")

        for m in MINIFLARE_PROXY_DESTRUCTURE_RE.finditer(code):
            hit_actions.append(f"calls .{m.group(1)}(")

        for action in sorted(set(hit_actions)):
            findings.append(f"miniflare-sync-proxy: {rel} {action}; {guidance}")

    return findings


def check_no_github_approval_automation(root: Path, scoped_files: list[str]) -> list[str]:
    """Forbid programmatic GitHub approval API/CLI calls in ci/, tools/, scripts/, .github/ (board#192 §5.2)."""
    findings: list[str] = []
    for rel in scoped_files:
        if not any(rel.startswith(prefix) for prefix in APPROVAL_GUARD_PREFIXES):
            continue
        if rel in ALLOWED_APPROVAL_GUARD_FILES:
            continue
        path = root / rel
        if not path.is_file():
            continue
        text = _read_text(path)
        for pattern, label in GITHUB_APPROVAL_API_PATTERNS:
            if pattern.search(text):
                findings.append(
                    f"github-approval-api-forbidden: {rel} references {label}; approvals must remain human-only"
                )
    return findings


def check_allocator_equivalence_proof_contract(
    root: Path,
    scoped_files: list[str],
    *,
    diff_mode: bool = False,
) -> list[str]:
    """Verify co-committed allocator equivalence certificate + proof report parity (board#1038)."""
    cert_rel = "ml-controller/services/allocator_source_equivalence.json"
    proof_rel = "ml-controller/services/allocator_source_equivalence_proof.json"
    cert_path = root / cert_rel
    proof_path = root / proof_rel

    touched = cert_rel in scoped_files or proof_rel in scoped_files
    if diff_mode and not touched:
        return []
    if not diff_mode and not proof_path.is_file():
        return []

    if not cert_path.is_file():
        return [f"allocator-equivalence-proof-invalid: {cert_rel} missing"]
    if not proof_path.is_file():
        return [f"allocator-equivalence-proof-invalid: {proof_rel} missing alongside modified certificate"]

    try:
        cert = json.loads(cert_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return [f"allocator-equivalence-proof-invalid: {cert_rel} invalid json"]
    if not isinstance(cert, dict):
        return [f"allocator-equivalence-proof-invalid: {cert_rel} not object"]

    ci_dir = str((Path(__file__).resolve().parent))
    if ci_dir not in sys.path:
        sys.path.insert(0, ci_dir)
    import repin_static

    git_repo = root if (root / ".git").exists() else None
    ok, reason = repin_static.verify_allocator_equivalence_proof(
        cert,
        proof_path.read_bytes(),
        repo=git_repo,
        rev="HEAD" if git_repo is not None else None,
    )
    if not ok:
        return [f"allocator-equivalence-proof-invalid: {reason}"]
    return []


def run_checks_with_stats(root: Path, base_ref: str | None = None) -> tuple[list[str], int]:
    all_files = list_repo_files(root)
    diff_mode = base_ref is not None
    scoped_files = list_changed_files(root, base_ref) if diff_mode else all_files

    findings: list[str] = []
    findings.extend(check_plan_archive_and_screenshots(root, all_files, scoped_files))
    findings.extend(check_docs_windows_paths(root, scoped_files))
    findings.extend(check_agents_router(root, all_files, scoped_files, diff_mode=diff_mode))
    findings.extend(check_d1_migration_contract(root, all_files, scoped_files))
    findings.extend(check_kv_and_deploy_guards(root, scoped_files))
    findings.extend(check_modal_adhoc_scripts(root, scoped_files, diff_mode=diff_mode))
    findings.extend(check_miniflare_sync_proxy(root, scoped_files))
    findings.extend(check_no_github_approval_automation(root, scoped_files))
    findings.extend(check_allocator_equivalence_proof_contract(root, scoped_files, diff_mode=diff_mode))
    return sorted(set(findings)), len(scoped_files)


def run_all_checks(root: Path, base_ref: str | None = None) -> list[str]:
    findings, _ = run_checks_with_stats(root, base_ref=base_ref)
    return findings


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="StockVision deterministic repo hygiene linter")
    parser.add_argument("root", nargs="?", default=None, help="Repository root directory")
    parser.add_argument(
        "--base-ref",
        default=None,
        help="Git base commit/ref; check only files added/modified since merge-base(base_ref, HEAD)",
    )
    args = parser.parse_args(argv[1:])
    root = Path(args.root).resolve() if args.root else Path(__file__).resolve().parent.parent

    findings, file_count = run_checks_with_stats(root, base_ref=args.base_ref)
    if args.base_ref is not None:
        meta = f"mode=diff base_ref={args.base_ref} files={file_count}"
    else:
        meta = f"mode=full files={file_count}"

    if findings:
        for item in findings:
            print(item)
        print(f"repo hygiene check failed: {len(findings)} finding(s) ({meta})", file=sys.stderr)
        return 1
    print(f"repo hygiene check passed ({meta}; root={root})", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
