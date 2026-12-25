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


# ── P9 Windows test portability guard (Card #960; prevents #653/#712/#833/#960 regressions) ──

TS_POSIX_MODE_RE = re.compile(
    r"(?:\b(?:statSync|lstatSync|fstatSync|stat|lstat|fstat)\s*\([^)\n]*\)\s*\.mode\b|\.mode\s*&\s*0o[0-7]{3,4}\b)"
)
TS_WIN32_GUARD_RE = re.compile(r"\bwin32\b")
TS_WIN32_EARLY_EXIT_RE = re.compile(
    r"\bif\s*\([^)\n]*['\"]win32['\"][^)\n]*\)\s*(?:\{\s*)?(?:return\b|continue\b|[A-Za-z_$][\w$]*\.skip\s*\()"
)
TS_ENV_PATH_KEY_RE = re.compile(r"\b(?:PYTHONPATH|NODE_PATH|PATH)\s*[:=]")
TS_JOIN_COLON_RE = re.compile(r"\.join\s*\(\s*['\"]:['\"]\s*\)")
TS_COLON_CONCAT_RE = re.compile(r"\+\s*['\"]:['\"]\s*\+")
TS_TEMPLATE_COLON_RE = re.compile(r"\}\s*:\s*\$\{")
TS_IMPORT_META_PATHNAME_RE = re.compile(
    r"\bnew\s+URL\s*\([^)\n]*\bimport\.meta\.url\b[^)\n]*\)\s*\.pathname\b"
)
TS_DIRECT_OS_PATH_SLASH_RE = re.compile(
    r"\b(?:path\.(?:relative|join|resolve)|os\.tmpdir|fs\.mkdtempSync)\s*\([^)\n]*\)\s*"
    r"(?:\.(?:split|includes|startsWith|endsWith)\s*\(\s*['\"][^'\"]*/[^'\"]*['\"]\s*\)"
    r"|\s*(?:===|!==|==|!=)\s*['\"][^'\"]*/[^'\"]*['\"])"
)
TS_ASSERT_OS_PATH_SLASH_RE = re.compile(
    r"\bassert(?:\.(?:equal|strictEqual|deepEqual|deepStrictEqual|match))?\s*\(\s*"
    r"path\.(?:relative|join|resolve)\s*\([^)\n]*\)\s*,\s*['\"][^'\"]*/[^'\"]*['\"]"
)
TS_POSIX_NORMALIZE_RE = re.compile(r"(?:\.replace(?:All)?\s*\(|\.split\s*\(\s*path\.sep\s*\))")


def _is_p9_windows_ts_target(rel: str) -> bool:
    if rel.startswith("worker/src/") and (rel.endswith(".test.ts") or rel.endswith(".testSupport.ts")):
        return True
    if rel.startswith("tools/") and (rel.endswith(".test.ts") or rel.endswith(".testSupport.ts")):
        return True
    if rel.startswith("frontend/src/") and (rel.endswith(".test.ts") or rel.endswith(".test.tsx")):
        return True
    return False


def _is_p9_windows_py_target(rel: str) -> bool:
    return rel.startswith("ml-controller/tests/test_") and rel.endswith(".py")


def _mask_ts_string_braces(code: str) -> str:
    """Replace `{` and `}` inside quoted string literals with spaces so brace walking stays exact."""
    out = list(code)
    n = len(code)
    i = 0
    while i < n:
        ch = code[i]
        if ch in ("'", '"'):
            quote = ch
            i += 1
            while i < n and code[i] != "\n":
                if code[i] == "\\":
                    i += 2
                    continue
                if code[i] == quote:
                    i += 1
                    break
                if code[i] in ("{", "}"):
                    out[i] = " "
                i += 1
            continue
        i += 1
    return "".join(out)


def _strip_nested_braces(segment: str) -> str:
    """Keep only top-level (depth 0) text in `segment`, masking inner `{...}` bodies."""
    out: list[str] = []
    depth = 0
    for ch in segment:
        if ch == "{":
            depth += 1
            out.append(" ")
        elif ch == "}":
            if depth > 0:
                depth -= 1
            out.append(" ")
        elif depth == 0:
            out.append(ch)
        else:
            out.append(" ")
    return "".join(out)


def _ts_is_windows_guarded(code: str, pos: int, masked: str | None = None) -> bool:
    """Return True if `pos` in comment-stripped TS code is guarded by a `win32` platform check."""
    src = masked if masked is not None else _mask_ts_string_braces(code)
    # Inline ternary / logical guard on the same line before pos
    line_start = src.rfind("\n", 0, pos) + 1
    same_line_prefix = src[line_start:pos]
    if TS_WIN32_GUARD_RE.search(same_line_prefix) and ("&&" in same_line_prefix or "?" in same_line_prefix):
        return True

    # Walk backwards tracking brace depth to inspect enclosing block headers and same-level early returns.
    depth = 0
    i = pos - 1
    while i >= 0:
        ch = src[i]
        if ch == "}":
            depth += 1
        elif ch == "{":
            if depth == 0:
                header_start = max(0, i - 240)
                header = src[header_start:i]
                for sep in (";", "}", "{"):
                    sep_idx = header.rfind(sep)
                    if sep_idx != -1:
                        header = header[sep_idx + 1:]
                if TS_WIN32_GUARD_RE.search(header):
                    return True
                # Only match early-return/skip guards at THIS block's top level (not inside nested helpers).
                top_level_prefix = _strip_nested_braces(src[i + 1:pos])
                if TS_WIN32_EARLY_EXIT_RE.search(top_level_prefix):
                    return True
            else:
                depth -= 1
        i -= 1
    return False


def _extract_ts_rhs(code: str, start: int) -> str:
    """Extract a TS property/assignment RHS expression starting at `start` up to its delimiter."""
    n = len(code)
    i = start
    paren = bracket = brace = 0
    while i < n:
        ch = code[i]
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if code[i] == "\\":
                    i += 2
                    continue
                if code[i] == quote:
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            paren += 1
        elif ch == ")":
            if paren == 0:
                break
            paren -= 1
        elif ch == "[":
            bracket += 1
        elif ch == "]":
            if bracket == 0:
                break
            bracket -= 1
        elif ch == "{":
            brace += 1
        elif ch == "}":
            if brace == 0:
                break
            brace -= 1
        elif paren == 0 and bracket == 0 and brace == 0 and ch in (",", ";"):
            break
        i += 1
    return code[start:i]


def _py_expr_has_win_guard(node: ast.AST) -> bool:
    """Return True if a Python AST expression checks Windows platform (sys.platform / os.name / win32 / nt)."""
    for sub in ast.walk(node):
        if isinstance(sub, ast.Constant) and isinstance(sub.value, str) and sub.value in ("win32", "nt", "Windows"):
            return True
        if isinstance(sub, ast.Attribute) and sub.attr == "platform":
            if isinstance(sub.value, ast.Name) and sub.value.id == "sys":
                return True
        if isinstance(sub, ast.Attribute) and sub.attr == "name":
            if isinstance(sub.value, ast.Name) and sub.value.id == "os":
                return True
    return False


def _py_stmt_is_win_early_exit(stmt: ast.stmt) -> bool:
    if not isinstance(stmt, ast.If) or not _py_expr_has_win_guard(stmt.test):
        return False
    for sub in stmt.body:
        if isinstance(sub, (ast.Return, ast.Continue)):
            return True
        if isinstance(sub, ast.Expr) and isinstance(sub.value, ast.Call):
            func = sub.value.func
            if isinstance(func, ast.Attribute) and func.attr == "skip":
                return True
    return False


def _py_has_module_win_skip(tree: ast.Module) -> bool:
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            for tgt in stmt.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "pytestmark" and _py_expr_has_win_guard(stmt.value):
                    return True
    return False


def _py_node_has_posix_mode_check(node: ast.AST) -> bool:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Attribute) and sub.attr in ("st_mode", "S_IMODE"):
            return True
        if isinstance(sub, ast.Name) and sub.id == "S_IMODE":
            return True
    return False


def _py_expr_uses_hardcoded_colon_pathsep(node: ast.AST) -> bool:
    """Return True if a Python PYTHONPATH/PATH value joins paths with literal ':' instead of os.pathsep."""
    if isinstance(node, ast.JoinedStr):
        has_expr = any(isinstance(v, ast.FormattedValue) for v in node.values)
        if not has_expr:
            return False
        for idx, part in enumerate(node.values):
            if isinstance(part, ast.Constant) and isinstance(part.value, str) and ":" in part.value:
                # Ignore URL schemes like http:// or https://
                if "://" in part.value:
                    continue
                if idx > 0 and idx < len(node.values) - 1:
                    return True
                if idx > 0 and part.value.startswith(":"):
                    return True
                if idx < len(node.values) - 1 and part.value.endswith(":"):
                    return True
                if part.value.strip() == ":":
                    return True
        return False
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "join":
        if isinstance(node.func.value, ast.Constant) and node.func.value.value == ":":
            return True
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        for side in (node.left, node.right):
            if isinstance(side, ast.Constant) and side.value == ":":
                return True
            if _py_expr_uses_hardcoded_colon_pathsep(side):
                return True
    if isinstance(node, ast.IfExp):
        return (
            _py_expr_uses_hardcoded_colon_pathsep(node.body)
            or _py_expr_uses_hardcoded_colon_pathsep(node.orelse)
        )
    return False


def _scan_py_windows_portability(rel: str, text: str) -> list[str]:
    try:
        tree = ast.parse(text, filename=rel)
    except SyntaxError:
        return []

    if _py_has_module_win_skip(tree):
        return []

    hit_tags: set[str] = set()

    def _visit_body(stmts: list[ast.stmt], guarded: bool) -> None:
        local_guarded = guarded
        for stmt in stmts:
            if _py_stmt_is_win_early_exit(stmt):
                local_guarded = True
                continue
            _visit_stmt(stmt, local_guarded)

    def _visit_expr_for_env_colon(expr: ast.AST, guarded: bool) -> None:
        if guarded:
            return
        for sub in ast.walk(expr):
            if isinstance(sub, ast.Dict):
                for k, v in zip(sub.keys, sub.values):
                    if isinstance(k, ast.Constant) and k.value in ("PYTHONPATH", "PATH") and v is not None:
                        if _py_expr_uses_hardcoded_colon_pathsep(v):
                            hit_tags.add("hardcoded ':' delimiter in PYTHONPATH/PATH; use os.pathsep")

    def _visit_stmt(stmt: ast.stmt, guarded: bool) -> None:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            fn_guarded = guarded or any(_py_expr_has_win_guard(dec) for dec in stmt.decorator_list)
            _visit_body(stmt.body, fn_guarded)
            return
        if isinstance(stmt, ast.ClassDef):
            cls_guarded = guarded or any(_py_expr_has_win_guard(dec) for dec in stmt.decorator_list)
            _visit_body(stmt.body, cls_guarded)
            return
        if isinstance(stmt, ast.If):
            branch_guarded = guarded or _py_expr_has_win_guard(stmt.test)
            _visit_body(stmt.body, branch_guarded)
            _visit_body(stmt.orelse, branch_guarded)
            return
        if isinstance(stmt, ast.Assert):
            if not guarded and _py_node_has_posix_mode_check(stmt):
                hit_tags.add("unguarded POSIX st_mode/S_IMODE assertion; guard with sys.platform != 'win32'")
            return
        if isinstance(stmt, ast.Assign):
            if not guarded:
                for tgt in stmt.targets:
                    if (
                        isinstance(tgt, ast.Subscript)
                        and isinstance(tgt.slice, ast.Constant)
                        and tgt.slice.value in ("PYTHONPATH", "PATH")
                        and _py_expr_uses_hardcoded_colon_pathsep(stmt.value)
                    ):
                        hit_tags.add("hardcoded ':' delimiter in PYTHONPATH/PATH; use os.pathsep")
            _visit_expr_for_env_colon(stmt.value, guarded)
            return
        for field in ("body", "orelse", "finalbody"):
            sub_body = getattr(stmt, field, None)
            if isinstance(sub_body, list):
                _visit_body(sub_body, guarded)
        if isinstance(stmt, ast.Try):
            for handler in stmt.handlers:
                _visit_body(handler.body, guarded)
        for child in ast.iter_child_nodes(stmt):
            if isinstance(child, ast.expr):
                _visit_expr_for_env_colon(child, guarded)

    _visit_body(tree.body, False)
    return [f"p9-win-portability: {rel} {tag}" for tag in sorted(hit_tags)]


def check_p9_windows_test_portability(root: Path, scoped_files: list[str]) -> list[str]:
    """Catch Windows-breaking POSIX assumptions in P9-scoped TS/Python tests before merge (Card #960)."""
    findings: list[str] = []

    for rel in scoped_files:
        if _is_p9_windows_ts_target(rel):
            code = _strip_ts_comments(_read_text(root / rel))
            masked = _mask_ts_string_braces(code)
            hit_tags: set[str] = set()

            for m in TS_POSIX_MODE_RE.finditer(code):
                if not _ts_is_windows_guarded(code, m.start(), masked):
                    hit_tags.add("unguarded POSIX file mode check; guard with process.platform !== 'win32'")
                    break

            for m in TS_ENV_PATH_KEY_RE.finditer(code):
                if _ts_is_windows_guarded(code, m.start(), masked):
                    continue
                rhs = _extract_ts_rhs(code, m.end())
                if "path.delimiter" in rhs:
                    continue
                if (
                    TS_JOIN_COLON_RE.search(rhs)
                    or TS_COLON_CONCAT_RE.search(rhs)
                    or (TS_TEMPLATE_COLON_RE.search(rhs) and "://" not in rhs)
                ):
                    hit_tags.add("hardcoded ':' delimiter in PYTHONPATH/PATH; use path.delimiter")
                    break

            for m in TS_IMPORT_META_PATHNAME_RE.finditer(code):
                if not _ts_is_windows_guarded(code, m.start(), masked):
                    hit_tags.add("uses new URL(..., import.meta.url).pathname; use fileURLToPath(...)")
                    break

            for pat in (TS_DIRECT_OS_PATH_SLASH_RE, TS_ASSERT_OS_PATH_SLASH_RE):
                for m in pat.finditer(code):
                    if _ts_is_windows_guarded(code, m.start(), masked):
                        continue
                    line_start = code.rfind("\n", 0, m.start()) + 1
                    line_end = code.find("\n", m.end())
                    line = code[line_start : len(code) if line_end == -1 else line_end]
                    if not TS_POSIX_NORMALIZE_RE.search(line):
                        hit_tags.add("hardcoded '/' separator on OS path; normalize with .replace(/\\\\/g, '/') or path.sep")
                        break

            for tag in sorted(hit_tags):
                findings.append(f"p9-win-portability: {rel} {tag}")
        elif _is_p9_windows_py_target(rel):
            findings.extend(_scan_py_windows_portability(rel, _read_text(root / rel)))

    return findings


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
    findings.extend(check_p9_windows_test_portability(root, scoped_files))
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
