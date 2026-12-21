"""CI isolation guardrails for HMM v4 shadow dual-run (board#733 S7).

Enforces three hard invariants:
1. Allowlist grep: `market_regime_shadow_v4`, `regime_shadow`, and `SHADOW_CONTRACTS`
   may appear ONLY in allowlisted S1-S7 files (and `worker/src/` MUST have 0 matches).
2. Forbidden imports: v2 serving files must NEVER import `regime_v4`, `hmm_v4_inputs`,
   `regime_shadow`, or `hmm_shadow_maintenance`.
3. Snapshot lock: v2 serving constants (`CONTRACT_HASH`, `HMM_MAX_AGE_MS`,
   `MAX_MODEL_AGE`, and 7/9 day maintenance defaults) remain untouched.
"""
from __future__ import annotations

import ast
import hashlib
from pathlib import Path
import re
import subprocess

REPO_ROOT = Path(__file__).resolve().parents[2]

SHADOW_MARKERS = (
    "market_regime_shadow_v4",
    "regime_shadow",
    "SHADOW_CONTRACTS",
)

# Strictly allowlisted source/test/config files permitted to reference shadow markers.
ALLOWED_MARKER_FILES = frozenset({
    # S1: shared contract (byte-identical copies)
    "ml-controller/services/hmm_input_contract.py",
    "ml-service/app/hmm_input_contract.py",
    # S2-S5: shadow implementation + E0 seed script
    "ml-controller/services/hmm_v4_inputs.py",
    "ml-service/app/regime_v4.py",
    "ml-service/app/hmm_shadow_maintenance.py",
    "ml-service/app/main.py",
    "ml-service/modal_app.py",
    "ml-service/scripts/generate_hmm_v4_shadow_seed.py",
    "ml-controller/routers/regime_shadow.py",
    "ml-controller/main.py",
    # S6: scheduler manifest
    "infra/gcp-scheduler-jobs.json",
    # S7 & shadow unit tests + deserialization allowlist contract
    "ml-controller/tests/test_colab_no_pickle_contract.py",
    "ml-controller/tests/test_hmm_shadow_isolation.py",
    "ml-controller/tests/test_hmm_v4_inputs.py",
    "ml-controller/tests/test_regime_shadow_router.py",
    "ml-service/tests/test_hmm_v4_shadow.py",
})

SKIP_DIRS = frozenset({
    ".git",
    "node_modules",
    "dist",
    "build",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    "output",
    "docs",
})

CODE_SUFFIXES = frozenset({".py", ".ts", ".tsx", ".js", ".mjs", ".cjs", ".json", ".sql", ".ps1", ".sh"})

FORBIDDEN_SERVING_IMPORTS = frozenset({
    "regime_v4",
    "hmm_v4_inputs",
    "regime_shadow",
    "hmm_shadow_maintenance",
})


def _iter_repo_code_files() -> list[Path]:
    """Enumerate git-tracked code files only (never untracked build artifacts like worker-dist/)."""
    raw = subprocess.check_output(["git", "ls-files", "-z"], cwd=REPO_ROOT)
    out: list[Path] = []
    for entry in raw.decode("utf-8", errors="ignore").split("\0"):
        if not entry:
            continue
        path = REPO_ROOT / entry
        if any(part in SKIP_DIRS for part in path.relative_to(REPO_ROOT).parts):
            continue
        if path.is_file() and path.suffix in CODE_SUFFIXES:
            out.append(path)
    return sorted(out)


def _serving_files_to_guard() -> list[Path]:
    explicit = [
        REPO_ROOT / "ml-controller/routers/regime.py",
        REPO_ROOT / "ml-controller/services/hmm_market_inputs.py",
        REPO_ROOT / "ml-service/app/regime.py",
        REPO_ROOT / "ml-service/app/regime_inference.py",
        REPO_ROOT / "ml-controller/graphs/daily_pipeline_v2.py",
        REPO_ROOT / "ml-controller/services/recommendation_service.py",
        REPO_ROOT / "ml-controller/services/dataset_snapshot_exporter.py",
    ]
    globs = [
        *(REPO_ROOT / "ml-controller/services").glob("alpha_framework*.py"),
        *(REPO_ROOT / "ml-controller/services").glob("adaptive*.py"),
        *(REPO_ROOT / "ml-service/app").glob("adaptive*.py"),
    ]
    seen: dict[str, Path] = {}
    for p in [*explicit, *globs]:
        if p.exists():
            seen[p.relative_to(REPO_ROOT).as_posix()] = p
    return [seen[k] for k in sorted(seen)]


def test_shadow_markers_strictly_restricted_to_allowlist_and_zero_in_worker_src():
    # Pre-existing v2 paper logging event (`event: 'regime_shadow'`) in paperMarketData.ts
    # predates board#733 and is unrelated to HMM v4 shadow. Strip only that exact log line.
    preexisting_log_line = "event: 'regime_shadow',"

    violations: list[str] = []
    worker_src_hits: list[str] = []

    for path in _iter_repo_code_files():
        rel = path.relative_to(REPO_ROOT).as_posix()
        text = path.read_text(encoding="utf-8", errors="ignore")
        if rel == "worker/src/lib/paperMarketData.ts":
            text = "\n".join(
                line for line in text.splitlines() if preexisting_log_line not in line
            )
        hits = [m for m in SHADOW_MARKERS if m in text]
        if not hits:
            continue
        if rel.startswith("worker/src/"):
            worker_src_hits.append(f"{rel}: {hits}")
        if rel not in ALLOWED_MARKER_FILES:
            violations.append(f"{rel}: {hits}")

    assert worker_src_hits == [], f"worker/src/ MUST have 0 shadow marker hits, found: {worker_src_hits}"
    assert violations == [], f"Shadow markers found outside S1-S7 allowlist: {violations}"


def test_v2_serving_files_never_import_shadow_modules():
    guarded = _serving_files_to_guard()
    assert len(guarded) >= 7, "Expected v2 serving files to be present"

    violations: list[str] = []
    for path in guarded:
        rel = path.relative_to(REPO_ROOT).as_posix()
        src = path.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    parts = set(alias.name.split("."))
                    hit = parts & FORBIDDEN_SERVING_IMPORTS
                    if hit:
                        violations.append(f"{rel}:{node.lineno} import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                mod_parts = set((node.module or "").split("."))
                name_parts = {alias.name for alias in node.names}
                hit = (mod_parts | name_parts) & FORBIDDEN_SERVING_IMPORTS
                if hit:
                    violations.append(f"{rel}:{node.lineno} from {node.module} import {[a.name for a in node.names]}")

    assert violations == [], f"Forbidden shadow imports found in v2 serving files: {violations}"


def test_v2_serving_constants_and_lifecycle_limits_unchanged():
    # 1. Both hmm_input_contract.py copies byte-identical & v2 hash locked
    ctl_contract = REPO_ROOT / "ml-controller/services/hmm_input_contract.py"
    svc_contract = REPO_ROOT / "ml-service/app/hmm_input_contract.py"
    assert ctl_contract.read_bytes() == svc_contract.read_bytes()
    assert hashlib.md5(ctl_contract.read_bytes()).hexdigest() == hashlib.md5(svc_contract.read_bytes()).hexdigest()

    from services import hmm_input_contract as c

    assert c.VERSION == "hmm-taiex-fraction-v2"
    assert c.CONTRACT_HASH == "8b6542b50ea5c57c768e76bd517712e42579141cc1533169f2046cffce1a5e5f"

    # 2. Worker HMM_MAX_AGE_MS = 9 * 86400_000 unchanged
    worker_lifecycle = (REPO_ROOT / "worker/src/lib/hmmLifecycle.ts").read_text(encoding="utf-8")
    assert "export const HMM_MAX_AGE_MS = 9 * 86400_000" in worker_lifecycle

    # 3. ml-service MAX_MODEL_AGE = 9 days / REFRESH_AFTER = 7 days unchanged
    py_lifecycle = (REPO_ROOT / "ml-service/app/hmm_lifecycle.py").read_text(encoding="utf-8")
    assert "MAX_MODEL_AGE = timedelta(days=9)" in py_lifecycle
    assert "REFRESH_AFTER = timedelta(days=7)" in py_lifecycle

    # 4. Controller policy_enabled 7/9 defaults unchanged
    dispatch_src = (REPO_ROOT / "ml-controller/services/hmm_maintenance_dispatch.py").read_text(encoding="utf-8")
    assert "policy.get('refresh_after_days') == 7" in dispatch_src
    assert "policy.get('max_age_days') == 9" in dispatch_src

    # 5. ml-service require_policy 7/9 defaults unchanged
    maint_src = (REPO_ROOT / "ml-service/app/hmm_maintenance.py").read_text(encoding="utf-8")
    assert re.search(r"policy\.get\('refresh_after_days'\)\s*!=\s*7", maint_src)
    assert re.search(r"policy\.get\('max_age_days'\)\s*!=\s*9", maint_src)
