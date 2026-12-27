"""Card #1019 #5 CI Red-Gate Ratchet for Controller FastAPI apps & Cloud Run Jobs.

Fails RED if:
1. Any FastAPI application in `ml-controller/` is missing `WriteFreezeMiddleware`.
2. Any non-allowlisted mutating FastAPI route bypasses the write-freeze middleware.
3. The hardcoded allowlist contains unauthorized categories or missing reasons.
4. Any Cloud Run job in `tools/application_job_inventory.py` or `ml-controller/*_job_main.py`
   is missing `guard_cloud_run_job_write_freeze` / `async_guard_cloud_run_job_write_freeze`.
"""
from __future__ import annotations

import ast
from pathlib import Path
from typing import Mapping, Sequence

import execution_gateway_app
import main as controller_main
from services import write_freeze
from tools.application_job_inventory import APPLICATION_JOBS

CONTROLLER_ROOT = Path(__file__).resolve().parents[1]

# Canonical mapping from tools/application_job_inventory.py APPLICATION_JOBS to repo entrypoints.
JOB_ENTRYPOINT_MAP: dict[str, str] = {
    "pipeline-v2": "pipeline_job_main.py",
    "active8-oof-materialize": "oof_materialize_job_main.py",
    "l4-distribution-refresh": "scripts/l4_distribution_refresh_job.py",
    "verify-v2": "verify_job_main.py",
    "dataset-snapshot-export": "dataset_snapshot_job_main.py",
    "optuna-research-sweep": "optuna_job_main.py",
    "weekly-backtest-research": "optuna_job_main.py",
    "screener-v2": "screener_job_main.py",
    "s12-structure-batch": "s12_structure_job_main.py",
    "strategy-mining-research": "strategy_mining_job_main.py",
}


def _file_instantiates_fastapi(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = node.func
            if isinstance(fn, ast.Name) and fn.id == "FastAPI":
                return True
            if isinstance(fn, ast.Attribute) and fn.attr == "FastAPI":
                return True
    return False


def _file_adds_write_freeze_middleware(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "add_middleware":
            for arg in node.args:
                if isinstance(arg, ast.Name) and arg.id == "WriteFreezeMiddleware":
                    return True
                if isinstance(arg, ast.Attribute) and arg.attr == "WriteFreezeMiddleware":
                    return True
    return False


def _file_calls_job_write_freeze_guard(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = node.func
            name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
            if name in {"guard_cloud_run_job_write_freeze", "async_guard_cloud_run_job_write_freeze"}:
                return True
    return False


def audit_controller_write_freeze_coverage(
    *,
    fastapi_files: Sequence[Path],
    job_files: Sequence[Path],
    application_jobs: Mapping[str, str],
    job_entrypoint_map: Mapping[str, str],
    controller_root: Path,
    allowlist: Sequence[Mapping[str, str]],
    live_apps: Sequence[tuple[str, object]],
) -> list[str]:
    violations: list[str] = []

    # 1. Hardcoded allowlist validation.
    for entry in allowlist:
        cat = str(entry.get("category") or "")
        reason = str(entry.get("reason") or "").strip()
        method = str(entry.get("method") or "").upper()
        path = str(entry.get("path") or "")
        if cat not in write_freeze.ALLOWED_ALLOWLIST_CATEGORIES:
            violations.append(f"invalid_allowlist_category:{method} {path}:{cat}")
        if len(reason) < 8:
            violations.append(f"missing_allowlist_reason:{method} {path}")
        if method not in write_freeze.CONTROLLER_WRITE_FREEZE_ALLOWLIST_METHODS and cat != "unfreeze":
            violations.append(f"unauthorized_mutating_allowlist:{method} {path}:{cat}")

    # 2. Static AST check on every FastAPI app file.
    for py_path in fastapi_files:
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        if _file_instantiates_fastapi(tree) and not _file_adds_write_freeze_middleware(tree):
            violations.append(f"unguarded_fastapi_app:{py_path.name}")

    # 3. Live middleware inspection on mounted FastAPI apps.
    for app_name, app_obj in live_apps:
        middlewares = getattr(app_obj, "user_middleware", [])
        has_gate = any(getattr(m, "cls", None) is write_freeze.WriteFreezeMiddleware for m in middlewares)
        if not has_gate:
            violations.append(f"missing_live_write_freeze_middleware:{app_name}")

        # Verify no mutating route is accidentally allowlisted unless explicitly approved.
        for route in getattr(app_obj, "routes", []):
            methods = getattr(route, "methods", None) or set()
            path = getattr(route, "path", "")
            for method in methods:
                upper = str(method).upper()
                if upper in write_freeze.CONTROLLER_WRITE_FREEZE_ALLOWLIST_METHODS:
                    continue
                if write_freeze.is_write_freeze_allowlisted(upper, path):
                    violations.append(f"unexpected_allowlisted_mutating_route:{app_name}:{upper} {path}")

    # 4. Every job in APPLICATION_JOBS must map to an existing guarded entrypoint.
    for job_name in sorted(application_jobs):
        rel = job_entrypoint_map.get(job_name)
        if not rel:
            violations.append(f"unmapped_application_job:{job_name}")
            continue
        target = controller_root / rel
        if not target.is_file():
            violations.append(f"missing_application_job_entrypoint:{job_name}:{rel}")
            continue
        tree = ast.parse(target.read_text(encoding="utf-8"), filename=str(target))
        if not _file_calls_job_write_freeze_guard(tree):
            violations.append(f"unguarded_application_job:{job_name}:{rel}")

    # 5. Every *_job_main.py file in ml-controller/ must call the write-freeze guard.
    for job_file in job_files:
        tree = ast.parse(job_file.read_text(encoding="utf-8"), filename=str(job_file))
        if not _file_calls_job_write_freeze_guard(tree):
            violations.append(f"unguarded_job_main_file:{job_file.name}")

    return violations


def test_ci_ratchet_all_controller_apps_and_cloud_run_jobs_are_guarded():
    fastapi_candidates = sorted(
        p for p in CONTROLLER_ROOT.glob("*.py") if p.is_file()
    ) + sorted(
        p for p in (CONTROLLER_ROOT / "routers").glob("*.py") if p.is_file()
    )
    job_main_files = sorted(CONTROLLER_ROOT.glob("*_job_main.py"))
    assert len(job_main_files) >= 8

    violations = audit_controller_write_freeze_coverage(
        fastapi_files=fastapi_candidates,
        job_files=job_main_files,
        application_jobs=APPLICATION_JOBS,
        job_entrypoint_map=JOB_ENTRYPOINT_MAP,
        controller_root=CONTROLLER_ROOT,
        allowlist=write_freeze.CONTROLLER_WRITE_FREEZE_ALLOWLIST,
        live_apps=(
            ("ml-controller", controller_main.app),
            ("execution-gateway", execution_gateway_app.app),
        ),
    )
    assert violations == [], "Controller write-freeze CI ratchet violations:\n" + "\n".join(violations)


def test_ci_ratchet_negative_mutation_catches_unguarded_fastapi_app_and_job(tmp_path):
    bad_app_file = tmp_path / "rogue_app.py"
    bad_app_file.write_text(
        "from fastapi import FastAPI\napp = FastAPI()\n@app.post('/rogue-write')\ndef write(): return {'ok': True}\n",
        encoding="utf-8",
    )
    bad_job_file = tmp_path / "rogue_writer_job_main.py"
    bad_job_file.write_text(
        "def main():\n    return 0\nif __name__ == '__main__':\n    main()\n",
        encoding="utf-8",
    )

    class _BareApp:
        user_middleware: list = []
        routes: list = []

    violations = audit_controller_write_freeze_coverage(
        fastapi_files=[bad_app_file],
        job_files=[bad_job_file],
        application_jobs={"rogue-job": "active"},
        job_entrypoint_map={},
        controller_root=tmp_path,
        allowlist=[{"method": "POST", "path": "/rogue", "category": "arbitrary_write", "reason": "no"}],
        live_apps=[("rogue-live-app", _BareApp())],
    )

    assert "unguarded_fastapi_app:rogue_app.py" in violations
    assert "missing_live_write_freeze_middleware:rogue-live-app" in violations
    assert "unguarded_job_main_file:rogue_writer_job_main.py" in violations
    assert "unmapped_application_job:rogue-job" in violations
    assert any(v.startswith("invalid_allowlist_category:") for v in violations)
    assert any(v.startswith("unauthorized_mutating_allowlist:") for v in violations)
