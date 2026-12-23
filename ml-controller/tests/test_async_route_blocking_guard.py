"""Card #621 PR-B + Stage 3 (design.md §3.7): AST static guard forbidding
un-offloaded blocking calls inside:
- FastAPI `async def` routes in `ml-controller/routers/*.py` and `ml-controller/main.py`
- All module-level `async def` functions in `ml-controller/graphs/*.py`,
  `ml-controller/*_job_main.py`, and `ml-controller/services/premarket_pipeline.py`.

Checks:
1. Allowlist (`async_route_blocking_allowlist.json`) schema: every entry MUST
   have a non-empty stripped string reason.
2. `main.py` MUST NOT mount `obsidian.router` (Wei 12/11 AQ D1).
3. Every `@router.<method>` / `@app.<method>` / `@callback_router.<method>`
   `async def` route (plus same-file module-level `async def` helpers awaited
   by it 1 level deep, and same-file module-level sync `def` helpers called
   directly outside offload wrappers 1 level deep) MUST NOT directly invoke
   blocking APIs outside `to_thread` / `anyio.to_thread.run_sync` /
   `run_in_threadpool` / `_read_in_threadpool` unless allowlisted.
4. Every module-level `async def` in `graphs/*.py`, `*_job_main.py`, and
   `services/premarket_pipeline.py` (plus same-file module-level sync `def`
   helpers called directly outside offload wrappers 1 level deep) MUST NOT
   directly invoke blocking APIs outside offload wrappers unless allowlisted.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import Any

import pytest

CONTROLLER_ROOT = Path(__file__).resolve().parents[1]
ALLOWLIST_PATH = Path(__file__).resolve().parent / "async_route_blocking_allowlist.json"

ROUTE_DECORATOR_NAMES = {"get", "post", "put", "delete", "patch", "options", "head", "api_route"}
ROUTER_RECEIVER_NAMES = {"router", "app", "callback_router"}
OFFLOAD_CALL_NAMES = {"to_thread", "run_sync", "run_in_threadpool", "_read_in_threadpool"}
D1_METHOD_NAMES = {"query", "execute", "batch_execute"}
GCS_METHOD_NAMES = {"blob", "list_blobs"}
HTTPX_SYNC_METHODS = {"get", "post", "put", "delete", "patch", "Client"}


def _is_route_decorator(dec: ast.expr) -> bool:
    if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute):
        if dec.func.attr in ROUTE_DECORATOR_NAMES:
            if isinstance(dec.func.value, ast.Name) and dec.func.value.id in ROUTER_RECEIVER_NAMES:
                return True
    return False


def _is_route_func(fn: ast.AST) -> bool:
    return isinstance(fn, ast.AsyncFunctionDef) and any(_is_route_decorator(d) for d in fn.decorator_list)


def _is_offload_call(call: ast.Call) -> bool:
    fn = call.func
    if isinstance(fn, ast.Name) and fn.id in OFFLOAD_CALL_NAMES:
        return True
    if isinstance(fn, ast.Attribute) and fn.attr in OFFLOAD_CALL_NAMES:
        return True
    return False


def _expr_contains_d1_or_client(node: ast.AST) -> bool:
    src = ast.unparse(node).lower()
    return ("client" in src) or ("d1" in src)


def _match_blocking_call(call: ast.Call) -> str | None:
    fn = call.func
    if isinstance(fn, ast.Name):
        if fn.id in {"_get_bucket", "urlopen", "push_optuna_result"}:
            return f"{fn.id}()"
    elif isinstance(fn, ast.Attribute):
        attr = fn.attr
        recv_src = ast.unparse(fn.value)
        if attr == "run_job":
            return f"{recv_src}.run_job()"
        if attr in D1_METHOD_NAMES and _expr_contains_d1_or_client(fn.value):
            return f"{recv_src}.{attr}()"
        if attr == "Client" and (recv_src == "storage" or recv_src.endswith("storage")):
            return f"{recv_src}.Client()"
        if attr == "_get_bucket":
            return f"{recv_src}._get_bucket()"
        if attr in GCS_METHOD_NAMES or attr.startswith("download_as_") or attr.startswith("upload_from_"):
            return f"{recv_src}.{attr}()"
        if attr == "urlopen":
            return f"{recv_src}.urlopen()"
        if attr in HTTPX_SYNC_METHODS and (recv_src == "httpx" or recv_src.endswith(".httpx")):
            return f"{recv_src}.{attr}()"
        if recv_src == "requests" or recv_src.endswith(".requests"):
            return f"{recv_src}.{attr}()"
        if attr == "sleep" and (recv_src == "time" or recv_src.endswith(".time")):
            return "time.sleep()"
        if attr == "push_optuna_result":
            return f"{recv_src}.push_optuna_result()"
    return None


def _scan_sync_helper(fn: ast.FunctionDef) -> list[tuple[int, str]]:
    hits: list[tuple[int, str]] = []

    def _visit(node: ast.AST) -> None:
        if isinstance(node, ast.Call):
            matched = _match_blocking_call(node)
            if matched:
                hits.append((node.lineno, matched))
        for child in ast.iter_child_nodes(node):
            _visit(child)

    for stmt in fn.body:
        _visit(stmt)
    return hits


def _scan_async_func(
    fn: ast.AsyncFunctionDef,
    async_helpers: dict[str, ast.AsyncFunctionDef],
    sync_helpers: dict[str, ast.FunctionDef],
    *,
    depth: int = 0,
) -> list[tuple[int, str]]:
    hits: list[tuple[int, str]] = []
    awaited_helpers: set[str] = set()
    called_sync_helpers: list[tuple[int, str]] = []

    def _visit(node: ast.AST) -> None:
        # Nested sync `def` functions are commonly passed to `to_thread(...)`;
        # they are only blocking if directly invoked outside an offload wrapper.
        if isinstance(node, ast.FunctionDef):
            return
        if isinstance(node, ast.Call):
            if _is_offload_call(node):
                return
            matched = _match_blocking_call(node)
            if matched:
                hits.append((node.lineno, matched))
            if isinstance(node.func, ast.Name) and node.func.id in sync_helpers:
                called_sync_helpers.append((node.lineno, node.func.id))
        if isinstance(node, ast.Await) and isinstance(node.value, ast.Call):
            if isinstance(node.value.func, ast.Name) and node.value.func.id in async_helpers:
                awaited_helpers.add(node.value.func.id)
        for child in ast.iter_child_nodes(node):
            _visit(child)

    for stmt in fn.body:
        _visit(stmt)

    seen_sync: set[tuple[int, str]] = set()
    for lineno, helper_name in called_sync_helpers:
        key = (lineno, helper_name)
        if key in seen_sync:
            continue
        seen_sync.add(key)
        sync_hits = _scan_sync_helper(sync_helpers[helper_name])
        if sync_hits:
            first_line, first_call = sync_hits[0]
            hits.append((lineno, f"direct sync helper {helper_name}() -> L{first_line} {first_call}"))

    if depth == 0:
        for helper_name in sorted(awaited_helpers):
            helper_hits = _scan_async_func(
                async_helpers[helper_name],
                async_helpers,
                sync_helpers,
                depth=1,
            )
            for lineno, matched in helper_hits:
                hits.append((lineno, f"via await {helper_name}(): {matched}"))

    return hits


def validate_allowlist(allowlist: Any) -> None:
    if not isinstance(allowlist, dict):
        raise AssertionError(f"Allowlist must be a JSON object, got {type(allowlist).__name__}")
    for key, reason in allowlist.items():
        if not isinstance(key, str) or ":" not in key:
            raise AssertionError(f"Invalid allowlist key (expected 'path:func'): {key!r}")
        if not isinstance(reason, str) or not reason.strip():
            raise AssertionError(f"Allowlist entry {key!r} must have a non-empty reason")


def _is_allowlisted(rel_path: str, func_name: str, allowlist: dict[str, str]) -> bool:
    return (f"{rel_path}:{func_name}" in allowlist) or (f"{rel_path}:*" in allowlist)


def scan_controller_sources(
    root: Path = CONTROLLER_ROOT,
    allowlist: dict[str, str] | None = None,
) -> list[str]:
    if allowlist is None:
        allowlist = json.loads(ALLOWLIST_PATH.read_text(encoding="utf-8"))
    validate_allowlist(allowlist)

    route_targets = [root / "main.py"] + sorted((root / "routers").glob("*.py"))
    job_targets = (
        sorted((root / "graphs").glob("*.py"))
        + sorted(root.glob("*_job_main.py"))
        + [root / "services" / "premarket_pipeline.py"]
    )
    violations: list[str] = []

    for path in route_targets:
        if not path.exists():
            continue
        rel = path.relative_to(root).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        async_helpers = {
            node.name: node
            for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and not _is_route_func(node)
        }
        sync_helpers = {
            node.name: node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
        }
        for node in tree.body:
            if not _is_route_func(node):
                continue
            if _is_allowlisted(rel, node.name, allowlist):
                continue
            hits = _scan_async_func(node, async_helpers, sync_helpers, depth=0)
            for lineno, matched in hits:
                violations.append(f"{rel}:{lineno} ({node.name}) -> {matched}")

    for path in job_targets:
        if not path.exists():
            continue
        rel = path.relative_to(root).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        sync_helpers = {
            node.name: node
            for node in tree.body
            if isinstance(node, ast.FunctionDef)
        }
        for node in tree.body:
            if not isinstance(node, ast.AsyncFunctionDef):
                continue
            if _is_allowlisted(rel, node.name, allowlist):
                continue
            hits = _scan_async_func(node, {}, sync_helpers, depth=0)
            for lineno, matched in hits:
                violations.append(f"{rel}:{lineno} ({node.name}) -> {matched}")

    return violations


def test_allowlist_entries_require_non_empty_reason():
    allowlist = json.loads(ALLOWLIST_PATH.read_text(encoding="utf-8"))
    validate_allowlist(allowlist)
    assert "services/premarket_pipeline.py:resume" in allowlist

    with pytest.raises(AssertionError, match="non-empty reason"):
        validate_allowlist({"routers/example.py:bad_route": ""})

    with pytest.raises(AssertionError, match="non-empty reason"):
        validate_allowlist({"routers/example.py:bad_route": "   "})

    without_resume_reason = dict(allowlist)
    without_resume_reason["services/premarket_pipeline.py:resume"] = ""
    with pytest.raises(AssertionError, match="non-empty reason"):
        validate_allowlist(without_resume_reason)

    blank_resume_reason = dict(allowlist)
    blank_resume_reason["services/premarket_pipeline.py:resume"] = "   \t\n  "
    with pytest.raises(AssertionError, match="non-empty reason"):
        validate_allowlist(blank_resume_reason)


def test_obsidian_router_unmounted_from_main():
    """Wei 12/11 AQ D1: obsidian.router must NOT be mounted in main.py
    (routers/obsidian.py stays on disk to satisfy release_build.py deleted-file guard).
    """
    main_path = CONTROLLER_ROOT / "main.py"
    tree = ast.parse(main_path.read_text(encoding="utf-8"), filename=str(main_path))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "routers":
            imported = [alias.name for alias in node.names]
            assert "obsidian" not in imported, f"main.py:{node.lineno} still imports obsidian router"
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "include_router":
            call_src = ast.unparse(node)
            assert "obsidian" not in call_src, f"main.py:{node.lineno} still mounts obsidian router: {call_src}"


def test_job_path_guard_catches_direct_blocking_call(tmp_path):
    """Acceptance #2: direct storage.Client() in graphs/, *_job_main.py, or
    un-allowlisted services/premarket_pipeline.py must fail the guard."""
    (tmp_path / "graphs").mkdir()
    (tmp_path / "services").mkdir()
    (tmp_path / "graphs" / "sample_graph.py").write_text(
        "async def run_graph():\n    return storage.Client()\n",
        encoding="utf-8",
    )
    (tmp_path / "sample_job_main.py").write_text(
        "async def _run():\n    return bucket.blob('x').download_as_bytes()\n",
        encoding="utf-8",
    )
    (tmp_path / "services" / "premarket_pipeline.py").write_text(
        "async def resume():\n    return storage.Client()\n",
        encoding="utf-8",
    )

    violations = scan_controller_sources(root=tmp_path, allowlist={})
    assert any("graphs/sample_graph.py:2 (run_graph) -> storage.Client()" in v for v in violations)
    assert any("sample_job_main.py:2 (_run) -> bucket.blob('x').download_as_bytes()" in v for v in violations)
    assert any("services/premarket_pipeline.py:2 (resume) -> storage.Client()" in v for v in violations)

    allowlisted = scan_controller_sources(
        root=tmp_path,
        allowlist={"services/premarket_pipeline.py:resume": "single-job sequential claim writes"},
    )
    assert not any("services/premarket_pipeline.py" in v for v in allowlisted)
    assert any("graphs/sample_graph.py:2 (run_graph) -> storage.Client()" in v for v in allowlisted)


def test_async_routes_have_no_unoffloaded_blocking_calls():
    violations = scan_controller_sources()
    assert not violations, (
        "Found un-offloaded blocking calls inside async routes / job paths "
        f"({len(violations)} hits):\n" + "\n".join(violations)
    )
