"""Tests for `modal_shim`: full Modal API surface, fail-closed unknown APIs, and real `modal_app.py` AST + import."""
from __future__ import annotations

import ast
import asyncio
import importlib
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.shim.exceptions import (
    FunctionCancelledError,
    FunctionTimeoutError,
    UnsupportedModalApiError,
)
from scripts.r33_colab.shim.modal_shim import (
    ModalShimApp,
    ModalShimFunction,
    ModalShimFunctionCall,
    ModalShimImage,
    ModalShimSecret,
    ModalShimVolume,
    modal_shim_context,
)
from scripts.r33_colab.shim.runtime import ShimRuntime, ShimRuntimeConfig
from scripts.r33_colab.shim.scheduler import TaskScheduler

REPO_ROOT = Path(__file__).resolve().parents[4]
MODAL_APP_PATH = REPO_ROOT / "ml-service" / "modal_app.py"
TEST_PRODUCER_SHA = "a" * 40


def _collect_modal_attr_chains(tree: ast.AST) -> set[str]:
    chains: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            parts: list[str] = []
            cur: ast.AST = node
            while isinstance(cur, ast.Attribute):
                parts.append(cur.attr)
                cur = cur.value
            if isinstance(cur, ast.Name) and cur.id == "modal":
                parts.append(cur.id)
                chains.add(".".join(reversed(parts)))
    return chains


def test_real_modal_app_ast_all_modal_references_implemented() -> None:
    """Every `modal.*` reference in real `ml-service/modal_app.py` MUST exist on our shimmed module."""
    source = MODAL_APP_PATH.read_text(encoding="utf-8-sig")
    tree = ast.parse(source)
    chains = _collect_modal_attr_chains(tree)
    assert chains, "Expected modal.* references in ml-service/modal_app.py"

    sched = TaskScheduler(execution_mode="thread")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            for chain in sorted(chains):
                parts = chain.split(".")[1:]  # drop leading 'modal'
                cur: Any = modal
                for attr in parts:
                    assert hasattr(cur, attr), f"Missing Modal API referenced by modal_app.py: {chain}"
                    cur = getattr(cur, attr)
    finally:
        sched.shutdown()


def test_real_modal_app_live_import_and_all_functions_registered(tmp_path: Path) -> None:
    """Importing unmodified `ml-service/modal_app.py` under `ShimRuntime` registers all @app.function specs."""
    source = MODAL_APP_PATH.read_text(encoding="utf-8-sig")
    tree = ast.parse(source)
    expected_fn_count = 0
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute):
                    if isinstance(dec.func.value, ast.Name) and dec.func.value.id == "app" and dec.func.attr == "function":
                        expected_fn_count += 1
    assert expected_fn_count >= 60

    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
        repo_root=REPO_ROOT,
        execution_mode="thread",
    )
    saved_modal_app = sys.modules.pop("modal_app", None)
    try:
        with ShimRuntime(cfg):
            modal_app = importlib.import_module("modal_app")
            assert isinstance(modal_app.app, ModalShimApp)
            assert len(modal_app.app.functions) == expected_fn_count

            # C3 Image.from_id compatibility check
            assert isinstance(modal_app.dependency_image, ModalShimImage)
            assert modal_app.dependency_image.image_id.startswith("im-")
            assert modal_app.image.image_id == modal_app.dependency_image.image_id
            assert modal_app.tabpack_image.image_id == modal_app.dependency_image.image_id
            assert modal_app.dependency_image.env_vars["PYTHONHASHSEED"] == "42"
            assert modal_app.dependency_image.env_vars["CUBLAS_WORKSPACE_CONFIG"] == ":4096:8"

            # Volume reload/commit compatibility
            assert isinstance(modal_app.training_input_cache_volume, ModalShimVolume)
            modal_app.training_input_cache_volume.reload()
            modal_app.training_input_cache_volume.commit()
            assert modal_app.training_input_cache_volume.reload_count == 1
            assert modal_app.training_input_cache_volume.commit_count == 1

            # Key orchestrator & trainer specs parsed accurately
            wf_fn = modal_app.walk_forward_orchestrator
            rt_fn = modal_app.retrain_orchestrator
            tx_fn = modal_app.train_timexer_universal
            assert isinstance(wf_fn, ModalShimFunction)
            assert isinstance(rt_fn, ModalShimFunction)
            assert isinstance(tx_fn, ModalShimFunction)
            assert wf_fn.spec.cpu >= 1
            assert rt_fn.spec.timeout_s == 18000.0
            assert tx_fn.spec.uses_gpu is True
            assert tx_fn.spec.memory_mb >= 8192
    finally:
        sys.modules.pop("modal_app", None)
        if saved_modal_app is not None:
            sys.modules["modal_app"] = saved_modal_app


def test_modal_six_invocation_modes_and_stats() -> None:
    """Verify .remote, .remote.aio, .spawn (+ from_id), .map (+ .map.aio), .cancel, .local, stats."""
    sched = TaskScheduler(execution_mode="thread")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            app = modal.App("test-app")

            @app.function(cpu=2, memory=512, timeout=10)
            def double(x: int) -> int:
                return x * 2

            @app.function(cpu=1, memory=512, timeout=10)
            def read_ids() -> tuple[str | None, str | None]:
                return modal.current_function_call_id(), modal.current_input_id()

            # 1. .local
            assert double.local(7) == 14
            # 2. .remote
            assert double.remote(9) == 18
            # 3. .remote.aio
            assert asyncio.run(double.remote.aio(11)) == 22
            # 4. .spawn + FunctionCall.from_id
            call = double.spawn(13)
            assert isinstance(call, ModalShimFunctionCall)
            looked_up = modal.FunctionCall.from_id(call.object_id)
            assert looked_up.get() == 26
            # 5. .map & .map.aio
            assert list(double.map([1, 2, 3, 4])) == [2, 4, 6, 8]

            async def _run_map_aio() -> list[int]:
                out = []
                async for item in double.map.aio([5, 6, 7]):
                    out.append(item)
                return out

            assert asyncio.run(_run_map_aio()) == [10, 12, 14]
            # 6. current_function_call_id / current_input_id inside task
            cid, iid = read_ids.remote()
            assert cid and cid.startswith("fc-")
            assert iid and iid.startswith("in-")
            # 7. get_current_stats & .aio
            stats = double.get_current_stats()
            assert stats.backlog == 0
            assert stats.num_total_runners == 0
            stats_aio = asyncio.run(double.get_current_stats.aio())
            assert stats_aio.backlog == 0
            # 8. concurrent / asgi_app decorators
            @modal.concurrent(max_inputs=4)
            @modal.asgi_app()
            def web_entry() -> str:
                return "ok"

            assert web_entry() == "ok"
    finally:
        sched.shutdown()


def test_modal_unknown_apis_fail_closed() -> None:
    """Any unknown Modal API access MUST raise UnsupportedModalApiError (fail-closed)."""
    sched = TaskScheduler(execution_mode="thread")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            with pytest.raises(UnsupportedModalApiError):
                _ = modal.Cls
            with pytest.raises(UnsupportedModalApiError):
                _ = modal.Dict
            with pytest.raises(UnsupportedModalApiError):
                _ = modal.Queue
            with pytest.raises(UnsupportedModalApiError):
                _ = modal.exception.NonExistentModalError
            with pytest.raises(UnsupportedModalApiError):
                modal.Image.from_id("im-test").debian_slim()
            with pytest.raises(UnsupportedModalApiError):
                modal.Secret.from_name("s").unknown_secret_method()
            with pytest.raises(UnsupportedModalApiError):
                modal.Volume.from_name("v").put_file()

            app = modal.App("fail-closed-app")
            with pytest.raises(UnsupportedModalApiError):
                _ = app.cls
            with pytest.raises(UnsupportedModalApiError):
                @app.function(unknown_modal_kwarg=123)
                def _bad() -> None:
                    pass

            @app.function(cpu=1, memory=256, timeout=5)
            def ok_fn(x: int) -> int:
                return x

            with pytest.raises(UnsupportedModalApiError):
                _ = ok_fn.for_each_unknown
            call = ok_fn.spawn(1)
            assert call.get() == 1
            with pytest.raises(UnsupportedModalApiError):
                _ = call.get_call_graph_unknown
    finally:
        sched.shutdown()


def test_modal_exception_aliases_match_shim_exceptions() -> None:
    """`modal.exception.FunctionTimeoutError` & `InputCancellation` align with scheduler exceptions."""
    sched = TaskScheduler(execution_mode="thread")
    try:
        with modal_shim_context(scheduler=sched):
            import modal

            assert modal.FunctionTimeoutError is FunctionTimeoutError
            assert modal.exception.FunctionTimeoutError is FunctionTimeoutError
            assert issubclass(modal.exception.InputCancellation, FunctionCancelledError)
    finally:
        sched.shutdown()
