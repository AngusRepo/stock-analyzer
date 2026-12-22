"""Tests for Card #823 PR-2 (S-A): isolated postclose subprocess & early memory release."""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import resource
import signal
import sys
import textwrap
import tracemalloc
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest

ML_CONTROLLER_ROOT = Path(__file__).resolve().parent.parent
if str(ML_CONTROLLER_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_ROOT))

try:
    import google.cloud as google_cloud
except ImportError:
    google_cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
try:
    from google.cloud import run_v2  # noqa: F401
except ImportError:
    run_v2_stub = types.SimpleNamespace(JobsClient=object, ExecutionsClient=object)
    setattr(google_cloud, "run_v2", run_v2_stub)
    sys.modules.setdefault("google.cloud.run_v2", run_v2_stub)
sys.modules.setdefault("httpx", types.SimpleNamespace(AsyncClient=object))

import dataset_snapshot_job_main  # noqa: E402
from services import premarket_pipeline as owner  # noqa: E402
from services import premarket_postclose as postclose  # noqa: E402
from services import premarket_publication as publication  # noqa: E402
from test_premarket_pipeline import f  # noqa: E402, F401
from test_premarket_publication import prepared  # noqa: E402

AFTER = datetime(2026, 10, 2, 6, 20, tzinfo=timezone.utc)


def _rss_bytes() -> int:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def _install_stub_postclose_module(tmp_path: Path, body: str) -> Path:
    """Create a shadow `graphs/daily_pipeline_v2.py` so a real
    `python -m dataset_snapshot_job_main --postclose-worker` subprocess runs
    deterministic postclose behavior without touching GCS/D1.
    """
    overlay = tmp_path / "overlay"
    graphs_dir = overlay / "graphs"
    graphs_dir.mkdir(parents=True, exist_ok=True)
    (graphs_dir / "__init__.py").write_text("", encoding="utf-8")
    (graphs_dir / "daily_pipeline_v2.py").write_text(
        textwrap.dedent(body).lstrip(),
        encoding="utf-8",
    )
    return overlay


def _setup_postclose_job_env(
    monkeypatch,
    *,
    overlay: Path | None = None,
    run_date: str = "2026-10-01",
    parent_run_id: str = "pipeline-dispatch:2026-10-01:root",
    work_uri: str = "gs://bucket/pipeline-v2/postclose/2026-10-02/abc/work.json",
    input_uri: str = "gs://bucket/pipeline-v2/premarket/2026-10-01/hash/morning-input.json",
    skip_export: bool = False,
):
    monkeypatch.setenv("DATASET_SNAPSHOT_RUN_DATE", run_date)
    monkeypatch.setenv("DATASET_SNAPSHOT_PARENT_RUN_ID", parent_run_id)
    monkeypatch.setenv("DATASET_SNAPSHOT_PRODUCER_RUN_ID", f"{parent_run_id}:postclose")
    monkeypatch.setenv("PIPELINE_PREMARKET_POSTCLOSE_WORK_URI", work_uri)
    monkeypatch.delenv("PIPELINE_PREMARKET_POSTWRITE_INPUT_GCS_URI", raising=False)
    monkeypatch.delenv("DATASET_SNAPSHOT_EXPORT_QUIET_DEADLINE", raising=False)
    monkeypatch.setenv("DATASET_SNAPSHOT_INPUT_ONLY", "0")
    monkeypatch.setenv("DATASET_SNAPSHOT_SKIP_EXPORT", "1" if skip_export else "0")

    if overlay is not None:
        # Running with cwd=overlay puts overlay at sys.path[0] in the child while
        # _postclose_worker_env() keeps ml-controller on PYTHONPATH for `-m dataset_snapshot_job_main`.
        monkeypatch.chdir(overlay)
        monkeypatch.setenv("PYTHONPATH", str(overlay))

    work_record = {
        "signal_date": run_date,
        "run_id": parent_run_id,
        "trade_date": "2026-10-02",
        "input_gcs_uri": input_uri,
    }
    monkeypatch.setattr(postclose, "read_work", lambda uri: work_record)

    exported: list[object] = []
    callbacks: list[dict] = []

    def fake_export(request):
        exported.append(request)
        return {
            "snapshots": {
                "backtest_dataset": {"snapshot": {"snapshot_id": "bt-1", "row_count": 42}},
                "price_history": {"snapshot": {"snapshot_id": "px-1", "row_count": 10}},
            }
        }

    async def fake_callback(payload):
        callbacks.append(payload)

    monkeypatch.setattr(dataset_snapshot_job_main, "export_daily_research_snapshots", fake_export)
    monkeypatch.setattr(dataset_snapshot_job_main, "_callback_worker", fake_callback)
    return exported, callbacks, input_uri


# ---------------------------------------------------------------------------
# 1. Parity with in-process execution & separate PID / OS memory reclamation
# ---------------------------------------------------------------------------


def test_postclose_subprocess_matches_in_process_output_and_reclaims_memory(tmp_path, monkeypatch):
    pid_file = tmp_path / "child_meta.json"
    overlay = _install_stub_postclose_module(
        tmp_path,
        f"""
        import json, os, resource, sys
        from pathlib import Path

        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            # Allocate ~120 MiB of touched pages inside the child process.
            blob = bytearray(120 * 1024 * 1024)
            for idx in range(0, len(blob), 4096):
                blob[idx] = 1
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            rss_bytes = rss if sys.platform == "darwin" else rss * 1024
            Path({str(pid_file)!r}).write_text(
                json.dumps({{"pid": os.getpid(), "rss_bytes": rss_bytes, "input_uri": input_uri}}),
                encoding="utf-8",
            )
            del blob
            return {{
                "status": "completed",
                "run_date": "2026-10-01",
                "elapsed_s": 0.4,
                "metrics": {{"predictions_written": 10}},
                "errors": [],
                "advisory_errors": [],
                "critical_errors": [],
                "terminal_invariant_errors": [],
                "paired_nav_collection": {{"status": "allocation_context_frozen"}},
            }}
        """,
    )
    exported, callbacks, input_uri = _setup_postclose_job_env(monkeypatch, overlay=overlay)

    parent_rss_before = _rss_bytes()
    exit_code = asyncio.run(dataset_snapshot_job_main._run())
    parent_rss_after = _rss_bytes()

    assert exit_code == 0
    assert len(exported) == 1
    assert len(callbacks) == 1
    cb = callbacks[0]
    assert cb["task"] == "dataset-snapshot-export"
    assert cb["status"] == "success"
    assert cb["run_date"] == "2026-10-01"
    assert "backtest=bt-1 rows=42" in cb["summary"]
    assert "error" not in cb

    meta = json.loads(pid_file.read_text(encoding="utf-8"))
    assert meta["pid"] != os.getpid()
    assert meta["input_uri"] == input_uri
    # Child actually faulted in the 120 MiB allocation; parent RSS stayed clean.
    assert meta["rss_bytes"] >= 110 * 1024 * 1024
    assert (parent_rss_after - parent_rss_before) < 40 * 1024 * 1024


def test_postclose_subprocess_incomplete_status_still_exports_then_reports_error(tmp_path, monkeypatch):
    overlay = _install_stub_postclose_module(
        tmp_path,
        """
        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            return {
                "status": "error",
                "run_date": "2026-10-01",
                "error": "pit_residual_shadow:finlab_unavailable",
                "errors": ["pit_residual_shadow:finlab_unavailable"],
            }
        """,
    )
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch, overlay=overlay)

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    # Matches in-process contract: export still happened, research failure stays visible.
    assert len(exported) == 1
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert (
        callbacks[0]["error"]
        == "RuntimeError: postclose_research_incomplete:pit_residual_shadow:finlab_unavailable"
    )


# ---------------------------------------------------------------------------
# 2. Failure propagation: exception, non-zero exit, missing result, timeout, SIGKILL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("exc_expr", "expected_error"),
    [
        (
            'ValueError("premarket_postclose_serving_not_sealed:node_write_d1")',
            "ValueError: premarket_postclose_serving_not_sealed:node_write_d1",
        ),
        (
            'RuntimeError("sector_flow_daily_closure_failed:d1_timeout")',
            "RuntimeError: sector_flow_daily_closure_failed:d1_timeout",
        ),
    ],
)
def test_postclose_subprocess_exception_propagates_identical_error_without_export(
    tmp_path, monkeypatch, exc_expr, expected_error
):
    overlay = _install_stub_postclose_module(
        tmp_path,
        f"""
        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            raise {exc_expr}
        """,
    )
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch, overlay=overlay)

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    assert exported == []
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert callbacks[0]["error"] == expected_error
    assert expected_error[:80] in callbacks[0]["summary"]


def test_postclose_subprocess_nonzero_exit_without_result_fails_closed(tmp_path, monkeypatch):
    overlay = _install_stub_postclose_module(
        tmp_path,
        """
        import os

        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            os._exit(2)
        """,
    )
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch, overlay=overlay)

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    assert exported == []
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert callbacks[0]["error"] == "RuntimeError: postclose_subprocess_exit_nonzero:returncode=2"


def test_postclose_subprocess_zero_exit_without_result_file_fails_closed(monkeypatch):
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch)
    monkeypatch.setattr(
        dataset_snapshot_job_main,
        "_build_postclose_worker_command",
        lambda uri, path: [sys.executable, "-c", "pass"],
    )

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    assert exported == []
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert callbacks[0]["error"] == "RuntimeError: postclose_subprocess_result_missing"


def test_postclose_subprocess_timeout_kills_child_and_reports_error(tmp_path, monkeypatch):
    pid_file = tmp_path / "hung_pid.txt"
    overlay = _install_stub_postclose_module(
        tmp_path,
        f"""
        import asyncio, os
        from pathlib import Path

        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding="utf-8")
            await asyncio.sleep(60)
            return {{"status": "completed"}}
        """,
    )
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch, overlay=overlay)
    monkeypatch.setenv("DATASET_SNAPSHOT_POSTCLOSE_TIMEOUT_SECONDS", "0.6")

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    assert exported == []
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    assert callbacks[0]["error"].startswith("TimeoutError: postclose_subprocess_timeout:")

    if pid_file.exists():
        child_pid = int(pid_file.read_text(encoding="utf-8").strip())
        with pytest.raises(ProcessLookupError):
            os.kill(child_pid, 0)


def test_postclose_subprocess_sigkill_reports_killed_error_without_export(tmp_path, monkeypatch):
    overlay = _install_stub_postclose_module(
        tmp_path,
        """
        import os, signal

        async def run_pipeline_v2_postclose(input_uri: str) -> dict:
            os.kill(os.getpid(), signal.SIGKILL)
            return {"status": "completed"}
        """,
    )
    exported, callbacks, _ = _setup_postclose_job_env(monkeypatch, overlay=overlay)

    exit_code = asyncio.run(dataset_snapshot_job_main._run())

    assert exit_code == 1
    assert exported == []
    assert len(callbacks) == 1
    assert callbacks[0]["status"] == "error"
    expected_sig = int(signal.SIGKILL)
    assert (
        callbacks[0]["error"]
        == f"RuntimeError: postclose_subprocess_killed:signal={expected_sig}:returncode=-{expected_sig}"
    )


# ---------------------------------------------------------------------------
# 3. Streaming projection & early release inside premarket_pipeline / daily_pipeline_v2
# ---------------------------------------------------------------------------


def _build_heavy_postclose_fixture(f_fixture, monkeypatch, *, n_symbols: int = 40, n_days: int = 180):
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)
    storage, state, _ = prepared(f_fixture)

    shared_history = [
        {"date": f"2026-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}", "twii": 20000.0 + i}
        for i in range(n_days)
    ]
    heavy_payloads = []
    heavy_predictions = {}
    for idx in range(n_symbols):
        sym = f"{2300 + idx}"
        heavy_payloads.append(
            {
                "symbol": sym,
                "prices": [{"date": f"d{d}", "close": 100.0 + d * 0.1, "vol": 1000 + d} for d in range(n_days)],
                "indicators": [{"rsi": 50.0 + (d % 20), "macd": 0.1 * d, "ma20": 99.5} for d in range(n_days)],
                "chips": [{"foreign": d - 50, "trust": d % 7} for d in range(n_days)],
                "market_env": {"regime": "bull", "history": shared_history},
            }
        )
        heavy_predictions[sym] = {"score": round(0.5 + idx * 0.001, 6)}

    state["payloads"] = heavy_payloads
    state["predictions"] = heavy_predictions
    state["market_env"] = {"regime": "bull", "history": shared_history}
    state["payload_source_observations"] = {
        f"{2300 + i}": {"raw_prices": list(range(n_days * 4))} for i in range(n_symbols)
    }
    state["paired_nav_atomic_inputs"] = {
        "status": "pre_l2_inputs_captured",
        "slates": {f"arm_{i}": list(range(5000)) for i in range(10)},
    }
    state["pipeline_sequence_observations"] = {
        f"{2300 + i}": [float(d) for d in range(n_days)] for i in range(n_symbols)
    }

    root = owner.prefix(state["run_date"], state["producer_run_id"])
    # Re-seal L3 with the heavy state so receipt['source_hash'] matches heavy predictions/payloads.
    storage.blobs.pop(root + "/l3-receipt.json", None)
    receipt = owner.seal_l3(state, client=storage)

    # Simulate node_recommend adding L4 downstream fields to predictions in node_write_d1 checkpoint.
    post_recommend_state = dict(state)
    post_recommend_state["pipeline_payload_identity"] = owner.build_pipeline_payload_identity(
        state["payloads"]
    )
    post_recommend_state["predictions"] = {
        sym: {**row, "alpha_context": {"ev": 0.02}, "core_family_vote": {"up": True}}
        for sym, row in state["predictions"].items()
    }
    serving_raw = owner.encode_pipeline_state_envelope(
        {"schema_version": owner.STATE_SCHEMA_V2, "state": post_recommend_state}
    )
    for name in owner.CURRENT_SERVING_PHASES:
        storage.blob(root + "/phases/" + name + ".json.gz").raw = serving_raw
        storage.blob(root + "/phases/" + name + ".json.gz").generation += 1

    storage.blobs.pop(root + "/morning-input.json", None)
    owner.immutable(
        storage.blob(root + "/morning-input.json"),
        owner.json_bytes({"receipt": receipt, "context": state["premarket_context"]}),
    )
    storage.blobs.pop(root + "/serving-publication.json", None)
    publication.record(post_recommend_state, client=storage)
    work = postclose.enqueue(post_recommend_state, client=storage)
    return storage, root, receipt, post_recommend_state, work["work_gcs_uri"], serving_raw


def test_postclose_resume_streams_without_full_download_and_shrinks_peak_memory(f, monkeypatch):
    storage, root, receipt, expected_state, work_uri, serving_raw = _build_heavy_postclose_fixture(
        f, monkeypatch
    )

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AFTER

    monkeypatch.setattr(owner, "datetime", Clock)

    write_d1_blob = storage.blob(root + "/phases/node_write_d1.json.gz")

    # Measure tracemalloc peak: legacy full decode vs new streaming postclose reader.
    tracemalloc.start()
    full_decoded = owner.decode_pipeline_state_envelope(write_d1_blob.raw)["state"]
    _, full_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    del full_decoded

    tracemalloc.start()
    streamed = owner._read_postclose_state(write_d1_blob)
    _, streamed_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert streamed_peak < full_peak * 0.25, (
        f"Expected streaming postclose read peak ({streamed_peak}) < 25% of full decode ({full_peak})"
    )
    assert "payload_source_observations" not in streamed
    assert "paired_nav_atomic_inputs" not in streamed
    assert "pipeline_sequence_observations" not in streamed
    assert "market_env" not in streamed
    assert all(set(row) <= {"symbol", "stock_id"} for row in streamed["payloads"])
    assert owner.build_pipeline_payload_identity(streamed["payloads"]) == expected_state["pipeline_payload_identity"]
    assert streamed["predictions"] == expected_state["predictions"]
    assert streamed["l4_pending_plan"] == expected_state["l4_pending_plan"]
    assert streamed["metrics"] == expected_state["metrics"]
    del streamed

    # Verify full download_as_bytes is NEVER called during postclose resume.
    monkeypatch.setattr(
        write_d1_blob,
        "download_as_bytes",
        lambda: pytest.fail("postclose_only must stream node_write_d1 instead of download_as_bytes"),
    )

    observed_keys: list[set[str]] = []
    calls: list[str] = []

    def make(name: str, formal: bool = False):
        async def node(st):
            if formal:
                pytest.fail("formal phase rerun after close: " + name)
            assert st["premarket_execution_scope"] == "postclose"
            observed_keys.append(set(st.keys()))
            calls.append(name)
            if name == "node_compute_sector_flow":
                return {"sector_flow_summary": {"status": "ok"}}
            return {"pit_residual_shadow_summary": {"status": "ok", "rows": 40}}

        node.__name__ = name
        return node

    nodes = [make(n, True) for n in owner.CURRENT_SERVING_PHASES] + [
        make(n) for n in owner.POSTCLOSE_PHASES
    ]
    work = postclose.read_work(work_uri, client=storage, now=AFTER)

    first_state = asyncio.run(
        owner.resume(
            work["input_gcs_uri"],
            nodes=nodes,
            merge=lambda st, up: st.update(up),
            client=storage,
            postclose_only=True,
        )
    )
    assert calls == list(owner.POSTCLOSE_PHASES)
    assert first_state["sector_flow_summary"] == {"status": "ok"}
    assert first_state["pit_residual_shadow_summary"] == {"status": "ok", "rows": 40}
    for keys in observed_keys:
        assert "payload_source_observations" not in keys
        assert "paired_nav_atomic_inputs" not in keys

    # Written postclose checkpoints must be tiny compared to the serving checkpoint
    # and remain valid decode_pipeline_state_envelope artifacts for replay.
    sector_raw = storage.blob(root + "/phases/node_compute_sector_flow.json.gz").raw
    pit_raw = storage.blob(root + "/phases/node_compute_pit_residual_shadow.json.gz").raw
    assert len(sector_raw) < len(serving_raw) * 0.1
    assert len(pit_raw) < len(serving_raw) * 0.1
    redecoded = owner.decode_pipeline_state_envelope(pit_raw)["state"]
    assert redecoded["pit_residual_shadow_summary"] == {"status": "ok", "rows": 40}

    # Idempotent replay reads the sealed postclose checkpoint without re-running nodes.
    second_state = asyncio.run(
        owner.resume(
            work["input_gcs_uri"],
            nodes=nodes,
            merge=lambda st, up: st.update(up),
            client=storage,
            postclose_only=True,
        )
    )
    assert calls == list(owner.POSTCLOSE_PHASES)
    assert second_state["pit_residual_shadow_summary"] == {"status": "ok", "rows": 40}
    assert second_state["sector_flow_summary"] == {"status": "ok"}


def test_postclose_streaming_reader_still_rejects_tampered_source_hash(f, monkeypatch):
    storage, root, _, expected_state, work_uri, _ = _build_heavy_postclose_fixture(
        f, monkeypatch, n_symbols=5, n_days=10
    )

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return AFTER

    monkeypatch.setattr(owner, "datetime", Clock)

    # Tamper with a sealed prediction inside node_write_d1.json.gz.
    tampered = json.loads(gzip.decompress(storage.blob(root + "/phases/node_write_d1.json.gz").raw))
    tampered["state"]["predictions"]["2300"]["score"] = 9.999
    storage.blob(root + "/phases/node_write_d1.json.gz").raw = owner.encode_pipeline_state_envelope(tampered)
    storage.blob(root + "/phases/node_write_d1.json.gz").generation += 1

    async def dummy(st):
        pytest.fail("tampered state must never reach node execution")

    nodes = []
    for name in owner.CURRENT_SERVING_PHASES + owner.POSTCLOSE_PHASES:
        async def _n(st):
            return await dummy(st)
        _n.__name__ = name
        nodes.append(_n)

    work = postclose.read_work(work_uri, client=storage, now=AFTER)
    with pytest.raises(ValueError, match="premarket_phase_checkpoint_source_changed"):
        asyncio.run(
            owner.resume(
                work["input_gcs_uri"],
                nodes=nodes,
                merge=lambda st, up: st.update(up),
                client=storage,
                postclose_only=True,
            )
        )


def test_run_pipeline_v2_postclose_releases_state_while_preserving_terminal_result(monkeypatch):
    from graphs import daily_pipeline_v2 as graph

    captured_state: dict = {
        "run_date": "2026-10-01",
        "producer_run_id": "root",
        "premarket_execution_scope": "postclose",
        "predictions": {"2330": {"score": 0.5}},
        "payloads": [{"symbol": "2330"}],
        "metrics": {
            "prediction_seed_symbols": 1,
            "prediction_symbols": 1,
            "predictions_written": 1,
            "prediction_symbol_closure_passed": True,
            "incomplete_active_model_symbols": 0,
            "recommendation_seed_rows": 1,
            "recommendation_closed_rows": 1,
            "recommendation_row_closure_passed": True,
        },
        "errors": [],
        "paired_nav_collection": {"status": "allocation_context_frozen", "snapshot_id": "snap-1"},
    }

    async def fake_resume(input_uri, *, nodes, merge, postclose_only):
        assert postclose_only is True
        return captured_state

    monkeypatch.setattr(owner, "resume", fake_resume)
    result = asyncio.run(graph.run_pipeline_v2_postclose("gs://bucket/morning-input.json"))

    assert result["status"] == "completed"
    assert result["run_date"] == "2026-10-01"
    assert result["metrics"]["predictions_written"] == 1
    assert result["paired_nav_collection"] == {
        "status": "allocation_context_frozen",
        "snapshot_id": "snap-1",
    }
    # State dict cleared in finally so large references do not linger after terminal result creation.
    assert captured_state == {}
