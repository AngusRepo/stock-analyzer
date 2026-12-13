"""Card #195 Parts B & C tests: measured_phase logging contracts and defer_prep bit-exact parity."""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
from datetime import date
from pathlib import Path

import pytest

from services import pipeline_input_events as pie
from services.prep_compact_rows import (
    CompactRows,
    encode_and_gzip_ipc_prep_payload,
    materialize_prep_payload,
    pack_ipc_prep_payload,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeBlob:
    def __init__(self, store: _FakeBucket, name: str):
        self._store = store
        self.name = name
        self.generation = 1

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if if_generation_match == 0 and self.name in self._store.objects:
            from google.api_core.exceptions import PreconditionFailed
            raise PreconditionFailed("exists")
        self._store.objects[self.name] = raw

    def download_as_bytes(self):
        if self.name not in self._store.objects:
            from google.api_core.exceptions import NotFound
            raise NotFound(self.name)
        return self._store.objects[self.name]


class _FakeBucket:
    def __init__(self, name: str = "fake-bucket"):
        self.name = name
        self.objects: dict[str, bytes] = {}

    def blob(self, path: str) -> _FakeBlob:
        return _FakeBlob(self, path)


def _sample_payloads() -> list[dict]:
    payloads = []
    for batch_idx in range(3):
        prices = [
            {"date": "2026-12-04", "close": 100.25 + batch_idx, "volume": 1000 * (batch_idx + 1), "note": "台積電"},
            {"date": "2026-12-05", "close": -0.0, "volume": 2000, "extra": date(2026, 12, 5)},
        ]
        indicators = [{"date": "2026-12-04", "rsi14": 55.123456789, "ma5": None}]
        chips = [{"date": "2026-12-04", "foreign_net": -12.5 * (batch_idx + 1)}]
        ts_rows = {"2026-12-04": {"eps": 3.5 + batch_idx, "pe": 14.2}}
        payloads.append({
            "batch_index": batch_idx,
            "payloads": [
                {
                    "stock_id": 100 + batch_idx,
                    "symbol": f"233{batch_idx}",
                    "prices": CompactRows(prices),
                    "indicators": CompactRows(indicators),
                    "chips": CompactRows(chips),
                    "sentiment_scores": [],
                }
            ],
            "per_stock_ts_map": {str(100 + batch_idx): CompactRows(ts_rows)},
            "shared_market_history": {"vix": [17.5, 18.2]},
        })
    return payloads


def test_part_b_measured_phase_contract_in_retrain_trigger_and_defer_prep():
    rt_src = (REPO_ROOT / "ml-controller" / "routers" / "retrain_trigger.py").read_text(encoding="utf-8")
    for phase in (
        'measured_phase("prep_capture.price")',
        'measured_phase("prep_capture.institutional")',
        'measured_phase("prep_capture.market_cap")',
        'measured_phase("prep_capture.auxiliary")',
        'measured_phase("prep_capture.long_sources")',
        'measured_phase("prep_capture.global")',
    ):
        assert phase in rt_src, f"missing {phase} in retrain_trigger.py"

    pie_src = (REPO_ROOT / "ml-controller" / "services" / "pipeline_input_events.py").read_text(encoding="utf-8")
    for phase in (
        "measured_phase('defer_prep.persist_batches')",
        "measured_phase('defer_prep.encode_gzip')",
        "measured_phase('defer_prep.upload')",
        "measured_phase('defer_prep.dispatch')",
    ):
        assert phase in pie_src, f"missing {phase} in pipeline_input_events.py"


def test_part_c_ipc_helper_is_bit_exact_and_preserves_compact_rows_guard():
    payloads = _sample_payloads()
    for p in payloads:
        # CompactRows fail-closed guard must remain intact
        with pytest.raises(TypeError, match="compact_rows_not_expanded"):
            pie.encoded(p)
        expected_raw = pie.encoded(materialize_prep_payload(p))
        expected_gz = gzip.compress(expected_raw, mtime=0)
        expected_sha = hashlib.sha256(expected_gz).hexdigest()

        gz, sha, timings = encode_and_gzip_ipc_prep_payload(pack_ipc_prep_payload(p))
        assert gz == expected_gz
        assert sha == expected_sha
        assert set(timings) == {"materialize_s", "encode_s", "gzip_s"}


def test_part_b_and_c_defer_prep_process_pool_matches_thread_pool_bit_exact(monkeypatch, caplog):
    def _run_defer(workers_env: str):
        store = _FakeBucket()
        monkeypatch.setenv("STOCKVISION_DEFER_PREP_PROCESS_WORKERS", workers_env)
        monkeypatch.setenv("ML_CONTROLLER_PUBLIC_URL", "https://controller.example")
        monkeypatch.setattr(pie, "bucket", lambda: store)
        monkeypatch.setattr(pie, "_launch_missing_prep", lambda *a, **k: None)
        state = {"producer_run_id": "run-195-parity", "run_date": "2026-12-04"}
        with pie.input_context(state, "gs://fake-bucket/state.json.gz"):
            with pytest.raises(pie.InputDeferred) as exc_info:
                pie.defer_prep(
                    payloads=_sample_payloads(),
                    receipt_template={"profile": "r33"},
                    lock_key="retrain:universal",
                    lock_run_id="run-195-parity",
                )
        return exc_info.value.path, store.objects

    with caplog.at_level(logging.INFO, logger="runtime_phase"):
        thread_path, thread_objects = _run_defer("0")
        proc_path, proc_objects = _run_defer("2")

    assert proc_path == thread_path
    assert set(proc_objects.keys()) == set(thread_objects.keys())
    for key in sorted(thread_objects):
        assert proc_objects[key] == thread_objects[key], f"bytes differ for {key}"
        assert hashlib.sha256(proc_objects[key]).hexdigest() == hashlib.sha256(thread_objects[key]).hexdigest()

    stage_doc = json.loads(proc_objects[proc_path].decode("utf-8"))
    assert len(stage_doc["spec"]["batches"]) == 3
    for ref in stage_doc["spec"]["batches"]:
        raw_gz = proc_objects[ref["path"]]
        assert hashlib.sha256(raw_gz).hexdigest() == ref["sha256"]

    phase_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert "phase=defer_prep.persist_batches" in phase_logs
    assert "phase=defer_prep.encode_gzip" in phase_logs
    assert "phase=defer_prep.upload" in phase_logs
    assert "phase=defer_prep.dispatch" in phase_logs
