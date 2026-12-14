"""Card #195 Part B tests: measured_phase logging contracts and defer_prep bit-exact parity."""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
from datetime import date
from pathlib import Path

import pytest

from services import pipeline_input_events as pie
from services.prep_compact_rows import CompactRows, materialize_prep_payload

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
        "measured_phase('defer_prep.encode')",
        "measured_phase('defer_prep.gzip')",
        "measured_phase('defer_prep.upload')",
        "measured_phase('defer_prep.dispatch')",
    ):
        assert phase in pie_src, f"missing {phase} in pipeline_input_events.py"


def test_part_b_defer_prep_outputs_are_bit_exact_and_emit_phase_logs(monkeypatch, caplog):
    payloads = _sample_payloads()
    expected_refs = []
    expected_gz_by_path = {}
    for p in payloads:
        # CompactRows fail-closed guard must remain intact
        with pytest.raises(TypeError, match="compact_rows_not_expanded"):
            pie.encoded(p)
        raw = pie.encoded(materialize_prep_payload(p))
        gz = gzip.compress(raw, mtime=0)
        sha = hashlib.sha256(gz).hexdigest()
        path = pie.PREFIX + "batches/" + sha + ".json.gz"
        expected_refs.append({"path": path, "sha256": sha})
        expected_gz_by_path[path] = gz

    store = _FakeBucket()
    monkeypatch.setenv("ML_CONTROLLER_PUBLIC_URL", "https://controller.example")
    monkeypatch.setattr(pie, "bucket", lambda: store)
    monkeypatch.setattr(pie, "_launch_missing_prep", lambda *a, **k: None)
    state = {"producer_run_id": "run-195-parity", "run_date": "2026-12-04"}

    with caplog.at_level(logging.INFO, logger="runtime_phase"):
        with pie.input_context(state, "gs://fake-bucket/state.json.gz"):
            with pytest.raises(pie.InputDeferred) as exc_info:
                pie.defer_prep(
                    payloads=payloads,
                    receipt_template={"profile": "r33"},
                    lock_key="retrain:universal",
                    lock_run_id="run-195-parity",
                )

    stage_path = exc_info.value.path
    stage_doc = json.loads(store.objects[stage_path].decode("utf-8"))
    assert stage_doc["spec"]["batches"] == expected_refs
    for path, expected_gz in expected_gz_by_path.items():
        assert store.objects[path] == expected_gz

    phase_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    for phase in (
        "phase=defer_prep.persist_batches",
        "phase=defer_prep.encode",
        "phase=defer_prep.gzip",
        "phase=defer_prep.upload",
        "phase=defer_prep.dispatch",
    ):
        assert phase in phase_logs
