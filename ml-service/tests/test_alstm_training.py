"""app.alstm_training end to end on a synthetic sealed prep + price capture in a fake bucket: the fold run
(OOF artifact, metadata binding norm stats and the capture), the fixed-epoch full fit, the controller's
metadata contract, and the serving round trip from the saved artifact."""
from __future__ import annotations

import hashlib
import io
import json

import numpy as np
import pytest

torch = pytest.importorskip("torch")
pl = pytest.importorskip("polars")

from app import alstm_family as fam  # noqa: E402
from app import alstm_training as training  # noqa: E402

N_DAY, N_SYM, HORIZON = 100, 10, 5
PREFIX = "universal/test_prep"
CAPTURE = "captures/c1"


class _Blob:
    def __init__(self, store, key):
        self.store, self.key = store, key

    def exists(self):
        return self.key in self.store

    def download_as_bytes(self):
        return self.store[self.key]

    def upload_from_string(self, data, content_type=None, **_):
        self.store[self.key] = data.encode() if isinstance(data, str) else bytes(data)


class _Bucket:
    def __init__(self):
        self.store: dict[str, bytes] = {}

    def blob(self, key):
        return _Blob(self.store, key)


def _days(n=N_DAY + HORIZON):
    return [str(np.datetime64("2026-01-01") + i) for i in range(n)]


def _fields(seed=0):
    rng = np.random.default_rng(seed)
    close = 50 * np.exp(np.cumsum(rng.normal(0, 0.02, (N_DAY, N_SYM)), axis=0))
    factor = np.ones((N_DAY, N_SYM)) * 1.1
    volume = rng.integers(1_000, 10_000, (N_DAY, N_SYM)).astype(float)
    return {"close": close, "adj_close": close * factor, "open": close * 0.99, "adj_open": close * 0.99 * factor,
            "high": close * 1.02, "low": close * 0.97, "volume": volume, "value": volume * close}


def _sealed_prep(bucket, fields):
    days, symbols = _days(), [f"{1000 + j}" for j in range(N_SYM)]
    checksums = {}
    for name in fam.CAPTURE_FIELDS:
        frame = pl.DataFrame({"date": days[:N_DAY], **{s: fields[name][:, j] for j, s in enumerate(symbols)}})
        buf = io.BytesIO()
        frame.write_parquet(buf)
        bucket.store[f"{CAPTURE}/{name}.parquet"] = buf.getvalue()
        checksums[name] = hashlib.sha256(buf.getvalue()).hexdigest()
    rng = np.random.default_rng(3)
    d = np.repeat(np.array(days[:N_DAY]), N_SYM)
    batch = {"dates": d, "symbols": np.tile(np.array(symbols), N_DAY), "markets": np.full(len(d), "TWSE"),
             "target_returns": rng.normal(0, 0.02, len(d)),
             "label_known_dates": np.repeat(np.array(days[HORIZON:N_DAY + HORIZON]), N_SYM)}
    buf = io.BytesIO()
    np.savez(buf, **batch)
    path = f"{PREFIX}/prep/batch_0.npz"
    bucket.store[path] = buf.getvalue()
    manifest = {"status": "ready", "batch_rows": [len(d)],
                "output_checksums": {path: hashlib.sha256(buf.getvalue()).hexdigest()},
                "price_capture": {"capture_id": "c1", "capture_manifest_path": f"{CAPTURE}/manifest.json",
                                  "checksums": checksums, "date_max": days[N_DAY - 1]}}
    manifest["manifest_checksum"] = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    bucket.store[f"{PREFIX}/prep/manifest.json"] = json.dumps(manifest).encode()
    return days, symbols


@pytest.fixture
def prepared(monkeypatch):
    from app import prep_lineage
    monkeypatch.setattr(prep_lineage, "collect_prep_lineage", lambda bucket, **kw: {"gcs_prefix": kw["gcs_prefix"]})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)
    bucket = _Bucket()
    fields = _fields()
    days, symbols = _sealed_prep(bucket, fields)
    return bucket, fields, days, symbols


TINY = {"n_epochs": 3, "early_stop": 1, "full_fit_epochs": 2, "seed": 0, "device": "cpu", "torch_threads": 1}


def test_the_fold_run_writes_the_oof_and_binds_norm_stats_and_capture(prepared):
    bucket, _fields_, days, _symbols = prepared
    payload = {"generation_mode": "purged_oof", "gcs_prefix": PREFIX, "batch_count": 1,
               "train_start": days[0], "train_end": days[79], "test_start": days[85], "test_end": days[99],
               "label_horizon_days": HORIZON, "cohort_id": "c-test", "fold_id": "w0", "output_model_version": "v-fold",
               **TINY}
    got = training.train_alstm_universal(payload, bucket=bucket)
    meta = got["metadata"]
    assert got["artifact_path"] == "universal/alstm/v-fold.pt" and got["checksum"].startswith("sha256:")
    assert meta["artifact_schema"] == fam.ARTIFACT_SCHEMA and meta["input_contract"] == fam.INPUT_CONTRACT
    assert len(meta["input_normalization"]["median"]) == 360 and meta["input_normalization"]["clip"] == 3.0
    assert meta["price_capture"]["capture_id"] == "c1" and len(meta["price_capture"]["checksums"]) == 8
    split = meta["validation_split"]["early_stop_split"]
    assert split["inner_label_known_max"] < split["valid_start"]
    assert meta["fit_report"]["epochs_run"] <= 3 and meta["deployment_fit"] is None
    oof = got["oof_artifact"]
    assert oof["path"] == f"{PREFIX}/oof/c-test/w0/alstm.npz" and oof["rows"] == 15 * N_SYM
    assert got["ic_tracking"]["ALSTM"]["oos_samples"] == 15 * N_SYM
    from services.active8_release_model_profiles import alstm_metadata_blocker
    assert alstm_metadata_blocker(meta) is None


def test_the_fold_run_refuses_a_tampered_capture(prepared):
    bucket, *_ = prepared
    bucket.store[f"{CAPTURE}/volume.parquet"] += b"x"
    with pytest.raises(ValueError, match="alstm_price_capture_checksum_mismatch:volume"):
        training.build_inputs(lambda p: bucket.store[p], PREFIX, 1)


def test_the_full_fit_runs_two_epochs_and_serves_from_its_artifact(prepared):
    bucket, fields, days, symbols = prepared
    payload = {"generation_mode": "oof_full_fit_release", "gcs_prefix": PREFIX, "batch_count": 1,
               "as_of_date": days[N_DAY - 1], "signal_date_max": days[N_DAY - 1 - HORIZON],
               "label_known_at_max": days[N_DAY - 1], "output_model_version": "v-full", **TINY}
    got = training.train_alstm_universal(payload, bucket=bucket)
    meta = got["metadata"]
    assert meta["fit_report"]["epochs_run"] == 2 and meta["fit_report"]["stop_reason"] == "fixed_epochs"
    assert meta["deployment_fit"]["validation_split"] is None and meta["validation_split"] is None
    assert meta["deployment_fit"]["label_known_date_max"] == days[N_DAY - 1]
    assert meta["deployment_fit"]["rows"] == (N_DAY - HORIZON) * N_SYM  # the explicit full-fit scope
    assert got["oof_artifact"] is None and got["ic_tracking"] == {}
    entry = {"gcs_path": got["artifact_path"], "checksum": got["checksum"], "version": "v-full"}
    payloads = [{"symbol": s, "prices": [{"date": days[i], **{n: float(fields[n][i, j]) for n in fam.CAPTURE_FIELDS}}
                                         for i in range(N_DAY)]} for j, s in enumerate(symbols)]
    served = training.alstm_batch_predict(payloads, signal_date=days[N_DAY - 1], entry=entry, bucket=bucket,
                                          expected_sessions=days[:N_DAY])
    assert served["n_success"] == N_SYM and served["version"] == "v-full"
    # The same model on the training panel's signal-day windows gives the same scores.
    model, norm = training.load_serving_model(bucket, entry)
    panel = fam.build_panel(fields)
    win = fam.Windows(panel, np.arange(N_SYM), np.full(N_SYM, fam.PAD + N_DAY - 1))
    win.set_norm(norm["median"], norm["scale"])
    expected = fam.predict(model, win, np.arange(N_SYM))
    assert np.allclose([r["raw_score"] for r in served["results"]], expected, atol=1e-6)
    bad = {**entry, "checksum": "sha256:" + "0" * 64}
    with pytest.raises(ValueError, match="alstm_serving_artifact_checksum_mismatch"):
        training.load_serving_model(bucket, bad)


def test_a_fold_needs_explicit_ranges():
    with pytest.raises(ValueError, match="alstm_requires_purged_oof_fold_or_full_fit"):
        training.train_alstm_universal({"generation_mode": "purged_oof"}, read_bytes=lambda p: b"", save=False)


def test_device_fails_fast_when_cuda_is_requested_but_missing(monkeypatch):
    import pytest
    import torch
    from app import alstm_training
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    with pytest.raises(RuntimeError, match="alstm_cuda_requested_but_unavailable"):
        alstm_training._device({"device": "cuda"})
    assert alstm_training._device({"device": "cpu"}).type == "cpu"
    assert alstm_training._device({}).type == "cpu"
