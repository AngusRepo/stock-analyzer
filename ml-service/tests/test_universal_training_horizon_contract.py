"""Contract tests for Card #194 universal_training label_horizon_days fail-closed guard."""
from __future__ import annotations

import io
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from app import features, universal_training


class MemoryBucket:
    def __init__(self):
        self.files = {}

    def blob(self, name):
        bucket = self

        class Blob:
            def upload_from_file(self, stream, **kwargs):
                bucket.files[name] = stream.read()

            def upload_from_string(self, value, **kwargs):
                bucket.files[name] = value

        return Blob()


def _prep_fixture(monkeypatch):
    dates = [(date(2026, 1, 1) + timedelta(days=i)).isoformat() for i in range(65)]
    monkeypatch.setattr(features, "FEATURE_COLS", ["return_1d"])
    monkeypatch.setattr(features, "TIMESFM_L175_FEATURE_COLS", [])
    frame = pl.DataFrame(
        {
            "date": dates,
            "return_1d": [0.0] * 65,
            "target_5d": [0.01] * 60 + [None] * 5,
            "target_dir": pl.Series([None] * 65, dtype=pl.Float64),
        }
    )
    monkeypatch.setattr(features, "build_feature_matrix", lambda *a, **k: frame)
    payload = {
        "symbol": "TEST",
        "prices": [{"date": day, "open": 100.0, "close": 100.0} for day in dates],
    }
    return dates, payload


def test_prep_universal_batch_horizon_5_matches_default_row_for_row(monkeypatch):
    dates, payload = _prep_fixture(monkeypatch)

    buckets = {}
    for key, horizon in (("default", None), ("explicit_5", 5)):
        bucket = MemoryBucket()
        monkeypatch.setattr(universal_training, "_get_bucket", lambda b=bucket: b)
        kwargs = {"payloads": [payload], "gcs_prefix": f"local-{key}"}
        if horizon is not None:
            kwargs["label_horizon_days"] = horizon
        req = universal_training.UniversalPrepRequest(**kwargs)
        result = universal_training.prep_universal_batch(req)
        assert result["rows"] == 60
        with np.load(io.BytesIO(bucket.files[f"local-{key}/prep/batch_0.npz"]), allow_pickle=True) as saved:
            buckets[key] = {k: saved[k].copy() for k in ("X", "y", "target_returns", "dates", "label_known_dates")}

    assert buckets["explicit_5"]["label_known_dates"].tolist() == dates[5:]
    for col in ("X", "y", "target_returns", "dates", "label_known_dates"):
        np.testing.assert_array_equal(buckets["explicit_5"][col], buckets["default"][col])


@pytest.mark.parametrize("bad_horizon", [10, 0, -5, 1])
def test_prep_universal_batch_fails_closed_on_unsupported_label_horizon(monkeypatch, bad_horizon):
    _, payload = _prep_fixture(monkeypatch)
    bucket = MemoryBucket()
    monkeypatch.setattr(universal_training, "_get_bucket", lambda: bucket)

    req = universal_training.UniversalPrepRequest(
        payloads=[payload],
        gcs_prefix="local-bad-horizon",
        label_horizon_days=bad_horizon,
    )
    with pytest.raises(ValueError, match=f"^universal_training_label_horizon_unsupported:{bad_horizon}$"):
        universal_training.prep_universal_batch(req)
    assert not bucket.files


def test_resolve_supported_label_horizon_rejects_bool():
    with pytest.raises(ValueError, match=r"^universal_training_label_horizon_unsupported:True$"):
        universal_training._resolve_supported_label_horizon(True)

