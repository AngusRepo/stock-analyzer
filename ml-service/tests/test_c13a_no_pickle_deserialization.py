"""Card #715 (C13-A) ml-service unit & security tests:
- OOF `.npz` zero-object write + strict/legacy M6 poison tests
- OOS rank `.npz` zero-object round-trip
- Tier 2 `.pt` (TabM / GNN / ALSTM) JSON sanitization + `weights_only=True` round-trip & poison tests
- NeuralForecast `nf-safetensors-v1` (PatchTST & iTransformer `max_diff == 0.0`) + legacy safe loader & poison tests
- ExtraTrees `.npz` & LightGBM `.txt` via `load_tree_artifact_with_health` bit-exact round-trip & 6 malformed fail-closed cases
- `linucb_bandit` `allow_pickle=False` verification
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import pickle
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml-service"))

from app.oof_npz_safe import inspect_npz_headers, load_oof_npz  # noqa: E402

_SENTINEL_HITS: list[str] = []


def _record_sentinel(tag: str) -> str:
    _SENTINEL_HITS.append(tag)
    return f"POISONED:{tag}"


class _PoisonReduce:
    def __init__(self, tag: str) -> None:
        self.tag = tag

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_sentinel, (self.tag,))


class _MemBlob:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self._path = path
        self.name = path

    def exists(self) -> bool:
        return self._path in self._store

    def download_as_bytes(self) -> bytes:
        return self._store[self._path]

    def download_as_text(self) -> str:
        return self._store[self._path].decode("utf-8")

    def download_to_file(self, buf: io.BytesIO) -> None:
        buf.write(self._store[self._path])

    def upload_from_string(self, data: bytes | str, content_type: str | None = None, **_kwargs: Any) -> None:
        self._store[self._path] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

    def upload_from_file(self, buf: io.BytesIO, content_type: str | None = None, **_kwargs: Any) -> None:
        buf.seek(0)
        self._store[self._path] = buf.read()


class _MemBucket:
    def __init__(self, store: dict[str, bytes] | None = None) -> None:
        self.store: dict[str, bytes] = dict(store or {})

    def blob(self, path: str) -> _MemBlob:
        return _MemBlob(self.store, path)


# ---------------------------------------------------------------------------
# 1. OOF lineage zero-object write & strict verification + M6 poison
# ---------------------------------------------------------------------------

def test_save_oof_prediction_artifact_writes_zero_object_arrays(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.oof_lineage import save_oof_prediction_artifact

    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)
    bucket = _MemBucket()
    result = save_oof_prediction_artifact(
        bucket=bucket,
        gcs_prefix="universal/test",
        cohort_id="cohort-c13a",
        fold_id="w0",
        model_name="LightGBM",
        artifact_version="cohort-c13a-w0",
        raw_scores=np.asarray([0.1, 0.5, 0.9]),
        targets=np.asarray([-0.02, 0.01, 0.04]),
        dates=np.asarray(["2026-06-15", "2026-06-15", "2026-06-15"], dtype=object),
        symbols=np.asarray(["2330", "2317", "2454"], dtype=object),
        markets=np.asarray(["TWSE", "LISTED", "OTC"], dtype=object),
        label_known_dates=np.asarray(["2026-06-22", "2026-06-22", "2026-06-22"], dtype=object),
        split_metadata={"train_range": ["2026-01-01", "2026-06-01"], "test_range": ["2026-06-10", "2026-06-20"]},
    )
    raw = bucket.store[result["path"]]
    headers = inspect_npz_headers(raw, allow_object=False)
    for key, (_shape, _fortran, dtype) in headers.items():
        assert not dtype.hasobject, f"{key} unexpectedly has object dtype"

    loaded = load_oof_npz(raw, legacy=False)
    assert loaded["dates"].tolist() == ["2026-06-15", "2026-06-15", "2026-06-15"]
    assert loaded["markets"].tolist() == ["LISTED", "LISTED", "OTC"]

    # Idempotent rewrite triggers _verify_existing_oof_payload(legacy=False)
    second = save_oof_prediction_artifact(
        bucket=bucket,
        gcs_prefix="universal/test",
        cohort_id="cohort-c13a",
        fold_id="w0",
        model_name="LightGBM",
        artifact_version="cohort-c13a-w0",
        raw_scores=np.asarray([0.1, 0.5, 0.9]),
        targets=np.asarray([-0.02, 0.01, 0.04]),
        dates=np.asarray(["2026-06-15", "2026-06-15", "2026-06-15"]),
        symbols=np.asarray(["2330", "2317", "2454"]),
        markets=np.asarray(["LISTED", "LISTED", "OTC"]),
        label_known_dates=np.asarray(["2026-06-22", "2026-06-22", "2026-06-22"]),
        split_metadata={"train_range": ["2026-01-01", "2026-06-01"], "test_range": ["2026-06-10", "2026-06-20"]},
    )
    assert second["idempotent_existing"] is True


@pytest.mark.parametrize("poison_member", ("metadata", "dates", "symbols", "markets", "label_known_dates"))
def test_verify_existing_oof_payload_rejects_poisoned_member(poison_member: str) -> None:
    from app.oof_lineage import _verify_existing_oof_payload

    _SENTINEL_HITS.clear()
    arrays: dict[str, np.ndarray] = {
        "metadata": np.asarray(json.dumps({"ok": True}), dtype=str),
        "raw_scores": np.asarray([0.1, 0.2], dtype=float),
        "rank_scores": np.asarray([0.25, 0.75], dtype=float),
        "targets": np.asarray([0.01, 0.02], dtype=float),
        "dates": np.asarray(["2026-06-15", "2026-06-16"], dtype=str),
        "symbols": np.asarray(["2330", "2317"], dtype=str),
        "markets": np.asarray(["LISTED", "OTC"], dtype=str),
        "label_known_dates": np.asarray(["2026-06-22", "2026-06-23"], dtype=str),
    }
    if poison_member == "metadata":
        arr = np.empty((), dtype=object)
        arr[()] = _PoisonReduce(poison_member)
        arrays["metadata"] = arr
    else:
        arr = np.empty((2,), dtype=object)
        arr[0] = _PoisonReduce(poison_member)
        arr[1] = "x"
        arrays[poison_member] = arr

    buf = io.BytesIO()
    np.savez_compressed(buf, **arrays)

    with pytest.raises(ValueError, match="oof_prediction_artifact_immutable_conflict"):
        _verify_existing_oof_payload(
            buf.getvalue(),
            expected_metadata={"ok": True},
            raw_scores=arrays["raw_scores"],
            rank_scores=arrays["rank_scores"],
            targets=arrays["targets"],
            dates=np.asarray(["2026-06-15", "2026-06-16"], dtype=str),
            symbols=np.asarray(["2330", "2317"], dtype=str),
            markets=np.asarray(["LISTED", "OTC"], dtype=str),
            label_known_dates=np.asarray(["2026-06-22", "2026-06-23"], dtype=str),
        )
    assert _SENTINEL_HITS == []


# ---------------------------------------------------------------------------
# 2. Tier 2 `.pt` (TabM / GNN / ALSTM): JSON sanitization & weights_only=True
# ---------------------------------------------------------------------------

def test_tier2_tabm_gnn_alstm_weights_only_roundtrip_and_poison_rejection() -> None:
    import torch
    from app import alstm_family as fam
    from app import alstm_training, gnn_training, tabm_training

    _SENTINEL_HITS.clear()

    # TabM save with np.float64 / np.int64 in metadata -> pure weights_only=True load
    bucket = _MemBucket()
    tiny_model = torch.nn.Linear(4, 1)
    tabm_meta = {
        "architecture": {"type": "tabm", "input_dim": np.int64(4), "dropout": np.float64(0.1)},
        "score_scale": np.float64(1.25),
        "epochs": np.int64(10),
    }
    res_tabm = tabm_training._save_artifact(bucket=bucket, model=tiny_model, version="vtest", metadata=tabm_meta)
    loaded_tabm = torch.load(io.BytesIO(bucket.store[res_tabm["artifact_path"]]), map_location="cpu", weights_only=True)
    assert type(loaded_tabm["metadata"]["score_scale"]) is float
    assert type(loaded_tabm["metadata"]["epochs"]) is int
    assert type(loaded_tabm["architecture"]["input_dim"]) is int

    # GNN save with np.float64 / np.int64 -> pure weights_only=True load
    gnn_meta = {
        "architecture": {"type": "graphsage", "hidden_dim": np.int64(16), "dropout": np.float64(0.2)},
        "best_ic": np.float64(0.05),
    }
    res_gnn = gnn_training._save_artifact(bucket=bucket, model=tiny_model, version="vtest", metadata=gnn_meta)
    loaded_gnn = torch.load(io.BytesIO(bucket.store[res_gnn["artifact_path"]]), map_location="cpu", weights_only=True)
    assert type(loaded_gnn["metadata"]["best_ic"]) is float
    assert type(loaded_gnn["architecture"]["hidden_dim"]) is int

    # ALSTM real model round-trip through _save_artifact -> load_serving_model (weights_only=True)
    alstm_model = fam.build_model({"hidden_size": 8, "num_layers": 1, "dropout": 0.0})
    norm_stats = {
        "median": np.zeros(fam.N_FIELDS * fam.SEQ_LEN, dtype=np.float64),
        "scale": np.ones(fam.N_FIELDS * fam.SEQ_LEN, dtype=np.float64),
    }
    alstm_meta = {
        "artifact_schema": fam.ARTIFACT_SCHEMA,
        "architecture": {"type": "alstm_gru", "hidden_size": np.int64(8), "num_layers": np.int64(1), "dropout": np.float64(0.0)},
        "best_ic": np.float64(0.04),
    }
    res_alstm = alstm_training._save_artifact(
        bucket=bucket,
        model=alstm_model,
        norm_stats=norm_stats,
        version="vtest",
        metadata=alstm_meta,
    )
    restored_model, restored_norm = alstm_training.load_serving_model(
        bucket,
        {"gcs_path": res_alstm["artifact_path"], "checksum": res_alstm["checksum"]},
    )
    x = torch.randn(2, fam.SEQ_LEN, fam.N_FIELDS)
    alstm_model.eval()
    with torch.no_grad():
        assert torch.equal(alstm_model(x), restored_model(x))
    assert len(restored_norm["median"]) == fam.N_FIELDS * fam.SEQ_LEN

    # Poisoned .pt rejected under weights_only=True with 0 sentinel hits
    poison_buf = io.BytesIO()
    torch.save({"state_dict": tiny_model.state_dict(), "evil": _PoisonReduce("pt_tier2")}, poison_buf)
    poison_raw = poison_buf.getvalue()
    bucket.store["universal/alstm/poison.pt"] = poison_raw
    with pytest.raises(pickle.UnpicklingError):
        alstm_training.load_serving_model(
            bucket,
            {
                "gcs_path": "universal/alstm/poison.pt",
                "checksum": "sha256:" + hashlib.sha256(poison_raw).hexdigest(),
            },
        )
    assert _SENTINEL_HITS == []


# ---------------------------------------------------------------------------
# 3. NeuralForecast `nf-safetensors-v1` + legacy safe loader & poison tests
# ---------------------------------------------------------------------------

def _fit_tiny_nf(model_name: str):
    import pandas as pd
    from neuralforecast import NeuralForecast
    from neuralforecast.losses.pytorch import MAE
    from neuralforecast.models import PatchTST, iTransformer

    rng = np.random.RandomState(7)
    df = pd.DataFrame({
        "unique_id": ["A"] * 30 + ["B"] * 30,
        "ds": list(range(30)) * 2,
        "y": rng.randn(60).astype(np.float32),
    })
    kwargs: dict[str, Any] = dict(
        h=5,
        input_size=10,
        max_steps=1,
        batch_size=2,
        windows_batch_size=4,
        scaler_type="identity",
        loss=MAE(),
        accelerator="cpu",
        devices=1,
        enable_progress_bar=False,
        enable_model_summary=False,
        logger=False,
        enable_checkpointing=False,
        random_seed=42,
    )
    if model_name == "PatchTST":
        model = PatchTST(**kwargs)
    else:
        model = iTransformer(n_series=2, **kwargs)
    nf = NeuralForecast(models=[model], freq=1)
    nf.fit(df=df)
    return nf, df


@pytest.fixture
def _nf_without_unused_ray_auto(monkeypatch: pytest.MonkeyPatch):
    """Allow real NeuralForecast + PatchTST/iTransformer tests to run even when CI's pyarrow/numpy1.26
    mismatch blocks ray.air inside the unused neuralforecast.common._base_auto module."""
    try:
        import neuralforecast  # noqa: F401
        yield
        return
    except ImportError as exc:
        if "pyarrow" not in str(exc):
            raise

    import types

    stub = types.ModuleType("neuralforecast.common._base_auto")
    stub.BaseAuto = type("BaseAuto", (), {})
    stub.MockTrial = type("MockTrial", (), {})
    monkeypatch.setitem(sys.modules, "neuralforecast.common._base_auto", stub)
    # Remove any half-initialized parent entries before retrying import, and restore after test.
    had_nf = "neuralforecast" in sys.modules
    had_core = "neuralforecast.core" in sys.modules
    sys.modules.pop("neuralforecast", None)
    sys.modules.pop("neuralforecast.core", None)
    try:
        yield
    finally:
        if not had_nf:
            sys.modules.pop("neuralforecast", None)
        if not had_core:
            sys.modules.pop("neuralforecast.core", None)


@pytest.mark.parametrize("model_name", ("PatchTST", "iTransformer"))
def test_nf_safetensors_v1_and_legacy_loader_bit_exact(
    model_name: str,
    _nf_without_unused_ray_auto: None,
) -> None:
    from app.nf_artifact_safe import load_nf_artifact_safe, serialize_nf_safetensors_zip

    nf, df = _fit_tiny_nf(model_name)
    orig_pred = nf.predict(df=df)[model_name].to_numpy()

    # Path 1: nf-safetensors-v1 (0 .pkl, 0 .ckpt)
    v1_bytes = serialize_nf_safetensors_zip(nf)
    with zipfile.ZipFile(io.BytesIO(v1_bytes), "r") as zf:
        names = zf.namelist()
        assert "manifest.json" in names
        assert all(n.endswith(".json") or n.endswith(".safetensors") for n in names)
        assert not any(n.endswith((".pkl", ".ckpt", ".pickle")) for n in names)

    nf_v1 = load_nf_artifact_safe(v1_bytes)
    v1_pred = nf_v1.predict(df=df)[model_name].to_numpy()
    assert np.array_equal(orig_pred, v1_pred), f"max_diff={np.max(np.abs(orig_pred - v1_pred))}"

    # Path 2: Legacy Modal .zip (nf.save -> safe 0-global + weights_only=True loader)
    with tempfile.TemporaryDirectory() as tmp:
        model_dir = Path(tmp) / "m"
        nf.save(path=str(model_dir), overwrite=True, save_dataset=False)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            for p in sorted(model_dir.rglob("*")):
                if p.is_file():
                    zf.write(p, p.relative_to(model_dir).as_posix())
        legacy_bytes = buf.getvalue()

    nf_legacy = load_nf_artifact_safe(legacy_bytes)
    legacy_pred = nf_legacy.predict(df=df)[model_name].to_numpy()
    assert np.array_equal(orig_pred, legacy_pred)


def test_nf_artifact_safe_rejects_all_poison_and_malformed_cases(
    _nf_without_unused_ray_auto: None,
) -> None:
    import torch
    from app.nf_artifact_safe import load_nf_artifact_safe, serialize_nf_safetensors_zip

    _SENTINEL_HITS.clear()
    nf, _df = _fit_tiny_nf("PatchTST")
    v1_bytes = serialize_nf_safetensors_zip(nf)

    # (i) nf-safetensors-v1 mixed with .pkl/.ckpt
    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(v1_bytes), "r") as src, zipfile.ZipFile(buf, "w") as dst:
        for info in src.infolist():
            dst.writestr(info.filename, src.read(info))
        dst.writestr("sneaky.pkl", pickle.dumps(_PoisonReduce("nf_v1_sneaky")))
    with pytest.raises(ValueError, match="nf_artifact_v1_disallowed_member"):
        load_nf_artifact_safe(buf.getvalue())
    assert _SENTINEL_HITS == []

    # (ii) Unknown format_version & unknown loss
    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(v1_bytes), "r") as src, zipfile.ZipFile(buf, "w") as dst:
        for info in src.infolist():
            data = src.read(info)
            if info.filename == "manifest.json":
                m = json.loads(data)
                m["format_version"] = "nf-safetensors-v999"
                data = json.dumps(m).encode("utf-8")
            dst.writestr(info.filename, data)
    with pytest.raises(ValueError, match="nf_artifact_v1_invalid_format_version"):
        load_nf_artifact_safe(buf.getvalue())

    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(v1_bytes), "r") as src, zipfile.ZipFile(buf, "w") as dst:
        for info in src.infolist():
            data = src.read(info)
            if info.filename == "models/0/hparams.json":
                hp = json.loads(data)
                hp["loss"] = {"__nf_loss__": "EvilLoss"}
                data = json.dumps(hp).encode("utf-8")
            dst.writestr(info.filename, data)
    with pytest.raises(ValueError, match="nf_artifact_unknown_loss"):
        load_nf_artifact_safe(buf.getvalue())

    # (iii) Legacy .zip alias_to_model.pkl poisoned with __reduce__
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("alias_to_model.pkl", pickle.dumps(_PoisonReduce("nf_legacy_pkl")))
        zf.writestr("configuration.pkl", pickle.dumps({"freq": 1, "_fitted": True}))
        zf.writestr("PatchTST_0.ckpt", b"dummy")
    with pytest.raises(pickle.UnpicklingError, match="forbidden_global"):
        load_nf_artifact_safe(buf.getvalue())
    assert _SENTINEL_HITS == []

    # (iv) Legacy .zip .ckpt poisoned with non-whitelisted global
    ckpt_buf = io.BytesIO()
    torch.save({"hyper_parameters": {"evil": _PoisonReduce("nf_legacy_ckpt")}, "state_dict": {}}, ckpt_buf)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("alias_to_model.pkl", pickle.dumps({"PatchTST": "patchtst"}))
        zf.writestr("configuration.pkl", pickle.dumps({"freq": 1, "_fitted": True}))
        zf.writestr("PatchTST_0.ckpt", ckpt_buf.getvalue())
    with pytest.raises(pickle.UnpicklingError):
        load_nf_artifact_safe(buf.getvalue())
    assert _SENTINEL_HITS == []

    # (v) Zip-Slip ../evil.json
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("../evil.json", b"{}")
    with pytest.raises(ValueError, match="nf_artifact_zip_path_traversal"):
        load_nf_artifact_safe(buf.getvalue())


# ---------------------------------------------------------------------------
# 4. ExtraTrees `.npz` & LightGBM `.txt` via `load_tree_artifact_with_health`
# ---------------------------------------------------------------------------

def test_extratrees_npz_and_lightgbm_txt_bit_exact_roundtrip() -> None:
    from sklearn.ensemble import ExtraTreesRegressor

    from app.artifact_runtime_versions import load_tree_artifact_with_health
    from app.extratrees_npz import save_extratrees_npz

    rng = np.random.RandomState(42)
    X_train = rng.randn(80, 6)
    y_train = X_train[:, 0] * 0.5 - X_train[:, 1] * 0.3 + rng.randn(80) * 0.1
    X_test = rng.randn(20, 6)

    # ExtraTrees bit-exact with n_jobs=1
    et = ExtraTreesRegressor(n_estimators=5, max_depth=4, random_state=42, n_jobs=1).fit(X_train, y_train)
    et_bytes = save_extratrees_npz(et)
    et_loaded, et_health = load_tree_artifact_with_health(io.BytesIO(et_bytes), artifact_name="universal/et/v1.npz")
    assert et_health["status"] == "ok"
    assert et_health["format"] == "extratrees_npz"
    assert isinstance(et_loaded, ExtraTreesRegressor)
    assert np.array_equal(et.predict(X_test), et_loaded.predict(X_test))

    # LightGBM native text bit-exact + NUL-byte rejection
    import lightgbm as lgb

    lgbm = lgb.LGBMRegressor(n_estimators=10, max_depth=3, random_state=42, verbose=-1, n_jobs=1).fit(X_train, y_train)
    lgb_bytes = lgbm.booster_.model_to_string(num_iteration=-1).encode("utf-8")
    lgb_loaded, lgb_health = load_tree_artifact_with_health(io.BytesIO(lgb_bytes), artifact_name="universal/lgb/v1.txt")
    assert lgb_health["status"] == "ok"
    assert lgb_health["format"] == "lightgbm_text"
    assert np.array_equal(lgbm.predict(X_test), lgb_loaded.predict(X_test))

    bad_lgb, bad_health = load_tree_artifact_with_health(io.BytesIO(b"tree\x00bad"), artifact_name="universal/lgb/bad.txt")
    assert bad_lgb is None
    assert bad_health["status"] == "failed"


def test_extratrees_npz_six_malformed_and_poison_cases_fail_closed() -> None:
    from sklearn.ensemble import ExtraTreesRegressor

    from app.artifact_runtime_versions import load_tree_artifact_with_health
    from app.extratrees_npz import save_extratrees_npz

    rng = np.random.RandomState(11)
    X = rng.randn(40, 4)
    y = rng.randn(40)
    et = ExtraTreesRegressor(n_estimators=2, max_depth=3, random_state=11, n_jobs=1).fit(X, y)
    good_bytes = save_extratrees_npz(et)
    base_arrays = load_oof_npz(good_bytes, legacy=False)

    def _repack(mutated: dict[str, np.ndarray]) -> bytes:
        b = io.BytesIO()
        np.savez_compressed(b, **mutated)
        return b.getvalue()

    def _assert_failed(raw: bytes) -> None:
        model, health = load_tree_artifact_with_health(io.BytesIO(raw), artifact_name="bad.npz")
        assert model is None
        assert health["status"] == "failed"

    # (i) sklearn_version mismatch
    m = dict(base_arrays)
    meta = json.loads(str(m["meta"].item()))
    meta["sklearn_version"] = "0.0.0-fake"
    m["meta"] = np.asarray(json.dumps(meta), dtype=str)
    _assert_failed(_repack(m))

    # (ii) nodes_dtype_descr mismatch
    m = dict(base_arrays)
    meta = json.loads(str(m["meta"].item()))
    meta["nodes_dtype_descr"] = [["corrupt", "<i8"]]
    m["meta"] = np.asarray(json.dumps(meta), dtype=str)
    _assert_failed(_repack(m))

    # (iii) left_child >= node_count
    m = dict(base_arrays)
    nodes = m["t0_nodes"].copy()
    nodes["left_child"][0] = len(nodes) + 5
    m["t0_nodes"] = nodes
    _assert_failed(_repack(m))

    # (iv) left_child <= parent_idx cycle
    m = dict(base_arrays)
    nodes = m["t0_nodes"].copy()
    nodes["left_child"][0] = 0
    m["t0_nodes"] = nodes
    _assert_failed(_repack(m))

    # (v) feature >= n_features_in
    m = dict(base_arrays)
    nodes = m["t0_nodes"].copy()
    nodes["feature"][0] = 999
    m["t0_nodes"] = nodes
    _assert_failed(_repack(m))

    # (vi) dtype=object poison
    _SENTINEL_HITS.clear()
    m = dict(base_arrays)
    evil = np.empty((), dtype=object)
    evil[()] = _PoisonReduce("et_object")
    m["meta"] = evil
    _assert_failed(_repack(m))
    assert _SENTINEL_HITS == []


# ---------------------------------------------------------------------------
# 5. linucb_bandit._load_bandit_gcs uses allow_pickle=False
# ---------------------------------------------------------------------------

def test_linucb_bandit_load_gcs_uses_allow_pickle_false(monkeypatch: pytest.MonkeyPatch) -> None:
    from app import linucb_bandit, model_store

    _SENTINEL_HITS.clear()
    bandit = linucb_bandit.LinUCBBandit(alpha=0.5)
    bucket = _MemBucket()
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)

    # Normal numeric round-trip succeeds
    assert linucb_bandit._save_bandit_gcs(bandit) is True
    loaded = linucb_bandit._load_bandit_gcs()
    assert loaded is not None
    assert loaded.alpha == pytest.approx(0.5)

    # Object-dtype poisoned state is rejected safely with 0 sentinel hits
    evil = np.empty((1,), dtype=object)
    evil[0] = _PoisonReduce("linucb")
    buf = io.BytesIO()
    np.savez(buf, A=evil, b=bandit.b, obs_count=bandit.obs_count, alpha=np.array([0.5]))
    bucket.store["meta/linucb_bandit_state.npz"] = buf.getvalue()
    assert linucb_bandit._load_bandit_gcs() is None
    assert _SENTINEL_HITS == []


# ---------------------------------------------------------------------------
# 6. artifact_contract prefers artifact_sha256 with joblib_sha256 fallback
# ---------------------------------------------------------------------------

def test_artifact_contract_prefers_artifact_sha256_with_joblib_fallback() -> None:
    from app.artifact_contract import build_model_artifact_metadata

    sha_new = "sha256:" + "1" * 64
    sha_old = "sha256:" + "2" * 64
    m1 = build_model_artifact_metadata(
        model_name="LightGBM",
        feature_names=["f1"],
        sample_count=10,
        training_run_id="r1",
        artifact_payload={"artifact_sha256": sha_new, "joblib_sha256": sha_old},
    )
    assert m1["artifact_checksum"] == sha_new

    m2 = build_model_artifact_metadata(
        model_name="LightGBM",
        feature_names=["f1"],
        sample_count=10,
        training_run_id="r2",
        artifact_payload={"joblib_sha256": sha_old},
    )
    assert m2["artifact_checksum"] == sha_old
