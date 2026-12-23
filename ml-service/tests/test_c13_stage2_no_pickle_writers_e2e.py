"""C13 Stage 2 (board#715) end-to-end verification tests for zero-pickle writers.

Verifies all Stage 2 acceptance criteria from output/colab-no-pickle-writers-715-20261222/SPEC.md:
1. Bit-exact parity: LightGBM (.txt), ExtraTrees (.npz, n_jobs=1), PatchTST & iTransformer (nf-safetensors-v1 .zip).
2. Real end-to-end: artifacts produced by the real writers pass scripts/r33_colab/verify_publish/artifact_gate.py
   directly on disk; legacy .joblib and legacy nf.save .zip are rejected by artifact_gate.py.
3. Registry path (model_artifact_registry.model_artifact_path & model_serving_contract.gcs_path_for)
   matches actual writer output path for all 4 families + challengers.
4. Legacy 2026-12 artifacts (.joblib trees & legacy nf.save .zip) still load cleanly, and
   oof_artifact_recovery recovers both new (.txt/.npz) and legacy (.joblib) fold frozen models.
5. artifact_contract.build_model_artifact_metadata prioritizes artifact_sha256 over joblib_sha256.
6. Daily forward extension (oof_forward_extension.py) loads and scores new-format trees & NF models.
"""
from __future__ import annotations

import ast
import hashlib
import io
import json
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
import pytest
from sklearn.ensemble import ExtraTreesRegressor

ROOT = Path(__file__).resolve().parents[2]
for p in (ROOT / "ml-service", ROOT / "ml-controller", ROOT):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from app import (  # noqa: E402
    model_serving_contract,
    model_store,
    neuralforecast_sequence_runtime as nf_runtime,
    oof_artifact_recovery,
    oof_forward_extension,
    universal_training,
)
from app.artifact_contract import build_model_artifact_metadata  # noqa: E402
from scripts.r33_colab.verify_publish.artifact_gate import (  # noqa: E402
    validate_artifact_file,
    validate_outbox_artifact_formats,
)
from scripts.r33_colab.verify_publish.common import VerificationError  # noqa: E402
from services import model_artifact_registry as registry  # noqa: E402


class _FakeBlob:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self._path = path

    def exists(self) -> bool:
        return self._path in self._store

    def upload_from_file(self, buf: io.BytesIO, content_type: str | None = None) -> None:
        buf.seek(0)
        self._store[self._path] = buf.read()

    def upload_from_string(
        self,
        data: str | bytes,
        content_type: str | None = None,
        if_generation_match: int | None = None,
    ) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self._store[self._path] = raw

    def download_to_file(self, buf: io.BytesIO) -> None:
        if self._path not in self._store:
            raise FileNotFoundError(self._path)
        buf.write(self._store[self._path])

    def download_as_bytes(self) -> bytes:
        if self._path not in self._store:
            raise FileNotFoundError(self._path)
        return self._store[self._path]

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")


class _FakeBucket:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def blob(self, path: str) -> _FakeBlob:
        return _FakeBlob(self.objects, path)


def _train_small_trees():
    rng = np.random.RandomState(42)
    X_train = rng.randn(100, 6)
    y_train = X_train[:, 0] * 0.6 - X_train[:, 1] * 0.4 + rng.randn(100) * 0.05
    X_test = rng.randn(24, 6)
    feature_names = [f"f{i}" for i in range(6)]
    medians = {name: float(np.median(X_train[:, idx])) for idx, name in enumerate(feature_names)}

    lgb_model = lgb.LGBMRegressor(
        n_estimators=12,
        max_depth=4,
        num_leaves=8,
        learning_rate=0.1,
        random_state=42,
        n_jobs=1,
        verbose=-1,
    ).fit(X_train, y_train)
    et_model = ExtraTreesRegressor(
        n_estimators=8,
        max_depth=4,
        random_state=42,
        n_jobs=1,
    ).fit(X_train, y_train)
    return X_train, y_train, X_test, feature_names, medians, lgb_model, et_model


def _train_small_nf(model_name: str):
    from neuralforecast import NeuralForecast

    rng = np.random.RandomState(7)
    rows = []
    for uid in ("2330", "2317"):
        base = 100.0 if uid == "2330" else 80.0
        for step in range(20):
            rows.append({
                "unique_id": uid,
                "ds": step + 1,
                "y": float(base + step * 0.5 + rng.randn() * 0.1),
            })
    df = pd.DataFrame(rows)
    opts = {
        **nf_runtime._resolve_nf_training_options({}, model_name),
        "hidden_size": 16,
        "n_heads": 2,
        "windows_batch_size": 4,
        "inference_windows_batch_size": 4,
    }
    if model_name == "PatchTST":
        opts.update({"encoder_layers": 1, "linear_hidden_size": 16, "patch_len": 4, "stride": 2})
    else:
        opts.update({"e_layers": 1, "d_ff": 16})
    model = nf_runtime._make_nf_model(
        model_name,
        pred_len=3,
        seq_len=8,
        max_steps=2,
        batch_size=2,
        seed=42,
        n_series=2,
        training_options=opts,
        require_complete_horizon=False,
    )
    nf = NeuralForecast(models=[model], freq=1)
    nf.fit(df=df, verbose=False)
    return nf, df


def _legacy_nf_zip_bytes(nf: Any) -> bytes:
    with tempfile.TemporaryDirectory(prefix="legacy_nf_") as tmp:
        model_dir = Path(tmp) / "model"
        nf.save(path=str(model_dir), overwrite=True, save_dataset=False)
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for file_path in sorted(model_dir.rglob("*")):
                if file_path.is_file():
                    zf.write(file_path, file_path.relative_to(model_dir).as_posix())
        return buf.getvalue()


def _write_bucket_to_outbox(bucket: _FakeBucket, outbox_dir: Path) -> list[str]:
    rel_paths: list[str] = []
    for rel, raw in bucket.objects.items():
        dst = outbox_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(raw)
        rel_paths.append(rel)
    return rel_paths


def test_real_tree_writers_bit_exact_registry_path_parity_and_gate_e2e(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, _, X_test, feature_names, medians, lgb_model, et_model = _train_small_trees()
    bucket = _FakeBucket()
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    model_store._MODEL_LOAD_CACHE.clear()

    version = "v20270101"
    saved_cases = [
        ("LightGBM", lgb_model, "txt", "lightgbm_text"),
        ("LightGBM_MKT0", lgb_model, "txt", "lightgbm_text"),
        ("LightGBM_NOETF", lgb_model, "txt", "lightgbm_text"),
        ("ExtraTrees", et_model, "npz", "extratrees_npz"),
        ("ExtraTrees_MKT9", et_model, "npz", "extratrees_npz"),
    ]
    for name, est, expected_ext, expected_fmt in saved_cases:
        saved = universal_training._save_universal_versioned_model(
            bucket=bucket,
            model_name=name,
            model=est,
            feature_names=feature_names,
            sample_count=100,
            version=version,
            feature_medians=medians,
            extra_metadata={"train_range": ["2024-01-01", "2026-12-31"]},
            artifact_root="universal",
        )
        # Acceptance #3: registry path == actual written path
        assert saved["artifact_path"] == registry.model_artifact_path(name, version)
        assert saved["artifact_path"].endswith(f".{expected_ext}")
        if name in model_serving_contract.MANAGED_MODELS:
            assert saved["artifact_path"] == model_serving_contract.gcs_path_for(name, version)
        # Checksum matches exact bytes on GCS
        raw_bytes = bucket.objects[saved["artifact_path"]]
        expected_sha = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
        assert saved["checksum"] == expected_sha
        assert saved["metadata"]["artifact_checksum"] == expected_sha

        # Acceptance #1: bit-exact reload through real model_store.load_model
        loaded, meta = model_store.load_model(0, name, explicit_path=saved["artifact_path"])
        assert loaded is not None and meta is not None
        assert meta["artifact_health_report"]["status"] == "ok"
        assert meta["artifact_health_report"]["format"] == expected_fmt
        assert np.array_equal(est.predict(X_test), loaded.predict(X_test))

    # Acceptance #2: real written files pass artifact_gate.py directly on disk
    outbox = tmp_path / "outbox_trees"
    rel_paths = _write_bucket_to_outbox(bucket, outbox)
    validate_outbox_artifact_formats(outbox, rel_paths)

    # Negative check: legacy .joblib tree file is rejected by artifact_gate.py
    legacy_joblib_path = outbox / "universal/lightgbm/v202612.joblib"
    legacy_joblib_path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.BytesIO()
    joblib.dump(lgb_model, buf)
    legacy_joblib_path.write_bytes(buf.getvalue())
    with pytest.raises(VerificationError) as exc_info:
        validate_artifact_file(legacy_joblib_path, "universal/lightgbm/v202612.joblib")
    assert exc_info.value.code == "artifact_forbidden_extension"


def test_xgboost_stays_legacy_joblib_and_legacy_tree_load_still_works(
    monkeypatch: pytest.MonkeyPatch,
):
    _, _, X_test, feature_names, medians, lgb_model, et_model = _train_small_trees()
    bucket = _FakeBucket()
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    model_store._MODEL_LOAD_CACHE.clear()

    # XGBoost keeps .joblib
    saved_xgb = universal_training._save_universal_versioned_model(
        bucket=bucket,
        model_name="XGBoost",
        model={"dummy_xgb": 1},
        feature_names=feature_names,
        sample_count=100,
        version="v20270101",
        feature_medians=medians,
        artifact_root="universal",
    )
    assert saved_xgb["artifact_path"] == "universal/xgboost/v20270101.joblib"
    assert saved_xgb["artifact_path"] == registry.model_artifact_path("XGBoost", "v20270101")
    assert saved_xgb["artifact_path"] == model_serving_contract.gcs_path_for("XGBoost", "v20270101")

    # Acceptance #4: legacy 2026-12 .joblib LightGBM & ExtraTrees still load bit-exact
    for name, est in (("LightGBM", lgb_model), ("ExtraTrees", et_model)):
        buf = io.BytesIO()
        joblib.dump(est, buf)
        raw = buf.getvalue()
        legacy_path = f"universal/{name.lower()}/v202612.joblib"
        meta_path = f"universal/{name.lower()}/metadata_v202612.json"
        bucket.objects[legacy_path] = raw
        meta = build_model_artifact_metadata(
            model_name=name,
            feature_names=feature_names,
            feature_medians=medians,
            sample_count=100,
            training_run_id="legacy-2026-12",
            artifact_payload={"joblib_sha256": "sha256:" + hashlib.sha256(raw).hexdigest()},
            gcs_prefix="universal",
            extra_metadata={"train_range": ["2024-01-01", "2026-12-01"]},
        )
        bucket.objects[meta_path] = json.dumps(meta).encode("utf-8")
        loaded, loaded_meta = model_store.load_model(0, name, explicit_path=legacy_path)
        assert loaded is not None and loaded_meta is not None
        assert loaded_meta["artifact_health_report"]["status"] == "ok"
        assert np.array_equal(est.predict(X_test), loaded.predict(X_test))


@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
def test_real_nf_writers_bit_exact_gate_e2e_and_legacy_zip_compat(
    model_name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    nf, df = _train_small_nf(model_name)
    expected_pred = nf.predict(df=df)[model_name].to_numpy(dtype=np.float64)

    bucket = _FakeBucket()
    monkeypatch.setattr(nf_runtime, "_get_bucket", lambda: bucket)
    nf_runtime._MODEL_CACHE.clear()

    version = "v20270101"
    saved = nf_runtime._save_nf_artifact(
        bucket,
        nf,
        model_name=model_name,
        version=version,
        metadata={
            "model_name": model_name,
            "version": version,
            "seq_len": 8,
            "pred_len": 3,
            "train_range": ["2024-01-01", "2026-12-31"],
        },
    )
    # Acceptance #3: registry path == actual written path
    assert saved["artifact_path"] == registry.model_artifact_path(model_name, version)
    assert saved["artifact_path"] == model_serving_contract.gcs_path_for(model_name, version)

    # Confirm zero .pkl / .ckpt inside the produced zip
    with zipfile.ZipFile(io.BytesIO(bucket.objects[saved["artifact_path"]]), "r") as zf:
        names = set(zf.namelist())
        assert "manifest.json" in names
        assert not any(n.endswith((".pkl", ".ckpt")) for n in names)

    # Acceptance #2: real written NF zip passes artifact_gate.py directly on disk
    outbox = tmp_path / f"outbox_{model_name}"
    rel_paths = _write_bucket_to_outbox(bucket, outbox)
    validate_outbox_artifact_formats(outbox, rel_paths)

    # Acceptance #1: bit-exact reload through real load_neuralforecast_artifact
    identity = {
        "model": model_name,
        "version": version,
        "artifact_id": f"art:{model_name}:{version}",
        "artifact_path": saved["artifact_path"],
        "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"],
    }
    loaded_nf, loaded_meta = nf_runtime.load_neuralforecast_artifact(
        model_name, version, artifact_identity=identity
    )
    assert loaded_nf is not None and loaded_meta is not None
    actual_pred = loaded_nf.predict(df=df)[model_name].to_numpy(dtype=np.float64)
    assert np.array_equal(expected_pred, actual_pred)

    # Acceptance #2 negative + Acceptance #4 legacy compat:
    # Old nf.save zip is rejected by artifact_gate.py, but still loads cleanly via load_neuralforecast_artifact
    legacy_raw = _legacy_nf_zip_bytes(nf)
    legacy_file = outbox / f"universal/{model_name.lower()}/v202612.zip"
    legacy_file.parent.mkdir(parents=True, exist_ok=True)
    legacy_file.write_bytes(legacy_raw)
    with pytest.raises(VerificationError) as exc_info:
        validate_artifact_file(legacy_file, f"universal/{model_name.lower()}/v202612.zip")
    assert exc_info.value.code == "artifact_nf_zip_disallowed_member"

    legacy_path = f"universal/{model_name.lower()}/v202612.zip"
    legacy_meta_path = f"universal/{model_name.lower()}/metadata_v202612.json"
    legacy_sha = "sha256:" + hashlib.sha256(legacy_raw).hexdigest()
    bucket.objects[legacy_path] = legacy_raw
    bucket.objects[legacy_meta_path] = json.dumps({
        "model_name": model_name,
        "version": "v202612",
        "checksum": legacy_sha,
        "artifact_path": legacy_path,
        "metadata_path": legacy_meta_path,
        "seq_len": 8,
        "pred_len": 3,
    }).encode("utf-8")
    loaded_legacy, _ = nf_runtime.load_neuralforecast_artifact(
        model_name,
        "v202612",
        artifact_identity={
            "model": model_name,
            "version": "v202612",
            "artifact_id": f"art:{model_name}:v202612",
            "artifact_path": legacy_path,
            "metadata_path": legacy_meta_path,
            "checksum": legacy_sha,
        },
    )
    assert loaded_legacy is not None
    legacy_pred = loaded_legacy.predict(df=df)[model_name].to_numpy(dtype=np.float64)
    assert np.array_equal(expected_pred, legacy_pred)


def test_neuralforecast_runtime_has_zero_nf_save_calls():
    src = (ROOT / "ml-service/app/neuralforecast_sequence_runtime.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    nf_save_calls = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "save"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "nf"
    ]
    assert nf_save_calls == []


def test_oof_artifact_recovery_supports_new_tree_formats_and_legacy_joblib():
    _, _, _, feature_names, medians, lgb_model, et_model = _train_small_trees()
    bucket = _FakeBucket()
    prep_prefix = "walk_forward/oof_cohorts/2027-01"
    cohort_id = "2027-01"
    fold_id = "w01"
    version = f"{cohort_id}-{fold_id}"

    # New formats written by _save_universal_versioned_model to frozen_models
    for model_name, est, expected_ext in (
        ("LightGBM", lgb_model, "txt"),
        ("ExtraTrees", et_model, "npz"),
    ):
        saved = universal_training._save_universal_versioned_model(
            bucket=bucket,
            model_name=model_name,
            model=est,
            feature_names=feature_names,
            sample_count=100,
            version=version,
            feature_medians=medians,
            extra_metadata={
                "version": version,
                "target_semantic_version": oof_artifact_recovery.OOF_TARGET_SEMANTIC_VERSION,
            },
            artifact_root=f"{prep_prefix}/frozen_models",
        )
        assert saved["artifact_path"] == f"{prep_prefix}/frozen_models/{model_name.lower()}/{version}.{expected_ext}"
        meta, recovered_path, meta_path, recovered_sha = oof_artifact_recovery._verify_model_source(
            bucket,
            prep_prefix=prep_prefix,
            cohort_id=cohort_id,
            fold_id=fold_id,
            model_name=model_name,
            version=version,
            oof_path="",
            oof_checksum="",
        )
        assert recovered_path == saved["artifact_path"]
        assert meta_path == saved["metadata_path"]
        assert f"sha256:{recovered_sha}" == saved["checksum"]
        assert meta["model_name"] == model_name

    # Legacy 2026-12 .joblib fold without artifact_path in metadata still recovers cleanly
    legacy_bucket = _FakeBucket()
    buf = io.BytesIO()
    joblib.dump(lgb_model, buf)
    legacy_raw = buf.getvalue()
    legacy_sha = hashlib.sha256(legacy_raw).hexdigest()
    legacy_artifact_path = f"{prep_prefix}/frozen_models/lightgbm/{version}.joblib"
    legacy_meta_path = f"{prep_prefix}/frozen_models/lightgbm/metadata_{version}.json"
    legacy_bucket.objects[legacy_artifact_path] = legacy_raw
    legacy_bucket.objects[legacy_meta_path] = json.dumps({
        "model_name": "LightGBM",
        "version": version,
        "target_semantic_version": oof_artifact_recovery.OOF_TARGET_SEMANTIC_VERSION,
        "artifact_checksum": f"sha256:{legacy_sha}",
    }).encode("utf-8")
    _, recovered_legacy_path, _, recovered_legacy_sha = oof_artifact_recovery._verify_model_source(
        legacy_bucket,
        prep_prefix=prep_prefix,
        cohort_id=cohort_id,
        fold_id=fold_id,
        model_name="LightGBM",
        version=version,
        oof_path="",
        oof_checksum="",
    )
    assert recovered_legacy_path == legacy_artifact_path
    assert recovered_legacy_sha == legacy_sha

    # Tampered artifact_path pointing outside frozen_models is rejected fail-closed
    legacy_bucket.objects[legacy_meta_path] = json.dumps({
        "model_name": "LightGBM",
        "version": version,
        "target_semantic_version": oof_artifact_recovery.OOF_TARGET_SEMANTIC_VERSION,
        "artifact_checksum": f"sha256:{legacy_sha}",
        "artifact_path": "universal/lightgbm/evil.pkl",
    }).encode("utf-8")
    with pytest.raises(ValueError, match="oof_artifact_recovery_model_source_reference_invalid:LightGBM"):
        oof_artifact_recovery._verify_model_source(
            legacy_bucket,
            prep_prefix=prep_prefix,
            cohort_id=cohort_id,
            fold_id=fold_id,
            model_name="LightGBM",
            version=version,
            oof_path="",
            oof_checksum="",
        )


def test_artifact_contract_prefers_artifact_sha256_and_supports_legacy_joblib_sha256():
    sha_new = "sha256:" + "1" * 64
    sha_old = "sha256:" + "2" * 64
    meta_both = build_model_artifact_metadata(
        model_name="LightGBM",
        feature_names=["f0"],
        sample_count=10,
        training_run_id="run-1",
        artifact_payload={"artifact_sha256": sha_new, "joblib_sha256": sha_old},
    )
    assert meta_both["artifact_checksum"] == sha_new

    meta_legacy = build_model_artifact_metadata(
        model_name="XGBoost",
        feature_names=["f0"],
        sample_count=10,
        training_run_id="run-2",
        artifact_payload={"joblib_sha256": sha_old},
    )
    assert meta_legacy["artifact_checksum"] == sha_old


def test_daily_forward_extension_loads_and_scores_new_tree_and_nf_formats(
    monkeypatch: pytest.MonkeyPatch,
):
    """Stage 2 item 7: verify oof_forward_extension paths (:341 trees, :457 NF) read new formats."""
    _, _, X_test, feature_names, medians, lgb_model, et_model = _train_small_trees()
    bucket = _FakeBucket()
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(nf_runtime, "_get_bucket", lambda: bucket)
    model_store._MODEL_LOAD_CACHE.clear()
    nf_runtime._MODEL_CACHE.clear()

    train_end = "2026-12-31"
    version = "2027-01-w07"
    tree_regs: dict[str, dict[str, Any]] = {}
    for name, est in (("LightGBM", lgb_model), ("ExtraTrees", et_model)):
        saved = universal_training._save_universal_versioned_model(
            bucket=bucket,
            model_name=name,
            model=est,
            feature_names=feature_names,
            sample_count=100,
            version=version,
            feature_medians=medians,
            extra_metadata={"train_range": ["2024-01-01", train_end]},
            artifact_root="walk_forward/oof_cohorts/2027-01/frozen_models",
        )
        tree_regs[name] = {
            "status": "shadow_source",
            "gcs_path": saved["artifact_path"],
            "metadata_path": saved["metadata_path"],
            "checksum": saved["checksum"],
        }

    latest_window: dict[str, Any] = {"tree_result": {"artifact_registrations": tree_regs}}
    for name, est in (("LightGBM", lgb_model), ("ExtraTrees", et_model)):
        source = oof_forward_extension._tree_source_artifact(latest_window, name)
        model, metadata = model_store.load_model(0, name, explicit_path=str(source["gcs_path"]))
        assert model is not None and metadata is not None
        oof_forward_extension._validate_training_cutoff(metadata, train_end, name)
        aligned = oof_forward_extension._align_features(X_test, feature_names, metadata)
        preds = np.asarray(model.predict(aligned), dtype=float).reshape(-1)
        assert np.array_equal(preds, est.predict(X_test))

    for nf_name in ("PatchTST", "iTransformer"):
        nf, df = _train_small_nf(nf_name)
        saved_nf = nf_runtime._save_nf_artifact(
            bucket,
            nf,
            model_name=nf_name,
            version=version,
            metadata={
                "model_name": nf_name,
                "version": version,
                "seq_len": 8,
                "pred_len": 3,
                "train_range": ["2024-01-01", train_end],
            },
        )
        identity = {
            "model": nf_name,
            "version": version,
            "artifact_id": f"frozen:{version}:{nf_name}",
            "artifact_path": saved_nf["artifact_path"],
            "metadata_path": saved_nf["metadata_path"],
            "checksum": saved_nf["checksum"],
        }
        loaded_nf, loaded_meta = nf_runtime.load_neuralforecast_artifact(
            nf_name, version, artifact_identity=identity
        )
        assert loaded_nf is not None and loaded_meta is not None
        oof_forward_extension._validate_training_cutoff(loaded_meta, train_end, nf_name)
        assert np.array_equal(
            nf.predict(df=df)[nf_name].to_numpy(dtype=np.float64),
            loaded_nf.predict(df=df)[nf_name].to_numpy(dtype=np.float64),
        )
