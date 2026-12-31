"""Card #1066 Batch 2 tests: sealed per-fold completion records, 7x30 resume with REAL LocalGcsStore,
all 4 interruption points, all 5 Must-Fix 3 corruption cases + MASTER/ModernNCA metadata,
exact manifest diff allowlist, controller handoff, Must-Fix 4 market block fail-closed,
SA Ruling #3 run_job non-ok failure, real training 1e-12 parity, torch + ShimRuntime.__exit__,
and Modal 100% invariance.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from sklearn.ensemble import ExtraTreesRegressor

from app import market_conditioner as mc
from app import oof_artifact_recovery as recovery
from app.alpha_model_roster import (
    R33_CHALLENGER_BASE,
    R33_CHALLENGER_SLOTS,
    R33_MODELS,
)
from app.formal_feature_contract import FEATURES131, R33_PROFILE, semantic_for_profile
from app.oof_lineage import (
    OOF_TARGET_SEMANTIC_VERSION,
    save_oof_prediction_artifact,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "ml-controller"))

from scripts.r33_colab.runner.runner import (
    derive_allowed_outbox_prefixes_from_shim,
    resolve_required_oof_models_from_request,
    select_oof_resume_artifacts,
)
from scripts.r33_colab.shim.gcs_shim.mirror import GcsShimConfig, LocalGcsBucket, LocalGcsStore
from scripts.r33_colab.shim.run_job import (
    OofOrchestratorRunError,
    default_writable_prefixes,
    main as run_job_main,
    run_shim_job,
)
from scripts.r33_colab.shim.runtime import ShimRuntime, ShimRuntimeConfig, _is_forbidden_env_key

PRODUCER_SHA = "e" * 40
ALT_PRODUCER_SHA = "f" * 40
PREP_PREFIX = "universal/canonical_adjusted_v6/test-card1066"
SEQ_PREFIX = "universal/sequence_long/test-card1066"
COHORT_ID = "active8-oof-card1066-30x7"

# Fixed explicit allowlist for uninterrupted vs resumed manifest.json deep comparison (SA Ruling #2).
# ANY difference outside this fixed list (including oos_ic, fs_result, hmm_result, challenger_metrics,
# model_metrics, per_model, fs_stats, per_model_promotion_evidence, challenger_promotion_evidence)
# MUST fail the test.
ALLOWED_MANIFEST_DIFF_EXACT_PATHS: frozenset[str] = frozenset({
    "manifest_checksum",
    "aggregate.elapsed_s",
    "aggregate.reused_fold_ids",
    "aggregate.new_fold_ids",
    "aggregate.reused_folds",
    "aggregate.new_folds",
})
ALLOWED_MANIFEST_DIFF_LEAF_KEYS: frozenset[str] = frozenset({
    "elapsed_s",
    "container_elapsed_s",
    "training_input_cache",
    "attempts",
    "started_at",
    "finished_at",
    "created_at",
    "timestamp",
    "producer_runtime",
    "hostname",
})


def _business_days(start: date, count: int) -> list[str]:
    days: list[str] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _npz_bytes(**arrays: Any) -> bytes:
    buf = io.BytesIO()
    np.savez(buf, **arrays)
    return buf.getvalue()


def _scrub_forbidden_credential_envs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove host/CI credential env vars (e.g. GITHUB_TOKEN) so ShimRuntime zero-cred guard passes cleanly."""
    for key in list(os.environ):
        if _is_forbidden_env_key(key):
            monkeypatch.delenv(key, raising=False)


def _diff_json(left: Any, right: Any, path: str = "") -> list[tuple[str, Any, Any]]:
    """Recursive JSON diff returning `[(dot_path, left_val, right_val), ...]`."""
    diffs: list[tuple[str, Any, Any]] = []
    if type(left) is not type(right):
        diffs.append((path or "<root>", left, right))
        return diffs
    if isinstance(left, dict):
        for key in sorted(set(left) | set(right)):
            child_path = f"{path}.{key}" if path else str(key)
            if key not in left:
                diffs.append((child_path, "<missing>", right[key]))
            elif key not in right:
                diffs.append((child_path, left[key], "<missing>"))
            else:
                diffs.extend(_diff_json(left[key], right[key], child_path))
        return diffs
    if isinstance(left, list):
        if len(left) != len(right):
            diffs.append((path, f"len={len(left)}", f"len={len(right)}"))
            return diffs
        for idx, (lv, rv) in enumerate(zip(left, right)):
            diffs.extend(_diff_json(lv, rv, f"{path}[{idx}]"))
        return diffs
    if left != right:
        diffs.append((path or "<root>", left, right))
    return diffs


def _assert_manifest_parity(uninterrupted: dict[str, Any], resumed: dict[str, Any]) -> None:
    """Assert resumed manifest matches uninterrupted manifest except strictly allowlisted fields."""
    diffs = _diff_json(uninterrupted, resumed)
    disallowed: list[tuple[str, Any, Any]] = []
    for diff_path, lv, rv in diffs:
        leaf = diff_path.rsplit(".", 1)[-1]
        if diff_path in ALLOWED_MANIFEST_DIFF_EXACT_PATHS or leaf in ALLOWED_MANIFEST_DIFF_LEAF_KEYS:
            continue
        disallowed.append((diff_path, lv, rv))
    assert disallowed == [], (
        f"Resumed manifest has {len(disallowed)} disallowed diff(s) vs uninterrupted run:\n"
        + "\n".join(f"  {p}: uninterrupted={lv!r} vs resumed={rv!r}" for p, lv, rv in disallowed[:25])
    )
    # Explicit oos_ic equality check across every window, base model, and challenger.
    assert len(uninterrupted["windows"]) == len(resumed["windows"])
    for w_u, w_r in zip(uninterrupted["windows"], resumed["windows"]):
        assert w_u["window_id"] == w_r["window_id"]
        for m in w_u["model_metrics"]:
            assert w_u["model_metrics"][m]["oos_ic"] == w_r["model_metrics"][m]["oos_ic"], (
                f"w{w_u['window_id']} {m} oos_ic mismatch"
            )
        for slot in w_u.get("challenger_metrics", {}):
            assert (
                w_u["challenger_metrics"][slot]["oos_ic"]
                == w_r["challenger_metrics"][slot]["oos_ic"]
            ), f"w{w_u['window_id']} {slot} oos_ic mismatch"


def _build_small_7fold_dataset(*, producer_sha: str = PRODUCER_SHA, n_folds: int = 7) -> dict[str, Any]:
    """Deterministic small 7-fold dataset matching canonical prep + sequence contracts."""
    from app.features import FEATURE_IMPUTATION_SEMANTIC_VERSION

    days_ext = _business_days(date(2024, 6, 3), 260)
    days = days_ext[:240]
    symbols = [f"{2300 + i}" for i in range(12)]
    rng = np.random.default_rng(1066)

    n_days = len(days)
    n_syms = len(symbols)
    n_rows = n_days * n_syms
    n_feat = len(FEATURES131)

    X = rng.normal(0.0, 1.0, size=(n_rows, n_feat)).astype(np.float32)
    target_returns = (0.04 * X[:, 0] - 0.02 * X[:, 1] + rng.normal(0.0, 0.01, size=n_rows)).astype(np.float64)

    dates_list: list[str] = []
    symbols_list: list[str] = []
    markets_list: list[str] = []
    known_list: list[str] = []
    y = np.zeros(n_rows, dtype=np.float64)

    for d_idx, day in enumerate(days):
        known_day = days_ext[d_idx + 5]
        s0, s1 = d_idx * n_syms, (d_idx + 1) * n_syms
        order = np.argsort(np.argsort(target_returns[s0:s1]))
        y[s0:s1] = (order + 0.5) / float(n_syms)
        for sym in symbols:
            dates_list.append(day)
            symbols_list.append(sym)
            markets_list.append("LISTED")
            known_list.append(known_day)

    batch_bytes = _npz_bytes(
        X=X,
        y=y,
        target_returns=target_returns,
        dates=np.asarray(dates_list, dtype=object),
        symbols=np.asarray(symbols_list, dtype=object),
        markets=np.asarray(markets_list, dtype=object),
        label_known_dates=np.asarray(known_list, dtype=object),
        missingness_rates=np.zeros(n_feat, dtype=np.float64),
    )
    batch_rel = f"{PREP_PREFIX}/prep/batch_0.npz"
    manifest: dict[str, Any] = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "feature_semantic_version": semantic_for_profile(R33_PROFILE),
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "producer_source_sha": producer_sha,
        "output_gcs_prefix": PREP_PREFIX,
        "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
        "roundtrip_cost_bps": 18.0,
        "source_business_date": days[-1],
        "batch_rows": [n_rows],
        "output_rows": n_rows,
        "output_checksums": {batch_rel: _sha256(batch_bytes)},
    }
    manifest["manifest_checksum"] = _sha256(json.dumps(manifest, sort_keys=True).encode("utf-8"))

    records = np.empty(12, dtype=object)
    for idx, sym in enumerate(symbols):
        records[idx] = {
            "symbol": sym,
            "dates": days[:15],
            "open": [100.0 + i for i in range(15)],
            "close": [101.0 + i for i in range(15)],
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
        }
    seq_batch = _npz_bytes(sequence_records=records)
    seq_manifest = {
        "schema_version": "sequence-prep-v3",
        "contract": "sequence_records_v3",
        "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
        "output_gcs_prefix": SEQ_PREFIX,
    }

    windows: list[dict[str, Any]] = []
    for wid in range(n_folds):
        train_end_idx = 44 + wid * 20
        test_start_idx = train_end_idx + 8
        test_end_idx = test_start_idx + 17
        windows.append({
            "window_id": wid,
            "train_start": days[0],
            "train_end": days[train_end_idx],
            "test_start": days[test_start_idx],
            "test_end": days[test_end_idx],
        })

    base_objects = {
        batch_rel: batch_bytes,
        f"{PREP_PREFIX}/prep/feature_names.json": json.dumps(list(FEATURES131)).encode("utf-8"),
        f"{PREP_PREFIX}/prep/manifest.json": json.dumps(manifest, sort_keys=True).encode("utf-8"),
        f"{SEQ_PREFIX}/prep/sequence_manifest.json": json.dumps(seq_manifest, sort_keys=True).encode("utf-8"),
        f"{SEQ_PREFIX}/prep/batch_0.npz": seq_batch,
    }
    return {
        "days": days,
        "windows": windows,
        "X": X,
        "y": y,
        "target_returns": target_returns,
        "dates": np.asarray(dates_list, dtype=str),
        "symbols": np.asarray(symbols_list, dtype=str),
        "markets": np.asarray(markets_list, dtype=str),
        "label_known_dates": np.asarray(known_list, dtype=str),
        "base_objects": base_objects,
    }


def _make_real_shim_bucket(
    root_dir: Path,
    dataset: dict[str, Any],
    *,
    cohort_id: str = COHORT_ID,
    window_ids: tuple[int, ...] | None = None,
    staged_resume_files: dict[str, bytes] | None = None,
) -> tuple[LocalGcsStore, LocalGcsBucket, Path, Path]:
    """Build a REAL `LocalGcsStore` + `LocalGcsBucket` with strict `stage_list` & `default_writable_prefixes`."""
    staged_dir = root_dir / "staged"
    outbox_dir = root_dir / "outbox"
    staged_dir.mkdir(parents=True, exist_ok=True)
    outbox_dir.mkdir(parents=True, exist_ok=True)

    for rel, raw in dataset["base_objects"].items():
        fp = staged_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw)
    if staged_resume_files:
        for rel, raw in staged_resume_files.items():
            fp = staged_dir / rel
            fp.parent.mkdir(parents=True, exist_ok=True)
            fp.write_bytes(raw)

    wids = window_ids if window_ids is not None else tuple(int(w["window_id"]) for w in dataset["windows"])
    writable_prefixes = default_writable_prefixes(
        run_mode="oof",
        cohort_id=cohort_id,
        prep_prefix=PREP_PREFIX,
        window_ids=wids,
        repo_root=REPO_ROOT,
    )
    stage_list = tuple(sorted(dataset["base_objects"].keys()))
    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=staged_dir,
            outbox_dir=outbox_dir,
            stage_list=stage_list,
            writable_prefixes=writable_prefixes,
            bucket_name="real-shim-card1066-bucket",
        )
    )
    bucket = LocalGcsBucket(store, name=store.config.bucket_name)
    return store, bucket, staged_dir, outbox_dir


def _collect_combined_outbox_bytes(staged_dir: Path, outbox_dir: Path, base_keys: set[str]) -> dict[str, bytes]:
    """Read all non-base files visible across `staged_dir` + `outbox_dir` (outbox takes precedence)."""
    merged: dict[str, bytes] = {}
    for base in (staged_dir, outbox_dir):
        if not base.is_dir():
            continue
        for fp in sorted(base.rglob("*")):
            if not fp.is_file() or fp.name.endswith(".tmp"):
                continue
            rel = fp.relative_to(base).as_posix()
            if rel in base_keys:
                continue
            merged[rel] = fp.read_bytes()
    return merged


def _materialize_dir(target_dir: Path, files: dict[str, bytes]) -> Path:
    target_dir.mkdir(parents=True, exist_ok=True)
    for rel, raw in files.items():
        fp = target_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw)
    return target_dir


def _deterministic_scores(
    dataset: dict[str, Any],
    *,
    model_name: str,
    window: dict[str, Any],
    use_real_tree: bool = False,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, str]:
    """Produce deterministic fold scores: real ExtraTreesRegressor for trees, seeded deterministic fit for NNs."""
    dates = dataset["dates"]
    known = dataset["label_known_dates"]
    train_mask = (
        (dates >= window["train_start"])
        & (dates <= window["train_end"])
        & (known < window["test_start"])
    )
    test_mask = (dates >= window["test_start"]) & (dates <= window["test_end"])
    X_tr, y_tr = dataset["X"][train_mask], dataset["y"][train_mask]
    X_te = dataset["X"][test_mask]
    seed = int.from_bytes(hashlib.sha256(f"{model_name}:{window['window_id']}".encode()).digest()[:4], "big") % (2**31 - 1)
    if use_real_tree:
        reg = ExtraTreesRegressor(n_estimators=8, max_depth=4, random_state=seed, n_jobs=1)
        reg.fit(X_tr[:, :8], y_tr)
        raw_pred = reg.predict(X_te[:, :8])
    else:
        rng = np.random.default_rng(seed)
        w = rng.normal(0.0, 1.0, size=8)
        raw_pred = X_te[:, :8] @ w

    test_dates = dates[test_mask]
    rank_scores = np.zeros(len(raw_pred), dtype=np.float64)
    for d in np.unique(test_dates):
        idx = np.where(test_dates == d)[0]
        order = np.argsort(np.argsort(raw_pred[idx]))
        rank_scores[idx] = (order + 0.5) / float(len(idx))
    train_known_max = str(max(known[train_mask].tolist()))
    return (
        rank_scores,
        dataset["target_returns"][test_mask],
        test_dates,
        dataset["symbols"][test_mask],
        dataset["markets"][test_mask],
        known[test_mask],
        train_known_max,
    )


def _write_family_fold_artifacts(
    bucket: Any,
    dataset: dict[str, Any],
    *,
    model_name: str,
    window: dict[str, Any],
    cohort_id: str = COHORT_ID,
    use_real_tree: bool = False,
) -> dict[str, Any]:
    """Write full schema-compliant OOF .npz + recovery metadata/evidence into REAL LocalGcsBucket."""
    wid = int(window["window_id"])
    fold_id = f"w{wid}"
    version = f"{cohort_id}-{fold_id}"
    slug = model_name.lower()
    feature_sem = semantic_for_profile(R33_PROFILE)

    rank_scores, targets, dates, symbols, markets, known_dates, train_known_max = _deterministic_scores(
        dataset, model_name=model_name, window=window, use_real_tree=use_real_tree
    )
    split_meta: dict[str, Any] = {
        "requested_train_range": [window["train_start"], window["train_end"]],
        "train_range": [window["train_start"], window["train_end"]],
        "test_range": [window["test_start"], window["test_end"]],
        "train_label_known_max": train_known_max,
    }
    if model_name in recovery.DENSE_SEQUENCE_MODELS:
        split_meta.update(
            method="outer_train_fixed_dense_test_purged_rank_ic",
            purge_horizon=recovery.R33_PURGE_HORIZON,
            refit_inside_test=False,
        )
        if model_name in recovery.SEQUENCE_MODELS:
            split_meta.update(
                nf_require_complete_horizon=True,
                evaluation_row_accounting={"eligible_rows": len(rank_scores), "predicted_rows": len(rank_scores)},
            )
    else:
        split_meta["method"] = "walk_forward_explicit_label_purged"
    if model_name == "GNN":
        split_meta["n_seeds"] = 3

    saved = save_oof_prediction_artifact(
        bucket=bucket,
        gcs_prefix=PREP_PREFIX,
        cohort_id=cohort_id,
        fold_id=fold_id,
        model_name=model_name,
        artifact_version=version,
        raw_scores=rank_scores,
        targets=targets,
        dates=dates,
        symbols=symbols,
        markets=markets,
        label_known_dates=known_dates,
        split_metadata=split_meta,
        feature_semantic_version=feature_sem,
    )
    cpcv = {
        "coverage_gate_value": 1.0,
        "coverage_gate_semantics": "predicted_rows_over_eligible_rows",
        "policy": {"coverage_mode": "date_symbol_panel"},
    }
    # Distinct deterministic oos_ic per model/window (deliberately NOT equal to pooled rank_ic
    # so any improper recomputation from .npz immediately fails manifest diff!).
    oos_ic = round(0.031 + 0.0017 * wid + 0.0003 * (len(model_name) % 7), 6)

    if model_name == "TimeXer":
        ckpt_bytes = f"timexer-ckpt:{version}".encode("utf-8")
        ckpt_sha = _sha256(ckpt_bytes)
        ckpt_path = f"universal/timexer/{version}/{ckpt_sha}/model.pt"
        ckpt_meta_path = f"universal/timexer/{version}/{ckpt_sha}/metadata.json"
        ckpt_meta = {
            "model_name": "TimeXer",
            "version": version,
            "artifact_path": ckpt_path,
            "metadata_path": ckpt_meta_path,
            "checksum": f"sha256:{ckpt_sha}",
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
        }
        bucket.blob(ckpt_path).upload_from_string(ckpt_bytes)
        bucket.blob(ckpt_meta_path).upload_from_string(json.dumps(ckpt_meta, sort_keys=True))
        ev = {
            "schema_version": recovery.OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION,
            "generation_mode": "purged_oof",
            "cohort_id": cohort_id,
            "fold_id": fold_id,
            "model_name": "TimeXer",
            "version": version,
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
            "oof_artifact": saved["path"],
            "oof_artifact_checksum": saved["payload_checksum"],
            "model_metadata_path": ckpt_meta_path,
            "model_checksum": f"sha256:{ckpt_sha}",
            "model_cpcv": cpcv,
            "oos_ic": oos_ic,
            "oos_samples": int(len(rank_scores)),
            "oos_dates": int(len(np.unique(dates))),
            "split_metadata": split_meta,
        }
        ev_unsigned = json.dumps(ev, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ev["evidence_checksum"] = _sha256(ev_unsigned)
        bucket.blob(f"{PREP_PREFIX}/oof/{cohort_id}/{fold_id}/timexer.evidence.json").upload_from_string(
            json.dumps(ev, sort_keys=True)
        )
        saved_ckpt = {
            "weights_path": ckpt_path,
            "metadata_path": ckpt_meta_path,
            "checksum": ckpt_sha,
            "metadata": ckpt_meta,
        }
        return {
            "saved": saved_ckpt,
            "metadata": ckpt_meta,
            "version": version,
            "elapsed_s": 0.1,
            "ic_tracking": {"TimeXer": {"oos_ic": oos_ic, "oos_samples": int(len(rank_scores)), "model_cpcv": cpcv}},
            "oof_artifact": saved,
            "type": "timexer_universal",
        }

    if model_name in recovery.SEQUENCE_MODELS:
        fold_prefix = f"{PREP_PREFIX}/oof/{cohort_id}/{fold_id}"
        fold_model_raw = f"nf-safetensors-zip:{model_name}:{version}".encode("utf-8")
        fold_model_sha = _sha256(fold_model_raw)
        fold_model_path = f"{fold_prefix}/{slug}.{fold_model_sha}.zip"
        bucket.blob(fold_model_path).upload_from_string(fold_model_raw, content_type="application/zip")
        fold_model_artifact = {"path": fold_model_path, "checksum": fold_model_sha}

        asof_doc: dict[str, Any] = {
            "schema_version": "sequence-asof-predictions-v1",
            "score_semantic_version": "forecast-t5-over-signal-close-gross-v1",
            "future_labels_required": False,
            "model": fold_model_artifact,
            "train_end": window["train_end"],
            "rows": [{"date": str(dates[0]), "symbol": str(symbols[0]), "raw_score": float(rank_scores[0])}],
        }
        asof_unsigned = json.dumps(asof_doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        asof_ev_checksum = _sha256(asof_unsigned)
        asof_doc["evidence_checksum"] = asof_ev_checksum
        asof_path = f"{fold_prefix}/{slug}.asof-predictions.json"
        bucket.blob(asof_path).upload_from_string(
            json.dumps(asof_doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"),
            content_type="application/json",
        )

        ev = {
            "schema_version": recovery.OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION,
            "generation_mode": "purged_oof",
            "cohort_id": cohort_id,
            "fold_id": fold_id,
            "model_name": model_name,
            "version": version,
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
            "oof_artifact": saved["path"],
            "oof_artifact_checksum": saved["payload_checksum"],
            "model_cpcv": cpcv,
            "oos_ic": oos_ic,
            "oos_samples": int(len(rank_scores)),
            "oos_dates": int(len(np.unique(dates))),
            "split_metadata": split_meta,
        }
        ev_unsigned = json.dumps(ev, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ev["evidence_checksum"] = _sha256(ev_unsigned)
        ev_path = f"{fold_prefix}/{slug}.evidence.json"
        bucket.blob(ev_path).upload_from_string(json.dumps(ev, sort_keys=True))
        return {
            "allowed_use": "promotion_evidence",
            "production_effect": False,
            "research_source_bundle_checksum": None,
            "metadata": {
                "version": version,
                "model_name": model_name,
                "generation_mode": "purged_oof",
                "model_cpcv": cpcv,
            },
            "ic_tracking": {model_name: {"oos_ic": oos_ic, "oos_samples": int(len(rank_scores)), "model_cpcv": cpcv}},
            "metrics": {
                "oos_ic": oos_ic,
                "oos_samples": int(len(rank_scores)),
                "oos_dates": int(len(np.unique(dates))),
            },
            "version": version,
            "type": f"{slug}_purged_oof",
            "fold_model_artifact": fold_model_artifact,
            "asof_prediction_artifact": {
                "path": asof_path,
                "checksum": asof_ev_checksum,
                "rows": 1,
            },
            "oof_artifact": saved,
            "oof_evidence_path": ev_path,
            "oof_evidence_checksum": ev["evidence_checksum"],
            "model_cpcv": cpcv,
        }

    is_tree = model_name in recovery.TREE_MODELS
    ext = "txt" if model_name == "LightGBM" else ("npz" if model_name == "ExtraTrees" else "pt")
    source_path = (
        f"{PREP_PREFIX}/frozen_models/{slug}/{version}.{ext}"
        if is_tree
        else f"universal/{slug}/{version}.{ext}"
    )
    meta_path = (
        f"{PREP_PREFIX}/frozen_models/{slug}/metadata_{version}.json"
        if is_tree
        else f"universal/{slug}/metadata_{version}.json"
    )
    source_raw = f"weights:{model_name}:{version}".encode("utf-8")
    source_sha = _sha256(source_raw)
    meta_doc = {
        "version": version,
        "model_pool_version": version,
        "model_name": model_name,
        "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
        "model_cpcv": cpcv,
        "artifact_path": source_path,
        "checksum": f"sha256:{source_sha}",
        "artifact_checksum": f"sha256:{source_sha}",
        **({"n_seeds": 3} if model_name == "GNN" else {}),
    }
    bucket.blob(source_path).upload_from_string(source_raw)
    bucket.blob(meta_path).upload_from_string(json.dumps(meta_doc, sort_keys=True))
    return {
        "status": "ok",
        "version": version,
        "artifact_path": source_path,
        "metadata_path": meta_path,
        "checksum": source_sha,
        "metadata": meta_doc,
        "oof_artifact": saved,
        "cpcv": cpcv,
        "oos_ic": oos_ic,
        "ic_tracking": {model_name: {"oos_ic": oos_ic, "oos_samples": int(len(rank_scores)), "model_cpcv": cpcv}},
    }


def _write_challenger_fold_artifact(
    bucket: Any,
    dataset: dict[str, Any],
    *,
    alias: str,
    window: dict[str, Any],
    cohort_id: str = COHORT_ID,
    use_real_tree: bool = False,
) -> dict[str, Any]:
    wid = int(window["window_id"])
    fold_id = f"w{wid}"
    slug = alias.lower()
    version = f"{cohort_id}-{fold_id}-{slug}"
    feature_sem = semantic_for_profile(R33_PROFILE)

    rank_scores, targets, dates, symbols, markets, known_dates, train_known_max = _deterministic_scores(
        dataset, model_name=alias, window=window, use_real_tree=use_real_tree
    )
    split_meta = {
        "requested_train_range": [window["train_start"], window["train_end"]],
        "train_range": [window["train_start"], window["train_end"]],
        "test_range": [window["test_start"], window["test_end"]],
        "train_label_known_max": train_known_max,
        "method": "walk_forward_explicit_label_purged",
    }
    saved = save_oof_prediction_artifact(
        bucket=bucket,
        gcs_prefix=PREP_PREFIX,
        cohort_id=cohort_id,
        fold_id=fold_id,
        model_name=alias,
        artifact_version=version,
        raw_scores=rank_scores,
        targets=targets,
        dates=dates,
        symbols=symbols,
        markets=markets,
        label_known_dates=known_dates,
        split_metadata=split_meta,
        feature_semantic_version=feature_sem,
    )
    oos_ic = round(0.028 + 0.0011 * wid + 0.0002 * (len(alias) % 9), 6)
    result: dict[str, Any] = {
        "model": alias,
        "version": version,
        "oos_ic": oos_ic,
        "oof_artifact": saved,
    }
    # Real trainers emit `metadata_path` + `.pt` ONLY for MASTER & ModernNCA challengers (Must-Fix 1 & Suggestion 3).
    base_spec = R33_CHALLENGER_BASE.get(alias)
    base_family = base_spec[0] if isinstance(base_spec, (tuple, list)) and base_spec else ""
    if base_family in recovery.CHALLENGER_METADATA_FAMILIES:
        art_path = f"universal/{slug}/{version}.pt"
        meta_path = f"universal/{slug}/metadata_{version}.json"
        art_raw = f"weights:{alias}:{version}".encode("utf-8")
        art_sha = _sha256(art_raw)
        meta_doc = {
            "version": version,
            "model_name": alias,
            "mode": "fold",
            "artifact_path": art_path,
            "metadata_path": meta_path,
            "checksum": f"sha256:{art_sha}",
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
            "metrics": {"median_best_epochs_trained": 12},
        }
        bucket.blob(art_path).upload_from_string(art_raw)
        bucket.blob(meta_path).upload_from_string(json.dumps(meta_doc, sort_keys=True))
        result["artifact_path"] = art_path
        result["metadata_path"] = meta_path
    return result


def _install_30model_fakes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    bucket: Any,
    dataset: dict[str, Any],
    trace: list[dict[str, Any]],
    cohort_id: str = COHORT_ID,
    producer_sha: str = PRODUCER_SHA,
    interrupt_on: tuple[str, int] | None = None,
    slow_market_challenger: tuple[str, int, float] | None = None,
    fail_challenger: dict[tuple[str, int], list[str]] | None = None,
    challenger_attempt_counts: dict[tuple[str, int], int] | None = None,
    fail_core: dict[tuple[str, int], list[BaseException | str]] | None = None,
    core_attempt_counts: dict[tuple[str, int], int] | None = None,
    slow_core: tuple[str, int, float] | None = None,
    blocks_behavior: str = "ok",
    fast_delays: bool = True,
) -> None:
    """Install fake trainers for all 30 R33 models through REAL walk_forward_orchestrator + GpuGate + recovery."""
    import google.cloud.storage as storage
    import modal_app
    from tests.test_market_conditioner import credit_block, extra_block, history_block

    t0 = time.monotonic()
    windows_by_id = {int(w["window_id"]): w for w in dataset["windows"]}
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", producer_sha)
    monkeypatch.setenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "0")
    monkeypatch.setattr(storage, "Client", lambda *a, **k: SimpleNamespace(bucket=lambda name: bucket))
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_get_gcs_bucket_name", lambda: bucket.name)
    monkeypatch.setattr(modal_app, "_load_verified_oof_resume_windows", lambda *a, **k: ({}, None))
    monkeypatch.setattr(modal_app, "_spawn_research_arms", lambda *a, **k: None)
    monkeypatch.setattr(mc, "BACKLOG_POLL_S", 0.002)

    d_scale = 0.25 if fast_delays else 1.0

    async def _blocks(payload: dict) -> dict:
        if blocks_behavior == "raise":
            raise RuntimeError("simulated_market_block_build_crash")
        official_cols = ["foreign_net_5d_market_official", "foreign_consecutive_sell_official"]
        h_blk = history_block()
        official_vals = {
            d: [float(i + 1), float(-1 if i % 2 else 1)]
            for i, d in enumerate(sorted(h_blk["values"]))
        }
        out = {
            "history": h_blk,
            "capture_extra": extra_block(),
            "us_credit": credit_block(),
            "official_flow": mc.seal_block("official_flow", official_cols, official_vals),
        }
        if blocks_behavior == "partial_error":
            out["capture_extra"] = {"error": "ValueError:market_conditioner_breadth_manifest_mismatch"}
        return out

    def _consume_challenger_failure(alias: str, wid: int) -> str | None:
        key = (alias, wid)
        if challenger_attempt_counts is not None:
            challenger_attempt_counts[key] = challenger_attempt_counts.get(key, 0) + 1
        if not fail_challenger or key not in fail_challenger:
            return None
        attempt_idx = (challenger_attempt_counts or {}).get(key, 1) - 1
        errors = fail_challenger[key]
        if attempt_idx < len(errors):
            return errors[attempt_idx]
        return None

    def _consume_core_failure(model_key: str, wid: int) -> BaseException | str | None:
        key = (model_key, wid)
        if core_attempt_counts is not None:
            core_attempt_counts[key] = core_attempt_counts.get(key, 0) + 1
        if not fail_core or key not in fail_core:
            return None
        attempt_idx = (core_attempt_counts or {}).get(key, 1) - 1
        errors = fail_core[key]
        if attempt_idx < len(errors):
            return errors[attempt_idx]
        return None

    def _make_family_fn(model_name: str, delay_s: float, *, is_gpu: bool = True):
        async def aio(payload: dict) -> dict:
            wid = int(payload["window_id"])
            alias = str(payload.get("oof_model_alias") or model_name)
            start = time.monotonic() - t0
            if payload.get("oof_challenger"):
                err_msg = _consume_challenger_failure(alias, wid)
                if err_msg is not None:
                    raise RuntimeError(err_msg)
            else:
                core_err = _consume_core_failure(model_name, wid)
                if core_err is not None:
                    if isinstance(core_err, BaseException):
                        raise core_err
                    raise RuntimeError(core_err)
            eff_delay = delay_s * d_scale
            if slow_core and not payload.get("oof_challenger") and slow_core[:2] == (model_name, wid):
                eff_delay = slow_core[2]
            await asyncio.sleep(eff_delay)
            if interrupt_on == (alias, wid):
                raise KeyboardInterrupt(f"simulated_vm_preemption_mid_w{wid}:{alias}")
            if payload.get("oof_challenger"):
                out = _write_challenger_fold_artifact(
                    bucket, dataset, alias=alias, window=windows_by_id[wid], cohort_id=cohort_id, use_real_tree=False
                )
            else:
                out = _write_family_fold_artifacts(
                    bucket, dataset, model_name=model_name, window=windows_by_id[wid], cohort_id=cohort_id, use_real_tree=False
                )
            end = time.monotonic() - t0
            trace.append({"kind": "gpu" if is_gpu else "cpu", "model": alias, "wid": wid, "start": start, "end": end})
            return out

        async def stats():
            return SimpleNamespace(backlog=0)

        return SimpleNamespace(remote=SimpleNamespace(aio=aio), get_current_stats=SimpleNamespace(aio=stats))

    async def _tree_window_aio(payload: dict) -> dict:
        wid = int(payload["window_id"])
        start = time.monotonic() - t0
        if interrupt_on == ("tree", wid):
            raise KeyboardInterrupt(f"simulated_vm_preemption_mid_w{wid}:tree")
        tree_err = _consume_core_failure("LightGBM", wid) or _consume_core_failure("tree", wid)
        if tree_err is not None:
            if isinstance(tree_err, BaseException):
                raise tree_err
            raise RuntimeError(tree_err)
        await asyncio.sleep(0.025 * d_scale)
        w = windows_by_id[wid]
        indiv = []
        results_map = {}
        regs = {}
        for m in ("LightGBM", "ExtraTrees"):
            info = _write_family_fold_artifacts(
                bucket, dataset, model_name=m, window=w, cohort_id=cohort_id, use_real_tree=True
            )
            indiv.append(info["oof_artifact"])
            results_map[m] = {"oos_ic": info["oos_ic"], "train": 100, "test": 100, "model_cpcv": info["cpcv"]}
            regs[m] = {
                "status": "shadow_source",
                "promotion_eligible": False,
                "version": info["version"],
                "gcs_path": info["artifact_path"],
                "metadata_path": info["metadata_path"],
                "checksum": info["checksum"],
            }
        end = time.monotonic() - t0
        trace.append({"kind": "cpu", "model": "LightGBM+ExtraTrees", "wid": wid, "start": start, "end": end})
        return {
            "results": results_map,
            "oos_artifact": {"individual_artifacts": indiv},
            "artifact_registrations": regs,
        }

    async def _variant_tree_aio(payload: dict) -> dict:
        wid = int(payload["window_id"])
        alias = str(payload["oof_model_alias"])
        start = time.monotonic() - t0
        if interrupt_on == (alias, wid):
            raise RuntimeError(f"simulated_preemption_mid_w{wid}:{alias}")
        err_msg = _consume_challenger_failure(alias, wid)
        if err_msg is not None:
            raise RuntimeError(err_msg)
        await asyncio.sleep(0.004 * d_scale)
        out = _write_challenger_fold_artifact(
            bucket, dataset, alias=alias, window=windows_by_id[wid], cohort_id=cohort_id, use_real_tree=True
        )
        end = time.monotonic() - t0
        trace.append({"kind": "cpu", "model": alias, "wid": wid, "start": start, "end": end})
        return out

    def _make_market_challenger(kind: str, default_delay: float):
        async def spawn(payload: dict):
            wid = int(payload["window_id"])
            alias = str(payload["oof_model_alias"])
            start = time.monotonic() - t0
            cancelled = {"flag": False}

            async def get():
                err_msg = _consume_challenger_failure(alias, wid)
                if err_msg is not None:
                    raise RuntimeError(err_msg)
                delay = default_delay * d_scale
                if slow_market_challenger and slow_market_challenger[:2] == (alias, wid):
                    delay = slow_market_challenger[2]
                await asyncio.sleep(delay)
                if cancelled["flag"]:
                    raise asyncio.CancelledError()
                out = _write_challenger_fold_artifact(
                    bucket, dataset, alias=alias, window=windows_by_id[wid], cohort_id=cohort_id, use_real_tree=(kind == "cpu")
                )
                end = time.monotonic() - t0
                trace.append({"kind": kind, "model": alias, "wid": wid, "start": start, "end": end})
                return out

            async def cancel(terminate_containers: bool = False):
                cancelled["flag"] = True
                trace.append({"kind": f"{kind}:cancel", "model": alias, "wid": wid, "start": start, "end": time.monotonic() - t0})

            return SimpleNamespace(get=SimpleNamespace(aio=get), cancel=SimpleNamespace(aio=cancel))

        return SimpleNamespace(spawn=SimpleNamespace(aio=spawn))

    async def _hmm_aio(payload: dict) -> dict:
        return {"status": "ready", "window_id": payload["window_id"]}

    fakes = {
        "build_market_conditioner_block": SimpleNamespace(remote=SimpleNamespace(aio=_blocks)),
        "train_wf_hmm_window": SimpleNamespace(remote=SimpleNamespace(aio=_hmm_aio)),
        "train_wf_tree_window": SimpleNamespace(remote=SimpleNamespace(aio=_tree_window_aio)),
        "train_wf_tree_variant_challenger": SimpleNamespace(remote=SimpleNamespace(aio=_variant_tree_aio)),
        "train_wf_tree_market_challenger": _make_market_challenger("cpu", 0.012),
        "train_tabm_market_challenger": _make_market_challenger("gpu", 0.016),
        "train_tabm_universal": _make_family_fn("TabM", 0.012),
        "train_gnn_graphsage_universal": _make_family_fn("GNN", 0.016),
        "train_timexer_universal": _make_family_fn("TimeXer", 0.032),
        "train_patchtst_universal": _make_family_fn("PatchTST", 0.008),
        "train_itransformer_universal": _make_family_fn("iTransformer", 0.008),
        "train_alstm_universal": _make_family_fn("ALSTM", 0.012),
        "train_modernnca_universal": _make_family_fn("ModernNCA", 0.012),
        "train_master_universal": _make_family_fn("MASTER", 0.012),
    }
    for attr, fn in fakes.items():
        monkeypatch.setattr(modal_app, attr, fn)


def _raw_orchestrator():
    import modal_app
    fn = modal_app.walk_forward_orchestrator
    if hasattr(fn, "get_raw_f"):
        return fn.get_raw_f()
    if hasattr(fn, "local"):
        return fn.local
    return fn


def _base_payload(dataset: dict[str, Any], *, cohort_id: str = COHORT_ID, **extra: Any) -> dict[str, Any]:
    return {
        "cohort_id": cohort_id,
        "start_date": dataset["days"][0],
        "end_date": dataset["days"][-1],
        "train_window_days": 45,
        "test_window_days": 18,
        "batch_count": 1,
        "prep_gcs_prefix": PREP_PREFIX,
        "sequence_gcs_prefix": SEQ_PREFIX,
        "sequence_batch_count": 1,
        "model_profile_schema_version": R33_PROFILE,
        "models": list(R33_MODELS),
        "challenger_models": list(R33_CHALLENGER_SLOTS),
        "windows": dataset["windows"],
        "hmm_windows": {},
        "knowledge_cutoff_date": dataset["days"][-1],
        **extra,
    }


def _assert_all_210_npz_identical(
    files_a: dict[str, bytes],
    files_b: dict[str, bytes],
    *,
    cohort_id: str = COHORT_ID,
    window_ids: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6),
) -> None:
    all_30_slugs = [m.lower() for m in (*R33_MODELS, *R33_CHALLENGER_SLOTS.values())]
    assert len(all_30_slugs) == 30
    for wid in window_ids:
        for slug in all_30_slugs:
            rel = f"{PREP_PREFIX}/oof/{cohort_id}/w{wid}/{slug}.npz"
            assert rel in files_a and rel in files_b, f"Missing {rel}"
            z_a = np.load(io.BytesIO(files_a[rel]), allow_pickle=True)
            z_b = np.load(io.BytesIO(files_b[rel]), allow_pickle=True)
            for arr_key in ("rank_scores", "targets", "dates", "symbols", "markets", "label_known_dates"):
                assert np.array_equal(z_a[arr_key], z_b[arr_key]), f"Mismatch {rel}:{arr_key}"


def _assert_controller_consensus_ready(manifest: dict[str, Any], *, expected_folds: int = 7) -> None:
    """Feed resumed manifest directly into REAL controller `build_oof_full_fit_feature_consensus`."""
    from routers.walk_forward import build_oof_full_fit_feature_consensus

    consensus = build_oof_full_fit_feature_consensus(manifest)
    assert consensus["status"] == "ready", f"Controller consensus blocked: {consensus}"
    assert consensus["fold_count"] == expected_folds
    assert consensus["selected_count"] == len(FEATURES131)


def _run_uninterrupted_7x30(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    dataset: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, bytes], list[dict[str, Any]]]:
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(tmp_path / "unint", dataset)
    trace: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=bucket, dataset=dataset, trace=trace)
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res = orch(payload)
    assert res["aggregate"]["oof_cohort_ready"] is True
    assert res["aggregate"]["new_fold_ids"] == [0, 1, 2, 3, 4, 5, 6]
    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    manifest = json.loads(files[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    # Every fold must have a sealed completion record written.
    for wid in range(7):
        assert recovery.fold_completion_record_path(COHORT_ID, wid) in files
    return manifest, files, trace


def test_7folds_30models_all_4_interruption_points_real_local_gcs_store_and_manifest_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """SA Rulings #2 & #6: 7 folds x 30 models on REAL LocalGcsStore + default_writable_prefixes + strict stage_list.

    Tests all 4 interruption points:
      1. Mid-fold (mid-fold w3)
      2. Cleanly between folds (after w2 completes & seals, before w3 starts)
      3. Right before writing the final per-fold completion record (`fold_results/w2.json`)
      4. Mid-upload / truncated artifact (see also dedicated 6-case corruption matrix test below)

    For EVERY resume:
      - Zero recomputation on healthy completed folds
      - All 210 OOF `.npz` bit-for-bit identical
      - Exact manifest.json diff passes fixed allowlist (including exact `oos_ic`, `fs_result`, `hmm_result`,
        `challenger_metrics`, `challenger_promotion_evidence`)
      - Real controller `build_oof_full_fit_feature_consensus(manifest)` returns `ready`!
    """
    assert len(R33_MODELS) == 10
    assert len(R33_CHALLENGER_SLOTS) == 20
    dataset = _build_small_7fold_dataset()
    orch = _raw_orchestrator()
    payload_colab = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    req_families, req_challengers = resolve_required_oof_models_from_request(payload_colab, repo_root=REPO_ROOT)
    assert len(req_families) == 10 and len(req_challengers) == 20
    allowed = derive_allowed_outbox_prefixes_from_shim(
        run_mode="oof",
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        window_ids=tuple(range(7)),
        repo_root=REPO_ROOT,
    )

    # 0. Uninterrupted baseline (7 folds x 30 models)
    manifest_unint, files_unint, trace_unint = _run_uninterrupted_7x30(monkeypatch, tmp_path, dataset)
    _assert_controller_consensus_ready(manifest_unint, expected_folds=7)

    # Verify strict fold-by-fold ordering across all 7 folds + intra-fold CPU/GPU concurrency
    for w_prev in range(6):
        w_next = w_prev + 1
        prev_ends = [e["end"] for e in trace_unint if e["wid"] == w_prev]
        next_starts = [e["start"] for e in trace_unint if e["wid"] == w_next]
        assert prev_ends and next_starts
        assert max(prev_ends) <= min(next_starts) + 1e-4, f"w{w_next} started before w{w_prev} finished"
    w0_cpu = [e for e in trace_unint if e["wid"] == 0 and e["kind"] == "cpu"]
    w0_gpu = [e for e in trace_unint if e["wid"] == 0 and e["kind"] == "gpu"]
    assert any(c["start"] < g["end"] and g["start"] < c["end"] for c in w0_cpu for g in w0_gpu)

    # ── Interruption Point 1: Mid-fold crash in w3 ─────────────────────────────────────────────
    _s1, b1, st1, ob1 = _make_real_shim_bucket(tmp_path / "int_mid_fold", dataset)
    _install_30model_fakes(monkeypatch, bucket=b1, dataset=dataset, trace=[], interrupt_on=("MASTER", 3))
    with pytest.raises(KeyboardInterrupt, match="simulated_vm_preemption_mid_w3"):
        orch(payload_colab)

    int1_files = _collect_combined_outbox_bytes(st1, ob1, set(dataset["base_objects"]))
    int1_outbox = _materialize_dir(tmp_path / "int1_outbox", int1_files)
    plan1 = select_oof_resume_artifacts(
        int1_outbox,
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=tuple(range(7)),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan1.complete_windows == (0, 1, 2)
    assert plan1.partial_windows_skipped == (3,)
    assert plan1.missing_windows == (4, 5, 6)
    for wid in (0, 1, 2):
        assert recovery.fold_completion_record_path(COHORT_ID, wid) in plan1.staged_rel_paths

    staged1 = {rel: (int1_outbox / rel).read_bytes() for rel in plan1.staged_rel_paths}
    _sr1, br1, str1, obr1 = _make_real_shim_bucket(tmp_path / "res_mid_fold", dataset, staged_resume_files=staged1)
    trace_r1: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br1, dataset=dataset, trace=trace_r1)
    res_r1 = orch(payload_colab)
    assert res_r1["aggregate"]["oof_cohort_ready"] is True
    assert res_r1["aggregate"]["reused_fold_ids"] == [0, 1, 2]
    assert res_r1["aggregate"]["new_fold_ids"] == [3, 4, 5, 6]
    assert [e for e in trace_r1 if e["wid"] in {0, 1, 2}] == []
    assert {e["wid"] for e in trace_r1} == {3, 4, 5, 6}
    files_r1 = _collect_combined_outbox_bytes(str1, obr1, set(dataset["base_objects"]))
    manifest_r1 = json.loads(files_r1[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    _assert_all_210_npz_identical(files_unint, files_r1)
    _assert_manifest_parity(manifest_unint, manifest_r1)
    _assert_controller_consensus_ready(manifest_r1, expected_folds=7)

    # ── Interruption Point 2: Cleanly between folds (after w2 seals, before w3 starts) ─────────
    _s2, b2, st2, ob2 = _make_real_shim_bucket(tmp_path / "int_between_folds", dataset)
    _install_30model_fakes(monkeypatch, bucket=b2, dataset=dataset, trace=[])
    real_write_seal = recovery.write_sealed_fold_completion_record
    sealed_seen: list[int] = []

    def _stop_after_w2_seal(*args: Any, **kwargs: Any) -> dict[str, Any]:
        out = real_write_seal(*args, **kwargs)
        wid = int(kwargs["window"]["window_id"])
        sealed_seen.append(wid)
        if wid == 2:
            raise KeyboardInterrupt("simulated_clean_stop_after_w2_before_w3")
        return out

    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", _stop_after_w2_seal)
    with pytest.raises(KeyboardInterrupt, match="simulated_clean_stop_after_w2_before_w3"):
        orch(payload_colab)
    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", real_write_seal)
    assert sealed_seen == [0, 1, 2]

    int2_files = _collect_combined_outbox_bytes(st2, ob2, set(dataset["base_objects"]))
    int2_outbox = _materialize_dir(tmp_path / "int2_outbox", int2_files)
    plan2 = select_oof_resume_artifacts(
        int2_outbox,
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=tuple(range(7)),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan2.complete_windows == (0, 1, 2)
    assert plan2.partial_windows_skipped == ()
    assert plan2.missing_windows == (3, 4, 5, 6)

    staged2 = {rel: (int2_outbox / rel).read_bytes() for rel in plan2.staged_rel_paths}
    _sr2, br2, str2, obr2 = _make_real_shim_bucket(tmp_path / "res_between_folds", dataset, staged_resume_files=staged2)
    trace_r2: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br2, dataset=dataset, trace=trace_r2)
    res_r2 = orch(payload_colab)
    assert res_r2["aggregate"]["reused_fold_ids"] == [0, 1, 2]
    assert res_r2["aggregate"]["new_fold_ids"] == [3, 4, 5, 6]
    assert [e for e in trace_r2 if e["wid"] in {0, 1, 2}] == []
    files_r2 = _collect_combined_outbox_bytes(str2, obr2, set(dataset["base_objects"]))
    manifest_r2 = json.loads(files_r2[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    _assert_all_210_npz_identical(files_unint, files_r2)
    _assert_manifest_parity(manifest_unint, manifest_r2)
    _assert_controller_consensus_ready(manifest_r2, expected_folds=7)

    # ── Interruption Point 3: Right BEFORE writing final per-fold completion record `w2.json` ──
    _s3, b3, st3, ob3 = _make_real_shim_bucket(tmp_path / "int_before_seal", dataset)
    _install_30model_fakes(monkeypatch, bucket=b3, dataset=dataset, trace=[])

    def _crash_before_w2_seal(*args: Any, **kwargs: Any) -> dict[str, Any]:
        wid = int(kwargs["window"]["window_id"])
        if wid == 2:
            raise KeyboardInterrupt("simulated_crash_before_writing_w2_completion_record")
        return real_write_seal(*args, **kwargs)

    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", _crash_before_w2_seal)
    with pytest.raises(KeyboardInterrupt, match="simulated_crash_before_writing_w2_completion_record"):
        orch(payload_colab)
    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", real_write_seal)

    int3_files = _collect_combined_outbox_bytes(st3, ob3, set(dataset["base_objects"]))
    # All 30 npzs of w2 are present, ONLY fold_results/w2.json is missing!
    assert recovery.fold_completion_record_path(COHORT_ID, 0) in int3_files
    assert recovery.fold_completion_record_path(COHORT_ID, 1) in int3_files
    assert recovery.fold_completion_record_path(COHORT_ID, 2) not in int3_files
    assert f"{PREP_PREFIX}/oof/{COHORT_ID}/w2/tabm_mkt9.npz" in int3_files

    int3_outbox = _materialize_dir(tmp_path / "int3_outbox", int3_files)
    plan3 = select_oof_resume_artifacts(
        int3_outbox,
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=tuple(range(7)),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan3.complete_windows == (0, 1)
    assert plan3.partial_windows_skipped == (2,)
    assert plan3.missing_windows == (3, 4, 5, 6)

    # Also prove VM-side recovery handles ALL w0+w1+w2 files staged WITHOUT w2.json gracefully (recomputes w2 only)!
    _sr3, br3, str3, obr3 = _make_real_shim_bucket(tmp_path / "res_before_seal", dataset, staged_resume_files=int3_files)
    trace_r3: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br3, dataset=dataset, trace=trace_r3)
    res_r3 = orch(payload_colab)
    assert res_r3["aggregate"]["oof_cohort_ready"] is True
    assert res_r3["aggregate"]["reused_fold_ids"] == [0, 1]
    assert res_r3["aggregate"]["new_fold_ids"] == [2, 3, 4, 5, 6]
    assert [e for e in trace_r3 if e["wid"] in {0, 1}] == []
    assert {e["wid"] for e in trace_r3} == {2, 3, 4, 5, 6}
    files_r3 = _collect_combined_outbox_bytes(str3, obr3, set(dataset["base_objects"]))
    manifest_r3 = json.loads(files_r3[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    _assert_all_210_npz_identical(files_unint, files_r3)
    _assert_manifest_parity(manifest_unint, manifest_r3)
    _assert_controller_consensus_ready(manifest_r3, expected_folds=7)


@pytest.mark.parametrize(
    "corruption_case",
    [
        "missing_timexer_weight",
        "missing_master_weight",
        "truncated_challenger_npz",
        "mismatched_tabm_weight_and_metadata",
        "missing_master_challenger_metadata",
        "missing_modernnca_challenger_metadata",
        "corrupted_fold_completion_record_json",
    ],
)
def test_must_fix_3_and_suggestion_3_mid_upload_corruption_recomputes_only_affected_fold(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    corruption_case: str,
) -> None:
    """Interruption Point 4 & Must-Fix 3 + Suggestion 3:
    Every corruption case in w1 on REAL LocalGcsStore + strict stage_list MUST:
      1. Be flagged incomplete by `select_oof_resume_artifacts` (w0 & w2 remain complete),
      2. Even if directly staged onto VM, NEVER brick `failed_preflight` in `recover_completed_oof_windows` —
         instead record exact diagnostic reason, reuse w0 & w2 with 0 recomputation, and recompute ONLY w1 (+ w3..w6),
      3. Produce a manifest identical to uninterrupted run (within fixed allowlist) & controller `ready`!
    """
    dataset = _build_small_7fold_dataset()
    orch = _raw_orchestrator()
    payload_colab = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    req_families, req_challengers = resolve_required_oof_models_from_request(payload_colab, repo_root=REPO_ROOT)
    allowed = derive_allowed_outbox_prefixes_from_shim(
        run_mode="oof",
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        window_ids=tuple(range(7)),
        repo_root=REPO_ROOT,
    )

    # Produce 3 completed folds (w0, w1, w2) + baseline uninterrupted manifest
    manifest_unint, files_unint, _ = _run_uninterrupted_7x30(monkeypatch, tmp_path / "base", dataset)

    # Take ONLY w0, w1, w2 files (simulate interruption after w2, then corrupt w1)
    w012_files: dict[str, bytes] = {}
    for wid in (0, 1, 2):
        rec_rel = recovery.fold_completion_record_path(COHORT_ID, wid)
        rec = json.loads(files_unint[rec_rel].decode("utf-8"))
        w012_files[rec_rel] = files_unint[rec_rel]
        for art_rel in rec["artifacts"]:
            w012_files[art_rel] = files_unint[art_rel]

    # Inject the exact corruption into w1
    if corruption_case == "missing_timexer_weight":
        tx_weights = [p for p in w012_files if p.startswith(f"universal/timexer/{COHORT_ID}-w1/") and p.endswith("/model.pt")]
        assert len(tx_weights) == 1
        del w012_files[tx_weights[0]]
    elif corruption_case == "missing_master_weight":
        target = f"universal/master/{COHORT_ID}-w1.pt"
        assert target in w012_files
        del w012_files[target]
    elif corruption_case == "truncated_challenger_npz":
        target = f"{PREP_PREFIX}/oof/{COHORT_ID}/w1/lightgbm_mkt0.npz"
        assert target in w012_files
        w012_files[target] = w012_files[target][:17]
    elif corruption_case == "mismatched_tabm_weight_and_metadata":
        target = f"universal/tabm/{COHORT_ID}-w1.pt"
        assert target in w012_files
        w012_files[target] = b"weights-from-different-host-tabm-w1"
    elif corruption_case == "missing_master_challenger_metadata":
        target = f"universal/master_resid3/metadata_{COHORT_ID}-w1-master_resid3.json"
        assert target in w012_files
        del w012_files[target]
    elif corruption_case == "missing_modernnca_challenger_metadata":
        target = f"universal/modernnca_mkt16o/metadata_{COHORT_ID}-w1-modernnca_mkt16o.json"
        assert target in w012_files
        del w012_files[target]
    elif corruption_case == "corrupted_fold_completion_record_json":
        target = recovery.fold_completion_record_path(COHORT_ID, 1)
        w012_files[target] = b'{"truncated": true'
    else:
        raise AssertionError(f"Unknown case {corruption_case}")

    # 1. Verify runner `select_oof_resume_artifacts` rejects w1 while keeping w0 and w2!
    corrupt_outbox = _materialize_dir(tmp_path / f"outbox_{corruption_case}", w012_files)
    plan = select_oof_resume_artifacts(
        corrupt_outbox,
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=tuple(range(7)),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan.complete_windows == (0, 2), f"{corruption_case}: expected (0, 2), got {plan.complete_windows}"
    assert plan.partial_windows_skipped == (1,), f"{corruption_case}: expected (1,), got {plan.partial_windows_skipped}"

    # 2. ALSO stage the corrupted w1 directly into REAL LocalGcsStore (simulating mid-transfer/VM-side corruption)
    #    and verify `walk_forward_orchestrator` NEVER bricks `failed_preflight`, records diagnostic,
    #    reuses w0 & w2 with 0 recomputation, and recomputes ONLY w1 (+ w3..w6)!
    _sr, br, str_dir, obr_dir = _make_real_shim_bucket(
        tmp_path / f"resume_{corruption_case}",
        dataset,
        staged_resume_files=w012_files,
    )
    trace_resumed: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_resumed)

    # Capture recovery diagnostics via real recover_completed_oof_windows wrapper
    captured_diag: dict[int, str] = {}
    real_recover = recovery.recover_completed_oof_windows

    def _spy_recover(**kwargs: Any) -> dict[int, dict[str, Any]]:
        diag = kwargs.get("recovery_diagnostics")
        out = real_recover(**kwargs)
        if isinstance(diag, dict):
            captured_diag.update(diag)
        return out

    monkeypatch.setattr(recovery, "recover_completed_oof_windows", _spy_recover)
    res = orch(payload_colab)
    monkeypatch.setattr(recovery, "recover_completed_oof_windows", real_recover)

    assert res.get("status") != "failed_preflight", f"{corruption_case} bricked failed_preflight: {res}"
    assert res["aggregate"]["oof_cohort_ready"] is True
    assert res["aggregate"]["reused_fold_ids"] == [0, 2]
    assert res["aggregate"]["new_fold_ids"] == [1, 3, 4, 5, 6]
    assert 1 in captured_diag and captured_diag[1], f"Missing diagnostic reason for w1 in {corruption_case}"
    assert [e for e in trace_resumed if e["wid"] in {0, 2}] == []
    assert {e["wid"] for e in trace_resumed} == {1, 3, 4, 5, 6}

    files_resumed = _collect_combined_outbox_bytes(str_dir, obr_dir, set(dataset["base_objects"]))
    manifest_resumed = json.loads(files_resumed[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    _assert_all_210_npz_identical(files_unint, files_resumed)
    _assert_manifest_parity(manifest_unint, manifest_resumed)
    _assert_controller_consensus_ready(manifest_resumed, expected_folds=7)


def test_commit_change_rejects_old_sealed_folds_and_recomputes_all(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Changing producer_source_sha between runs reuses 0 folds from old sealed records."""
    dataset_old = _build_small_7fold_dataset(producer_sha=PRODUCER_SHA, n_folds=3)
    _s_old, b_old, st_old, ob_old = _make_real_shim_bucket(tmp_path / "old_sha", dataset_old, window_ids=(0, 1, 2))
    _install_30model_fakes(monkeypatch, bucket=b_old, dataset=dataset_old, trace=[], producer_sha=PRODUCER_SHA)
    orch = _raw_orchestrator()
    payload_old = _base_payload(
        dataset_old,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res_old = orch(payload_old)
    assert res_old["aggregate"]["oof_cohort_ready"] is True
    old_files = _collect_combined_outbox_bytes(st_old, ob_old, set(dataset_old["base_objects"]))
    # Strip old manifest so new commit starts fresh with old fold artifacts staged
    old_files.pop(f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json", None)

    dataset_new = _build_small_7fold_dataset(producer_sha=ALT_PRODUCER_SHA, n_folds=3)
    _s_new, b_new, _st_new, _ob_new = _make_real_shim_bucket(
        tmp_path / "new_sha",
        dataset_new,
        window_ids=(0, 1, 2),
        staged_resume_files=old_files,
    )
    trace_new: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=b_new, dataset=dataset_new, trace=trace_new, producer_sha=ALT_PRODUCER_SHA)
    payload_new = _base_payload(
        dataset_new,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res_new = orch(payload_new)
    assert res_new["aggregate"]["oof_cohort_ready"] is True
    assert res_new["aggregate"]["reused_fold_ids"] == []
    assert res_new["aggregate"]["new_fold_ids"] == [0, 1, 2]
    assert {e["wid"] for e in trace_new} == {0, 1, 2}


@pytest.mark.parametrize("blocks_behavior", ["raise", "partial_error"])
def test_must_fix_4_market_conditioner_block_failure_fails_closed_on_colab(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    blocks_behavior: str,
) -> None:
    """Must-Fix 4: On Colab (`fold_by_fold=True`), market conditioner build failure MUST stop fail-closed
    BEFORE fold 1 completes, with NO manifest.json written and NO oof_cohort_ready=True."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / f"mf4_{blocks_behavior}", dataset, window_ids=(0, 1, 2)
    )
    trace: list[dict[str, Any]] = []
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        blocks_behavior=blocks_behavior,
    )
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    with pytest.raises(mc.MarketConditionerBlockUnavailableError, match="colab_market_conditioner_block_"):
        orch(payload)

    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json" not in files
    assert trace == [], f"Must stop fail-closed before fold 1 completes; ran: {trace}"


def test_item3_tail_cap_formula_and_colab_fail_closed_timeout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Item 3: Formula matches Card #726 math (11,400s for full R33) and timeout fails closed on Colab."""
    assert mc.compute_colab_challenger_tail_cap_s(7, 1) == 11400.0
    assert mc.compute_colab_challenger_tail_cap_s(0, 0) == 3600.0
    assert mc.compute_colab_challenger_tail_cap_s(1, 0) == 3600.0
    assert mc.compute_colab_challenger_tail_cap_s(2, 1) == 5400.0

    dataset = _build_small_7fold_dataset(n_folds=3)
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(tmp_path / "tail_cap", dataset, window_ids=(0, 1, 2))
    trace: list[dict[str, Any]] = []
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        slow_market_challenger=("TabM_MKT9", 0, 10.0),
    )
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=0.05,
        challenger_tail_cap_fail_closed=True,
    )
    with pytest.raises(mc.ChallengerTailCapExceededError, match=r"challenger_tail_cap_exceeded:w0:tabm_mkt9"):
        orch(payload)

    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json" not in files
    assert recovery.fold_completion_record_path(COHORT_ID, 0) not in files
    assert all(e["wid"] == 0 for e in trace), f"Later folds must not start after w0 tail-cap failure: {trace}"
    assert any(e["kind"] == "gpu:cancel" and e["model"] == "TabM_MKT9" for e in trace)


def test_acceptance4_modal_path_100pct_invariant_concurrent_and_nonfailing_tail_cap(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Acceptance #4: Modal path (fold_by_fold unset) keeps concurrent windows, cohort-wide GpuGate,
    non-failing tail cap, non-failing market blocks, and does NOT write fold_results/ files."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(tmp_path / "modal", dataset, window_ids=(0, 1, 2))
    trace: list[dict[str, Any]] = []
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        slow_market_challenger=("TabM_MKT9", 0, 10.0),
        fast_delays=False,
    )
    orch = _raw_orchestrator()
    monkeypatch.setattr(mc, "TAIL_CAP_S", 0.05)
    payload_modal = _base_payload(dataset, concurrent_windows=3)
    res = orch(payload_modal)

    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json" in files
    assert res["aggregate"]["oof_cohort_ready"] is True
    # Modal must NOT emit Colab fold_results/ completion files
    assert not any(p.startswith(f"walk_forward/oof_cohorts/{COHORT_ID}/fold_results/") for p in files)
    manifest = json.loads(files[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode("utf-8"))
    assert manifest["windows"][0]["challenger_metrics"]["tabm_mkt9"]["status"] == "unsupported"
    assert "tail_cap" in manifest["windows"][0]["challenger_metrics"]["tabm_mkt9"]["reason"]

    w0_span = (min(e["start"] for e in trace if e["wid"] == 0), max(e["end"] for e in trace if e["wid"] == 0))
    w1_span = (min(e["start"] for e in trace if e["wid"] == 1), max(e["end"] for e in trace if e["wid"] == 1))
    w2_span = (min(e["start"] for e in trace if e["wid"] == 2), max(e["end"] for e in trace if e["wid"] == 2))
    assert w1_span[0] < w0_span[1] and w2_span[0] < w0_span[1], (
        f"Modal must run windows concurrently: w0={w0_span}, w1={w1_span}, w2={w2_span}"
    )
    assert mc.resolve_tail_cap_s({}) == pytest.approx(0.05)


def test_real_training_extratrees_and_et_mkt0_scores_within_1e12_and_exact_row_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """SA Ruling #5: Real ExtraTreesRegressor training uninterrupted vs fold-by-fold resumed matches
    within 1e-12 tolerance while keeping seeds, row counts, dates, symbols, and order 100% identical."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = "active8-oof-card1066-real-et"
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        models=["ExtraTrees"],
        challenger_models=["et_mkt0"],
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=3600.0,
        challenger_tail_cap_fail_closed=True,
    )
    orch = _raw_orchestrator()

    # Uninterrupted
    _su, bu, stu, obu = _make_real_shim_bucket(tmp_path / "et_unint", dataset, cohort_id=cohort, window_ids=(0, 1, 2))
    _install_30model_fakes(monkeypatch, bucket=bu, dataset=dataset, trace=[], cohort_id=cohort)
    res_u = orch(payload)
    assert res_u["aggregate"]["oof_cohort_ready"] is True
    files_u = _collect_combined_outbox_bytes(stu, obu, set(dataset["base_objects"]))

    # Resume after w0 sealed
    w0_rec_rel = recovery.fold_completion_record_path(cohort, 0)
    w0_rec = json.loads(files_u[w0_rec_rel].decode("utf-8"))
    w0_staged = {w0_rec_rel: files_u[w0_rec_rel], **{p: files_u[p] for p in w0_rec["artifacts"]}}
    _sr, br, str_, obr = _make_real_shim_bucket(
        tmp_path / "et_resumed", dataset, cohort_id=cohort, window_ids=(0, 1, 2), staged_resume_files=w0_staged
    )
    trace_r: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_r, cohort_id=cohort)
    res_r = orch(payload)
    assert res_r["aggregate"]["oof_cohort_ready"] is True
    assert res_r["aggregate"]["reused_fold_ids"] == [0]
    assert res_r["aggregate"]["new_fold_ids"] == [1, 2]
    assert [e for e in trace_r if e["wid"] == 0] == []
    files_r = _collect_combined_outbox_bytes(str_, obr, set(dataset["base_objects"]))

    for wid in (0, 1, 2):
        for slug in ("extratrees", "extratrees_mkt0"):
            rel = f"{PREP_PREFIX}/oof/{cohort}/w{wid}/{slug}.npz"
            zu = np.load(io.BytesIO(files_u[rel]), allow_pickle=True)
            zr = np.load(io.BytesIO(files_r[rel]), allow_pickle=True)
            assert len(zu["rank_scores"]) == len(zr["rank_scores"]) > 0
            assert np.allclose(zu["rank_scores"], zr["rank_scores"], atol=1e-12, rtol=0.0)
            for key in ("targets", "dates", "symbols", "markets", "label_known_dates"):
                assert np.array_equal(zu[key], zr[key]), f"Order/row mismatch {rel}:{key}"


def test_gcs_shim_reads_resumed_artifacts_under_writable_prefix_with_stage_list(tmp_path: Path) -> None:
    """Verify gcs_shim serves resumed fold files in staged_dir under writable_prefixes even with strict stage_list."""
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    prep_file = staged / "universal/prep/manifest.json"
    resumed_oof = staged / f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz"
    resumed_rec = staged / recovery.fold_completion_record_path(COHORT_ID, 0)
    prep_file.parent.mkdir(parents=True, exist_ok=True)
    resumed_oof.parent.mkdir(parents=True, exist_ok=True)
    resumed_rec.parent.mkdir(parents=True, exist_ok=True)
    prep_file.write_text('{"ok":true}', encoding="utf-8")
    resumed_oof.write_bytes(b"resumed-npz-bytes")
    resumed_rec.write_text('{"window_id":0}', encoding="utf-8")

    writable = default_writable_prefixes(
        run_mode="oof",
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        window_ids=(0, 1),
        repo_root=REPO_ROOT,
    )
    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=staged,
            outbox_dir=outbox,
            stage_list=("universal/prep/manifest.json",),
            writable_prefixes=writable,
        )
    )
    assert store.exists(f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz") is True
    assert store.exists(recovery.fold_completion_record_path(COHORT_ID, 0)) is True
    raw, _ = store.read_bytes(f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz")
    assert raw == b"resumed-npz-bytes"
    assert store.exists(f"{PREP_PREFIX}/oof/{COHORT_ID}/w1/lightgbm.npz") is False
    assert store.exists(recovery.fold_completion_record_path(COHORT_ID, 1)) is False


def test_run_shim_job_enforces_colab_fold_by_fold_and_tail_cap_defaults(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Defense-in-depth: run_shim_job enforces fold_by_fold=True, concurrent_windows=1, and computed
    challenger_tail_cap_s even for legacy/hand-built requests without mutating the request dict."""
    import importlib

    _scrub_forbidden_credential_envs(monkeypatch)
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    staged.mkdir()
    outbox.mkdir()
    prep_manifest = staged / "universal/prep/manifest.json"
    prep_manifest.parent.mkdir(parents=True, exist_ok=True)
    prep_manifest.write_text('{"gcs_bucket":"test-bucket"}', encoding="utf-8")

    captured: list[dict[str, Any]] = []

    class _FakeModalApp:
        class _Fn:
            @staticmethod
            def local(payload: dict[str, Any]) -> dict[str, Any]:
                captured.append(dict(payload))
                return {"status": "ok"}

        walk_forward_orchestrator = _Fn()

    real_import = importlib.import_module

    def _fake_import(name: str, package: str | None = None):
        if name == "modal_app":
            return _FakeModalApp
        return real_import(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)

    legacy_req = {
        "cohort_id": COHORT_ID,
        "prep_gcs_prefix": "universal",
        "concurrent_windows": 7,
        "windows": [{"window_id": 0}, {"window_id": 1}],
        "challenger_models": [],
    }
    legacy_copy = dict(legacy_req)
    run_shim_job(
        run_mode="oof",
        producer_sha=PRODUCER_SHA,
        staged_dir=staged,
        outbox_dir=outbox,
        request_payload=legacy_req,
        repo_root=REPO_ROOT,
        cohort_id=COHORT_ID,
        execution_mode="thread",
    )
    assert legacy_req == legacy_copy, "run_shim_job must not mutate caller's request_payload"
    assert len(captured) == 1
    sent = captured[0]
    assert sent["fold_by_fold"] is True
    assert sent["concurrent_windows"] == 1
    assert sent["challenger_tail_cap_fail_closed"] is True
    assert sent["challenger_tail_cap_s"] == 11400.0


@pytest.mark.parametrize(
    "bad_return,expected_substr",
    [
        ({"status": "failed_preflight", "error": "prep_sha_mismatch", "required_action": "rebuild"}, "failed_preflight"),
        ({"status": "failed", "error": "fold_failed"}, "status=failed"),
        ({"error": "unexpected_orchestrator_error"}, "unexpected_orchestrator_error"),
        ({"gcs_path": "x", "aggregate": {"oof_cohort_ready": False, "oof_failed_folds": [0]}}, "oof_cohort_not_ready"),
    ],
)
def test_sa_ruling_3_run_job_fails_nonzero_on_non_ok_oof_status(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    bad_return: dict[str, Any],
    expected_substr: str,
) -> None:
    """SA Ruling #3 (Suggestion 1): non-ok OOF status (e.g. failed_preflight) MUST raise / exit non-zero
    and NEVER print `"ok": true`."""
    import importlib

    _scrub_forbidden_credential_envs(monkeypatch)
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    staged.mkdir()
    outbox.mkdir()
    prep_manifest = staged / "universal/prep/manifest.json"
    prep_manifest.parent.mkdir(parents=True, exist_ok=True)
    prep_manifest.write_text('{"gcs_bucket":"test-bucket"}', encoding="utf-8")
    req_path = staged / f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json"
    req_path.parent.mkdir(parents=True, exist_ok=True)
    req_path.write_text(
        json.dumps({
            "cohort_id": COHORT_ID,
            "prep_gcs_prefix": "universal",
            "windows": [{"window_id": 0}],
            "challenger_models": [],
        }),
        encoding="utf-8",
    )

    class _FakeModalApp:
        class _Fn:
            @staticmethod
            def local(payload: dict[str, Any]) -> dict[str, Any]:
                return dict(bad_return)

        walk_forward_orchestrator = _Fn()

    real_import = importlib.import_module

    def _fake_import(name: str, package: str | None = None):
        if name == "modal_app":
            return _FakeModalApp
        return real_import(name, package)

    monkeypatch.setattr(importlib, "import_module", _fake_import)
    receipt_path = tmp_path / "work" / "receipt.json"

    with pytest.raises(OofOrchestratorRunError, match=expected_substr):
        run_job_main([
            "--run-mode", "oof",
            "--producer-sha", PRODUCER_SHA,
            "--staged-dir", str(staged),
            "--outbox-dir", str(outbox),
            "--cohort-id", COHORT_ID,
            "--repo-root", str(REPO_ROOT),
            "--receipt-output", str(receipt_path),
            "--execution-mode", "thread",
            "--no-check-vm-credential-paths",
        ])

    captured_out = capsys.readouterr().out
    assert '"ok": true' not in captured_out
    assert receipt_path.is_file()
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    extra = receipt.get("extra") if isinstance(receipt.get("extra"), dict) else {}
    assert expected_substr in str(extra.get("oof_orchestrator_error") or "")


def test_shim_runtime_exit_handles_torch_non_iterable_path(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify `ShimRuntime.__exit__` (`runtime.py:440`) exits cleanly when `torch` is imported first."""
    import torch  # noqa: F401 - deliberately imported first in the same process

    _scrub_forbidden_credential_envs(monkeypatch)
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    staged.mkdir()
    outbox.mkdir()
    cfg = ShimRuntimeConfig(
        producer_sha=PRODUCER_SHA,
        staged_dir=staged,
        outbox_dir=outbox,
        repo_root=REPO_ROOT,
        execution_mode="thread",
        enable_net_guard=False,
        check_default_vm_credential_paths=False,
    )
    with ShimRuntime(cfg) as rt:
        assert rt.layout_root is not None and rt.layout_root.is_dir()
    # Exited cleanly without TypeError on torch.classes._ClassNamespace.__path__!


def test_must_fix_1_real_timexer_job_run_return_shape_seals_restores_and_detects_corruption(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """CR r2 Must-Fix 1: Invoke REAL `timexer_job.run()` so the exact production return dict
    (`saved: {weights_path, metadata_path, checksum, metadata}`, NO top-level `artifact_path`)
    is validated end-to-end against `write_sealed_fold_completion_record` and `_try_recover_sealed_fold`,
    and verify missing/corrupt `saved.weights_path` or `saved.metadata_path` reruns ONLY that fold."""
    from app import timexer_job
    from app import timexer_training

    dataset = _build_small_7fold_dataset(n_folds=2)
    cohort = "active8-oof-card1066-timexer-real"
    feature_sem = semantic_for_profile(R33_PROFILE)
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", PRODUCER_SHA)

    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / "tx_real", dataset, cohort_id=cohort, window_ids=(0, 1)
    )
    prep_manifest = json.loads(dataset["base_objects"][f"{PREP_PREFIX}/prep/manifest.json"].decode("utf-8"))
    prep_manifest_checksum = prep_manifest["manifest_checksum"]
    seq_manifest_checksum = _sha256(dataset["base_objects"][f"{SEQ_PREFIX}/prep/sequence_manifest.json"])

    def _run_real_timexer_for_window(w: dict[str, Any]) -> dict[str, Any]:
        wid = int(w["window_id"])
        fold_id = f"w{wid}"
        version = f"{cohort}-{fold_id}"
        rank_scores, targets, dates, symbols, markets, known_dates, train_known_max = _deterministic_scores(
            dataset, model_name="TimeXer", window=w, use_real_tree=False
        )
        oof_rows = [
            {
                "date": str(d),
                "symbol": str(s),
                "market": str(m),
                "target": float(t),
                "label_known_date": str(lk),
            }
            for d, s, m, t, lk in zip(dates, symbols, markets, targets, known_dates)
        ]
        eligible_by_date: dict[str, int] = {}
        for d in dates:
            eligible_by_date[str(d)] = eligible_by_date.get(str(d), 0) + 1

        def _fake_materialize(_bucket: Any, _payload: dict, directory: Path):
            target = directory / "canonical/prep/eligible_market_dates.json"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps({}), encoding="utf-8")
            return {**prep_manifest, "source_feature_date_min": w["train_start"]}, eligible_by_date

        def _fake_train(job: dict, _temp: Path, *, device: str = "cuda", full_fit: bool = False):
            return {
                "checkpoint": {"state_dict": {"w": [float(wid + 1), 2.0]}},
                "oof_scores": np.asarray(rank_scores, dtype=np.float64),
                "oof_rows": oof_rows,
                "report": {
                    "device": device,
                    "torch_float32_matmul_precision": "high",
                    "checkpoint_selection": "best_val_ic",
                    "training_signal_date_min": w["train_start"],
                    "training_signal_date_max": w["train_end"],
                    "train_rows": 100,
                    "selected_epochs": 5,
                    "training_label_known_max": train_known_max,
                },
            }

        monkeypatch.setattr(timexer_job, "materialize_inputs", _fake_materialize)
        monkeypatch.setattr(timexer_training, "train", _fake_train)

        tx_payload = {
            "generation_mode": "purged_oof",
            "version": version,
            "output_model_version": version,
            "cohort_id": cohort,
            "fold_id": fold_id,
            "window_id": wid,
            "gcs_prefix": PREP_PREFIX,
            "run_date": dataset["days"][-1],
            "train_start": w["train_start"],
            "train_end": w["train_end"],
            "test_start": w["test_start"],
            "test_end": w["test_end"],
            "exogenous": True,
            "settings": {"feature_history_schema": feature_sem, "epochs": 5},
            "dataset_snapshot": {
                "manifest_path": f"{PREP_PREFIX}/prep/manifest.json",
                "manifest_checksum": prep_manifest_checksum,
            },
        }
        return timexer_job.run(tx_payload, bucket=bucket)

    tx_results: dict[int, dict[str, Any]] = {}
    fold_results: dict[int, dict[str, Any]] = {}
    model_coverage = {"requested_models": ["TimeXer"], "active8_models": ["TimeXer"], "unsupported_models": []}
    for w in dataset["windows"]:
        wid = int(w["window_id"])
        tx_res = _run_real_timexer_for_window(w)
        # Assert REAL timexer_job.run() nests checkpoint identity under `saved` (no top-level artifact_path/metadata_path)
        assert isinstance(tx_res.get("saved"), dict)
        assert "artifact_path" not in tx_res
        assert "metadata_path" not in tx_res
        assert "checksum" not in tx_res
        assert tx_res["saved"]["weights_path"].endswith("/model.pt")
        assert tx_res["saved"]["metadata_path"].endswith("/metadata.json")
        assert len(tx_res["saved"]["checksum"]) == 64

        tx_results[wid] = tx_res
        tracking = tx_res["ic_tracking"]["TimeXer"]
        oof_art = tx_res["oof_artifact"]
        cpcv = tracking["model_cpcv"]
        fold_res = {
            "window_id": wid,
            "train_range": [w["train_start"], w["train_end"]],
            "test_range": [w["test_start"], w["test_end"]],
            "model_coverage": model_coverage,
            "source_prep_gcs_prefix": PREP_PREFIX,
            "source_prep_manifest_checksum": prep_manifest_checksum,
            "source_producer_source_sha": PRODUCER_SHA,
            "source_sequence_gcs_prefix": SEQ_PREFIX,
            "source_sequence_manifest_checksum": seq_manifest_checksum,
            "TimeXer_result": tx_res,
            "model_metrics": {
                "TimeXer": {
                    "status": "ready",
                    "oos_ic": tracking["oos_ic"],
                    "oof_artifact": oof_art["path"],
                    "artifact_checksum": oof_art["payload_checksum"],
                    "coverage": float(cpcv.get("coverage_gate_value") or cpcv.get("coverage_mean") or 1.0),
                    "coverage_gate_semantics": str(cpcv.get("coverage_gate_semantics") or "coverage_mean"),
                    "coverage_mode": str((cpcv.get("policy") or {}).get("coverage_mode") or "sequence_window"),
                }
            },
            "oof_fold_ready": True,
        }
        fold_results[wid] = fold_res
        sealed = recovery.write_sealed_fold_completion_record(
            bucket,
            fold_result=fold_res,
            window=w,
            models=["TimeXer"],
            challenger_models=[],
            challenger_slots={},
            cohort_id=cohort,
            prep_prefix=PREP_PREFIX,
            prep_manifest_checksum=prep_manifest_checksum,
            sequence_prefix=SEQ_PREFIX,
            sequence_manifest_checksum=seq_manifest_checksum,
            producer_source_sha=PRODUCER_SHA,
            feature_semantic_version=feature_sem,
        )
        assert sealed["artifact_count"] == 4  # npz + evidence.json + saved.weights_path + saved.metadata_path
        rec = json.loads(bucket.blob(sealed["path"]).download_as_bytes().decode("utf-8"))
        assert tx_res["saved"]["weights_path"] in rec["artifacts"]
        assert tx_res["saved"]["metadata_path"] in rec["artifacts"]
        assert rec["artifacts"][tx_res["saved"]["weights_path"]] == tx_res["saved"]["checksum"]

    # Clean recovery restores both w0 and w1 verbatim
    r33_lineage = {"producer_source_sha": PRODUCER_SHA, "feature_semantic_version": feature_sem}
    clean_diag: dict[int, str] = {}
    recovered_clean = recovery.recover_completed_oof_windows(
        bucket=bucket,
        requested_windows=dataset["windows"],
        models=["TimeXer"],
        cohort_id=cohort,
        prep_prefix=PREP_PREFIX,
        prep_manifest_checksum=prep_manifest_checksum,
        sequence_prefix=SEQ_PREFIX,
        sequence_manifest_checksum=seq_manifest_checksum,
        model_coverage=model_coverage,
        r33_lineage=r33_lineage,
        challenger_models=[],
        challenger_slots={},
        require_challengers_for_recovery=True,
        recovery_diagnostics=clean_diag,
    )
    assert sorted(recovered_clean) == [0, 1]
    assert clean_diag == {}

    # Missing or corrupt saved.weights_path / saved.metadata_path on w1 reruns ONLY w1 (w0 still recovered!)
    all_files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    w1_weights = tx_results[1]["saved"]["weights_path"]
    w1_meta = tx_results[1]["saved"]["metadata_path"]
    for label, target_path, mode in (
        ("delete_weights", w1_weights, "delete"),
        ("corrupt_weights", w1_weights, "corrupt"),
        ("delete_meta", w1_meta, "delete"),
        ("corrupt_meta", w1_meta, "corrupt"),
    ):
        mutated = dict(all_files)
        if mode == "delete":
            del mutated[target_path]
        else:
            mutated[target_path] = b"corrupted-timexer-artifact"
        _s_m, b_m, _st_m, _ob_m = _make_real_shim_bucket(
            tmp_path / f"tx_mut_{label}",
            dataset,
            cohort_id=cohort,
            window_ids=(0, 1),
            staged_resume_files=mutated,
        )
        diag: dict[int, str] = {}
        rec_mut = recovery.recover_completed_oof_windows(
            bucket=b_m,
            requested_windows=dataset["windows"],
            models=["TimeXer"],
            cohort_id=cohort,
            prep_prefix=PREP_PREFIX,
            prep_manifest_checksum=prep_manifest_checksum,
            sequence_prefix=SEQ_PREFIX,
            sequence_manifest_checksum=seq_manifest_checksum,
            model_coverage=model_coverage,
            r33_lineage=r33_lineage,
            challenger_models=[],
            challenger_slots={},
            require_challengers_for_recovery=True,
            recovery_diagnostics=diag,
        )
        assert sorted(rec_mut) == [0], f"{label}: expected only w0 recovered, got {sorted(rec_mut)}"
        assert 1 in diag and diag[1], f"{label}: expected diagnostic for w1"


@pytest.mark.parametrize(
    "seq_model,mutation",
    [
        ("PatchTST", "delete"),
        ("PatchTST", "corrupt"),
        ("iTransformer", "delete"),
        ("iTransformer", "corrupt"),
    ],
)
def test_suggestion_2_sequence_fold_model_artifact_pinned_and_corruption_reruns_only_affected_fold(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    seq_model: str,
    mutation: str,
) -> None:
    """Claude Ruling Suggestion 2: PatchTST and iTransformer `fold_model_artifact` MUST be pinned in the
    sealed fold manifest, and deleting/corrupting it on w1 triggers rerunning ONLY w1 while w0 & w2 reuse."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = f"active8-oof-card1066-seq-{seq_model.lower()}-{mutation}"
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    req_families, req_challengers = resolve_required_oof_models_from_request(payload, repo_root=REPO_ROOT)
    allowed = derive_allowed_outbox_prefixes_from_shim(
        run_mode="oof",
        cohort_id=cohort,
        prep_prefix=PREP_PREFIX,
        window_ids=(0, 1, 2),
        repo_root=REPO_ROOT,
    )

    _su, bu, stu, obu = _make_real_shim_bucket(tmp_path / "base", dataset, cohort_id=cohort, window_ids=(0, 1, 2))
    _install_30model_fakes(monkeypatch, bucket=bu, dataset=dataset, trace=[], cohort_id=cohort)
    res_u = orch(payload)
    assert res_u["aggregate"]["oof_cohort_ready"] is True
    files_u = _collect_combined_outbox_bytes(stu, obu, set(dataset["base_objects"]))
    manifest_u = json.loads(files_u[f"walk_forward/oof_cohorts/{cohort}/manifest.json"].decode("utf-8"))

    # Verify BOTH PatchTST and iTransformer fold_model_artifact paths are pinned in sealed record w1
    w1_rec_rel = recovery.fold_completion_record_path(cohort, 1)
    w1_rec = json.loads(files_u[w1_rec_rel].decode("utf-8"))
    for m in ("PatchTST", "iTransformer"):
        fma = w1_rec["fold_result"][f"{m}_result"]["fold_model_artifact"]
        assert isinstance(fma, dict) and fma["path"] in w1_rec["artifacts"]
        assert w1_rec["artifacts"][fma["path"]] == fma["checksum"]

    # Build w0+w1+w2 staged files and mutate target sequence model's fold_model_artifact in w1
    staged_files: dict[str, bytes] = {}
    for wid in (0, 1, 2):
        rec_rel = recovery.fold_completion_record_path(cohort, wid)
        rec = json.loads(files_u[rec_rel].decode("utf-8"))
        staged_files[rec_rel] = files_u[rec_rel]
        for art_rel in rec["artifacts"]:
            staged_files[art_rel] = files_u[art_rel]

    target_fma = w1_rec["fold_result"][f"{seq_model}_result"]["fold_model_artifact"]["path"]
    assert target_fma in staged_files
    if mutation == "delete":
        del staged_files[target_fma]
    else:
        staged_files[target_fma] = b"corrupted-nf-safetensors-zip"

    # Runner select_oof_resume_artifacts rejects w1 while preserving w0 and w2
    corrupt_dir = _materialize_dir(tmp_path / "corrupt_outbox", staged_files)
    plan = select_oof_resume_artifacts(
        corrupt_dir,
        cohort_id=cohort,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=(0, 1, 2),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan.complete_windows == (0, 2)
    assert plan.partial_windows_skipped == (1,)

    # Even if directly staged onto VM, orchestrator recomputes ONLY w1 (0 recomputation on w0 & w2)
    _sr, br, str_, obr = _make_real_shim_bucket(
        tmp_path / "resumed", dataset, cohort_id=cohort, window_ids=(0, 1, 2), staged_resume_files=staged_files
    )
    trace_r: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_r, cohort_id=cohort)
    res_r = orch(payload)
    assert res_r["aggregate"]["oof_cohort_ready"] is True
    assert res_r["aggregate"]["reused_fold_ids"] == [0, 2]
    assert res_r["aggregate"]["new_fold_ids"] == [1]
    assert [e for e in trace_r if e["wid"] in {0, 2}] == []
    assert {e["wid"] for e in trace_r} == {1}

    files_r = _collect_combined_outbox_bytes(str_, obr, set(dataset["base_objects"]))
    manifest_r = json.loads(files_r[f"walk_forward/oof_cohorts/{cohort}/manifest.json"].decode("utf-8"))
    _assert_manifest_parity(manifest_u, manifest_r)


def test_dlinear_saved_return_shape_pins_cleanly_in_collect_fold_artifacts_manifest(tmp_path: Path) -> None:
    """Verify DLinear's real `saved` return dict (`modal_app.py:train_dlinear_universal`) seals cleanly."""
    dataset = _build_small_7fold_dataset(n_folds=1)
    cohort = "active8-oof-card1066-dlinear-seal"
    _store, bucket, _st, _ob = _make_real_shim_bucket(tmp_path / "dl", dataset, cohort_id=cohort, window_ids=(0,))
    w = dataset["windows"][0]
    version = f"{cohort}-w0"
    oof_raw = b"fake-dlinear-oof-bytes"
    oof_sha = _sha256(oof_raw)
    oof_path = f"{PREP_PREFIX}/oof/{cohort}/w0/dlinear.npz"
    w_raw = b"fake-dlinear-weights"
    w_sha = _sha256(w_raw)
    w_path = f"universal/dlinear/{version}.pt"
    m_path = f"universal/dlinear/metadata_{version}.json"
    bucket.blob(oof_path).upload_from_string(oof_raw)
    bucket.blob(w_path).upload_from_string(w_raw)
    bucket.blob(m_path).upload_from_string(json.dumps({"model_name": "DLinear", "version": version}))

    fold_result = {
        "model_metrics": {
            "DLinear": {"status": "ready", "oof_artifact": oof_path, "artifact_checksum": oof_sha}
        },
        "DLinear_result": {
            "saved": {"weights_path": w_path, "metadata_path": m_path, "checksum": w_sha},
            "version": version,
            "type": "dlinear_universal",
        },
    }
    artifacts = recovery._collect_fold_artifacts_manifest(
        bucket,
        fold_result=fold_result,
        models=["DLinear"],
        challenger_pairs=[],
        prep_prefix=PREP_PREFIX,
        cohort_id=cohort,
        fold_id="w0",
    )
    assert artifacts[oof_path] == oof_sha
    assert artifacts[w_path] == w_sha
    assert m_path in artifacts


@pytest.mark.parametrize("seal_fail_mode", ["write_raises", "missing_artifact_in_seal"])
def test_must_fix_2_colab_fold_seal_failure_fails_closed_immediately_and_blocks_run_job(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    seal_fail_mode: str,
) -> None:
    """CR r2 Must-Fix 2: In Colab mode, if sealing fails after all 30 models finish a fold, STOP
    immediately on that fold with `fold_seal_failed:w<N>:<reason>` (non-ok OOF status, no manifest.json,
    later folds never start, prior folds stay sealed, `run_job` raises `OofOrchestratorRunError`)."""
    from scripts.r33_colab.shim.run_job import _verify_oof_orchestrator_result

    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = f"active8-oof-card1066-seal-fail-{seal_fail_mode}"
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / f"seal_fail_{seal_fail_mode}", dataset, cohort_id=cohort, window_ids=(0, 1, 2)
    )
    trace: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=bucket, dataset=dataset, trace=trace, cohort_id=cohort)

    real_write_seal = recovery.write_sealed_fold_completion_record

    def _fail_w1_seal(*args: Any, **kwargs: Any) -> dict[str, Any]:
        wid = int(kwargs["window"]["window_id"])
        if wid == 1:
            if seal_fail_mode == "write_raises":
                raise RuntimeError("simulated_outbox_write_error")
            # Simulate missing TimeXer weight right before sealing w1
            tx_saved = kwargs["fold_result"]["TimeXer_result"]["saved"]
            bucket.blob(tx_saved["weights_path"]).delete()
        return real_write_seal(*args, **kwargs)

    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", _fail_w1_seal)
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res = orch(payload)
    monkeypatch.setattr(recovery, "write_sealed_fold_completion_record", real_write_seal)

    assert res["status"] == "failed"
    assert res["failed_window_id"] == 1
    assert res["fold_id"] == "w1"
    assert str(res["error"]).startswith("fold_seal_failed:w1:")
    if seal_fail_mode == "write_raises":
        assert "simulated_outbox_write_error" in res["error"]
    else:
        assert "FileNotFoundError" in res["error"]

    # run_job fail-closed verification MUST reject this non-ok return
    oof_ok, oof_err, oof_status = _verify_oof_orchestrator_result(res)
    assert oof_ok is False
    assert oof_status == "failed"
    assert oof_err is not None and "fold_seal_failed:w1:" in oof_err

    # w2 must NEVER have started; NO manifest.json written; w0 remains sealed, w1 is NOT sealed
    assert {e["wid"] for e in trace} == {0, 1}, f"w2 must not run after w1 seal failure: {trace}"
    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{cohort}/manifest.json" not in files
    assert recovery.fold_completion_record_path(cohort, 0) in files
    assert recovery.fold_completion_record_path(cohort, 1) not in files

    # Resuming after fixing the seal bug reuses w0 with 0 recomputation and finishes w1 + w2 cleanly!
    _sr, br, str_, obr = _make_real_shim_bucket(
        tmp_path / f"seal_resume_{seal_fail_mode}",
        dataset,
        cohort_id=cohort,
        window_ids=(0, 1, 2),
        staged_resume_files=files,
    )
    trace_r: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_r, cohort_id=cohort)
    res_r = orch(payload)
    assert res_r["aggregate"]["oof_cohort_ready"] is True
    assert res_r["aggregate"]["reused_fold_ids"] == [0]
    assert res_r["aggregate"]["new_fold_ids"] == [1, 2]
    assert [e for e in trace_r if e["wid"] == 0] == []


@pytest.mark.parametrize(
    "slot_name,model_alias",
    [
        ("tabm_mkt9", "TabM_MKT9"),
        ("et_mkt16", "ExtraTrees_MKT16"),
        ("lgbm_noetf", "LightGBM_NOETF"),
        ("master_resid3", "MASTER_RESID3"),
    ],
)
def test_suggestion_1_colab_challenger_fails_twice_stops_immediately_and_resumes_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    slot_name: str,
    model_alias: str,
) -> None:
    """Claude Ruling Suggestion 1: In Colab mode, when ANY challenger fails twice (non-timeout, e.g. OOM),
    STOP immediately on that fold, report fold + model + reason clearly, keep prior folds sealed, write
    NO manifest.json, and ensure resume reruns ONLY from that fold onward."""
    from scripts.r33_colab.shim.run_job import _verify_oof_orchestrator_result

    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = f"active8-oof-card1066-ch2-{slot_name}"
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / f"ch2_{slot_name}", dataset, cohort_id=cohort, window_ids=(0, 1, 2)
    )
    trace: list[dict[str, Any]] = []
    attempts_map: dict[tuple[str, int], int] = {}
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        cohort_id=cohort,
        fail_challenger={(model_alias, 1): ["CUDA out of memory", "CUDA out of memory"]},
        challenger_attempt_counts=attempts_map,
    )
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res = orch(payload)

    assert attempts_map[(model_alias, 1)] == 2
    assert res["status"] == "failed"
    assert res["failed_window_id"] == 1
    assert res["fold_id"] == "w1"
    assert res["failed_slot"] == slot_name
    assert res["failed_model"] == model_alias
    assert res["attempts"] == 2
    assert res["failure_reason"] == "CUDA out of memory"
    assert res["error"] == f"challenger_failed_twice:w1:{model_alias}:CUDA out of memory"

    # run_job fail-closed verification MUST reject this non-ok return
    oof_ok, oof_err, oof_status = _verify_oof_orchestrator_result(res)
    assert oof_ok is False
    assert oof_status == "failed"
    assert oof_err is not None and f"challenger_failed_twice:w1:{model_alias}:CUDA out of memory" in oof_err

    # w2 must NEVER start; NO manifest.json written; w0 sealed cleanly, w1 NOT sealed
    assert {e["wid"] for e in trace} == {0, 1}, f"w2 must not run after w1 challenger failure: {trace}"
    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{cohort}/manifest.json" not in files
    assert recovery.fold_completion_record_path(cohort, 0) in files
    assert recovery.fold_completion_record_path(cohort, 1) not in files

    # Resuming reuses w0 with 0 recomputation and runs w1 + w2 cleanly to completion
    _sr, br, str_, obr = _make_real_shim_bucket(
        tmp_path / f"ch2_resume_{slot_name}",
        dataset,
        cohort_id=cohort,
        window_ids=(0, 1, 2),
        staged_resume_files=files,
    )
    trace_r: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_r, cohort_id=cohort)
    res_r = orch(payload)
    assert res_r["aggregate"]["oof_cohort_ready"] is True
    assert res_r["aggregate"]["reused_fold_ids"] == [0]
    assert res_r["aggregate"]["new_fold_ids"] == [1, 2]
    assert [e for e in trace_r if e["wid"] == 0] == []
    assert {e["wid"] for e in trace_r} == {1, 2}


def test_suggestion_1_colab_single_failure_recovers_on_retry_and_modal_double_failure_untouched(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify:
      1. In Colab mode, a challenger failing ONCE (attempt 1) and succeeding on attempt 2 recovers & seals cleanly.
      2. In Modal mode (`fold_by_fold=False`), a challenger failing TWICE stays 100% untouched: continues all folds,
         publishes manifest.json, keeps `oof_cohort_ready=True`, and records `status=failed, attempts=2`."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    orch = _raw_orchestrator()

    # Part 1: Colab single transient failure -> recovers on attempt 2
    cohort_retry = "active8-oof-card1066-colab-retry-ok"
    _sc, bc, stc, obc = _make_real_shim_bucket(tmp_path / "colab_retry", dataset, cohort_id=cohort_retry, window_ids=(0, 1, 2))
    retry_counts: dict[tuple[str, int], int] = {}
    _install_30model_fakes(
        monkeypatch,
        bucket=bc,
        dataset=dataset,
        trace=[],
        cohort_id=cohort_retry,
        fail_challenger={
            ("TabM_MKT9", 1): ["transient_oom_attempt_1"],
            ("LightGBM_NOETF", 1): ["transient_io_attempt_1"],
        },
        challenger_attempt_counts=retry_counts,
    )
    payload_colab = _base_payload(
        dataset,
        cohort_id=cohort_retry,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res_c = orch(payload_colab)
    assert res_c["aggregate"]["oof_cohort_ready"] is True
    assert retry_counts[("TabM_MKT9", 1)] == 2
    assert retry_counts[("LightGBM_NOETF", 1)] == 2
    files_c = _collect_combined_outbox_bytes(stc, obc, set(dataset["base_objects"]))
    assert recovery.fold_completion_record_path(cohort_retry, 1) in files_c

    # Part 2: Modal mode (fold_by_fold unset/False) double failure MUST remain 100% untouched!
    cohort_modal = "active8-oof-card1066-modal-ch2-untouched"
    _sm, bm, stm, obm = _make_real_shim_bucket(tmp_path / "modal_ch2", dataset, cohort_id=cohort_modal, window_ids=(0, 1, 2))
    modal_counts: dict[tuple[str, int], int] = {}
    _install_30model_fakes(
        monkeypatch,
        bucket=bm,
        dataset=dataset,
        trace=[],
        cohort_id=cohort_modal,
        fail_challenger={("TabM_MKT9", 1): ["CUDA out of memory", "CUDA out of memory"]},
        challenger_attempt_counts=modal_counts,
    )
    payload_modal = _base_payload(dataset, cohort_id=cohort_modal, concurrent_windows=3)
    res_m = orch(payload_modal)
    assert modal_counts[("TabM_MKT9", 1)] == 2
    assert res_m["aggregate"]["oof_cohort_ready"] is True
    files_m = _collect_combined_outbox_bytes(stm, obm, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{cohort_modal}/manifest.json" in files_m
    assert not any(p.startswith(f"walk_forward/oof_cohorts/{cohort_modal}/fold_results/") for p in files_m)
    manifest_m = json.loads(files_m[f"walk_forward/oof_cohorts/{cohort_modal}/manifest.json"].decode("utf-8"))
    w1_tabm = manifest_m["windows"][1]["challenger_metrics"]["tabm_mkt9"]
    assert w1_tabm["status"] == "failed"
    assert w1_tabm["reason"] == "CUDA out of memory"
    assert w1_tabm["attempts"] == 2


def test_cr_r4_colab_core_model_single_failure_retries_once_and_recovers(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """CR r3->r4 Req 2(a): In Colab mode (fold_by_fold=True), transient non-timeout core model
    failures (ALSTM, TabM, TimeXer, and LightGBM/tree bundle) retry once and seal cleanly."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = "active8-oof-card1066-core-retry-ok"
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / "core_retry_ok", dataset, cohort_id=cohort, window_ids=(0, 1, 2)
    )
    core_counts: dict[tuple[str, int], int] = {}
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=[],
        cohort_id=cohort,
        fail_core={
            ("ALSTM", 1): ["transient_cuda_error_1"],
            ("TabM", 1): ["transient_oom_1"],
            ("TimeXer", 1): ["transient_timexer_1"],
            ("LightGBM", 1): ["transient_tree_1"],
        },
        core_attempt_counts=core_counts,
    )
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res = orch(payload)

    assert res["aggregate"]["oof_cohort_ready"] is True
    for model_name in ("ALSTM", "TabM", "TimeXer", "LightGBM"):
        assert core_counts[(model_name, 1)] == 2, f"Expected 2 attempts for {model_name} on w1"
    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    for wid in (0, 1, 2):
        assert recovery.fold_completion_record_path(cohort, wid) in files
    assert f"walk_forward/oof_cohorts/{cohort}/manifest.json" in files


@pytest.mark.parametrize("core_model", ["ALSTM", "TabM", "TimeXer", "LightGBM"])
def test_cr_r4_colab_core_model_fails_twice_stops_immediately_and_resumes_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    core_model: str,
) -> None:
    """CR r3->r4 Req 2(b): In Colab mode, when ANY core model fails twice (non-timeout),
    STOP immediately on that fold (cancelling slow peer tasks cleanly), return
    `core_model_failed_twice:w<N>:<Model>:<reason>` with attempts=2, reject in `run_job`,
    keep prior folds sealed with NO manifest.json, and resume cleanly from the failed fold."""
    from scripts.r33_colab.shim.run_job import _verify_oof_orchestrator_result

    dataset = _build_small_7fold_dataset(n_folds=3)
    cohort = f"active8-oof-card1066-core2-{core_model.lower()}"
    _store, bucket, staged_dir, outbox_dir = _make_real_shim_bucket(
        tmp_path / f"core2_{core_model}", dataset, cohort_id=cohort, window_ids=(0, 1, 2)
    )
    trace: list[dict[str, Any]] = []
    core_counts: dict[tuple[str, int], int] = {}
    slow_peer = "MASTER" if core_model != "MASTER" else "GNN"
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        cohort_id=cohort,
        fail_core={(core_model, 1): ["CUDA out of memory", "CUDA out of memory"]},
        core_attempt_counts=core_counts,
        slow_core=(slow_peer, 1, 5.0),
    )
    orch = _raw_orchestrator()
    payload = _base_payload(
        dataset,
        cohort_id=cohort,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    t_start = time.monotonic()
    res = orch(payload)
    elapsed_s = time.monotonic() - t_start

    # Must abort immediately without waiting for the 5.0s slow peer task!
    assert elapsed_s < 3.0, f"Expected immediate cancellation of peer task, took {elapsed_s:.2f}s"
    assert not any(e["wid"] == 1 and e["model"] == slow_peer for e in trace)

    assert core_counts[(core_model, 1)] == 2
    assert res["status"] == "failed"
    assert res["failed_window_id"] == 1
    assert res["fold_id"] == "w1"
    assert res["failed_model"] == core_model
    assert res["failure_reason"] == "CUDA out of memory"
    assert res["attempts"] == 2
    assert res["error"] == f"core_model_failed_twice:w1:{core_model}:CUDA out of memory"
    assert res["required_action"] == "resume_oof_cohort_to_recompute_failed_fold"

    # run_job fail-closed check MUST reject this non-ok result
    oof_ok, oof_err, oof_status = _verify_oof_orchestrator_result(res)
    assert oof_ok is False
    assert oof_status == "failed"
    assert oof_err is not None and f"core_model_failed_twice:w1:{core_model}:CUDA out of memory" in oof_err

    # w2 must NEVER start; NO manifest.json written; w0 stays sealed, w1 NOT sealed
    assert 2 not in {e["wid"] for e in trace}, f"w2 must not run after w1 core failure: {trace}"
    files = _collect_combined_outbox_bytes(staged_dir, outbox_dir, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{cohort}/manifest.json" not in files
    assert recovery.fold_completion_record_path(cohort, 0) in files
    assert recovery.fold_completion_record_path(cohort, 1) not in files

    # Resume reuses w0 with 0 recomputation and finishes w1 + w2 cleanly
    _sr, br, str_, obr = _make_real_shim_bucket(
        tmp_path / f"core2_resume_{core_model}",
        dataset,
        cohort_id=cohort,
        window_ids=(0, 1, 2),
        staged_resume_files=files,
    )
    trace_r: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=br, dataset=dataset, trace=trace_r, cohort_id=cohort)
    res_r = orch(payload)
    assert res_r["aggregate"]["oof_cohort_ready"] is True
    assert res_r["aggregate"]["reused_fold_ids"] == [0]
    assert res_r["aggregate"]["new_fold_ids"] == [1, 2]
    assert [e for e in trace_r if e["wid"] == 0] == []
    assert {e["wid"] for e in trace_r} == {1, 2}


def test_cr_r4_colab_core_timeout_does_not_retry_and_modal_core_failure_untouched(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """CR r3->r4 Req 2(c):
    1. In Colab mode, TimeoutError on a core model stops immediately with attempts==1 (no retry).
    2. In Modal mode (fold_by_fold=False), core model failure is 100% untouched (attempts==1,
       no extra retry, continues remaining folds and writes manifest.json)."""
    dataset = _build_small_7fold_dataset(n_folds=3)
    orch = _raw_orchestrator()

    # Part 1: Colab TimeoutError -> no retry (attempts == 1)
    cohort_to = "active8-oof-card1066-core-timeout"
    _st, bt, _stt, _obt = _make_real_shim_bucket(tmp_path / "colab_to", dataset, cohort_id=cohort_to, window_ids=(0, 1, 2))
    to_counts: dict[tuple[str, int], int] = {}
    _install_30model_fakes(
        monkeypatch,
        bucket=bt,
        dataset=dataset,
        trace=[],
        cohort_id=cohort_to,
        fail_core={("ALSTM", 1): [TimeoutError("trainer_timeout_1800s")]},
        core_attempt_counts=to_counts,
    )
    payload_colab = _base_payload(
        dataset,
        cohort_id=cohort_to,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res_to = orch(payload_colab)
    assert to_counts[("ALSTM", 1)] == 1
    assert res_to["status"] == "failed"
    assert res_to["attempts"] == 1
    assert res_to["error"] == "core_model_timeout:w1:ALSTM:trainer_timeout_1800s"

    # Part 2: Modal mode (fold_by_fold=False) core failure stays 100% untouched!
    cohort_modal = "active8-oof-card1066-modal-core-untouched"
    _sm, bm, stm, obm = _make_real_shim_bucket(tmp_path / "modal_core", dataset, cohort_id=cohort_modal, window_ids=(0, 1, 2))
    modal_counts: dict[tuple[str, int], int] = {}
    modal_trace: list[dict[str, Any]] = []
    _install_30model_fakes(
        monkeypatch,
        bucket=bm,
        dataset=dataset,
        trace=modal_trace,
        cohort_id=cohort_modal,
        fail_core={("ALSTM", 1): ["CUDA out of memory", "CUDA out of memory"]},
        core_attempt_counts=modal_counts,
    )
    payload_modal = _base_payload(dataset, cohort_id=cohort_modal, concurrent_windows=3)
    res_m = orch(payload_modal)
    # Modal must NOT retry core models (attempts == 1) and must still run all 3 folds & write manifest.json!
    assert modal_counts[("ALSTM", 1)] == 1
    assert {e["wid"] for e in modal_trace} == {0, 1, 2}
    files_m = _collect_combined_outbox_bytes(stm, obm, set(dataset["base_objects"]))
    assert f"walk_forward/oof_cohorts/{cohort_modal}/manifest.json" in files_m
    manifest_m = json.loads(files_m[f"walk_forward/oof_cohorts/{cohort_modal}/manifest.json"].decode("utf-8"))
    assert manifest_m["windows"][1]["model_metrics"]["ALSTM"]["status"] == "failed"
    assert "CUDA out of memory" in str(manifest_m["windows"][1]["model_metrics"]["ALSTM"]["reason"])


def test_cr_r4_forward_extension_rejects_colab_oof_cohort_fail_closed() -> None:
    """CR r3->r4 Req 4: Manual forward-extension fails closed on Colab-produced OOF cohorts
    (detected via manifest producer_runtime OR sibling execution_receipt.json)."""
    from app.oof_forward_extension import _verify_base_manifest

    class _MemBlob:
        def __init__(self, store: dict[str, bytes], name: str) -> None:
            self._store = store
            self._name = name

        def exists(self) -> bool:
            return self._name in self._store

        def download_as_text(self) -> str:
            return self._store[self._name].decode("utf-8")

    class _MemBucket:
        def __init__(self, store: dict[str, bytes]) -> None:
            self._store = store

        def blob(self, name: str) -> _MemBlob:
            return _MemBlob(self._store, name)

    manifest_path = "walk_forward/oof_cohorts/c-colab/manifest.json"

    # Case 1: manifest carries producer_runtime='colab-a100-py311'
    b1 = _MemBucket({
        manifest_path: json.dumps({"schema_version": "active8-oof-cohort-manifest-v5", "producer_runtime": "colab-a100-py311"}).encode(),
    })
    with pytest.raises(ValueError, match="forward_extension_unsupported_for_colab_oof_cohort"):
        _verify_base_manifest(b1, manifest_path)

    # Case 2: manifest omits producer_runtime, sibling execution_receipt.json carries colab runtime
    b2 = _MemBucket({
        manifest_path: json.dumps({"schema_version": "active8-oof-cohort-manifest-v5"}).encode(),
        "walk_forward/oof_cohorts/c-colab/execution_receipt.json": json.dumps(
            {"producer_runtime": "colab-l4-py311", "producer": "colab"}
        ).encode(),
    })
    with pytest.raises(ValueError, match="forward_extension_unsupported_for_colab_oof_cohort"):
        _verify_base_manifest(b2, manifest_path)
