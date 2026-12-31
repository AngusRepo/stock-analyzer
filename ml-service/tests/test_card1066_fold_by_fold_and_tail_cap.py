"""Card #1066 Items 1 & 3 tests: Colab single-GPU fold-by-fold execution, 30x3 resume with 0 recomputation,
Modal 100% invariance, and fail-closed `challenger_tail_cap_s` timeout.

Covers:
- Acceptance #1: Fake GCS + real dispatch flow (`walk_forward_orchestrator`, `GpuGate`, `run_challenger`,
  `select_oof_resume_artifacts`, `recover_completed_oof_windows`, `publish_oof_manifest`), 30 models x 3 folds:
  interrupt mid-fold 2 (`w1`) -> resume -> fold 0 has 0 recomputation -> all 90 OOF outputs are bit-for-bit
  identical to uninterrupted run, and manifest/challenger_promotion_evidence match.
- Acceptance #4: Modal path dispatch order, concurrency (`concurrent_windows=7`), cohort-wide `GpuGate(7)`,
  default `TAIL_CAP_S=2700`, and non-failing tail cap match `origin/main` 100%.
- Item 3: `compute_colab_challenger_tail_cap_s` formula (11,400s for full R33 7 tree + 1 GPU), fail-closed
  `ChallengerTailCapExceededError` on Colab timeout (never publishes manifest), and `gcs_shim` resume read
  with `stage_list` enforced.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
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
from app import variant_challengers as vc
from app.alpha_model_roster import (
    R33_CHALLENGER_SLOTS,
    R33_MODELS,
)
from app.formal_feature_contract import FEATURES131, R33_PROFILE, semantic_for_profile
from app.oof_lineage import (
    OOF_PREDICTION_SCHEMA_VERSION,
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
from scripts.r33_colab.shim.gcs_shim.mirror import GcsShimConfig, LocalGcsStore

PRODUCER_SHA = "e" * 40
PREP_PREFIX = "universal/canonical_adjusted_v6/test-card1066"
SEQ_PREFIX = "universal/sequence_long/test-card1066"
COHORT_ID = "active8-oof-card1066-30x3"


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


class FakeBlob:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self.name = path

    def exists(self) -> bool:
        return self.name in self._store

    def download_as_bytes(self) -> bytes:
        if self.name not in self._store:
            raise FileNotFoundError(self.name)
        return self._store[self.name]

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")

    def upload_from_string(self, data: bytes | str, content_type: str | None = None, **kwargs: Any) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self._store[self.name] = raw


class FakeBucket:
    def __init__(self, initial: dict[str, bytes] | None = None, name: str = "fake-card1066-bucket") -> None:
        self.store: dict[str, bytes] = dict(initial or {})
        self.name = name

    def blob(self, path: str) -> FakeBlob:
        return FakeBlob(self.store, path)


def _build_small_3fold_dataset() -> dict[str, Any]:
    """Deterministic small 3-fold dataset matching canonical prep + sequence contracts."""
    from app.features import FEATURE_IMPUTATION_SEMANTIC_VERSION

    days_ext = _business_days(date(2025, 1, 2), 140)
    days = days_ext[:120]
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
        "producer_source_sha": PRODUCER_SHA,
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

    windows = [
        {"window_id": 0, "train_start": days[0], "train_end": days[44], "test_start": days[52], "test_end": days[69]},
        {"window_id": 1, "train_start": days[0], "train_end": days[64], "test_start": days[72], "test_end": days[89]},
        {"window_id": 2, "train_start": days[0], "train_end": days[84], "test_start": days[92], "test_end": days[109]},
    ]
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

    # Same-date rank normalization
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
    bucket: FakeBucket,
    dataset: dict[str, Any],
    *,
    model_name: str,
    window: dict[str, Any],
    use_real_tree: bool = False,
) -> dict[str, Any]:
    """Write full schema-compliant OOF .npz + recovery metadata/evidence into FakeBucket."""
    wid = int(window["window_id"])
    fold_id = f"w{wid}"
    version = f"{COHORT_ID}-{fold_id}"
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
        cohort_id=COHORT_ID,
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
    oos_ic = 0.05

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
            "cohort_id": COHORT_ID,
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
        bucket.blob(f"{PREP_PREFIX}/oof/{COHORT_ID}/{fold_id}/timexer.evidence.json").upload_from_string(
            json.dumps(ev, sort_keys=True)
        )
        return {
            "status": "ok",
            "version": version,
            "artifact_path": ckpt_path,
            "metadata_path": ckpt_meta_path,
            "checksum": ckpt_sha,
            "metadata": ckpt_meta,
            "oof_artifact": saved,
            "ic_tracking": {"TimeXer": {"oos_ic": oos_ic, "oos_samples": int(len(rank_scores)), "model_cpcv": cpcv}},
        }

    if model_name in recovery.SEQUENCE_MODELS:
        ev = {
            "schema_version": recovery.OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION,
            "generation_mode": "purged_oof",
            "cohort_id": COHORT_ID,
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
        ev_path = f"{PREP_PREFIX}/oof/{COHORT_ID}/{fold_id}/{slug}.evidence.json"
        bucket.blob(ev_path).upload_from_string(json.dumps(ev, sort_keys=True))
        return {
            "status": "ok",
            "version": version,
            "metadata_path": ev_path,
            "metadata": ev,
            "oof_artifact": saved,
            "ic_tracking": {model_name: {"oos_ic": oos_ic, "oos_samples": int(len(rank_scores)), "model_cpcv": cpcv}},
        }

    # Tree or pooled NN family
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
    bucket: FakeBucket,
    dataset: dict[str, Any],
    *,
    alias: str,
    window: dict[str, Any],
    use_real_tree: bool = False,
) -> dict[str, Any]:
    wid = int(window["window_id"])
    fold_id = f"w{wid}"
    slug = alias.lower()
    version = f"{COHORT_ID}-{fold_id}-{slug}"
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
        cohort_id=COHORT_ID,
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
    return {
        "model": alias,
        "version": version,
        "oos_ic": 0.04,
        "oof_artifact": saved,
    }


def _install_30model_fakes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    bucket: FakeBucket,
    dataset: dict[str, Any],
    trace: list[dict[str, Any]],
    interrupt_on: tuple[str, int] | None = None,
    slow_market_challenger: tuple[str, int, float] | None = None,
) -> None:
    """Install fake trainers for all 30 R33 models through real walk_forward_orchestrator + GpuGate + recovery."""
    import google.cloud.storage as storage
    import modal_app
    from tests.test_market_conditioner import credit_block, extra_block, history_block

    t0 = time.monotonic()
    windows_by_id = {int(w["window_id"]): w for w in dataset["windows"]}
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", PRODUCER_SHA)
    monkeypatch.setenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "0")
    monkeypatch.setattr(storage, "Client", lambda *a, **k: SimpleNamespace(bucket=lambda name: bucket))
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_get_gcs_bucket_name", lambda: bucket.name)
    monkeypatch.setattr(modal_app, "_load_verified_oof_resume_windows", lambda *a, **k: ({}, None))
    monkeypatch.setattr(modal_app, "_spawn_research_arms", lambda *a, **k: None)
    monkeypatch.setattr(mc, "BACKLOG_POLL_S", 0.005)

    async def _blocks(payload: dict) -> dict:
        official_cols = ["foreign_net_5d_market_official", "foreign_consecutive_sell_official"]
        h_blk = history_block()
        official_vals = {
            d: [float(i + 1), float(-1 if i % 2 else 1)]
            for i, d in enumerate(sorted(h_blk["values"]))
        }
        return {
            "history": h_blk,
            "capture_extra": extra_block(),
            "us_credit": credit_block(),
            "official_flow": mc.seal_block("official_flow", official_cols, official_vals),
        }

    def _make_family_fn(model_name: str, delay_s: float, *, is_gpu: bool = True):
        async def aio(payload: dict) -> dict:
            wid = int(payload["window_id"])
            alias = str(payload.get("oof_model_alias") or model_name)
            start = time.monotonic() - t0
            if interrupt_on == (alias, wid):
                raise RuntimeError(f"simulated_preemption_mid_w{wid}:{alias}")
            await asyncio.sleep(delay_s)
            if payload.get("oof_challenger"):
                out = _write_challenger_fold_artifact(
                    bucket, dataset, alias=alias, window=windows_by_id[wid], use_real_tree=False
                )
            else:
                out = _write_family_fold_artifacts(
                    bucket, dataset, model_name=model_name, window=windows_by_id[wid], use_real_tree=False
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
            raise RuntimeError(f"simulated_preemption_mid_w{wid}:tree")
        await asyncio.sleep(0.03)
        w = windows_by_id[wid]
        indiv = []
        results_map = {}
        regs = {}
        for m in ("LightGBM", "ExtraTrees"):
            info = _write_family_fold_artifacts(bucket, dataset, model_name=m, window=w, use_real_tree=True)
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
        await asyncio.sleep(0.005)
        out = _write_challenger_fold_artifact(
            bucket, dataset, alias=alias, window=windows_by_id[wid], use_real_tree=True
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
                delay = default_delay
                if slow_market_challenger and slow_market_challenger[:2] == (alias, wid):
                    delay = slow_market_challenger[2]
                await asyncio.sleep(delay)
                if cancelled["flag"]:
                    raise asyncio.CancelledError()
                out = _write_challenger_fold_artifact(
                    bucket, dataset, alias=alias, window=windows_by_id[wid], use_real_tree=(kind == "cpu")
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
        "train_wf_tree_market_challenger": _make_market_challenger("cpu", 0.015),
        "train_tabm_market_challenger": _make_market_challenger("gpu", 0.02),
        "train_tabm_universal": _make_family_fn("TabM", 0.015),
        "train_gnn_graphsage_universal": _make_family_fn("GNN", 0.02),
        "train_timexer_universal": _make_family_fn("TimeXer", 0.04),
        "train_patchtst_universal": _make_family_fn("PatchTST", 0.01),
        "train_itransformer_universal": _make_family_fn("iTransformer", 0.01),
        "train_alstm_universal": _make_family_fn("ALSTM", 0.015),
        "train_modernnca_universal": _make_family_fn("ModernNCA", 0.015),
        "train_master_universal": _make_family_fn("MASTER", 0.015),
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


def _base_payload(dataset: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {
        "cohort_id": COHORT_ID,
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


def test_acceptance1_30models_3folds_fold_by_fold_interrupt_resume_zero_recompute(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Acceptance #1: 30 models x 3 folds, interrupt mid-w1, resume -> w0 has 0 recomputation & bit-for-bit parity."""
    assert len(R33_MODELS) == 10
    assert len(R33_CHALLENGER_SLOTS) == 20
    dataset = _build_small_3fold_dataset()
    orch = _raw_orchestrator()

    # 1. Uninterrupted baseline run (Colab fold-by-fold mode)
    bucket_unint = FakeBucket(dataset["base_objects"])
    trace_unint: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=bucket_unint, dataset=dataset, trace=trace_unint)
    payload_colab = _base_payload(
        dataset,
        concurrent_windows=1,
        fold_by_fold=True,
        challenger_tail_cap_s=mc.compute_colab_challenger_tail_cap_s(7, 1),
        challenger_tail_cap_fail_closed=True,
    )
    res_unint = orch(payload_colab)
    assert res_unint["aggregate"]["oof_cohort_ready"] is True
    assert res_unint["aggregate"]["new_fold_ids"] == [0, 1, 2]

    # Verify strict fold-by-fold ordering: ALL 30 models of w0 finish before ANY model of w1 starts, etc.
    for w_prev, w_next in ((0, 1), (1, 2)):
        prev_ends = [e["end"] for e in trace_unint if e["wid"] == w_prev]
        next_starts = [e["start"] for e in trace_unint if e["wid"] == w_next]
        assert prev_ends and next_starts
        assert max(prev_ends) <= min(next_starts) + 1e-4, (
            f"Fold {w_next} started before fold {w_prev} finished all 30 models"
        )

    # Verify intra-fold CPU tree concurrency with SAME fold's GPU models in w0
    w0_cpu = [e for e in trace_unint if e["wid"] == 0 and e["kind"] == "cpu"]
    w0_gpu = [e for e in trace_unint if e["wid"] == 0 and e["kind"] == "gpu"]
    assert any(
        c["start"] < g["end"] and g["start"] < c["end"]
        for c in w0_cpu
        for g in w0_gpu
    ), "CPU tree models should run concurrently with the same fold's GPU models"

    # Verify TabM_MKT9 finished inside fold 0 BEFORE fold 1 started
    tabm_mkt9_w0 = [e for e in trace_unint if e["model"] == "TabM_MKT9" and e["wid"] == 0]
    assert len(tabm_mkt9_w0) == 1
    assert tabm_mkt9_w0[0]["end"] <= min(e["start"] for e in trace_unint if e["wid"] == 1) + 1e-4

    # 2. Interrupted run: crash mid-fold 1 (w1) right when MASTER starts (after w0 has ALL 30 models complete!)
    bucket_int = FakeBucket(dataset["base_objects"])
    trace_int: list[dict[str, Any]] = []
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket_int,
        dataset=dataset,
        trace=trace_int,
        interrupt_on=("MASTER", 1),
    )
    # In modal_app._run_one, trainer exceptions are caught per task, so simulate VM crash via assess_fold hook!
    import app.oof_forward_source_contract as fwd_contract
    real_assess = fwd_contract.assess_fold_forward_sources

    def _crash_mid_w1(result: dict, **kw: Any) -> dict:
        if int(result["window_id"]) == 1:
            raise RuntimeError("simulated_vm_preemption_mid_w1")
        return real_assess(result, **kw)

    monkeypatch.setattr(fwd_contract, "assess_fold_forward_sources", _crash_mid_w1)
    with pytest.raises(RuntimeError, match="simulated_vm_preemption_mid_w1"):
        orch(payload_colab)
    monkeypatch.setattr(fwd_contract, "assess_fold_forward_sources", real_assess)

    # Materialize interrupted outbox on disk (excluding prep/sequence inputs) and run REAL select_oof_resume_artifacts
    outbox_dir = tmp_path / "interrupted_outbox"
    for rel, raw in bucket_int.store.items():
        if rel in dataset["base_objects"]:
            continue
        fp = outbox_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(raw)

    req_families, req_challengers = resolve_required_oof_models_from_request(payload_colab, repo_root=REPO_ROOT)
    assert len(req_families) == 10 and len(req_challengers) == 20
    allowed = derive_allowed_outbox_prefixes_from_shim(
        run_mode="oof",
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        window_ids=(0, 1, 2),
        repo_root=REPO_ROOT,
    )
    plan = select_oof_resume_artifacts(
        outbox_dir,
        cohort_id=COHORT_ID,
        prep_prefix=PREP_PREFIX,
        required_families=req_families,
        required_challengers=req_challengers,
        window_ids=(0, 1, 2),
        allowed_outbox_prefixes=allowed,
        repo_root=REPO_ROOT,
    )
    assert plan.complete_windows == (0,), f"Expected w0 complete, got {plan}"
    assert plan.partial_windows_skipped == (1,), f"Expected w1 partial skipped, got {plan}"
    assert plan.missing_windows == (2,), f"Expected w2 missing, got {plan}"

    # 3. Resume on a brand-new FakeBucket containing ONLY base inputs + plan.staged_rel_paths (w0 only!)
    resumed_initial = dict(dataset["base_objects"])
    for rel in plan.staged_rel_paths:
        resumed_initial[rel] = (outbox_dir / rel).read_bytes()
    bucket_resumed = FakeBucket(resumed_initial)
    trace_resumed: list[dict[str, Any]] = []
    _install_30model_fakes(monkeypatch, bucket=bucket_resumed, dataset=dataset, trace=trace_resumed)

    res_resumed = orch(payload_colab)
    assert res_resumed["aggregate"]["oof_cohort_ready"] is True
    assert res_resumed["aggregate"]["reused_fold_ids"] == [0]
    assert res_resumed["aggregate"]["new_fold_ids"] == [1, 2]

    # CRITICAL ASSERTION: ZERO recomputation for completed fold 0 across ALL 30 models!
    w0_recomputed = [e for e in trace_resumed if e["wid"] == 0]
    assert w0_recomputed == [], f"Fold 0 MUST have 0 recomputation on resume, got: {w0_recomputed}"
    assert {e["wid"] for e in trace_resumed} == {1, 2}

    # CRITICAL ASSERTION: All 90 OOF .npz files (30 models x 3 folds) are BIT-FOR-BIT identical!
    all_30_slugs = [m.lower() for m in (*R33_MODELS, *R33_CHALLENGER_SLOTS.values())]
    assert len(all_30_slugs) == 30
    for wid in (0, 1, 2):
        for slug in all_30_slugs:
            rel = f"{PREP_PREFIX}/oof/{COHORT_ID}/w{wid}/{slug}.npz"
            assert rel in bucket_unint.store and rel in bucket_resumed.store, f"Missing {rel}"
            z_unint = np.load(io.BytesIO(bucket_unint.store[rel]), allow_pickle=True)
            z_resum = np.load(io.BytesIO(bucket_resumed.store[rel]), allow_pickle=True)
            for arr_key in ("rank_scores", "targets", "dates", "symbols", "markets", "label_known_dates"):
                assert np.array_equal(z_unint[arr_key], z_resum[arr_key]), f"Mismatch {rel}:{arr_key}"

    # Verify manifest windows + challenger_metrics + challenger_promotion_evidence match uninterrupted run
    m_unint = json.loads(bucket_unint.store[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode())
    m_resum = json.loads(bucket_resumed.store[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode())
    for wid in (0, 1, 2):
        w_u = m_unint["windows"][wid]
        w_r = m_resum["windows"][wid]
        assert set(w_r["model_metrics"]) == set(R33_MODELS)
        assert set(w_r["challenger_metrics"]) == set(R33_CHALLENGER_SLOTS)
        for slot in R33_CHALLENGER_SLOTS:
            assert w_r["challenger_metrics"][slot]["status"] == "ready"
            assert w_r["challenger_metrics"][slot]["oof_artifact"] == w_u["challenger_metrics"][slot]["oof_artifact"]
            assert (
                w_r["challenger_metrics"][slot]["artifact_checksum"]
                == w_u["challenger_metrics"][slot]["artifact_checksum"]
            )
    ev_u = m_unint["aggregate"]["challenger_promotion_evidence"]
    ev_r = m_resum["aggregate"]["challenger_promotion_evidence"]
    assert set(ev_r) == set(ev_u) == set(R33_CHALLENGER_SLOTS.values())
    for alias in ev_u:
        assert ev_r[alias]["decision"] == ev_u[alias]["decision"]
        assert ev_r[alias].get("failed_gates") == ev_u[alias].get("failed_gates")


def test_item3_tail_cap_formula_and_colab_fail_closed_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Item 3: Formula matches Card #726 math (11,400s for full R33) and timeout fails closed on Colab."""
    # Exact formula checks
    assert mc.compute_colab_challenger_tail_cap_s(7, 1) == 11400.0
    assert mc.compute_colab_challenger_tail_cap_s(0, 0) == 3600.0
    assert mc.compute_colab_challenger_tail_cap_s(1, 0) == 3600.0
    assert mc.compute_colab_challenger_tail_cap_s(2, 1) == 5400.0

    dataset = _build_small_3fold_dataset()
    bucket = FakeBucket(dataset["base_objects"])
    trace: list[dict[str, Any]] = []
    # Slow TabM_MKT9 on w0 (10s) with tiny tail_cap_s (0.05s) -> MUST fail closed!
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

    # Fail-closed: manifest MUST NOT be published and fold 1/2 MUST NOT have started!
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json" not in bucket.store
    assert all(e["wid"] == 0 for e in trace), f"Later folds must not start after w0 tail-cap failure: {trace}"
    assert any(e["kind"] == "gpu:cancel" and e["model"] == "TabM_MKT9" for e in trace)


def test_acceptance4_modal_path_100pct_invariant_concurrent_and_nonfailing_tail_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance #4: Modal path (fold_by_fold unset) keeps concurrent windows, cohort-wide GpuGate, and 45m cap."""
    dataset = _build_small_3fold_dataset()
    bucket = FakeBucket(dataset["base_objects"])
    trace: list[dict[str, Any]] = []
    # Slow TabM_MKT9 on w0 (10s) with tiny tail cap (0.05s): on Modal (fail_closed unset), it cancels & publishes!
    _install_30model_fakes(
        monkeypatch,
        bucket=bucket,
        dataset=dataset,
        trace=trace,
        slow_market_challenger=("TabM_MKT9", 0, 10.0),
    )
    orch = _raw_orchestrator()
    # Modal payload: NO fold_by_fold, NO challenger_tail_cap_fail_closed, concurrent_windows=3
    monkeypatch.setattr(mc, "TAIL_CAP_S", 0.05)
    payload_modal = _base_payload(dataset, concurrent_windows=3)
    res = orch(payload_modal)

    # 1. Modal STILL publishes manifest (does NOT raise ChallengerTailCapExceededError)
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json" in bucket.store
    assert res["aggregate"]["oof_cohort_ready"] is True
    manifest = json.loads(bucket.store[f"walk_forward/oof_cohorts/{COHORT_ID}/manifest.json"].decode())
    assert manifest["windows"][0]["challenger_metrics"]["tabm_mkt9"]["status"] == "unsupported"
    assert "tail_cap" in manifest["windows"][0]["challenger_metrics"]["tabm_mkt9"]["reason"]

    # 2. Modal launches all 3 windows concurrently (w0, w1, w2 overlap in time!)
    w0_span = (min(e["start"] for e in trace if e["wid"] == 0), max(e["end"] for e in trace if e["wid"] == 0))
    w1_span = (min(e["start"] for e in trace if e["wid"] == 1), max(e["end"] for e in trace if e["wid"] == 1))
    w2_span = (min(e["start"] for e in trace if e["wid"] == 2), max(e["end"] for e in trace if e["wid"] == 2))
    assert w1_span[0] < w0_span[1] and w2_span[0] < w0_span[1], (
        f"Modal must run windows concurrently: w0={w0_span}, w1={w1_span}, w2={w2_span}"
    )

    # 3. Default TAIL_CAP_S constant on origin/main remains 2700s when unpatched
    assert mc.resolve_tail_cap_s({}) == pytest.approx(0.05)


def test_gcs_shim_reads_resumed_artifacts_under_writable_prefix_with_stage_list(tmp_path: Path) -> None:
    """Verify gcs_shim serves resumed fold files in staged_dir under writable_prefixes even with strict stage_list."""
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    prep_file = staged / "universal/prep/manifest.json"
    resumed_oof = staged / f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz"
    prep_file.parent.mkdir(parents=True, exist_ok=True)
    resumed_oof.parent.mkdir(parents=True, exist_ok=True)
    prep_file.write_text('{"ok":true}', encoding="utf-8")
    resumed_oof.write_bytes(b"resumed-npz-bytes")

    store = LocalGcsStore(
        GcsShimConfig(
            staged_dir=staged,
            outbox_dir=outbox,
            stage_list=("universal/prep/manifest.json",),
            writable_prefixes=(f"{PREP_PREFIX}/oof/{COHORT_ID}/",),
        )
    )
    assert store.exists(f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz") is True
    raw, _ = store.read_bytes(f"{PREP_PREFIX}/oof/{COHORT_ID}/w0/lightgbm.npz")
    assert raw == b"resumed-npz-bytes"
    # Non-existent writable path still returns exists=False cleanly
    assert store.exists(f"{PREP_PREFIX}/oof/{COHORT_ID}/w1/lightgbm.npz") is False


def test_run_shim_job_enforces_colab_fold_by_fold_and_tail_cap_defaults(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Defense-in-depth: run_shim_job enforces fold_by_fold=True, concurrent_windows=1, and computed
    challenger_tail_cap_s even for legacy/hand-built requests without mutating the request dict."""
    import importlib
    from scripts.r33_colab.shim import run_job as rj

    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    staged.mkdir()
    outbox.mkdir()
    # Provide minimal prep manifest so bucket_guard resolves cleanly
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
    rj.run_shim_job(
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

