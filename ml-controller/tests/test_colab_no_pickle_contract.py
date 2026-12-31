"""Card #715 (C13-A) M4 full-repo AST deserialization gate, byte-identical check, and M6 poison tests."""
from __future__ import annotations

import ast
import hashlib
import io
import json
import logging
import pickle
import sys
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ml-controller"))

from services.oof_npz_safe import (  # noqa: E402
    as_unicode_array,
    inspect_npz_headers,
    is_colab_cohort_manifest,
    load_oof_npz,
    resolve_oof_legacy_mode,
)

# ---------------------------------------------------------------------------
# 1. Byte-identical contract between canonical controller copy & ml-service mirror
# ---------------------------------------------------------------------------

def test_oof_npz_safe_is_byte_identical_between_controller_and_service() -> None:
    controller_path = ROOT / "ml-controller/services/oof_npz_safe.py"
    service_path = ROOT / "ml-service/app/oof_npz_safe.py"
    assert controller_path.is_file()
    assert service_path.is_file()
    ctl_bytes = controller_path.read_bytes()
    svc_bytes = service_path.read_bytes()
    assert hashlib.sha256(ctl_bytes).hexdigest() == hashlib.sha256(svc_bytes).hexdigest()
    assert ctl_bytes == svc_bytes


def test_dead_load_model_for_window_removed() -> None:
    from services import walk_forward_retrain

    assert not hasattr(walk_forward_retrain, "load_model_for_window")


# ---------------------------------------------------------------------------
# 2. M4: Full-repo AST deserialization gate + structured allowlist (SPEC r3 §4.1)
# ---------------------------------------------------------------------------

SCAN_GLOBS = (
    "ml-service/app/**/*.py",
    "ml-service/modal_app.py",
    "ml-service/scripts/**/*.py",
    "ml-controller/services/**/*.py",
    "ml-controller/routers/**/*.py",
    "ml-controller/graphs/**/*.py",
    "ml-controller/scripts/**/*.py",
    "tools/**/*.py",
    "scripts/r33_colab/**/*.py",
)

# Structured allowlist:
# - Every entry MUST have path, function, call, reason, producer ("modal" | "local").
# - producer="colab" is strictly forbidden.
# - scripts/r33_colab/** entries MUST be 0.
# - Stale entries (not matching live repo count) fail CI so the allowlist only shrinks.
DESERIALIZATION_ALLOWLIST: list[dict[str, Any]] = [
    # Restricted pickle.Unpickler subclasses explicitly audited in SPEC r3 §4.1 item 3
    {
        "path": "ml-controller/services/oof_npz_safe.py",
        "function": "_RestrictedStringArrayUnpickler",
        "call": "subclass:pickle.Unpickler",
        "reason": "C13-A 4-global restricted unpickler for historical pre-C13 Modal OOF object string arrays",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/oof_npz_safe.py",
        "function": "_RestrictedStringArrayUnpickler",
        "call": "subclass:pickle.Unpickler",
        "reason": "Byte-identical mirror of canonical oof_npz_safe restricted unpickler",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/nf_artifact_safe.py",
        "function": "_ZeroGlobalUnpickler",
        "call": "subclass:pickle.Unpickler",
        "reason": "C13-A 0-global unpickler for legacy 2026-12 Modal NeuralForecast .zip metadata (sunset per §4.4)",
        "producer": "modal",
    },
    # Trusted Modal CPU immutable prep / sequence readers (Colab read-only)
    {
        "path": "ml-controller/routers/walk_forward.py",
        "function": "_oof_lifecycle_calendar",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz calendar arrays",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/r33_degradation_check.py",
        "function": "load_prep_neutralizer_factors",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz neutralizer factors",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/state_space_series.py",
        "function": "load_long_history_sequence_map",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU sequence_records batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/state_space_series.py",
        "function": "load_dated_long_history_records",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU sequence_records batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/oof_expected_rows.py",
        "function": "derive_prep_expected_row_counts",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz dates arrays for expected row counts (Card #1066)",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/oof_expected_rows.py",
        "function": "derive_prep_expected_keys_by_fold",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz (dates, symbols) arrays for expected fold keys (Card #1066)",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/oof_expected_rows.py",
        "function": "derive_sequence_expected_keys",
        "call": "np.load(allow_pickle=True)",
        "count": 2,
        "reason": "Reads Modal CPU sequence_records and source prep batch_*.npz to derive exact sequence keys (Card #1066)",
        "producer": "modal",
    },
    {
        "path": "ml-controller/services/state_space_series.py",
        "function": "VerifiedSequenceInputs.read",
        "call": "pickle.loads",
        "count": 2,
        "reason": "Reads local process-written SHA-256 verified sequence cache",
        "producer": "local",
    },
    {
        "path": "ml-controller/services/paired_nav_read_cache.py",
        "function": "_Cache.read",
        "call": "pickle.load",
        "reason": "Reads local controller-written paired NAV read cache",
        "producer": "local",
    },
    {
        "path": "ml-controller/services/paired_nav_scan_once.py",
        "function": "SnapshotScanCache.read",
        "call": "pickle.load",
        "reason": "Reads local controller-written snapshot scan cache",
        "producer": "local",
    },
    {
        "path": "ml-controller/services/prep_compact_rows.py",
        "function": "CompactRows.expand",
        "call": "pickle.loads",
        "reason": "Reads local process-compressed prep compact rows buffer",
        "producer": "local",
    },
    {
        "path": "ml-controller/services/walk_forward_retrain.py",
        "function": "_load_hmm_for_window",
        "call": "joblib.load",
        "reason": "Reads Modal-produced walk_forward/w*/hmm_detector.joblib (M7 blocks Colab upload)",
        "producer": "modal",
    },
    # Historical local L4 research scripts in ml-controller/scripts/
    {
        "path": "ml-controller/scripts/l4_asof_sequence_replay.py",
        "function": "records",
        "call": "np.load(allow_pickle=True)",
        "reason": "Historical local L4 research script reading Modal sequence_records",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_canonical_feature_rebuild.py",
        "function": "main",
        "call": "np.load(allow_pickle=True)",
        "count": 2,
        "reason": "Historical local L4 research script reading Modal prep batches",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_corrected_canonical.py",
        "function": "main",
        "call": "np.load(allow_pickle=True)",
        "count": 2,
        "reason": "Historical local L4 research script reading Modal prep batches",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_corrected_feature_rebuild.py",
        "function": "load_context",
        "call": "np.load(allow_pickle=True)",
        "reason": "Historical local L4 research script reading Modal prep context",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_corrected_feature_rebuild.py",
        "function": "main",
        "call": "np.load(allow_pickle=True)",
        "count": 3,
        "reason": "Historical local L4 research script reading Modal prep batches",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_corrected_oof_assemble.py",
        "function": "main",
        "call": "np.load(allow_pickle=True)",
        "reason": "Historical local L4 script reading Modal prep batch_*.npz (OOF lines migrated to load_oof_npz)",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_matched_nav_research.py",
        "function": "load_inputs",
        "call": "np.load(allow_pickle=True)",
        "reason": "Historical local L4 research script reading Modal sequence batches",
        "producer": "local",
    },
    {
        "path": "ml-controller/scripts/l4_matched_nav_research.py",
        "function": "risk_for",
        "call": "np.load(allow_pickle=<MISSING>)",
        "reason": "Historical local L4 research script reading local dated-risk cache",
        "producer": "local",
    },
    # ml-service trusted Modal CPU prep / sequence / legacy model loaders
    {
        "path": "ml-service/app/alstm_training.py",
        "function": "load_prep",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/arf_aggregator.py",
        "function": "_load_arf_gcs",
        "call": "pickle.load",
        "reason": "Reads Modal-produced ARF aggregator state (non-Colab path)",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/artifact_runtime_versions.py",
        "function": "load_joblib_with_artifact_health",
        "call": "joblib.load",
        "reason": "Legacy 2026-12 Modal tree .joblib & non-R33 XGBoost loader (sunset per §4.4)",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/canonical_adjusted_prep.py",
        "function": "_load_npz",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/feature_selection.py",
        "function": "_load_selection_prep",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/gnn_training.py",
        "function": "_load_npz_batches",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/hmm_maintenance.py",
        "function": "maintain_hmm",
        "call": "joblib.load",
        "reason": "Reads Modal-produced market_regime/versions/*/hmm_detector.joblib",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/hmm_shadow_maintenance.py",
        "function": "maintain_shadow_v4",
        "call": "joblib.load",
        "reason": "Reads Modal maintain_shadow_hmm_v4 artifact market_regime_shadow_v4/<cand>/versions/*/model.joblib after sha256 verification",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/oof_forward_extension.py",
        "function": "_load_forward_rows",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz (OOF readers migrated to load_oof_npz)",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/r2_engine/verify_checkpoints.py",
        "function": "run",
        "call": "torch.load(weights_only=False)",
        "count": 2,
        "reason": "Historical R2 optimizer-state checkpoint verifier on Modal research artifacts",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/r33_prep_rows.py",
        "function": "load_view",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/regime.py",
        "function": "RegimeDetector.load_from_gcs",
        "call": "joblib.load",
        "reason": "Reads Modal-produced hmm_detector.joblib (M7 blocks Colab upload)",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/regime_v4.py",
        "function": "load_shadow_v4_from_gcs",
        "call": "joblib.load",
        "reason": "Reads Modal maintain_shadow_hmm_v4 artifact market_regime_shadow_v4/<cand>/versions/*/model.joblib after sha256 verification",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/research_benchmarks/common.py",
        "function": "_load_npz_bytes",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/batch_*.npz for research benchmarks",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/research_data_arms.py",
        "function": "load_sequence_records",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU sequence_records batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/research_data_arms.py",
        "function": "suspension_label",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/timexer_forward.py",
        "function": "predict_forward",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/sequence batches",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/timexer_inference.py",
        "function": "batch_predict",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/sequence batches",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/timexer_job.py",
        "function": "materialize_inputs",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU prep/sequence batches",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/timexer_training.py",
        "function": "load_windows",
        "call": "np.load(allow_pickle=True)",
        "count": 2,
        "reason": "Reads Modal CPU prep/sequence batches",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "_stream_float64_columnwise_nanmedian",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "_stream_split_features",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "_stream_full_features",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "train_universal_from_gcs",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "run_shap_audit",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU immutable prep/batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/app/universal_training.py",
        "function": "run_shap_audit",
        "call": "joblib.load",
        "reason": "Reads Modal legacy universal/*.joblib for SHAP audit",
        "producer": "modal",
    },
    {
        "path": "ml-service/modal_app.py",
        "function": "_load_sequence_records_from_gcs",
        "call": "np.load(allow_pickle=True)",
        "reason": "Reads Modal CPU sequence_records batch_*.npz",
        "producer": "modal",
    },
    {
        "path": "ml-service/modal_app.py",
        "function": "walk_forward_orchestrator",
        "call": "np.load(allow_pickle=True)",
        "count": 2,
        "reason": "Reads Modal CPU immutable prep/batch_0.npz and sequence_records batch_*.npz",
        "producer": "modal",
    },
]


def _resolve_dotted(node: ast.AST, aliases: dict[str, str]) -> str:
    if isinstance(node, ast.Name):
        return aliases.get(node.id, node.id)
    if isinstance(node, ast.Attribute):
        base = _resolve_dotted(node.value, aliases)
        return f"{base}.{node.attr}" if base else node.attr
    return ""


def _kw_literal(call: ast.Call, kw_name: str) -> Any:
    for kw in call.keywords:
        if kw.arg == kw_name:
            if isinstance(kw.value, ast.Constant):
                return kw.value.value
            return "<NON_LITERAL>"
    return "<MISSING>"


def _scan_file_ast(rel_path: str, source: str) -> list[tuple[str, str, str, int]]:
    tree = ast.parse(source, filename=rel_path)
    aliases: dict[str, str] = {}
    hits: list[tuple[str, str, str, int]] = []

    class Visitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self.scope: list[str] = []

        def visit_Import(self, node: ast.Import) -> None:
            for alias in node.names:
                local = alias.asname or alias.name
                aliases[local] = alias.name

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            mod = node.module or ""
            for alias in node.names:
                local = alias.asname or alias.name
                aliases[local] = f"{mod}.{alias.name}" if mod else alias.name

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            for base in node.bases:
                bn = _resolve_dotted(base, aliases)
                if bn in ("pickle.Unpickler", "_pickle.Unpickler", "Unpickler"):
                    norm = "pickle.Unpickler" if bn.endswith("Unpickler") else bn
                    hits.append((rel_path, node.name, f"subclass:{norm}", node.lineno))
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_Call(self, node: ast.Call) -> None:
            resolved = _resolve_dotted(node.func, aliases)
            fn = ".".join(self.scope) or "<module>"

            if resolved in ("numpy.load", "np.load"):
                ap = _kw_literal(node, "allow_pickle")
                if ap is not False:
                    hits.append((rel_path, fn, f"np.load(allow_pickle={ap})", node.lineno))
            elif resolved in (
                "joblib.load",
                "pickle.load",
                "pickle.loads",
                "_pickle.load",
                "_pickle.loads",
                "cloudpickle.load",
                "cloudpickle.loads",
                "dill.load",
                "dill.loads",
            ):
                hits.append((rel_path, fn, resolved, node.lineno))
            elif resolved == "torch.load":
                wo = _kw_literal(node, "weights_only")
                if wo is not True:
                    hits.append((rel_path, fn, f"torch.load(weights_only={wo})", node.lineno))
            elif resolved == "NeuralForecast.load" or resolved.endswith(".NeuralForecast.load"):
                hits.append((rel_path, fn, "NeuralForecast.load", node.lineno))

            self.generic_visit(node)

    Visitor().visit(tree)
    return hits


def test_m4_allowlist_schema_and_invariants() -> None:
    required_keys = {"path", "function", "call", "reason", "producer"}
    seen_keys: set[tuple[str, str, str]] = set()
    for entry in DESERIALIZATION_ALLOWLIST:
        assert required_keys.issubset(entry.keys()), f"Missing required keys in {entry}"
        assert entry["producer"] in {"modal", "local"}, f"Forbidden producer in {entry}"
        assert entry["producer"] != "colab"
        assert not entry["path"].startswith("scripts/r33_colab/"), (
            f"scripts/r33_colab/** must have 0 allowlist entries, got {entry}"
        )
        assert str(entry["reason"]).strip()
        key = (entry["path"], entry["function"], entry["call"])
        assert key not in seen_keys, f"Duplicate allowlist entry: {key}"
        seen_keys.add(key)


def test_m4_full_repo_ast_deserialization_gate() -> None:
    files = sorted({
        path
        for pattern in SCAN_GLOBS
        for path in ROOT.glob(pattern)
        if path.is_file() and "/tests/" not in f"/{path.relative_to(ROOT).as_posix()}"
    })
    assert len(files) >= 500, f"Unexpectedly small scan set: {len(files)}"

    observed_counter: Counter[tuple[str, str, str]] = Counter()
    observed_lines: dict[tuple[str, str, str], list[int]] = {}
    for file_path in files:
        rel = file_path.relative_to(ROOT).as_posix()
        for p, fn, call, lineno in _scan_file_ast(rel, file_path.read_text(encoding="utf-8-sig")):
            key = (p, fn, call)
            observed_counter[key] += 1
            observed_lines.setdefault(key, []).append(lineno)

    expected_counter: Counter[tuple[str, str, str]] = Counter()
    for entry in DESERIALIZATION_ALLOWLIST:
        key = (entry["path"], entry["function"], entry["call"])
        expected_counter[key] = int(entry.get("count", 1))

    # 1. Zero un-allowlisted deserialization calls
    unexpected: list[str] = []
    for key, count in sorted(observed_counter.items()):
        allowed = expected_counter.get(key, 0)
        if count > allowed:
            unexpected.append(
                f"{key[0]}:{observed_lines[key]} [{key[1]}] {key[2]} (observed={count}, allowed={allowed})"
            )
    assert not unexpected, "Un-allowlisted unsafe deserialization calls:\n" + "\n".join(unexpected)

    # 2. Zero stale allowlist entries (allowlist must shrink when callers are removed)
    stale: list[str] = []
    for key, allowed in sorted(expected_counter.items()):
        observed = observed_counter.get(key, 0)
        if observed < allowed:
            stale.append(f"{key[0]} [{key[1]}] {key[2]} (expected={allowed}, observed={observed})")
    assert not stale, "Stale allowlist entries (please remove/update):\n" + "\n".join(stale)

    # 3. Zero NeuralForecast.load anywhere in scanned repo
    nf_loads = [k for k in observed_counter if k[2] == "NeuralForecast.load"]
    assert nf_loads == []


# ---------------------------------------------------------------------------
# 3. M6: Per-member poison tests (strict + legacy) & R5d producer dispatch
# ---------------------------------------------------------------------------

_SENTINEL_HITS: list[str] = []


def _record_sentinel(tag: str) -> str:
    _SENTINEL_HITS.append(tag)
    return f"POISONED:{tag}"


class _PoisonReduce:
    def __init__(self, tag: str) -> None:
        self.tag = tag

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_sentinel, (self.tag,))


class _StrSubclass(str):
    pass


def _make_clean_oof_arrays(
    *,
    metadata: dict[str, Any] | None = None,
    object_dtype: bool = False,
) -> dict[str, np.ndarray]:
    meta = metadata or {
        "schema_version": "active8-oof-predictions-v2",
        "generation_mode": "purged_oof",
        "cohort_id": "cohort-test",
        "fold_id": "w0",
        "model_name": "LightGBM",
        "artifact_version": "cohort-test-w0",
        "target_semantic_version": "net-return-5d-v1",
        "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
        "rows": 2,
        "split_metadata": {
            "train_range": ["2026-01-01", "2026-06-01"],
            "test_range": ["2026-06-10", "2026-06-20"],
            "train_label_known_max": "2026-06-08",
        },
    }
    text_dtype: Any = object if object_dtype else str
    return {
        "metadata": np.asarray(json.dumps(meta, sort_keys=True), dtype=text_dtype),
        "raw_scores": np.asarray([0.1, 0.9], dtype=float),
        "rank_scores": np.asarray([0.25, 0.75], dtype=float),
        "targets": np.asarray([-0.01, 0.03], dtype=float),
        "dates": np.asarray(["2026-06-15", "2026-06-16"], dtype=text_dtype),
        "symbols": np.asarray(["2330", "2317"], dtype=text_dtype),
        "markets": np.asarray(["LISTED", "OTC"], dtype=text_dtype),
        "label_known_dates": np.asarray(["2026-06-22", "2026-06-23"], dtype=text_dtype),
    }


def _pack_npz(arrays: dict[str, np.ndarray]) -> bytes:
    buf = io.BytesIO()
    np.savez_compressed(buf, **arrays)
    return buf.getvalue()


def _make_poisoned_oof_npz(poison_member: str, *, metadata: dict[str, Any] | None = None) -> bytes:
    arrays = _make_clean_oof_arrays(metadata=metadata, object_dtype=False)
    if poison_member == "metadata":
        arr = np.empty((), dtype=object)
        arr[()] = _PoisonReduce(poison_member)
        arrays["metadata"] = arr
    else:
        arr = np.empty((2,), dtype=object)
        arr[0] = _PoisonReduce(poison_member)
        arr[1] = "2026-06-16"
        arrays[poison_member] = arr
    return _pack_npz(arrays)


POISON_MEMBERS = ("metadata", "dates", "symbols", "markets", "label_known_dates")


@pytest.mark.parametrize("poison_member", POISON_MEMBERS)
def test_m6_load_oof_npz_strict_and_legacy_reject_every_poisoned_member(poison_member: str) -> None:
    _SENTINEL_HITS.clear()
    poisoned = _make_poisoned_oof_npz(poison_member)

    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        load_oof_npz(poisoned, legacy=False)
    assert _SENTINEL_HITS == []

    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        inspect_npz_headers(poisoned, allow_object=False)
    assert _SENTINEL_HITS == []

    with pytest.raises(pickle.UnpicklingError, match="forbidden_global"):
        load_oof_npz(poisoned, legacy=True)
    assert _SENTINEL_HITS == []


def test_oof_npz_safe_legacy_accepts_historical_object_strings_and_converts_to_unicode() -> None:
    legacy_raw = _pack_npz(_make_clean_oof_arrays(object_dtype=True))
    with pytest.raises(ValueError, match="npz_object_dtype_forbidden"):
        load_oof_npz(legacy_raw, legacy=False)

    loaded = load_oof_npz(legacy_raw, legacy=True)
    for key in ("metadata", "dates", "symbols", "markets", "label_known_dates"):
        assert not loaded[key].dtype.hasobject
        assert loaded[key].dtype.kind == "U"
    assert loaded["dates"].tolist() == ["2026-06-15", "2026-06-16"]
    assert loaded["symbols"].tolist() == ["2330", "2317"]


def test_oof_npz_safe_rejects_zip_slip_non_npy_and_str_subclass() -> None:
    # 1. Zip-Slip
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("../evil.npy", b"abc")
    with pytest.raises(ValueError, match="oof_npz_invalid_member"):
        load_oof_npz(buf.getvalue(), legacy=True)

    # 2. Non-.npy member
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("readme.txt", b"hello")
    with pytest.raises(ValueError, match="oof_npz_invalid_member"):
        load_oof_npz(buf.getvalue(), legacy=True)

    # 3. str subclass inside object array (blocked by static scan + type(el) is str)
    arr = np.empty((1,), dtype=object)
    arr[0] = _StrSubclass("2026-06-15")
    sub_npz = _pack_npz({"dates": arr})
    with pytest.raises((pickle.UnpicklingError, ValueError)):
        load_oof_npz(sub_npz, legacy=True)

    # 4. as_unicode_array handles empty and non-empty without dtype=object
    empty_u = as_unicode_array([])
    assert empty_u.dtype == np.dtype("<U1") and not empty_u.dtype.hasobject
    nonempty_u = as_unicode_array(["a", "bc"])
    assert nonempty_u.dtype.kind == "U" and not nonempty_u.dtype.hasobject


class _MemBlob:
    def __init__(self, raw: bytes) -> None:
        self._raw = raw

    def download_as_bytes(self) -> bytes:
        return self._raw


class _MemBucket:
    def __init__(self, blobs: dict[str, bytes]) -> None:
        self._blobs = blobs

    def blob(self, path: str) -> _MemBlob:
        return _MemBlob(self._blobs[path])


@pytest.mark.parametrize("poison_member", POISON_MEMBERS)
def test_m6_controller_metadata_only_entries_reject_poisoned_non_metadata_members(
    poison_member: str,
) -> None:
    """M6 core defense: even metadata-only readers inspect EVERY .npy header eagerly."""
    from routers.walk_forward import _oof_manifest_observed_core_dates
    from services.active8_oof_cohort_materializer import (
        TARGET_SEMANTIC_VERSION,
        _load_prediction_artifact,
    )
    from services.active8_oof_stacker import CORE_CROSS_SECTIONAL_MODELS
    from services.r33_monthly_lifecycle import fold_receipts
    from services.r33_roster_selection import family_attestations

    _SENTINEL_HITS.clear()
    meta = {
        "schema_version": "active8-oof-predictions-v2",
        "generation_mode": "purged_oof",
        "cohort_id": "cohort-colab",
        "fold_id": "w0",
        "model_name": "LightGBM",
        "artifact_version": "cohort-colab-w0",
        "target_semantic_version": TARGET_SEMANTIC_VERSION,
        "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
        "rows": 2,
        "split_metadata": {
            "train_range": ["2026-01-01", "2026-06-01"],
            "test_range": ["2026-06-10", "2026-06-20"],
            "train_label_known_max": "2026-06-08",
        },
    }
    poisoned = _make_poisoned_oof_npz(poison_member, metadata=meta)
    sha = hashlib.sha256(poisoned).hexdigest()
    path = "oof/cohort-colab/w0/lightgbm.npz"
    bucket = _MemBucket({path: poisoned})
    colab_manifest = {
        "cohort_id": "cohort-colab",
        "producer": "colab",
        "model_set": ["LightGBM"],
        "windows": [{
            "window_id": 0,
            "test_range": ["2026-06-10", "2026-06-20"],
            "model_metrics": {
                "LightGBM": {"oof_artifact": path, "artifact_checksum": sha},
            },
        }],
    }

    # 1. r33_roster_selection.family_attestations (reads metadata only)
    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        family_attestations(colab_manifest, bucket)
    assert _SENTINEL_HITS == []

    # 2. r33_monthly_lifecycle.fold_receipts (reads metadata only)
    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        fold_receipts(colab_manifest, bucket)
    assert _SENTINEL_HITS == []

    # 3. active8_oof_cohort_materializer._load_prediction_artifact (strict when legacy=False)
    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        _load_prediction_artifact(
            bucket=bucket,
            path=path,
            expected_checksum=sha,
            expected_artifact_cohort="cohort-colab",
            materialized_cohort="cohort-colab",
            expected_artifact_fold="w0",
            materialized_fold="w0",
            expected_model="LightGBM",
            split={"train_start": "2026-01-01", "train_end": "2026-06-01", "test_start": "2026-06-10", "test_end": "2026-06-20"},
            expected_prediction_schema="active8-oof-predictions-v2",
            legacy=False,
        )
    assert _SENTINEL_HITS == []

    # 4. walk_forward._oof_manifest_observed_core_dates (strict for producer=colab)
    core_blobs = {f"oof/{m}.npz": poisoned for m in CORE_CROSS_SECTIONAL_MODELS}
    core_metrics = {
        m: {"oof_artifact": f"oof/{m}.npz", "artifact_checksum": sha}
        for m in CORE_CROSS_SECTIONAL_MODELS
    }
    with pytest.raises(ValueError, match=f"npz_object_dtype_forbidden:{poison_member}"):
        _oof_manifest_observed_core_dates(
            _MemBucket(core_blobs),
            {
                "producer": "colab",
                "end_date": "2026-06-20",
                "windows": [{
                    "window_id": 0,
                    "test_range": ["2026-06-10", "2026-06-20"],
                    "model_metrics": core_metrics,
                }],
            },
        )
    assert _SENTINEL_HITS == []


def test_r5d_producer_dispatch_and_unknown_warning(caplog: pytest.LogCaptureFixture) -> None:
    # Top-level producer is the sole signed authority (R5d).
    assert is_colab_cohort_manifest({"producer": "colab"}) is True
    assert is_colab_cohort_manifest({"producer": " COLAB "}) is True
    assert is_colab_cohort_manifest({"producer": "modal"}) is False
    assert is_colab_cohort_manifest({"producer": " Modal "}) is False
    assert is_colab_cohort_manifest({"producer": "colab", "dispatch": {"producer": "modal"}}) is True

    # Missing, blank, non-string, or unrecognized top-level producer -> None.
    assert is_colab_cohort_manifest(None) is None
    assert is_colab_cohort_manifest({"cohort_id": "legacy-dec"}) is None
    assert is_colab_cohort_manifest({"producer": ""}) is None
    assert is_colab_cohort_manifest({"producer": "   "}) is None
    assert is_colab_cohort_manifest({"producer": None}) is None
    assert is_colab_cohort_manifest({"producer": 123}) is None
    assert is_colab_cohort_manifest({"producer": ["colab"]}) is None
    assert is_colab_cohort_manifest({"producer": "local"}) is None

    # Unsigned nested records (`dispatch.producer`, `orchestrator_result.producer`) must NEVER
    # be consulted when top-level `producer` is missing or empty (CR r3 F1).
    assert is_colab_cohort_manifest({"dispatch": {"producer": "colab"}}) is None
    assert is_colab_cohort_manifest({"dispatch": {"producer": "COLAB"}}) is None
    assert is_colab_cohort_manifest({"dispatch": {"producer": "modal"}}) is None
    assert is_colab_cohort_manifest({"orchestrator_result": {"producer": "colab"}}) is None
    assert is_colab_cohort_manifest({"orchestrator_result": {"producer": "modal"}}) is None
    assert is_colab_cohort_manifest({"producer": "", "dispatch": {"producer": "colab"}}) is None
    assert is_colab_cohort_manifest({"producer": None, "dispatch": {"producer": "modal"}}) is None

    with caplog.at_level(logging.WARNING):
        caplog.clear()
        assert resolve_oof_legacy_mode({"producer": "colab"}, context="unit_test") is False
        assert resolve_oof_legacy_mode({"producer": "modal"}, context="unit_test") is True
    assert not any("oof_npz_producer_unknown_fallback_legacy" in rec.message for rec in caplog.records)

    unknown_cases = [
        {"cohort_id": "legacy-dec"},
        {"cohort_id": "nested-dispatch-colab", "dispatch": {"producer": "colab"}},
        {"cohort_id": "nested-dispatch-modal", "dispatch": {"producer": "modal"}},
        {"cohort_id": "nested-orch-colab", "orchestrator_result": {"producer": "colab"}},
        {"cohort_id": "nested-orch-modal", "orchestrator_result": {"producer": "modal"}},
    ]
    for case in unknown_cases:
        with caplog.at_level(logging.WARNING):
            caplog.clear()
            assert resolve_oof_legacy_mode(case, context="unit_test") is True
        assert any(
            "oof_npz_producer_unknown_fallback_legacy" in rec.message
            and case["cohort_id"] in rec.message
            for rec in caplog.records
        ), f"Expected unknown-producer fallback warning for {case!r}"
