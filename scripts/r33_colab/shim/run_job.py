"""VM-side CLI entrypoint invoked by C3 runner (`python -m scripts.r33_colab.shim.run_job`).

Runs unmodified `modal_app.walk_forward_orchestrator` (OOF) or `modal_app.retrain_orchestrator`
(full-fit) under `ShimRuntime`, writes deterministic execution receipt (`shim_tree_sha256` +
outbox digests), and for full-fit persists `durable_followup_payload` using `sort_keys=True`
matching `walk_forward.py:1705`.
"""
from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import os
import sys
import types
from pathlib import Path
from typing import Any, Mapping, Sequence

from .bucket_guard import resolve_staged_prep_bucket
from .exceptions import FullFitArtifactSaveError, SchedulerConfigError, ShimError
from .runtime import DEFAULT_PRODUCER_RUNTIME, ShimRuntime, ShimRuntimeConfig
from .scheduler import DEFAULT_GPU_TOKENS, DEFAULT_RAM_BUDGET_MB, normalize_mem_map


class OofOrchestratorRunError(ShimError):
    """Fail-closed error raised when `walk_forward_orchestrator` returns a non-ok or failed status."""


_OOF_OK_STATUSES: frozenset[str] = frozenset({"ok", "ready", "completed", "success"})


def _verify_oof_orchestrator_result(orchestrator_result: Any) -> tuple[bool, str | None, str]:
    """Fail-closed check on `walk_forward_orchestrator.local` return value (Card #1066 SA Ruling #3).

    Returns `(ok, error_message, normalized_status)`.
    """
    if not isinstance(orchestrator_result, Mapping):
        return (
            False,
            f"oof_orchestrator_invalid_result_type:{type(orchestrator_result).__name__}",
            "invalid",
        )
    raw_status = str(orchestrator_result.get("status") or "").strip().lower()
    if raw_status and raw_status not in _OOF_OK_STATUSES:
        err = str(orchestrator_result.get("error") or "").strip()
        req_action = str(orchestrator_result.get("required_action") or "").strip()
        parts = [f"oof_orchestrator_failed:status={raw_status}"]
        if err:
            parts.append(f"error={err}")
        if req_action:
            parts.append(f"required_action={req_action}")
        return False, ":".join(parts), raw_status
    if orchestrator_result.get("error"):
        return False, f"oof_orchestrator_error:{orchestrator_result.get('error')}", raw_status or "error"
    aggregate = orchestrator_result.get("aggregate")
    if isinstance(aggregate, Mapping) and aggregate.get("oof_cohort_ready") is False:
        failed_folds = aggregate.get("oof_failed_folds") or []
        return False, f"oof_cohort_not_ready:failed_folds={failed_folds}", raw_status or "failed"
    return True, None, raw_status or "ok"

_DEFAULT_REPO_ROOT: Path = Path(__file__).resolve().parents[3]
_ROSTER_MODULE_CACHE: dict[tuple[str, int, int], types.ModuleType] = {}

# Tree base families remain restricted to `<prep_prefix>/<slug>/` (never `universal/<slug>/`
# under nested prep_prefix), aligned with `ml-service/app/oof_artifact_recovery.py:TREE_MODELS`.
TREE_BASE_FAMILIES: frozenset[str] = frozenset({"XGBoost", "ExtraTrees", "LightGBM"})
# Non-alpha L2 feature sidecar written to `universal/timesfm/` (`model_serving_contract.py`).
L2_SIDECAR_UNIVERSAL_SLUGS: tuple[str, ...] = ("timesfm",)

FORBIDDEN_WRITABLE_SLUGS: frozenset[str] = frozenset({"serving", "registry"})
FORBIDDEN_WRITABLE_PREFIXES: tuple[str, ...] = (
    "universal/serving/",
    "universal/registry/",
    "market_regime/",
)
# Valid model artifact suffixes across legacy v1 (`.joblib`/`.pt`) and `#715` zero-pickle formats.
FULL_FIT_MODEL_ARTIFACT_SUFFIXES: frozenset[str] = frozenset({
    ".txt",
    ".npz",
    ".pt",
    ".zip",
    ".safetensors",
    ".joblib",
    ".cbm",
    ".ubj",
    ".onnx",
})


def _model_name_to_slug(name: str) -> str:
    return str(name or "").strip().lower().replace("-", "_")


def _validate_writable_slug(raw_slug: str) -> str:
    clean_slug = _model_name_to_slug(raw_slug)
    if (
        not clean_slug
        or clean_slug in FORBIDDEN_WRITABLE_SLUGS
        or "/" in clean_slug
        or "\\" in clean_slug
        or ".." in clean_slug
    ):
        raise ValueError(f"forbidden_model_slug:{clean_slug}")
    return clean_slug


def extract_full_fit_release_models(request_payload: Mapping[str, Any] | None) -> tuple[str, ...]:
    """Extract ordered target `release_models` from a full-fit request payload (single source of truth).

    Mirrors `full_fit_verifier.py` (`release_training_contract.models`). Returns an empty tuple
    when absent/empty so callers fail closed (never silently opening the entire roster).
    """
    if not isinstance(request_payload, Mapping):
        return ()
    raw_contract = request_payload.get("release_training_contract")
    if isinstance(raw_contract, Mapping):
        raw_models = raw_contract.get("models")
        if isinstance(raw_models, (list, tuple)):
            return tuple(dict.fromkeys(str(m or "").strip() for m in raw_models))
    return ()


def _find_alpha_model_roster_path(repo_root: Path | None = None) -> Path | None:
    root = Path(repo_root).resolve() if repo_root is not None else _DEFAULT_REPO_ROOT
    candidates = (
        root / "ml-controller" / "services" / "alpha_model_roster.py",
        root / "ml-service" / "app" / "alpha_model_roster.py",
    )
    for cand in candidates:
        if cand.is_file():
            return cand
    return None


def has_alpha_model_roster(repo_root: Path | None = None) -> bool:
    """Return True iff `repo_root` contains `alpha_model_roster.py`."""
    return _find_alpha_model_roster_path(repo_root) is not None


def load_alpha_model_roster(repo_root: Path | None = None) -> types.ModuleType:
    """Load `alpha_model_roster.py` from `repo_root` without mutating `sys.path` (fail-closed)."""
    roster_path = _find_alpha_model_roster_path(repo_root)
    if roster_path is None:
        root = Path(repo_root).resolve() if repo_root is not None else _DEFAULT_REPO_ROOT
        raise FileNotFoundError(f"alpha_model_roster_not_found:{root}")

    st = roster_path.stat()
    cache_key = (str(roster_path), st.st_mtime_ns, st.st_size)
    cached = _ROSTER_MODULE_CACHE.get(cache_key)
    if cached is not None:
        return cached

    spec = importlib.util.spec_from_file_location("_r33_colab_alpha_model_roster", roster_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"alpha_model_roster_spec_invalid:{roster_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    _ROSTER_MODULE_CACHE[cache_key] = mod
    return mod


def derive_model_slugs_from_roster(
    roster: Any | None = None,
    *,
    repo_root: Path | None = None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Derive `(default_model_slugs, non_tree_universal_slugs)` dynamically from `alpha_model_roster.py`.

    - Every base family (`LEGACY_MODELS`, `TIMEXER_MODELS`, `R33_MODELS`, `R33_FAMILY_ADDITIONS`,
      `SUPPORTED_MODELS`) and every challenger (`R33_CHALLENGER_BASE`, `R33_VARIANT_CHALLENGER_BASE`)
      plus L2 sidecars (`L2_SIDECAR_UNIVERSAL_SLUGS`) is included in `default_model_slugs`.
    - Non-tree base families (base family not in `TREE_BASE_FAMILIES`), challengers whose base
      family is non-tree (e.g. `TabM_MKT9`, `MASTER_RESID3`), and L2 sidecars (`timesfm`) are
      included in `non_tree_universal_slugs` so they can write/download under `universal/<slug>/`.
    - Tree families and tree-based challengers remain restricted to `<prep_prefix>/<slug>/`.
    """
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)

    base_families = tuple(
        dict.fromkeys(
            (
                *(getattr(roster_mod, "LEGACY_MODELS", ()) or ()),
                *(getattr(roster_mod, "TIMEXER_MODELS", ()) or ()),
                *(getattr(roster_mod, "R33_MODELS", ()) or ()),
                *(getattr(roster_mod, "R33_FAMILY_ADDITIONS", ()) or ()),
                *sorted(getattr(roster_mod, "SUPPORTED_MODELS", ()) or ()),
            )
        )
    )
    if not base_families:
        raise ValueError("alpha_model_roster_empty_base_families")

    challenger_base_raw = getattr(roster_mod, "R33_CHALLENGER_BASE", None)
    variant_base_raw = getattr(roster_mod, "R33_VARIANT_CHALLENGER_BASE", {})
    if not isinstance(challenger_base_raw, Mapping) or not isinstance(variant_base_raw, Mapping):
        raise ValueError("alpha_model_roster_invalid_challenger_base")
    challenger_base: dict[str, Any] = dict(challenger_base_raw)
    challenger_base.update(variant_base_raw)

    default_slugs: list[str] = []
    non_tree_slugs: set[str] = set()

    def _validate_slug(slug: str) -> str:
        clean = _model_name_to_slug(slug)
        if (
            not clean
            or clean in FORBIDDEN_WRITABLE_SLUGS
            or "/" in clean
            or "\\" in clean
            or ".." in clean
        ):
            raise ValueError(f"forbidden_model_slug:{clean}")
        return clean

    for family in base_families:
        fam_name = str(family or "").strip()
        if not fam_name:
            continue
        slug = _validate_slug(fam_name)
        default_slugs.append(slug)
        if fam_name not in TREE_BASE_FAMILIES:
            non_tree_slugs.add(slug)

    for sidecar in L2_SIDECAR_UNIVERSAL_SLUGS:
        slug = _validate_slug(sidecar)
        default_slugs.append(slug)
        non_tree_slugs.add(slug)

    for alias, base_spec in challenger_base.items():
        alias_name = str(alias or "").strip()
        if not alias_name:
            continue
        if not isinstance(base_spec, (tuple, list)) or not base_spec or not str(base_spec[0] or "").strip():
            raise ValueError(f"invalid_challenger_base_spec:{alias_name}")
        base_family = str(base_spec[0]).strip()
        slug = _validate_slug(alias_name)
        default_slugs.append(slug)
        if base_family not in TREE_BASE_FAMILIES:
            non_tree_slugs.add(slug)

    return tuple(dict.fromkeys(default_slugs)), tuple(sorted(non_tree_slugs))


# Derived dynamically from `alpha_model_roster.py` (board#803, SA #781 Issue 2).
# Tree families remain restricted to `<prep_prefix>/<slug>/`; non-tree families & non-tree
# challengers additionally allow `universal/<slug>/`.
DEFAULT_MODEL_SLUGS, NON_TREE_UNIVERSAL_SLUGS = derive_model_slugs_from_roster()
_NON_TREE_UNIVERSAL_SLUG_SET: frozenset[str] = frozenset(NON_TREE_UNIVERSAL_SLUGS)


def _load_json_file(path: Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _parse_mem_map_arg(raw_arg: str) -> dict[str, int]:
    cleaned = str(raw_arg or "").strip()
    if not cleaned:
        return {}
    if cleaned.startswith("{"):
        raw_text = cleaned
    else:
        cand = Path(cleaned)
        if cand.is_file():
            raw_text = cand.read_text(encoding="utf-8")
        else:
            raw_text = cleaned
    try:
        parsed = json.loads(raw_text)
    except (json.JSONDecodeError, ValueError) as exc:
        raise SchedulerConfigError("invalid_mem_map_json") from exc
    if not isinstance(parsed, Mapping):
        raise SchedulerConfigError("invalid_mem_map_json:expected_object")
    return normalize_mem_map(parsed)


def _normalize_prefix_for_forbidden_check(prefix: str) -> str:
    """Normalize slashes and resolve `..` segments before comparing against forbidden prefixes."""
    raw = str(prefix or "").strip().replace("\\", "/")
    if not raw:
        return ""
    parts: list[str] = []
    for seg in raw.split("/"):
        if not seg or seg == ".":
            continue
        if seg == "..":
            if parts:
                parts.pop()
            else:
                return ""
            continue
        parts.append(seg)
    if not parts:
        return ""
    return "/".join(parts) + "/"


def _is_forbidden_prep_prefix(prep_prefix: str) -> bool:
    norm_dir = _normalize_prefix_for_forbidden_check(prep_prefix)
    if not norm_dir:
        return True
    return any(norm_dir.startswith(forbidden) for forbidden in FORBIDDEN_WRITABLE_PREFIXES)


def _is_forbidden_writable_prefix(prefix: str) -> bool:
    norm_dir = _normalize_prefix_for_forbidden_check(prefix)
    if not norm_dir:
        return True
    return any(
        norm_dir.startswith(forbidden) or forbidden.startswith(norm_dir)
        for forbidden in FORBIDDEN_WRITABLE_PREFIXES
    )


def default_writable_prefixes(
    *,
    run_mode: str,
    cohort_id: str,
    prep_prefix: str = "universal",
    window_ids: Sequence[int] = (),
    model_slugs: Sequence[str] = (),
    release_models: Sequence[str] | None = None,
    repo_root: Path | None = None,
    roster: Any | None = None,
) -> tuple[str, ...]:
    """Single-source-of-truth writable GCS prefix whitelist shared by C2 shim and C3 runner.

    - `run_mode="oof"` (unchanged): allows `<prep_prefix>/<slug>/` for all roster model families
      and `universal/<slug>/` ONLY for verified non-tree model families derived from
      `alpha_model_roster.py` (`NON_TREE_UNIVERSAL_SLUGS`).
    - `run_mode="full_fit"` (`board#702`): scopes `universal/<slug>/` (and `<prep_prefix>/<slug>/`)
      strictly to THIS run's target `release_models` (matching `full_fit_verifier.py`). Fails
      closed with ZERO `universal/<slug>/` prefixes when `release_models` is empty or missing
      (never silently falls back to opening the entire roster).
    - Always strictly forbids `universal/serving/`, `universal/registry/`, and `market_regime/`.
    """
    if run_mode not in {"oof", "full_fit"}:
        raise ValueError(f"unsupported_run_mode:{run_mode!r}")

    clean_prep = str(prep_prefix or "universal").strip().strip("/")
    if not clean_prep:
        clean_prep = "universal"
    if _is_forbidden_prep_prefix(clean_prep):
        raise ValueError("forbidden_prep_prefix")

    prefixes: list[str] = [
        f"walk_forward/oof_cohorts/{cohort_id}/",
        f"{clean_prep}/oof/{cohort_id}/",
        f"{clean_prep}/oos/",
        f"{clean_prep}/manifests/",
        f"{clean_prep}/frozen_models/",
        "training_call_journal/",
        f"{clean_prep}/ic_tracking.json",
        f"{clean_prep}/ic_history/",
        "meta/",
    ]
    wids = list(window_ids) if window_ids else list(range(16))
    for wid in wids:
        prefixes.append(f"walk_forward/w{int(wid)}/")

    if run_mode == "oof":
        if roster is not None or repo_root is not None:
            base_default_slugs, base_non_tree_slugs = derive_model_slugs_from_roster(
                roster=roster,
                repo_root=repo_root,
            )
        else:
            base_default_slugs = DEFAULT_MODEL_SLUGS
            base_non_tree_slugs = NON_TREE_UNIVERSAL_SLUGS
        non_tree_slug_set = frozenset(base_non_tree_slugs)

        for slug in (*base_default_slugs, *model_slugs):
            clean_slug = str(slug or "").strip().lower().replace("-", "_")
            if not clean_slug:
                continue
            _validate_writable_slug(clean_slug)
            prefixes.append(f"{clean_prep}/{clean_slug}/")
            if clean_slug in non_tree_slug_set:
                prefixes.append(f"universal/{clean_slug}/")
    else:
        if isinstance(release_models, (str, bytes)):
            raise ValueError("release_models_must_be_sequence")
        for slug in model_slugs:
            raw_extra = str(slug or "").strip()
            if not raw_extra:
                continue
            clean_extra = _validate_writable_slug(raw_extra)
            if clean_prep != "universal":
                prefixes.append(f"{clean_prep}/{clean_extra}/")

        if release_models is not None:
            for model_name in release_models:
                clean_slug = _validate_writable_slug(str(model_name or ""))
                if clean_prep != "universal":
                    prefixes.append(f"{clean_prep}/{clean_slug}/")
                prefixes.append(f"universal/{clean_slug}/")

        prefixes.append(f"{clean_prep}/models/")
        prefixes.append(f"{clean_prep}/model_pool.json")

    deduped = tuple(dict.fromkeys(prefixes))
    for p in deduped:
        if _is_forbidden_writable_prefix(p):
            raise ValueError(f"forbidden_writable_prefix:{p}")
    return deduped


_default_writable_prefixes = default_writable_prefixes


def _resolve_request_path(staged_dir: Path, run_mode: str, cohort_id: str) -> Path:
    if run_mode not in {"oof", "full_fit"}:
        raise ValueError(f"unsupported_run_mode:{run_mode!r}")
    if run_mode == "oof":
        candidates = [
            staged_dir / f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
            staged_dir / "oof_request.json",
        ]
        for cand in candidates:
            if cand.is_file():
                return cand
        raise FileNotFoundError(f"r33_request_json_missing:mode={run_mode}:cohort={cohort_id}")

    ff_dir = staged_dir / f"walk_forward/oof_cohorts/{cohort_id}/full_fit"
    if ff_dir.is_dir():
        ff_matches = sorted(
            p
            for p in ff_dir.iterdir()
            if p.is_file() and p.name.endswith(".request.json") and len(p.name) > len(".request.json")
        )
        if len(ff_matches) == 1:
            return ff_matches[0]
        if len(ff_matches) > 1:
            raise ValueError(
                f"r33_request_json_ambiguous:mode={run_mode}:cohort={cohort_id}:"
                f"matches={[p.name for p in ff_matches]}"
            )

    candidates = [
        ff_dir / "full_fit_request.json",
        staged_dir / f"walk_forward/oof_cohorts/{cohort_id}/full_fit_request.json",
        staged_dir / "full_fit_request.json",
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"r33_request_json_missing:mode={run_mode}:cohort={cohort_id}")


def _is_full_fit_metadata_file(rel_path: str) -> bool:
    name = Path(rel_path).name.lower()
    return (
        name == "metadata.json"
        or name.endswith(".metadata.json")
        or (name.startswith("metadata_") and name.endswith(".json"))
    )


def _is_full_fit_model_artifact_file(rel_path: str) -> bool:
    if _is_full_fit_metadata_file(rel_path):
        return False
    suffix = Path(rel_path).suffix.lower()
    return suffix in FULL_FIT_MODEL_ARTIFACT_SUFFIXES or suffix == ".json"


def _collect_full_fit_declared_registrations(
    orchestrator_result: Mapping[str, Any] | None,
) -> dict[str, Mapping[str, Any]]:
    if not isinstance(orchestrator_result, Mapping):
        return {}
    sources: list[Mapping[str, Any]] = []
    for container in (orchestrator_result, orchestrator_result.get("durable_followup_payload")):
        if not isinstance(container, Mapping):
            continue
        stages = container.get("stages")
        if not isinstance(stages, Mapping):
            continue
        lc = stages.get("artifact_lifecycle")
        if isinstance(lc, Mapping) and isinstance(lc.get("results"), Mapping):
            sources.append(lc["results"])
        train_st = stages.get("train")
        if isinstance(train_st, Mapping) and isinstance(train_st.get("artifact_registrations"), Mapping):
            sources.append(train_st["artifact_registrations"])
    combined: dict[str, Mapping[str, Any]] = {}
    for src in sources:
        for model_name, entry in src.items():
            if isinstance(entry, Mapping):
                combined[str(model_name)] = entry
    return combined


def _verify_full_fit_outputs(
    *,
    release_models: Sequence[str],
    prep_prefix: str,
    outbox_dir: Path,
    outbox_files: Mapping[str, str],
    blocked_writes: Sequence[str],
    orchestrator_result: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Fail-closed verification that every scheduled full-fit model saved valid artifacts to outbox."""
    issues: list[str] = []
    clean_prep = str(prep_prefix or "universal").strip().strip("/") or "universal"
    resolved_outbox = Path(outbox_dir).resolve()

    if blocked_writes:
        issues.append(f"blocked_gcs_writes={list(blocked_writes)}")

    status_errors: list[str] = []
    if isinstance(orchestrator_result, Mapping):
        if orchestrator_result.get("error"):
            status_errors.append(f"orchestrator_error:{orchestrator_result.get('error')}")
        durable = orchestrator_result.get("durable_followup_payload")
        if isinstance(durable, Mapping):
            durable_status = str(durable.get("status") or "").strip().lower()
            if durable_status and durable_status not in {"completed", "ok", "success"}:
                err_detail = str(durable.get("error") or "").strip()
                status_errors.append(
                    f"durable_status={durable_status}" + (f"({err_detail})" if err_detail else "")
                )
        stages = orchestrator_result.get("stages")
        if isinstance(stages, Mapping):
            train_st = stages.get("train")
            if isinstance(train_st, Mapping):
                train_status = str(train_st.get("status") or "").strip().lower()
                if train_status and train_status not in {"ok", "completed", "success"}:
                    err_detail = str(train_st.get("error") or "").strip()
                    status_errors.append(
                        f"train_stage={train_status}" + (f"({err_detail})" if err_detail else "")
                    )
            for stage_name in ("artifact_lifecycle", "release_model_completion"):
                st_obj = stages.get(stage_name)
                if isinstance(st_obj, Mapping):
                    st_val = str(st_obj.get("status") or "").strip().lower()
                    if st_val in {"error", "failed"}:
                        err_detail = str(st_obj.get("error") or "").strip()
                        status_errors.append(
                            f"{stage_name}={st_val}" + (f"({err_detail})" if err_detail else "")
                        )
    if status_errors:
        issues.append(f"orchestrator_failures={status_errors}")

    registrations = _collect_full_fit_declared_registrations(orchestrator_result)
    missing_models: dict[str, list[str]] = {}
    outbox_paths = sorted(outbox_files.keys())

    def _non_empty_file_exists(rel: str) -> bool:
        if rel not in outbox_files:
            return False
        fp = (resolved_outbox / rel).resolve()
        try:
            fp.relative_to(resolved_outbox)
        except ValueError:
            return False
        return fp.is_file() and fp.stat().st_size > 0

    def _valid_json_object_file(rel: str) -> bool:
        if not _non_empty_file_exists(rel):
            return False
        try:
            parsed = json.loads((resolved_outbox / rel).read_text(encoding="utf-8"))
        except Exception:
            return False
        return isinstance(parsed, dict)

    for model_name in release_models:
        slug = _model_name_to_slug(model_name)
        model_problems: list[str] = []
        reg = registrations.get(model_name)

        declared_art = str((reg or {}).get("artifact_path") or (reg or {}).get("gcs_path") or "").strip().lstrip("/")
        declared_meta = str((reg or {}).get("metadata_path") or "").strip().lstrip("/")

        if declared_art and not _non_empty_file_exists(declared_art):
            model_problems.append(f"declared_artifact_missing:{declared_art}")
        if declared_meta and not _valid_json_object_file(declared_meta):
            model_problems.append(f"declared_metadata_missing_or_invalid:{declared_meta}")

        search_prefixes = [f"universal/{slug}/"]
        if clean_prep != "universal":
            search_prefixes.append(f"{clean_prep}/{slug}/")
        model_files = [
            rel for rel in outbox_paths if any(rel.startswith(pfx) for pfx in search_prefixes)
        ]

        has_artifact = (bool(declared_art) and _non_empty_file_exists(declared_art)) or any(
            _is_full_fit_model_artifact_file(rel) and _non_empty_file_exists(rel)
            for rel in model_files
        )
        has_metadata = (bool(declared_meta) and _valid_json_object_file(declared_meta)) or any(
            _is_full_fit_metadata_file(rel) and _valid_json_object_file(rel)
            for rel in model_files
        )

        if not has_artifact:
            model_problems.append("missing_model_artifact")
        if not has_metadata:
            model_problems.append("missing_metadata_json")

        if model_problems:
            missing_models[str(model_name)] = model_problems

    if missing_models:
        issues.append(f"missing_models={missing_models}")

    return {
        "ok": not issues,
        "issues": issues,
        "missing_models": missing_models,
        "blocked_writes": list(blocked_writes),
        "status_errors": status_errors,
    }


def run_shim_job(
    *,
    run_mode: str,
    producer_sha: str,
    staged_dir: Path,
    outbox_dir: Path,
    request_payload: Mapping[str, Any],
    repo_root: Path,
    cohort_id: str,
    run_key: str = "",
    stage_list: tuple[str, ...] | None = None,
    cpu_map: Mapping[str, int | float] | None = None,
    mem_map: Mapping[str, int | float] | None = None,
    discover_reads: bool = False,
    stage_list_output: Path | None = None,
    receipt_output: Path | None = None,
    rss_log_path: Path | None = None,
    gpu_tokens: int = DEFAULT_GPU_TOKENS,
    ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB,
    execution_mode: str = "auto",
    producer_runtime: str = DEFAULT_PRODUCER_RUNTIME,
    gpu_type: str | None = None,
    check_default_vm_credential_paths: bool = False,
) -> dict[str, Any]:
    """Execute OOF or full-fit orchestrator inside `ShimRuntime` and return result + receipt."""
    if run_mode not in {"oof", "full_fit"}:
        raise ValueError(f"unsupported_run_mode:{run_mode!r}")

    prep_prefix = str(
        request_payload.get("prep_gcs_prefix") or request_payload.get("gcs_prefix") or "universal"
    ).strip().rstrip("/")
    req_window_ids = [
        int(w["window_id"])
        for w in (request_payload.get("windows") or ())
        if isinstance(w, Mapping) and "window_id" in w
    ]
    req_release_models: tuple[str, ...] | None = None
    if run_mode == "full_fit":
        req_release_models = extract_full_fit_release_models(request_payload)
        if not req_release_models:
            raise ValueError("full_fit_release_models_missing")

    writable_prefixes = default_writable_prefixes(
        run_mode=run_mode,
        cohort_id=cohort_id,
        prep_prefix=prep_prefix,
        window_ids=req_window_ids,
        release_models=req_release_models,
        repo_root=Path(repo_root),
    )
    bucket_name, bucket_source = resolve_staged_prep_bucket(Path(staged_dir), prep_prefix)
    normalized_mem_map = normalize_mem_map(mem_map)
    effective_rss_log_path: Path | None = (
        Path(rss_log_path)
        if rss_log_path is not None
        else (Path(receipt_output).parent / "task_peak_rss.jsonl" if receipt_output is not None else None)
    )

    runtime_ref: dict[str, ShimRuntime | None] = {"rt": None}

    def _full_fit_blocked_write_preflight() -> None:
        active_rt = runtime_ref["rt"]
        if active_rt is None or active_rt.gcs_store is None:
            return
        blocked = active_rt.gcs_store.blocked_writes()
        if blocked:
            raise FullFitArtifactSaveError(
                f"full_fit_aborted_due_to_blocked_gcs_writes:{','.join(blocked)}"
            )

    cfg = ShimRuntimeConfig(
        producer_sha=producer_sha,
        staged_dir=Path(staged_dir),
        outbox_dir=Path(outbox_dir),
        repo_root=Path(repo_root),
        stage_list=stage_list,
        writable_prefixes=writable_prefixes,
        discover_reads=discover_reads,
        gpu_tokens=gpu_tokens,
        ram_budget_mb=ram_budget_mb,
        cpu_map=dict(cpu_map or {}),
        mem_map=normalized_mem_map,
        bucket_name=bucket_name,
        bucket_source=bucket_source,
        execution_mode=execution_mode,  # type: ignore[arg-type]
        producer_runtime=producer_runtime,
        gpu_type=gpu_type,
        enable_net_guard=True,
        check_default_vm_credential_paths=check_default_vm_credential_paths,
        rss_log_path=effective_rss_log_path,
        task_preflight_check=_full_fit_blocked_write_preflight if run_mode == "full_fit" else None,
    )

    with ShimRuntime(cfg) as rt:
        runtime_ref["rt"] = rt
        sys.modules.pop("modal_app", None)
        modal_app = importlib.import_module("modal_app")
        payload = dict(request_payload)
        if run_mode == "oof":
            # Card #1066 (Item 1 & Item 3): Colab single-GPU OOF runs strictly fold-by-fold
            # with fail-closed tail cap (in-memory only; staged oof_request.json stays immutable).
            payload.setdefault("fold_by_fold", True)
            payload.setdefault("challenger_tail_cap_fail_closed", True)
            if payload.get("fold_by_fold"):
                payload["concurrent_windows"] = 1
            if payload.get("challenger_tail_cap_s") is None and not payload.get("challenger_models_disabled"):
                from app.market_conditioner import (
                    GPU_CHALLENGER_FUNCTIONS,
                    LIFECYCLE_SLOTS as MARKET_SLOTS,
                    compute_colab_challenger_tail_cap_s,
                )
                req_ch = payload.get("challenger_models")
                if req_ch:
                    alias_to_slot = {
                        str((spec.get("payload_config") or {}).get("oof_model_alias") or ""): slot
                        for slot, spec in MARKET_SLOTS.items()
                    }
                    selected: list[str] = []
                    for item in req_ch:
                        key = str(item or "").strip()
                        slot = key if key in MARKET_SLOTS else alias_to_slot.get(key)
                        if slot and slot not in selected:
                            selected.append(slot)
                else:
                    selected = list(MARKET_SLOTS)
                n_gpu = sum(
                    1 for s in selected if MARKET_SLOTS[s]["modal_function"] in GPU_CHALLENGER_FUNCTIONS
                )
                n_tree = len(selected) - n_gpu
                payload["challenger_tail_cap_s"] = compute_colab_challenger_tail_cap_s(n_tree, n_gpu)
            orchestrator_result = modal_app.walk_forward_orchestrator.local(payload)
            oof_ok, oof_err, oof_status = _verify_oof_orchestrator_result(orchestrator_result)
            if not oof_ok:
                assert oof_err is not None
                if receipt_output is not None:
                    rt.write_execution_receipt(
                        receipt_output,
                        run_mode=run_mode,
                        cohort_id=cohort_id,
                        run_key=run_key or None,
                        run_id=str(payload.get("run_id") or "") or None,
                        extra={
                            "oof_orchestrator_status": oof_status,
                            "oof_orchestrator_error": oof_err,
                        },
                    )
                raise OofOrchestratorRunError(oof_err)
        else:
            # External mode never passes followup_webhook_url (and net_guard blocks outbound HTTP too).
            payload.pop("followup_webhook_url", None)
            orchestrator_result = modal_app.retrain_orchestrator.local(payload)

            outbox_files = rt.gcs_store.list_outbox_files() if rt.gcs_store is not None else {}
            blocked_writes = rt.gcs_store.blocked_writes() if rt.gcs_store is not None else []
            verification = _verify_full_fit_outputs(
                release_models=req_release_models or (),
                prep_prefix=prep_prefix,
                outbox_dir=Path(outbox_dir),
                outbox_files=outbox_files,
                blocked_writes=blocked_writes,
                orchestrator_result=orchestrator_result if isinstance(orchestrator_result, Mapping) else None,
            )
            if not verification["ok"]:
                error_msg = "full_fit_artifact_verification_failed:" + "; ".join(verification["issues"])
                if receipt_output is not None:
                    rt.write_execution_receipt(
                        receipt_output,
                        run_mode=run_mode,
                        cohort_id=cohort_id,
                        run_key=run_key or None,
                        run_id=str(payload.get("run_id") or "") or None,
                        extra={
                            "full_fit_verification": verification,
                            "full_fit_verification_error": error_msg,
                        },
                    )
                raise FullFitArtifactSaveError(error_msg)

            durable = orchestrator_result.get("durable_followup_payload")
            cutoff = str(payload.get("knowledge_cutoff_date") or payload.get("run_date") or "").strip()[:10]
            run_id = str(payload.get("run_id") or "").strip()
            if isinstance(durable, Mapping) and cutoff and run_id and rt.gcs_store is not None:
                term_rel = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.terminal.json"
                # Match walk_forward.py:1705 serialization (`json.dumps(payload, sort_keys=True)`).
                rt.gcs_store.write_bytes(
                    term_rel,
                    json.dumps(durable, sort_keys=True).encode("utf-8"),
                    content_type="application/json",
                    if_generation_match=0,
                )

        if discover_reads and stage_list_output is not None and rt.gcs_store is not None:
            rt.gcs_store.write_stage_list(stage_list_output)

        if receipt_output is not None:
            receipt = rt.write_execution_receipt(
                receipt_output,
                run_mode=run_mode,
                cohort_id=cohort_id,
                run_key=run_key or None,
                run_id=str(payload.get("run_id") or "") or None,
            )
        else:
            receipt = rt.build_execution_receipt(
                run_mode=run_mode,
                cohort_id=cohort_id,
                run_key=run_key or None,
                run_id=str(payload.get("run_id") or "") or None,
            )

    return {
        "orchestrator_result": orchestrator_result,
        "execution_receipt": receipt,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run R33 Colab OOF or full-fit orchestrator via shim")
    parser.add_argument("--run-mode", default=os.environ.get("R33_RUN_MODE", "oof"), choices=("oof", "full_fit"))
    parser.add_argument("--producer-sha", default=os.environ.get("STOCKVISION_SOURCE_SHA", ""))
    parser.add_argument("--staged-dir", default=os.environ.get("R33_STAGED_DIR", ""))
    parser.add_argument("--outbox-dir", default=os.environ.get("R33_OUTBOX_DIR", ""))
    parser.add_argument("--cohort-id", default=os.environ.get("R33_COHORT_ID", ""))
    parser.add_argument("--run-key", default=os.environ.get("R33_RUN_KEY", ""))
    parser.add_argument("--repo-root", default=os.getcwd())
    parser.add_argument("--request-path", default="")
    parser.add_argument("--stage-list", default="")
    parser.add_argument("--cpu-map", default="")
    parser.add_argument("--mem-map-json", default="")
    parser.add_argument("--discover-reads", action="store_true")
    parser.add_argument("--stage-list-output", default="")
    parser.add_argument("--receipt-output", default="")
    parser.add_argument("--rss-log-path", default="")
    parser.add_argument("--gpu-tokens", type=int, default=DEFAULT_GPU_TOKENS)
    parser.add_argument("--ram-budget-mb", type=int, default=DEFAULT_RAM_BUDGET_MB)
    parser.add_argument("--execution-mode", default="auto", choices=("auto", "process", "thread"))
    parser.add_argument("--producer-runtime", default=DEFAULT_PRODUCER_RUNTIME)
    parser.add_argument("--gpu-type", default=os.environ.get("R33_GPU_TYPE", ""))
    parser.add_argument(
        "--check-vm-credential-paths",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fail-closed if standard GCP/Modal/Colab credential files exist on the VM (default: enabled).",
    )
    args = parser.parse_args(argv)

    staged_dir = Path(args.staged_dir).resolve()
    outbox_dir = Path(args.outbox_dir).resolve()
    repo_root = Path(args.repo_root).resolve()

    req_path = Path(args.request_path) if args.request_path else _resolve_request_path(
        staged_dir, args.run_mode, args.cohort_id
    )
    request_payload = _load_json_file(req_path)

    stage_list: tuple[str, ...] | None = None
    if args.stage_list:
        doc = _load_json_file(Path(args.stage_list))
        if isinstance(doc, Mapping) and isinstance(doc.get("paths"), list):
            stage_list = tuple(str(p) for p in doc["paths"])
        elif isinstance(doc, list):
            stage_list = tuple(str(p) for p in doc)
        else:
            raise ValueError("invalid_stage_list_json")

    cpu_map: dict[str, int | float] = {}
    if args.cpu_map:
        raw_map = _load_json_file(Path(args.cpu_map))
        if isinstance(raw_map, Mapping):
            cpu_map = {str(k): v for k, v in raw_map.items()}

    mem_map = _parse_mem_map_arg(args.mem_map_json)

    receipt_output = (
        Path(args.receipt_output)
        if args.receipt_output
        else (outbox_dir.parent / "work" / "execution_receipt.json")
    )
    stage_list_output = Path(args.stage_list_output) if args.stage_list_output else None
    rss_log_path = Path(args.rss_log_path) if args.rss_log_path else (receipt_output.parent / "task_peak_rss.jsonl")

    summary = run_shim_job(
        run_mode=args.run_mode,
        producer_sha=args.producer_sha,
        staged_dir=staged_dir,
        outbox_dir=outbox_dir,
        request_payload=request_payload,
        repo_root=repo_root,
        cohort_id=args.cohort_id,
        run_key=args.run_key,
        stage_list=stage_list,
        cpu_map=cpu_map,
        mem_map=mem_map,
        discover_reads=bool(args.discover_reads),
        stage_list_output=stage_list_output,
        receipt_output=receipt_output,
        rss_log_path=rss_log_path,
        gpu_tokens=args.gpu_tokens,
        ram_budget_mb=args.ram_budget_mb,
        execution_mode=args.execution_mode,
        producer_runtime=args.producer_runtime,
        gpu_type=(str(args.gpu_type).strip() or None),
        check_default_vm_credential_paths=bool(args.check_vm_credential_paths),
    )
    print(json.dumps({
        "ok": True,
        "run_mode": args.run_mode,
        "shim_tree_sha256": summary["execution_receipt"]["shim_tree_sha256"],
        "outbox_file_count": summary["execution_receipt"]["outbox_file_count"],
    }, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
