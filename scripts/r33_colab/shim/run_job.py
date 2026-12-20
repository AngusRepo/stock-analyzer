"""VM-side CLI entrypoint invoked by C3 runner (`python -m scripts.r33_colab.shim.run_job`).

Runs unmodified `modal_app.walk_forward_orchestrator` (OOF) or `modal_app.retrain_orchestrator`
(full-fit) under `ShimRuntime`, writes deterministic execution receipt (`shim_tree_sha256` +
outbox digests), and for full-fit persists `durable_followup_payload` using `sort_keys=True`
matching `walk_forward.py:1705`.
"""
from __future__ import annotations

import argparse
import importlib
import json
import os
import sys
from pathlib import Path
from typing import Any, Mapping, Sequence

from .bucket_guard import resolve_staged_prep_bucket
from .exceptions import SchedulerConfigError
from .runtime import DEFAULT_PRODUCER_RUNTIME, ShimRuntime, ShimRuntimeConfig
from .scheduler import DEFAULT_GPU_TOKENS, DEFAULT_RAM_BUDGET_MB, normalize_mem_map

# Non-tree model slugs with verified code-level writes to `universal/<slug>/`
# (SA #781 Issue 2). Tree families remain restricted to `<prep_prefix>/<slug>/`.
NON_TREE_UNIVERSAL_SLUGS: tuple[str, ...] = (
    "alstm",
    "dlinear",
    "gnn",
    "itransformer",
    "patchtst",
    "tabm",
    "tabm_mkt9",
    "timexer",
    "timesfm",
)
_NON_TREE_UNIVERSAL_SLUG_SET: frozenset[str] = frozenset(NON_TREE_UNIVERSAL_SLUGS)

DEFAULT_MODEL_SLUGS: tuple[str, ...] = (
    "lightgbm",
    "extratrees",
    "xgboost",
    "tabm",
    "gnn",
    "dlinear",
    "patchtst",
    "itransformer",
    "timexer",
    "alstm",
    "timesfm",
    "lightgbm_mkt0",
    "extratrees_mkt0",
    "extratrees_mkt9",
    "extratrees_mkt16",
    "extratrees_mkt18",
    "tabm_mkt9",
    "lightgbm_noetf",
)

FORBIDDEN_WRITABLE_SLUGS: frozenset[str] = frozenset({"serving", "registry"})
FORBIDDEN_WRITABLE_PREFIXES: tuple[str, ...] = (
    "universal/serving/",
    "universal/registry/",
    "market_regime/",
)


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
) -> tuple[str, ...]:
    """Single-source-of-truth writable GCS prefix whitelist shared by C2 shim and C3 runner.

    Allows `<prep_prefix>/<slug>/` for all model families and additionally allows
    `universal/<slug>/` ONLY for verified non-tree model families (`NON_TREE_UNIVERSAL_SLUGS`),
    while strictly forbidding `universal/serving/`, `universal/registry/`, and `market_regime/`.
    """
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

    for slug in (*DEFAULT_MODEL_SLUGS, *model_slugs):
        clean_slug = str(slug or "").strip().lower().replace("-", "_")
        if not clean_slug:
            continue
        if (
            clean_slug in FORBIDDEN_WRITABLE_SLUGS
            or "/" in clean_slug
            or "\\" in clean_slug
            or ".." in clean_slug
        ):
            raise ValueError(f"forbidden_model_slug:{clean_slug}")
        prefixes.append(f"{clean_prep}/{clean_slug}/")
        if clean_slug in _NON_TREE_UNIVERSAL_SLUG_SET:
            prefixes.append(f"universal/{clean_slug}/")

    if run_mode == "full_fit":
        prefixes.append(f"{clean_prep}/models/")
        prefixes.append(f"{clean_prep}/model_pool.json")

    deduped = tuple(dict.fromkeys(prefixes))
    for p in deduped:
        if _is_forbidden_writable_prefix(p):
            raise ValueError(f"forbidden_writable_prefix:{p}")
    return deduped


_default_writable_prefixes = default_writable_prefixes


def _resolve_request_path(staged_dir: Path, run_mode: str, cohort_id: str) -> Path:
    if run_mode == "oof":
        candidates = [
            staged_dir / f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
            staged_dir / "oof_request.json",
        ]
    else:
        candidates = [
            staged_dir / f"walk_forward/oof_cohorts/{cohort_id}/full_fit_request.json",
            staged_dir / "full_fit_request.json",
        ]
    for cand in candidates:
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"r33_request_json_missing:mode={run_mode}:cohort={cohort_id}")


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
    writable_prefixes = default_writable_prefixes(
        run_mode=run_mode,
        cohort_id=cohort_id,
        prep_prefix=prep_prefix,
        window_ids=req_window_ids,
    )
    bucket_name, bucket_source = resolve_staged_prep_bucket(Path(staged_dir), prep_prefix)
    normalized_mem_map = normalize_mem_map(mem_map)
    effective_rss_log_path: Path | None = (
        Path(rss_log_path)
        if rss_log_path is not None
        else (Path(receipt_output).parent / "task_peak_rss.jsonl" if receipt_output is not None else None)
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
        enable_net_guard=True,
        check_default_vm_credential_paths=check_default_vm_credential_paths,
        rss_log_path=effective_rss_log_path,
    )

    with ShimRuntime(cfg) as rt:
        sys.modules.pop("modal_app", None)
        modal_app = importlib.import_module("modal_app")
        payload = dict(request_payload)
        if run_mode == "oof":
            orchestrator_result = modal_app.walk_forward_orchestrator.local(payload)
        else:
            # External mode never passes followup_webhook_url (and net_guard blocks outbound HTTP too).
            payload.pop("followup_webhook_url", None)
            orchestrator_result = modal_app.retrain_orchestrator.local(payload)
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
