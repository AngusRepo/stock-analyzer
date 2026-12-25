"""Least-privilege Modal owner for monthly Pymoo research mining."""
from __future__ import annotations

import importlib
import json
import os
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

import modal


SERVICE_DIR = Path(__file__).resolve().parent
REPO_ROOT = SERVICE_DIR.parent
TOOLS_DIR = REPO_ROOT / "tools"
APP_DIR = SERVICE_DIR / "app"
CONTROLLER_SERVICES_DIR = REPO_ROOT / "ml-controller" / "services"
FEATURE_REGISTRY_DIR = REPO_ROOT / "data" / "feature_registry"
FINLAB_SOURCE_CONTRACT = REPO_ROOT / "data" / "finlab_source_contract.json"
STRATEGY_MINING_JOB = REPO_ROOT / "ml-controller" / "strategy_mining_job_main.py"
MONTHLY_MINING_CONFIG = FEATURE_REGISTRY_DIR / "pymoo_monthly_mining_config_v1.json"
DEFAULT_SIMILARITY_PAIRS_REL = (
    "output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv"
)


def _resolve_similarity_pairs_relpath(config_path: Path = MONTHLY_MINING_CONFIG) -> str:
    """Resolve relative similarity_pairs path from monthly mining config so Modal mounts the active file."""
    rel = DEFAULT_SIMILARITY_PAIRS_REL
    if config_path.exists():
        config = json.loads(config_path.read_text(encoding="utf-8-sig"))
        contract = config.get("feature_pool_contract")
        if isinstance(contract, dict):
            raw = str(contract.get("similarity_pairs") or "").strip()
            if raw:
                rel = raw.replace("\\", "/")
    posix = PurePosixPath(rel)
    if posix.is_absolute() or ".." in posix.parts:
        raise ValueError(f"invalid_similarity_pairs_relpath:{rel}")
    return posix.as_posix()


SIMILARITY_PAIRS_REL = _resolve_similarity_pairs_relpath()
SIMILARITY_PAIRS = REPO_ROOT / SIMILARITY_PAIRS_REL
SIMILARITY_PAIRS_REMOTE = f"/root/{SIMILARITY_PAIRS_REL}"
REQUIREMENTS = SERVICE_DIR / "requirements.txt"

_RELEASE_PROVENANCE_ENV = {
    key: value
    for key, value in {
        "STOCKVISION_SOURCE_SHA": os.environ.get("STOCKVISION_SOURCE_SHA", "").strip(),
        "STOCKVISION_SOURCE_TREE_SHA": os.environ.get("STOCKVISION_SOURCE_TREE_SHA", "").strip(),
        "STOCKVISION_SOURCE_BRANCH": os.environ.get("STOCKVISION_SOURCE_BRANCH", "").strip(),
        "STOCKVISION_SCHEDULER_MANIFEST_SHA256": os.environ.get(
            "STOCKVISION_SCHEDULER_MANIFEST_SHA256", ""
        ).strip(),
    }.items()
    if value
}

image = (
    modal.Image.debian_slim(python_version="3.12")
    .apt_install("gcc", "g++", "libgomp1", "ocl-icd-libopencl1")
    .pip_install("numpy==1.26.4", "Cython==0.29.37", "setuptools", "wheel")
    .pip_install("scikit-learn-extra==0.3.0", extra_options="--no-build-isolation")
    .pip_install_from_requirements(str(REQUIREMENTS))
    .env(_RELEASE_PROVENANCE_ENV)
    .add_local_dir(str(TOOLS_DIR), remote_path="/root/tools")
    .add_local_dir(str(APP_DIR), remote_path="/root/app")
    .add_local_dir(str(CONTROLLER_SERVICES_DIR), remote_path="/root/services")
    .add_local_dir(str(FEATURE_REGISTRY_DIR), remote_path="/root/data/feature_registry")
    .add_local_file(str(FINLAB_SOURCE_CONTRACT), remote_path="/root/data/finlab_source_contract.json")
    .add_local_file(str(STRATEGY_MINING_JOB), remote_path="/root/strategy_mining_job_main.py")
    .add_local_file(
        str(SIMILARITY_PAIRS),
        remote_path=SIMILARITY_PAIRS_REMOTE,
    )
)

app = modal.App(name="stockvision-strategy-mining", image=image)
gcs_secret = modal.Secret.from_name("stockvision-modal-gcs-writer")
finlab_secret = modal.Secret.from_name("stockvision-finlab")
strategy_mining_secret = modal.Secret.from_name("stockvision-strategy-mining")


@contextmanager
def patched_env(updates: dict[str, str]):
    previous = {key: os.environ.get(key) for key in updates}
    try:
        for key, value in updates.items():
            os.environ[key] = value
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _payload_bool(value: object, *, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "y", "on"}:
            return True
        if normalized in {"0", "false", "no", "n", "off", ""}:
            return False
    raise ValueError(f"invalid_boolean_payload:{value!r}")


@app.function(
    secrets=[gcs_secret, finlab_secret, strategy_mining_secret],
    cpu=4,
    memory=16384,
    timeout=14400,
    scaledown_window=60,
    max_containers=1,
)
def strategy_mining_research(payload: dict) -> dict:
    """Execute research-only Pymoo with a dedicated Worker/D1 gateway token."""
    payload = payload or {}
    canary = _payload_bool(payload.get("canary"), default=False)
    persist = False if canary else _payload_bool(payload.get("persist"), default=True)
    env_updates = {
        "GCS_BUCKET_NAME": str(payload.get("gcs_bucket_name") or "stockvision-models"),
        "STRATEGY_MINING_BACKEND": "modal",
        "STRATEGY_MINING_D1_WORKER_ONLY": "1",
        "STRATEGY_MINING_RUN_DATE": str(payload.get("run_date") or ""),
        "STRATEGY_MINING_RUN_ID": str(payload.get("run_id") or ""),
        "STRATEGY_MINING_CADENCE": str(payload.get("cadence") or "monthly"),
        "STRATEGY_MINING_PERSIST": "1" if persist else "0",
        "STRATEGY_MINING_CANARY": "1" if canary else "0",
        "STRATEGY_MINING_TRIGGER_SOURCE": str(payload.get("trigger_source") or "modal_controller"),
    }
    optional_env = {
        "STRATEGY_MINING_OUTPUT_DIR": payload.get("output_dir"),
        "STRATEGY_MINING_FINLAB_CONFIRM_TOP_N": payload.get("finlab_confirm_top_n"),
        "STRATEGY_MINING_PYMOO_POPULATION": payload.get("pymoo_population"),
        "STRATEGY_MINING_PYMOO_GENERATIONS": payload.get("pymoo_generations"),
        "STRATEGY_MINING_PYMOO_LABELER_POPULATION": payload.get("pymoo_labeler_population"),
        "STRATEGY_MINING_PYMOO_LABELER_GENERATIONS": payload.get("pymoo_labeler_generations"),
    }
    for key, value in optional_env.items():
        if value is not None and str(value).strip():
            env_updates[key] = str(value)

    with patched_env(env_updates):
        from app.runtime_env import setup_modal_container_env

        setup_modal_container_env()
        job = importlib.import_module("strategy_mining_job_main")
        raw_routing = payload.get("research_routing_raw")
        exit_code = int(
            job.main(
                research_routing_raw=str(raw_routing) if raw_routing is not None else None
            )
        )
        resolved_run_id = os.environ.get("STRATEGY_MINING_RUN_ID", env_updates["STRATEGY_MINING_RUN_ID"])
        canary_summary = job.get_last_canary_summary() if canary else None
    status = "completed" if exit_code == 0 else "error"
    result: dict = {
        "status": status,
        "exit_code": exit_code,
        "backend": "modal",
        "run_id": resolved_run_id if canary else env_updates["STRATEGY_MINING_RUN_ID"],
    }
    if canary:
        result["canary"] = True
        result["canary_summary"] = canary_summary
    return result


@app.function(cpu=0.25, memory=256, timeout=30, scaledown_window=30, max_containers=1)
def deployment_provenance() -> dict:
    """Return non-secret deployment identity for release preflight readback."""
    source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    tree_sha = str(os.environ.get("STOCKVISION_SOURCE_TREE_SHA") or "").strip().lower()
    branch = str(os.environ.get("STOCKVISION_SOURCE_BRANCH") or "").strip()
    scheduler_sha = str(
        os.environ.get("STOCKVISION_SCHEDULER_MANIFEST_SHA256") or ""
    ).strip().lower()
    if (
        len(source_sha) != 40
        or len(tree_sha) != 40
        or len(scheduler_sha) != 64
        or any(char not in "0123456789abcdef" for char in source_sha + tree_sha + scheduler_sha)
        or not branch
    ):
        raise RuntimeError("modal_deployment_provenance_invalid")
    return {
        "schema_version": "stockvision-modal-deployment-provenance-v1",
        "source_sha": source_sha,
        "tree_sha": tree_sha,
        "source_branch": branch,
        "scheduler_manifest_sha256": scheduler_sha,
    }
