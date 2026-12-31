"""StockVision Modal ML service.

Modal owns heavy ML compute functions such as prediction, retraining, feature
selection, walk-forward validation, and health/audit endpoints. Cloud Run
controllers call Modal functions through `.map()`, `.remote()`, or `.spawn()`.

Common local commands:
  cd ml-service && python -m modal deploy modal_app.py
  cd ml-service && python -m modal serve modal_app.py
"""
import math
import os
import time
import modal
from datetime import datetime, timezone
from pathlib import Path
from app.runtime_env import get_gcs_bucket_name, setup_modal_container_env
from app.callback_security import (
    normalize_callback_token,
    sanitize_callback_error,
    sanitize_callback_url,
)

def _now() -> float:
    return time.time()


# container_elapsed_s: the container time Python can observe for one input, a lower bound
# of what Modal bills. It starts at this module's import (the container's Python-side cold
# start) for the first input, or at the previous input's end on a warm container, and stops
# when the input returns or raises. Not seen: boot before the import (scheduling, image,
# GPU attach) and the idle scaledown after the last input. Queueing is not billed.
_CONTAINER_STARTED_AT = _now()
_container_idle_since: float | None = None


def _input_billing_start() -> float:
    return _container_idle_since or _CONTAINER_STARTED_AT


def _container_elapsed_s(billing_start: float) -> float:
    global _container_idle_since
    _container_idle_since = _now()
    return round(_container_idle_since - billing_start, 3)


def _tag_container_time(exc: BaseException, billing_start: float) -> None:
    """A raising input still ends its container time; the caller reads it off the exception."""
    elapsed = _container_elapsed_s(billing_start)
    try:
        exc.container_elapsed_s = elapsed
    except Exception:
        pass


# Local code mounted into the Modal image during deploy.
_LOCAL_APP_DIR     = Path(__file__).parent / "app"
_LOCAL_SCRIPTS_DIR = Path(__file__).parent / "scripts"
_LOCAL_REQ         = Path(__file__).parent / "requirements.txt"
_LOCAL_SOURCE_ROOT = Path(__file__).resolve().parent


def _resolve_local_repo_root() -> Path:
    env_root = os.environ.get("STOCKVISION_MODAL_REPO_ROOT", "").strip()
    candidates = [
        Path(env_root) if env_root else None,
        _LOCAL_SOURCE_ROOT if (_LOCAL_SOURCE_ROOT / "tools").exists() else _LOCAL_SOURCE_ROOT.parent,
        Path.cwd(),
        Path("/app"),
    ]
    for candidate in candidates:
        if candidate is None:
            continue
        if (candidate / "tools").exists() and (candidate / "data" / "feature_registry").exists():
            return candidate
    return _LOCAL_SOURCE_ROOT if (_LOCAL_SOURCE_ROOT / "tools").exists() else _LOCAL_SOURCE_ROOT.parent


_LOCAL_REPO_ROOT   = _resolve_local_repo_root()
_LOCAL_TOOLS_DIR   = _LOCAL_REPO_ROOT / "tools"
_LOCAL_SCHEMAS_DIR = _LOCAL_REPO_ROOT / "schemas"
_LOCAL_DATA_FEATURE_REGISTRY_DIR = _LOCAL_REPO_ROOT / "data" / "feature_registry"
_LOCAL_FINLAB_SOURCE_CONTRACT = _LOCAL_REPO_ROOT / "data" / "finlab_source_contract.json"
_LOCAL_STRATEGY_MINING_JOB = next(
    (
        candidate
        for candidate in (
            _LOCAL_REPO_ROOT / "strategy_mining_job_main.py",
            _LOCAL_REPO_ROOT / "ml-controller" / "strategy_mining_job_main.py",
        )
        if candidate.exists()
    ),
    _LOCAL_REPO_ROOT / "ml-controller" / "strategy_mining_job_main.py",
)
_LOCAL_STRATEGY_MINING_ARTIFACT_FILES = [
    _LOCAL_REPO_ROOT / "output" / "feature_universe_triage" / "formal137_pairwise_similarity_long_20260617.csv",
]
_LOCAL_CONTROLLER_SERVICES_DIR = (
    _LOCAL_REPO_ROOT / "services"
    if (_LOCAL_REPO_ROOT / "services").exists()
    else _LOCAL_REPO_ROOT / "ml-controller" / "services"
)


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


def _controller_callback_token() -> str:
    return normalize_callback_token([
        os.environ.get("ML_CONTROLLER_TOKEN"),
        os.environ.get("INTERNAL_TOKEN"),
        os.environ.get("ML_CONTROLLER_SECRET"),
        os.environ.get("STOCKVISION_AUTH_TOKEN"),
    ])


def _retrain_followup_token() -> str:
    return normalize_callback_token([
        os.environ.get("RETRAIN_CALLBACK_TOKEN"),
        _controller_callback_token(),
    ])

# Reuse the verified production dependency image (Polars 1.44.2). Code releases
# must not resolve unrelated package upgrades. Rebuild this immutable base from
# requirements.txt only as an explicit dependency release.
dependency_image = (
    modal.Image.from_id("im-TzzLE4tqxokGP5VGtiiDC8")
    .env({
        "PYTHONHASHSEED": "42",
        "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
        "TORCH_FLOAT32_MATMUL_PRECISION": "high",
        **_RELEASE_PROVENANCE_ENV,
    })
)
image = (
    dependency_image
    .add_local_dir(str(_LOCAL_SCRIPTS_DIR), remote_path="/root/scripts")
    .add_local_dir(str(_LOCAL_TOOLS_DIR), remote_path="/root/tools")
    .add_local_dir(str(_LOCAL_CONTROLLER_SERVICES_DIR), remote_path="/root/services")
    .add_local_dir(str(_LOCAL_SCHEMAS_DIR), remote_path="/root/schemas")
    .add_local_dir(str(_LOCAL_DATA_FEATURE_REGISTRY_DIR), remote_path="/root/data/feature_registry")
    .add_local_file(str(_LOCAL_FINLAB_SOURCE_CONTRACT), remote_path="/root/data/finlab_source_contract.json")
    .add_local_file(str(_LOCAL_STRATEGY_MINING_JOB), remote_path="/root/strategy_mining_job_main.py")
    .add_local_file(str(_LOCAL_STRATEGY_MINING_ARTIFACT_FILES[0]), remote_path="/root/output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv")
    .add_local_dir(str(_LOCAL_APP_DIR), remote_path="/root/app")  # must be last
)

# Upstream needs NumPy 2. Keep its locked venv separate from the shared ML
# runtime (NumPy 1.26). Never mutate the existing eight-model dependencies.
tabpack_image = (
    dependency_image
    .pip_install('uv==0.8.22')
    .add_local_dir(str(_LOCAL_SOURCE_ROOT / 'vendor' / 'tabpack'), remote_path='/opt/tabpack', copy=True,
                   ignore=lambda p: any(part in {'.venv', '__pycache__', '.cache'} or part.endswith('.egg-info') for part in p.parts))
    .run_commands('uv sync --frozen --no-dev --project /opt/tabpack')
    .run_commands('uv pip install --python /opt/tabpack/.venv/bin/python polars==1.39.3 google-cloud-storage==2.18.2')
    .env({'STOCKVISION_TABPACK_ROOT': '/opt/tabpack'})
    .add_local_dir(str(_LOCAL_CONTROLLER_SERVICES_DIR), remote_path='/root/services')
    .add_local_dir(str(_LOCAL_APP_DIR), remote_path='/root/app')
)

# The Modal writer is a dedicated service account with bucket-level
# roles/storage.objectAdmin only. Never bind project Editor to this identity.
MODAL_GCS_WRITER_SECRET = os.environ.get(
    "MODAL_GCS_WRITER_SECRET",
    "stockvision-modal-gcs-writer",
).strip()
gcs_secret = modal.Secret.from_name(MODAL_GCS_WRITER_SECRET)
finlab_secret = modal.Secret.from_name("stockvision-finlab")

# stockvision-cf can be created manually with:
#   modal secret create stockvision-cf \
#     CF_API_TOKEN=<cloudflare-api-token> \
#     CF_ACCOUNT_ID=<cloudflare-account-id> \
#     CF_D1_DB_ID=<cloudflare-d1-db-id> \
#     CF_D1_LEARNING_DB_ID=<cloudflare-learning-d1-db-id> \
#     STOCKVISION_AUTH_TOKEN=<stockvision-auth-token> \
#     STOCKVISION_WORKER_URL=<stockvision-worker-url>
# If the secret is missing, keep deploy importable but Optuna routes will fail.
try:
    cf_secret = modal.Secret.from_name("stockvision-cf")
except Exception:
    print("[modal_app] stockvision-cf secret not found, Optuna routes will fail")
    cf_secret = modal.Secret.from_dict({})

try:
    retrain_callback_secret = modal.Secret.from_name("stockvision-retrain-callback")
except Exception:
    print("[modal_app] stockvision-retrain-callback secret not found, legacy retrain callback auth remains active")
    retrain_callback_secret = modal.Secret.from_dict({})

# The public web app (fastapi_app) only. No from_dict fallback: a missing secret must fail
# the deploy, never serve the HTTP routes with an empty token (app/main.py fails closed too).
#   modal secret create stockvision-ml-service-token ML_SERVICE_SECRET=<token>
ML_SERVICE_TOKEN_SECRET = "stockvision-ml-service-token"
ml_service_token_secret = modal.Secret.from_name(
    ML_SERVICE_TOKEN_SECRET,
    required_keys=["ML_SERVICE_SECRET"],
)

runtime_env_secret = modal.Secret.from_dict({
    key: value
    for key, value in {
        "GCS_BUCKET_NAME": os.environ.get("GCS_BUCKET_NAME", "stockvision-models").strip(),
        "FINLAB_DAILY_HISTORY_BOOTSTRAP_REF": os.environ.get("FINLAB_DAILY_HISTORY_BOOTSTRAP_REF", "").strip(),
        "FINLAB_API_KEY": os.environ.get("FINLAB_API_KEY", "").strip(),
        "FINLAB_REFRESH_TOKEN": os.environ.get("FINLAB_REFRESH_TOKEN", "").strip(),
        "FINLAB_SESSION_ID": os.environ.get("FINLAB_SESSION_ID", "").strip(),
        # Chip PIT daily log (docs/chip-pit-contract.md): on for every deploy; deploy with =0 to turn it off.
        "CHIP_PIT_DAILY_RECORD": os.environ.get("CHIP_PIT_DAILY_RECORD", "1").strip(),
        # Breeze2 remote-code pin (40-hex Hub commit); unset keeps model execution off.
        "BREEZE2_REASON_MODEL_REVISION": os.environ.get("BREEZE2_REASON_MODEL_REVISION", "").strip(),
    }.items()
    if value
})

TRAINING_INPUT_CACHE_MOUNT = "/mnt/stockvision-training-input-cache"
training_input_cache_volume = modal.Volume.from_name(
    "stockvision-training-input-cache-v1",
    create_if_missing=True,
)
TRAINING_INPUT_CACHE_VOLUMES = {TRAINING_INPUT_CACHE_MOUNT: training_input_cache_volume}

# Modal application definition.
app = modal.App(
    name="stockvision-ml",
    image=image,
    secrets=[gcs_secret, cf_secret, finlab_secret, retrain_callback_secret, runtime_env_secret],
)

# Shared container environment setup.
def _setup_env():
    """Set up Modal container environment."""
    return setup_modal_container_env()


@app.function(cpu=1, memory=2048, timeout=300, max_containers=1, retries=0)
def maintain_production_hmm(payload: dict) -> dict:
    """The GCS operator policy, lease, and input receipt gate every HMM fit."""
    _setup_env()
    from app.hmm_maintenance import maintain_hmm
    return maintain_hmm(payload)


@app.function(cpu=1, memory=2048, timeout=300, max_containers=1, retries=0)
def maintain_shadow_hmm_v4(payload: dict) -> dict:
    """Bounded shadow HMM v4 maintenance (board#733 S4); writes `market_regime_shadow_v4/` only."""
    _setup_env()
    from app.hmm_shadow_maintenance import maintain_shadow_v4
    return maintain_shadow_v4(payload)


def _get_gcs_bucket_name() -> str | None:
    return get_gcs_bucket_name()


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


def _training_input_cache_location() -> dict[str, str]:
    return {
        "cloud_provider": str(os.environ.get("MODAL_CLOUD_PROVIDER") or "unknown"),
        "region": str(os.environ.get("MODAL_REGION") or "unknown"),
    }


def _training_input_cache_inputs(
    gcs_prefix: str,
    batch_count: int,
    *,
    sequence_gcs_prefix: str | None = None,
    sequence_batch_count: int | None = None,
) -> list[tuple[str, int]]:
    counts: dict[str, int] = {}
    for prefix, count in (
        (gcs_prefix, batch_count),
        (sequence_gcs_prefix, sequence_batch_count),
    ):
        normalized = str(prefix or "").strip().rstrip("/")
        if not normalized:
            continue
        counts[normalized] = max(counts.get(normalized, 0), max(0, int(count or 0)))
    return sorted(counts.items())


def _prewarm_training_input_cache(
    inputs: list[tuple[str, int]],
    *, reload_volume: bool,
    prune_volume: bool = False,
) -> dict:
    location = _training_input_cache_location()
    if str(os.environ.get("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "1")).strip() in {"0", "false", "False"}:
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {
            "status": "disabled",
            "schema_version": "modal-training-input-cache-v1",
            "cache_role": "performance_only",
            **location,
        }
    try:
        if reload_volume:
            training_input_cache_volume.reload()
        os.environ["STOCKVISION_GCS_BATCH_CACHE_DIR"] = TRAINING_INPUT_CACHE_MOUNT
        from google.cloud import storage
        from app.gcs_batch_io import (
            diff_gcs_batch_cache_stats,
            get_gcs_batch_cache_stats,
            prewarm_disk_cache_blobs,
            prune_gcs_batch_disk_cache,
        )

        bucket_name = _get_gcs_bucket_name()
        if not bucket_name:
            raise RuntimeError("GCS bucket not configured")
        bucket = storage.Client().bucket(bucket_name)
        keys = [
            f"{prefix}/prep/batch_{index}.npz"
            for prefix, count in inputs
            for index in range(count)
        ]
        before = get_gcs_batch_cache_stats()
        prewarmed = prewarm_disk_cache_blobs(bucket, [(key, None) for key in keys], max_workers=4)
        missing = list(prewarmed["missing_objects"])
        retention = prune_gcs_batch_disk_cache() if prune_volume else None
        training_input_cache_volume.commit()
        cache_stats = diff_gcs_batch_cache_stats(before, get_gcs_batch_cache_stats())
        return {
            "status": "partial" if missing else "ready",
            "schema_version": "modal-training-input-cache-v1",
            "identity_schema_version": "stockvision-gcs-generation-cache-v1",
            "source_authority": "gcs_generation",
            "cache_role": "performance_only",
            "production_effect": False,
            "inputs": [{"gcs_prefix": prefix, "batch_count": count} for prefix, count in inputs],
            "objects": int(prewarmed["objects"]),
            "bytes": int(prewarmed["bytes"]),
            "missing_objects": missing,
            "cache_stats": cache_stats,
            "retention": retention,
            **location,
        }
    except Exception as exc:
        # GCS remains the only source of truth. Cache failure may increase cost but
        # must not replace, mutate, or weaken immutable training input validation.
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {
            "status": "degraded",
            "schema_version": "modal-training-input-cache-v1",
            "cache_role": "performance_only",
            "source_authority": "gcs_direct",
            "production_effect": False,
            "error": str(exc)[:300],
            **location,
        }


def _prepare_training_input_cache_for_payload(payload: dict) -> dict:
    prefix = str(payload.get("prep_gcs_prefix") or payload.get("gcs_prefix") or "universal")
    count = int(payload.get("batch_count") or 5)
    return _prewarm_training_input_cache(
        _training_input_cache_inputs(prefix, count),
        reload_volume=True,
    )


def _open_training_input_cache() -> dict:
    """Route this container's GCS shard reads through the shared generation cache (performance only).

    No prewarm: the trainer's own reads fill it (download_existing_blobs, or download_verified_blob for
    checksum-bound shards). The receipt is for the log only: it never goes into a result, metadata or
    evidence, so no artifact or manifest checksum depends on a cache hit."""
    location = _training_input_cache_location()
    if str(os.environ.get("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "1")).strip() in {"0", "false", "False"}:
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {"status": "disabled", "cache_role": "performance_only", **location}
    try:
        training_input_cache_volume.reload()
        os.environ["STOCKVISION_GCS_BATCH_CACHE_DIR"] = TRAINING_INPUT_CACHE_MOUNT
        from app.gcs_batch_io import get_gcs_batch_cache_stats
        return {"status": "open", "cache_role": "performance_only", "stats_before": get_gcs_batch_cache_stats(),
                **location}
    except Exception as exc:
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {"status": "degraded", "cache_role": "performance_only", "source_authority": "gcs_direct",
                "error": str(exc)[:300], **location}


def _close_training_input_cache(receipt: dict, function_name: str) -> None:
    """Commit what this input added to the cache and log the hit/miss counts; never raises."""
    import json
    try:
        if receipt.get("status") == "open":
            from app.gcs_batch_io import diff_gcs_batch_cache_stats, get_gcs_batch_cache_stats
            receipt = {**{k: v for k, v in receipt.items() if k != "stats_before"},
                       "cache_stats": diff_gcs_batch_cache_stats(receipt["stats_before"], get_gcs_batch_cache_stats())}
            training_input_cache_volume.commit()
        print(f"[{function_name}] training_input_cache {json.dumps(receipt, sort_keys=True, default=str)}", flush=True)
    except Exception as exc:
        print(f"[{function_name}] training_input_cache commit failed: {str(exc)[:300]}", flush=True)


def _walk_forward_prewarm_targets(
    bucket: object,
    payload: dict,
) -> list[tuple[str, str | None]]:
    """Collect every `.npz` shard read by walk-forward child trainers (deduplicated, deterministic).

    Covers all three checksum manifests read by TimeXer (`canonical_adjusted_v6`, feature source
    `oof_forward_prep_v2`, and `sequence_long`) plus the batch prefixes read by tree/TabM/GNN/
    ALSTM/PatchTST/iTransformer/DLinear.
    """
    import json

    targets: dict[str, str | None] = {}

    def _add(path: str, sha: str | None = None) -> None:
        normalized = str(path or "").strip().lstrip("/")
        if not normalized.endswith(".npz"):
            return
        checksum = str(sha or "").strip().lower() or None
        if normalized in targets:
            existing = targets[normalized]
            if existing and checksum and existing != checksum:
                raise ValueError(f"prewarm_checksum_conflict:{normalized}")
            if not existing and checksum:
                targets[normalized] = checksum
        else:
            targets[normalized] = checksum

    def _load_json_if_exists(path: str) -> dict | None:
        blob = bucket.blob(path)
        if not blob.exists():
            return None
        return json.loads(blob.download_as_bytes().decode("utf-8").lstrip("\ufeff"))

    prep_prefix = str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/")
    batch_count = max(0, int(payload.get("batch_count") or 0))
    prep_manifest_path = str(
        payload.get("prep_manifest_path") or f"{prep_prefix}/prep/manifest.json"
    ).strip()

    prep_manifest = _load_json_if_exists(prep_manifest_path) or {}
    # 1. Canonical prep `.npz` shards (tree/TabM/GNN/ALSTM + TimeXer canonical loop)
    for path, sha in (prep_manifest.get("output_checksums") or {}).items():
        _add(path, sha)
    for idx in range(batch_count):
        _add(f"{prep_prefix}/prep/batch_{idx}.npz")

    # 2. TimeXer feature source `.npz` shards (e.g. `oof_forward_prep_v2`, ~65% of 12/06 OOF reads)
    for path, sha in (prep_manifest.get("source_checksums") or {}).items():
        _add(path, sha)
    source_prefix = str(prep_manifest.get("source_gcs_prefix") or "").strip().rstrip("/")
    if source_prefix:
        receipt = _load_json_if_exists(f"{source_prefix}/prep/immutable_receipt.json") or {}
        for path, sha in (receipt.get("output_checksums") or {}).items():
            _add(path, sha)

    # 3. Sequence `.npz` shards (PatchTST/iTransformer/DLinear + TimeXer sequence loop)
    seq_prefixes: list[str] = []
    for candidate in (
        payload.get("sequence_gcs_prefix"),
        prep_manifest.get("sequence_gcs_prefix"),
    ):
        norm = str(candidate or "").strip().rstrip("/")
        if norm and norm not in seq_prefixes:
            seq_prefixes.append(norm)
    sequence_batch_count = max(0, int(payload.get("sequence_batch_count") or 0))
    explicit_seq_manifest_path = str(payload.get("sequence_manifest_path") or "").strip()
    seen_seq_manifests: set[str] = set()
    for seq_prefix in seq_prefixes:
        seq_manifest_path = (
            explicit_seq_manifest_path
            if explicit_seq_manifest_path and seq_prefix == seq_prefixes[0]
            else f"{seq_prefix}/prep/sequence_manifest.json"
        )
        if seq_manifest_path not in seen_seq_manifests:
            seen_seq_manifests.add(seq_manifest_path)
            seq_manifest = _load_json_if_exists(seq_manifest_path) or {}
            for path, sha in (seq_manifest.get("output_checksums") or {}).items():
                _add(path, sha)
        for idx in range(sequence_batch_count):
            _add(f"{seq_prefix}/prep/batch_{idx}.npz")

    return sorted(targets.items())


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    region="us",
    cpu=2,
    memory=8192,
    timeout=1800,
    scaledown_window=60,
    max_containers=1,
    retries=0,
)
def prewarm_walk_forward_training_input_cache(payload: dict) -> dict:
    """Short-lived US-region prewarm for walk-forward OOF shared input cache (performance only).

    Streams every canonical, feature-source (`oof_forward_prep_v2`), and sequence `.npz` shard into
    `stockvision-training-input-cache-v1` (keyed by GCS generation, verified via `download_verified_blob`
    when checksum-bound) without retaining full-dataset bytes in memory.

    Prune policy (B1.5): intentionally does NOT call `prune_gcs_batch_disk_cache()` here so a single
    walk-forward cohort (~3.26 GiB) can never evict its own freshly-written shards; retention pruning
    continues to run only in `retrain_orchestrator` (`prune_volume=True`) with the default 4 GiB cap.
    """
    _setup_env()
    import time

    started = time.monotonic()
    location = _training_input_cache_location()
    if str(os.environ.get("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "1")).strip() in {
        "0",
        "false",
        "False",
    }:
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {
            "status": "disabled",
            "schema_version": "modal-training-input-cache-v1",
            "cache_role": "performance_only",
            "production_effect": False,
            "prune_policy": "skip_on_walk_forward_prewarm",
            "pruned": False,
            "retention": None,
            "elapsed_s": round(time.monotonic() - started, 3),
            "bytes": 0,
            "disk_hits": 0,
            "misses": 0,
            **location,
        }
    try:
        training_input_cache_volume.reload()
        os.environ["STOCKVISION_GCS_BATCH_CACHE_DIR"] = TRAINING_INPUT_CACHE_MOUNT
        from google.cloud import storage
        from app.gcs_batch_io import (
            diff_gcs_batch_cache_stats,
            get_gcs_batch_cache_stats,
            prewarm_disk_cache_blobs,
        )

        bucket_name = _get_gcs_bucket_name()
        if not bucket_name:
            raise RuntimeError("GCS bucket not configured")
        bucket = storage.Client().bucket(bucket_name)
        targets = _walk_forward_prewarm_targets(bucket, payload)
        before = get_gcs_batch_cache_stats()
        summary = prewarm_disk_cache_blobs(bucket, targets, max_workers=4)
        # B1.5: do not prune inside walk-forward prewarm (prevents evicting same-cohort shards).
        training_input_cache_volume.commit()
        cache_stats = diff_gcs_batch_cache_stats(before, get_gcs_batch_cache_stats())
        missing = list(summary["missing_objects"])
        return {
            "status": "partial" if missing else "ready",
            "schema_version": "modal-training-input-cache-v1",
            "identity_schema_version": "stockvision-gcs-generation-cache-v1",
            "source_authority": "gcs_generation",
            "cache_role": "performance_only",
            "production_effect": False,
            "prune_policy": "skip_on_walk_forward_prewarm",
            "pruned": False,
            "retention": None,
            "elapsed_s": round(time.monotonic() - started, 3),
            "objects": int(summary["objects"]),
            "bytes": int(summary["bytes"]),
            "disk_hits": int(cache_stats.get("disk_hits", 0)),
            "misses": int(cache_stats.get("misses", 0)),
            "missing_objects": missing,
            "cache_stats": cache_stats,
            "target_counts": {
                "total": len(targets),
                "checksum_verified": sum(1 for _, sha in targets if sha),
            },
            **location,
        }
    except Exception as exc:
        os.environ.pop("STOCKVISION_GCS_BATCH_CACHE_DIR", None)
        return {
            "status": "degraded",
            "schema_version": "modal-training-input-cache-v1",
            "cache_role": "performance_only",
            "source_authority": "gcs_direct",
            "production_effect": False,
            "prune_policy": "skip_on_walk_forward_prewarm",
            "pruned": False,
            "retention": None,
            "elapsed_s": round(time.monotonic() - started, 3),
            "bytes": 0,
            "disk_hits": 0,
            "misses": 0,
            "error": str(exc)[:300],
            **location,
        }


def _load_sequence_records_from_gcs(gcs_prefix: str, batch_count: int) -> list[dict]:
    """Load v2 sequence records for universal sequence-model lifecycle training."""
    import io
    import numpy as np
    from google.cloud import storage
    from app.gcs_batch_io import download_existing_blobs

    bucket_name = _get_gcs_bucket_name()
    if not bucket_name:
        raise RuntimeError("GCS bucket not configured")

    bucket = storage.Client().bucket(bucket_name)
    all_records: list[dict] = []
    keys = [f"{gcs_prefix}/prep/batch_{i}.npz" for i in range(batch_count)]
    for key, raw in download_existing_blobs(bucket, keys, max_workers=4):
        if raw is None:
            continue
        buf = io.BytesIO(raw)
        data = np.load(buf, allow_pickle=True)
        if "sequence_records" in data.files:
            batch_records = data["sequence_records"].tolist()
            for row in batch_records:
                if isinstance(row, dict) and row.get("close") and row.get("dates"):
                    all_records.append(row)
            continue
        if "series_close" in data.files:
            batch_series = data["series_close"].tolist()
            for idx, row in enumerate(batch_series):
                if not row:
                    continue
                all_records.append({
                    "symbol": f"legacy_{key.split('/')[-1]}_{idx}",
                    "market_type": "unknown",
                    "close": [float(v) for v in row],
                    "dates": [],
                })
    return all_records


def _load_oos_rank_payload_from_gcs(path: str) -> dict:
    """Load one split-job OOS rank artifact for final stacker training."""
    import io
    import numpy as np
    from google.cloud import storage

    bucket_name = _get_gcs_bucket_name()
    if not bucket_name:
        raise RuntimeError("GCS bucket not configured")

    bucket = storage.Client().bucket(bucket_name)
    blob = bucket.blob(path)
    if not blob.exists():
        raise FileNotFoundError(f"OOS artifact not found: {path}")

    from app.oof_npz_safe import load_oof_npz

    buf = io.BytesIO()
    blob.download_to_file(buf)
    data = load_oof_npz(buf.getvalue(), legacy=False)
    model_names = [str(name) for name in data["model_names"].tolist()]
    pred_matrix = np.asarray(data["pred_matrix"], dtype=float)
    predictions = {
        name: pred_matrix[idx]
        for idx, name in enumerate(model_names)
    }
    return {
        "group": str(data["group"].tolist()),
        "version": str(data["version"].tolist()),
        "predictions": predictions,
        "y_test": np.asarray(data["y_test"], dtype=float),
        "dates_test": np.asarray(data["dates_test"]) if "dates_test" in data else np.asarray([], dtype="<U1"),
        "feature_names": (
            np.asarray(data["feature_names"], dtype=str)
            if "feature_names" in data
            else np.asarray([], dtype="<U1")
        ),
        "path": path,
    }


def _truthy(value) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "on", "enabled"}


def _tree_model_split_enabled(payload: dict) -> bool:
    return _truthy(payload.get("tree_model_split")) or _truthy(os.environ.get("UNIVERSAL_TREE_MODEL_SPLIT"))


def _apply_release_tree_policy(base_train_payload: dict, release_models) -> None:
    """Release full_fit promotes on the cohort's immutable outer OOF evidence, which the
    controller registry substitutes for any in-run CPCV. Nested CPCV was 15 extra fits per
    tree model (ExtraTrees alone overran 5400 s on 2026-11-09) that nothing downstream reads."""
    from app.training_policy import TREE_MODEL_NAMES
    release_tree_models = [m for m in TREE_MODEL_NAMES if m in release_models]
    if release_tree_models != list(TREE_MODEL_NAMES):
        base_train_payload["tree_models"] = release_tree_models
    base_train_payload["enable_model_cpcv"] = False


def _tree_group_function(payload: dict, release_profile_schema: str | None):
    """R33 full-fit tree children (holdout fit + full-history refit, ~6-16 min each at 1280
    sessions) outlive the 1800 s split parent; train_tree_models fans them out under 5400 s."""
    from app.formal_feature_contract import R33_PROFILE
    if release_profile_schema == R33_PROFILE or not _tree_model_split_enabled(payload):
        return train_tree_models
    return train_tree_models_split_parent


def _save_oos_rank_payload_to_gcs(path: str, payload: dict) -> dict:
    """Persist a combined OOS rank payload with the same npz contract."""
    import io
    import numpy as np
    from google.cloud import storage

    bucket_name = _get_gcs_bucket_name()
    if not bucket_name:
        raise RuntimeError("GCS bucket not configured")

    model_names = list(payload.get("model_order") or payload.get("predictions", {}).keys())
    pred_matrix = np.vstack([
        np.clip(np.asarray(payload["predictions"][name], dtype=float).reshape(-1), 0.0, 1.0)
        for name in model_names
    ])
    from app.oof_npz_safe import as_unicode_array

    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        group=np.asarray(str(payload["group"]), dtype=str),
        version=np.asarray(str(payload["version"]), dtype=str),
        model_names=as_unicode_array(model_names),
        pred_matrix=pred_matrix,
        y_test=np.asarray(payload["y_test"], dtype=float).reshape(-1),
        dates_test=as_unicode_array(payload.get("dates_test", [])),
        feature_names=as_unicode_array(payload.get("feature_names", [])),
    )
    buf.seek(0)
    storage.Client().bucket(bucket_name).blob(path).upload_from_file(
        buf,
        content_type="application/octet-stream",
    )
    return {
        "path": path,
        "group": str(payload["group"]),
        "version": str(payload["version"]),
        "models": model_names,
        "samples": int(len(payload["y_test"])),
    }


def _combine_tree_child_oos_artifacts(child_results: dict[str, dict], payload: dict) -> tuple[dict | None, str | None]:
    from app.training_finalizer import build_oos_artifact_path, combine_oos_rank_payloads

    try:
        artifact_paths = []
        for partial in (child_results or {}).values():
            if not isinstance(partial, dict):
                continue
            artifact = partial.get("oos_artifact")
            if isinstance(artifact, dict) and artifact.get("path"):
                artifact_paths.append(artifact["path"])
        if not artifact_paths:
            return None, "missing_tree_child_oos_artifacts"
        payloads = [_load_oos_rank_payload_from_gcs(path) for path in artifact_paths]
        version = (
            payload.get("output_model_version")
            or next((p.get("candidate_version") for p in (child_results or {}).values() if p.get("candidate_version")), None)
        )
        if not version:
            return None, "missing_tree_candidate_version"
        gcs_prefix = payload.get("gcs_prefix") or "universal"
        combined = combine_oos_rank_payloads(payloads, group="tree", version=str(version))
        path = build_oos_artifact_path(gcs_prefix, str(version), "tree")
        return _save_oos_rank_payload_to_gcs(path, combined), None
    except Exception as exc:
        return None, str(exc)


def _release_train_groups(verified_release_contract: dict, *, artifact_lifecycle_only: bool) -> list:
    """The verified contract's train groups. A roster S without tree/sequence groups (e.g. TabM+GNN)
    must run artifact-lifecycle only: an empty train_model_groups would fall back to the default
    groups and train models the contract does not name."""
    groups = list(verified_release_contract["train_groups"])
    if not groups and not artifact_lifecycle_only:
        raise RuntimeError("release_training_contract_lifecycle_only_required")
    return groups


# Modal functions called by Cloud Run Controller through `.map()` / `.remote()`.

# Flow B retrain orchestrator: Cloud Run dispatches the Modal chain for prep,
# feature selection, training, and SHAP audit.

@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=8192,
    timeout=18000,              # 300 min: selection, train, SHAP, and regime-history buffer
    scaledown_window=60,
    max_containers=1,
)
def retrain_orchestrator(payload: dict) -> dict:
    """Flow B: prep, optional feature selection, train, then SHAP audit.

    Cloud Run dispatches one Modal orchestration chain.
    Cloud Run does not wait for training completion; followup callback closes the loop.

    payload:
        batch_count: int - number of prep batches.

        selection_params: dict - max_rounds, alpha, required_power, icir_weight.
    """
    _setup_env()
    import time
    t0 = time.time()

    batch_count = payload.get("batch_count", 5)

    followup_webhook_url = payload.get("followup_webhook_url")
    gcs_prefix = payload.get("gcs_prefix", "universal")
    data_slice = payload.get("data_slice") if isinstance(payload.get("data_slice"), dict) else {}
    sequence_gcs_prefix = (
        payload.get("sequence_gcs_prefix")
        or data_slice.get("sequence_gcs_prefix")
        or gcs_prefix
    )
    sequence_batch_count = int(
        payload.get("sequence_batch_count")
        or data_slice.get("sequence_batch_count")
        or payload.get("batch_count")
        or 5
    )
    window_id = payload.get("window_id")
    run_id = payload.get("run_id")
    lock_key = payload.get("lock_key")
    run_date = payload.get("run_date")
    artifact_lifecycle_only = bool(payload.get("artifact_lifecycle_only"))
    from app.training_policy import (

        PREDICT_ONLY_MODEL_NOTES,
        UniversalTrainingPolicy,

        build_group_train_payload,
        dedupe_train_groups_for_artifact_lifecycle,
        models_for_training_group,
        training_group_feature_policy,
    )
    training_policy = UniversalTrainingPolicy.from_env()
    label_horizon_days = int(payload.get("label_horizon_days") or 5)

    # P0-3: Defensive GCS batch count validation.
    # Cloud Run may pass stale/wrong batch_count (e.g. "1" when actual prep wrote 5).
    # Check actual .npz files in GCS and use the larger value.
    try:
        from google.cloud import storage as _gcs_chk
        _bucket_name = _get_gcs_bucket_name()
        if not _bucket_name:
            raise RuntimeError("GCS bucket not configured")
        _bucket_chk = _gcs_chk.Client().bucket(_bucket_name)
        actual_batch_count = sum(
            1 for i in range(20)  # cap at 20 to avoid excessive API calls
            if _bucket_chk.blob(f"{gcs_prefix}/prep/batch_{i}.npz").exists()
        )
        if actual_batch_count > 0 and actual_batch_count != batch_count:
            print(
                f"[Orchestrator] P0-3 batch_count mismatch: "
                f"payload={batch_count} vs GCS={actual_batch_count} -> using max"
            )
            batch_count = max(batch_count, actual_batch_count)
        else:
            print(f"[Orchestrator] GCS batch count verified: {actual_batch_count} batches")
    except Exception as _e:
        print(f"[Orchestrator] GCS batch count check failed (using payload value {batch_count}): {_e}")

    if (
        not payload.get("sequence_batch_count")
        and not data_slice.get("sequence_batch_count")
        and str(sequence_gcs_prefix).strip().rstrip("/") == str(gcs_prefix).strip().rstrip("/")
    ):
        sequence_batch_count = int(batch_count)

    result = {
        "stages": {
            "dataset_snapshot": payload.get("dataset_snapshot"),
        }
    }
    result["stages"]["training_input_cache"] = _prewarm_training_input_cache(
        _training_input_cache_inputs(
            gcs_prefix, batch_count,
            sequence_gcs_prefix=sequence_gcs_prefix, sequence_batch_count=sequence_batch_count,
        ),
        reload_volume=True,
        prune_volume=True,
    )
    partial_results: dict[str, dict] = {}
    release_training_contract = payload.get("release_training_contract")
    is_release_train = str(payload.get("candidate_type") or "").strip() == "oof_full_fit_release"
    if is_release_train and label_horizon_days != 5:
        raise RuntimeError("release_label_horizon_must_equal_target_semantic")
    artifact_lifecycle_targets = [
        str(target)
        for target in (payload.get("artifact_lifecycle_targets") or [])
        if str(target or "").strip()
    ]
    if is_release_train:
        from services.active8_release_training_contract import (
            RELEASE_ARTIFACT_LIFECYCLE_TARGETS,
            RELEASE_TRAIN_GROUPS,
            release_model_payload_from_contract,
            validate_release_training_contract,
        )

        verified_release_contract = validate_release_training_contract(release_training_contract)
        if str(verified_release_contract.get("run_date") or "") != str(run_date or ""):
            raise RuntimeError("release_training_contract_run_date_mismatch")
        payload["train_model_groups"] = _release_train_groups(
            verified_release_contract, artifact_lifecycle_only=artifact_lifecycle_only)
        artifact_lifecycle_targets = list(verified_release_contract["artifact_lifecycle_targets"])
        payload["artifact_lifecycle_targets"] = artifact_lifecycle_targets
        result["stages"]["release_training_contract"] = {
            "status": "verified",
            "checksum": verified_release_contract["contract_checksum"],
            "models": verified_release_contract["models"],
            "configuration_selection": verified_release_contract["configuration_selection"],
            "validation": verified_release_contract["validation"],
            **({"deployment_epochs": verified_release_contract["deployment_epochs"]}
               if "deployment_epochs" in verified_release_contract else {}),
        }
    def _release_model_payload(model_name):
        return release_model_payload_from_contract(verified_release_contract, model_name)

    artifact_lifecycle_contracts = payload.get("artifact_lifecycle_contracts") or {}
    if artifact_lifecycle_targets:
        result["stages"]["artifact_lifecycle"] = {
            "status": "planned",
            "targets": artifact_lifecycle_targets,
            "contracts": artifact_lifecycle_contracts,
            "note": (
                "Formal artifact targets are tracked separately from train_model_groups; "
                "the retrain orchestrator runs artifact-specific trainers instead of routing them into tree retrain."
            ),
        }

    # The release train consumes the checksum-bound feature pool prepared by the OOF owner.
    result["stages"]['feature_pool'] = {
        "status": "bound",
        "owner": "immutable_oof_feature_pool",
        "selection_performed_inside_release_train": False,
    }

    # Stage 2: Train production groups; retired FT endpoints remain fail-closed.
    from app.training_finalizer import (
        build_suppressed_legacy_challenger_registrations,
        build_retrain_followup_payload,
        reduce_training_group_results,
        summarize_training_stage_status,
    )

    raw_requested_train_groups = training_policy.requested_groups(payload)
    requested_train_groups, suppressed_train_groups = dedupe_train_groups_for_artifact_lifecycle(
        raw_requested_train_groups,
        artifact_lifecycle_targets,
        allow_duplicate=bool(payload.get("allow_duplicate_artifact_lifecycle_train_groups")),
    )
    if suppressed_train_groups:
        print(f"[Orchestrator] Suppressed duplicate train groups: {suppressed_train_groups}")
    print(f"[Orchestrator] Training from {batch_count} GCS batches (groups={requested_train_groups})...")
    sequence_records = list(payload.get("sequence_records") or [])
    sequence_required = (
        any(g in requested_train_groups for g in ("dlinear", "patchtst"))
        or "PatchTST" in set(artifact_lifecycle_targets)
        or "iTransformer" in set(artifact_lifecycle_targets)
    )
    if not sequence_records and sequence_required:
        try:
            sequence_records = _load_sequence_records_from_gcs(sequence_gcs_prefix, sequence_batch_count)
            print(
                f"[Orchestrator] Loaded {len(sequence_records)} sequence records from "
                f"GCS prefix={sequence_gcs_prefix} batches={sequence_batch_count}"
            )
        except Exception as e:
            print(f"[Orchestrator] sequence records load failed: {e}")
            sequence_records = []
    sequence_report = {
        "input_series": len(sequence_records),
        "valid_series": sum(
            1
            for row in sequence_records
            if isinstance(row, dict)
            and len(row.get("close") or []) >= training_policy.sequence_min_length(payload)
            and len(row.get("dates") or []) == len(row.get("close") or [])
        ),
        "min_len": training_policy.sequence_min_length(payload),
        "contract": "sequence_records_v3",
        "source_gcs_prefix": sequence_gcs_prefix,
        "batch_count": sequence_batch_count,
    }
    if any(g in requested_train_groups for g in ("dlinear", "patchtst")):
        print(f"[Orchestrator] sequence series validation: {sequence_report}")
    from app.training_call_journal import release_journal
    journal = release_journal(payload, scope="orchestrator", bucket_name=_get_gcs_bucket_name())
    candidate_version = payload.get("candidate_version") or datetime.now(timezone.utc).strftime("v%Y%m%d%H%M%S")
    if journal is not None:
        candidate_version = journal.pin_version(payload, candidate_version)

    def _lifecycle_spawn(model_name, function, train_payload):
        # Early dispatch only: LifecycleDispatch never spawns without a journal.
        return journal.spawn("lifecycle/" + model_name, function.spawn, train_payload)

    def _lifecycle_call(model_name, function, train_payload):
        if journal is not None:
            return journal.call("lifecycle/" + model_name, function.spawn, train_payload)
        return function.remote(train_payload)
    base_train_payload = training_policy.to_base_train_payload(
        {
            **payload,
            "batch_count": batch_count,
            "label_horizon_days": label_horizon_days,
        },
        candidate_version=candidate_version,
    )
    if is_release_train:
        base_train_payload.update(_release_model_payload("LightGBM"))
        base_train_payload["run_id"] = run_id
        _apply_release_tree_policy(base_train_payload, verified_release_contract["models"])

    def _train_group_seq_len(group: str) -> int:
        key = f"{group}_seq_len"
        if payload.get(key):
            return int(payload[key])
        if payload.get("sequence_seq_len"):
            return int(payload["sequence_seq_len"])
        if group == "itransformer":
            return 1024
        return 512

    train_group_specs = {
        "tree": {
            "spawn": lambda p: _tree_group_function(
                p, verified_release_contract["model_profile_schema_version"] if is_release_train else None,
            ).spawn(p),
            "payload": lambda: build_group_train_payload(base_train_payload, "tree"),
            "mergeable": training_group_feature_policy("tree").mergeable_oos,
            "models": base_train_payload.get("tree_models") or models_for_training_group("tree"),
            "note": training_group_feature_policy("tree").note,
        },
        "timexer": {
            "spawn": lambda p: train_timexer_universal.spawn(p),
            "payload": lambda: {**payload, **_release_model_payload("TimeXer"),
                "run_date":run_date, "version":candidate_version},
            "mergeable":False, "models":["TimeXer"],
            "note":"Official TimeXer using immutable PIT feature and adjusted-price histories.",
        },
        "dlinear": {
            "spawn": lambda p: train_dlinear_universal.spawn(p),
            "payload": lambda: {
                **(_release_model_payload("DLinear") if is_release_train else {}),
                "candidate_type": payload.get("candidate_type"),
                "release_training_contract": release_training_contract,
                "dataset_snapshot": payload.get("dataset_snapshot"),
                "run_date": run_date,
                "signal_date_max": payload.get("signal_date_max"),
                "label_known_at_max": payload.get("label_known_at_max"),
                **({"pit_certification": payload["pit_certification"]} if payload.get("pit_certification") is not None else {}),
                **({"pit_contract_version": payload["pit_contract_version"]} if payload.get("pit_contract_version") is not None else {}),
                "sequence_records": sequence_records,
                "device": payload.get("sequence_device") or "cuda",
                "version": candidate_version,
                "sequence_gcs_prefix": sequence_gcs_prefix,
                "sequence_batch_count": sequence_batch_count,
                "seq_len": _train_group_seq_len("dlinear"),
            },
            "mergeable": training_group_feature_policy("dlinear").mergeable_oos,
            "models": models_for_training_group("dlinear"),
            "note": training_group_feature_policy("dlinear").note,
        },
        "patchtst": {
            "spawn": lambda p: train_patchtst_universal.spawn(p),
            "payload": lambda: {
                **(_release_model_payload("PatchTST") if is_release_train else {}),
                "candidate_type": payload.get("candidate_type"),
                "release_training_contract": release_training_contract,
                "dataset_snapshot": payload.get("dataset_snapshot"),
                "run_date": run_date,
                "signal_date_max": payload.get("signal_date_max"),
                "label_known_at_max": payload.get("label_known_at_max"),
                **({"pit_certification": payload["pit_certification"]} if payload.get("pit_certification") is not None else {}),
                **({"pit_contract_version": payload["pit_contract_version"]} if payload.get("pit_contract_version") is not None else {}),
                "sequence_records": sequence_records,
                "device": payload.get("sequence_device") or "cuda",
                "version": candidate_version,
                "sequence_gcs_prefix": sequence_gcs_prefix,
                "sequence_batch_count": sequence_batch_count,
                "seq_len": _train_group_seq_len("patchtst"),
            },
            "mergeable": training_group_feature_policy("patchtst").mergeable_oos,
            "models": models_for_training_group("patchtst"),
            "note": training_group_feature_policy("patchtst").note,
        },
    }
    predict_only_models = dict(PREDICT_ONLY_MODEL_NOTES)

    def _base_artifact_payload(model_name: str) -> dict:
        return {
            **(_release_model_payload(model_name) if is_release_train else {}),
            "gcs_prefix": gcs_prefix,
            "batch_count": batch_count,
            "output_model_version": candidate_version,
            "run_date": run_date,
            "candidate_type": payload.get("candidate_type"),
            "release_training_contract": release_training_contract,
            "dataset_snapshot": payload.get("dataset_snapshot"),
            "as_of_date": payload.get("as_of_date"),
            "signal_date_max": payload.get("signal_date_max"),
            "label_known_at_max": payload.get("label_known_at_max"),
            **({"pit_certification": payload["pit_certification"]} if payload.get("pit_certification") is not None else {}),
            **({"pit_contract_version": payload["pit_contract_version"]} if payload.get("pit_contract_version") is not None else {}),
            "max_prep_stale_days": payload.get("max_prep_stale_days"),
            "label_horizon_days": label_horizon_days,
        }
    def _sequence_seq_len_for_target(model_name: str) -> int:
        key = f"{model_name.lower()}_seq_len"
        if payload.get(key):
            return int(payload[key])
        if payload.get("sequence_seq_len"):
            return int(payload["sequence_seq_len"])
        from app.neuralforecast_sequence_runtime import default_seq_len_for_model
        return default_seq_len_for_model(model_name)

    # Only these start alongside the train groups, and only when the lifecycle is
    # journal-backed (Wei, 2026-11-18). The sequence targets, and every target of a run
    # without a journal, keep the serial call at their place in the lifecycle loop.
    LIFECYCLE_EARLY_SPAWN = ("GNN", "TabM")

    def _lifecycle_spec(target: str):
        """Child-backed lifecycle targets: (model, function, payload). Others run in-process."""
        if target == "GNN":
            return target, train_gnn_graphsage_universal, _base_artifact_payload(target)
        if target == "TabM":
            return target, train_tabm_universal, _base_artifact_payload(target)
        if target == "ALSTM":
            return target, train_alstm_universal, _base_artifact_payload(target)
        if target == "ModernNCA":
            return target, train_modernnca_universal, _base_artifact_payload(target)
        if target == "MASTER":
            return target, train_master_universal, _base_artifact_payload(target)
        if target in ("PatchTST", "iTransformer"):
            if not sequence_records:
                raise RuntimeError("missing_sequence_records_artifact")
            function = train_patchtst_universal if target == "PatchTST" else train_itransformer_universal
            return target, function, {
                **_base_artifact_payload(target),
                "sequence_records": sequence_records,
                "seq_len": _sequence_seq_len_for_target(target),
                "device": payload.get("sequence_device") or "cuda",
                "sequence_gcs_prefix": sequence_gcs_prefix,
                "sequence_batch_count": sequence_batch_count,
            }
        return None

    from app.lifecycle_dispatch import LifecycleDispatch
    lifecycle_dispatch = LifecycleDispatch(_lifecycle_spawn, journal_backed=journal is not None)
    try:
        # Spawn requested training groups in parallel
        handles: dict[str, object] = {}
        coverage: dict[str, dict] = {}
        aux_train = {}
        for group in requested_train_groups:
            spec = train_group_specs.get(group)
            if spec is None:
                coverage[group] = {"status": "unknown_group"}
                print(f"[Orchestrator] Unknown train group skipped: {group}")
                continue
            group_payload = spec["payload"]()
            if group in {"dlinear", "patchtst"} and not group_payload.get("sequence_records"):
                coverage[group] = {
                    "status": "skipped",
                    "models": spec["models"],
                    "reason": "missing_sequence_records_artifact",
                    "sequence_report": sequence_report,
                    "note": spec["note"],
                }
                print(f"[Orchestrator] {group} skipped: missing sequence records artifact")
                continue
            handles[group] = (journal.spawn("group/" + group, spec["spawn"], group_payload)
                              if journal is not None else spec["spawn"](group_payload))
            coverage[group] = {
                "status": "running",
                "models": spec["models"],
                "mergeable": spec["mergeable"],
                "note": spec["note"],
            }
            print(f"[Orchestrator] Spawned group={group} models={spec['models']}")

        # N13: the roster's servable market-conditioner challengers full-fit like a family, on their
        # own functions (never the tree group's single container); collected after the groups.
        market_challenger_handles: dict[str, object] = {}
        market_challenger_results: dict[str, dict] = {}
        release_challengers = []
        if is_release_train:
            from app import market_conditioner_release as market_release
            release_challengers = market_release.release_challengers(verified_release_contract["models"])
        if release_challengers:
            try:
                from google.cloud import storage as _gcs
                from app.training_policy import build_group_train_payload as _group_payload
                release_prep = market_release.release_prep_manifest(
                    _gcs.Client().bucket(_get_gcs_bucket_name()), payload.get("dataset_snapshot"))
                market_blocks = build_market_conditioner_block.remote({"prep_manifest": release_prep})
                market_children = market_release.release_children(
                    release_challengers, blocks=market_blocks,
                    tree_payload=_group_payload(base_train_payload, "tree"),
                    artifact_payload=_base_artifact_payload, model_payload=_release_model_payload)
            except Exception as exc:  # noqa: BLE001 - each challenger then has no receipt; completion fails closed.
                market_children = {alias: {"error": f"{type(exc).__name__}:{str(exc)[:300]}"}
                                   for alias in release_challengers}
            market_functions = {
                market_release.TREE_RELEASE_FUNCTION: train_tree_market_challenger_release,
                market_release.TABM_RELEASE_FUNCTION: train_tabm_market_challenger_release,
            }
            for alias, child in market_children.items():
                if child.get("error"):
                    market_challenger_results[alias] = {"model": alias, "error": child["error"]}
                    continue
                function = market_functions[child["function"]]
                market_challenger_handles[alias] = (
                    journal.spawn("challenger/" + alias, function.spawn, child["payload"])
                    if journal is not None else function.spawn(child["payload"]))
            coverage["market_challenger"] = {"status": "running", "models": release_challengers,
                                             "mergeable": False, "note": "N13 servable market-conditioner challengers"}
            print(f"[Orchestrator] Spawned market challengers={sorted(market_challenger_handles)} "
                  f"blocked={sorted(market_challenger_results)}")
        # Wei 12/06: the roster's data-variant challengers (app.variant_challengers) full-fit on their own function,
        # on the release tree payload narrowed to the base family; collected with the market challengers below.
        release_variants = []
        if is_release_train:
            from app import variant_challengers as variant_release
            release_variants = variant_release.release_variants(verified_release_contract["models"])
        if release_variants:
            try:
                from app.training_policy import build_group_train_payload as _group_payload
                variant_children = variant_release.release_children(
                    release_variants, tree_payload=_group_payload(base_train_payload, "tree"),
                    model_payload=_release_model_payload)
            except Exception as exc:  # noqa: BLE001 - each variant then has no receipt; completion fails closed.
                variant_children = {alias: {"error": f"{type(exc).__name__}:{str(exc)[:300]}"} for alias in release_variants}
            variant_functions = {
                variant_release.RELEASE_FUNCTION: train_tree_variant_challenger_release,
                variant_release.MODERNNCA_FUNCTION: train_modernnca_universal,
                variant_release.MASTER_FUNCTION: train_master_universal,
            }
            for alias, child in variant_children.items():
                if child.get("error"):
                    market_challenger_results[alias] = {"model": alias, "error": child["error"]}
                    continue
                fn_obj = variant_functions[child["function"]]
                market_challenger_handles[alias] = (
                    journal.spawn("challenger/" + alias, fn_obj.spawn, child["payload"])
                    if journal is not None else fn_obj.spawn(child["payload"]))
            release_challengers = [*release_challengers, *release_variants]
            coverage["market_challenger"] = {"status": "running", "models": release_challengers, "mergeable": False,
                                             "note": "N13 servable market-conditioner challengers and data variants"}
            print(f"[Orchestrator] Spawned variant challengers={sorted(set(release_variants) & set(market_challenger_handles))}")

        # GNN/TabM are independent of the train groups' results; with a journal, start them
        # now and still collect them below, in target order, after the groups.
        lifecycle_dispatch.dispatch(
            artifact_lifecycle_targets,
            lambda target: _lifecycle_spec(target) if target in LIFECYCLE_EARLY_SPAWN else None,
        )

        tree_result = {}
        aux_train = {}
        if handles.get("tree") is not None:
            tree_result = handles["tree"].get()
            partial_results["tree"] = tree_result
            coverage["tree"] = {
                **coverage.get("tree", {}),
                "status": "error" if tree_result.get("error") else "ok",
                "elapsed_s": tree_result.get("elapsed_s"),
                "error": tree_result.get("error"),
                "gcs_io": tree_result.get("gcs_io"),
                "child_errors": tree_result.get("child_errors") or [],
            }
        for group in ("dlinear", "timexer", "patchtst"):
            if handles.get(group) is not None:
                aux_train[group] = handles[group].get()
                partial_results[group] = aux_train[group]
                coverage[group] = {
                    **coverage.get(group, {}),
                    "status": "error" if aux_train[group].get("error") else "ok",
                    "elapsed_s": aux_train[group].get("elapsed_s"),
                    "error": aux_train[group].get("error"),
                }
                if aux_train[group].get("error"):
                    print(f"[Orchestrator] Partial train error ({group}): {aux_train[group]['error']}")

        # Merge results + IC tracking from spawned groups. Kept side-effect free
        # so a detached finalizer can reuse the same contract later.
        reduced_train = reduce_training_group_results(tree_result, aux_train)
        merged_results = reduced_train["merged_results"]
        merged_ic = reduced_train["merged_ic"]
        circuit_breaker = reduced_train["circuit_breaker"]
        total_samples = reduced_train["total_samples"]
        for partial_error in reduced_train["partial_errors"]:
            print(
                f"[Orchestrator] Partial train error ({partial_error.get('group')}): "
                f"{partial_error.get('error')}"
        )

        challenger_registrations = {}
        suppressed_legacy_challenger_registrations = build_suppressed_legacy_challenger_registrations(
            register_challengers=payload.get("register_challengers") is True,
            candidate_models=reduced_train["candidate_models"],
            existing_registrations=tree_result.get("challenger_registrations") or {},
            candidate_version=candidate_version,
        )

        artifact_registrations = dict(tree_result.get("artifact_registrations") or {})
        for alias, handle in market_challenger_handles.items():
            try:
                collect = variant_release.release_result if alias in release_variants else market_release.release_result
                market_challenger_results[alias] = collect(alias, handle.get())
            except Exception as exc:  # noqa: BLE001 - this challenger only.
                market_challenger_results[alias] = {"model": alias, "error": f"{type(exc).__name__}:{str(exc)[:300]}"}
        if release_challengers:
            market_errors = {alias: outcome["error"] for alias, outcome in market_challenger_results.items()
                             if outcome.get("error")}
            coverage["market_challenger"] = {
                **coverage.get("market_challenger", {}),
                "status": "error" if market_errors else "ok",
                "errors": market_errors,
            }
            for alias in release_challengers:
                registration = (market_challenger_results.get(alias) or {}).get("registration")
                if registration:
                    artifact_registrations[alias] = registration
        for model_name, group_name in (("DLinear", "dlinear"), ("TimeXer", "timexer"), ("PatchTST", "patchtst")):
            aux_result = aux_train.get(group_name) or {}
            aux_saved = aux_result.get("saved") or {}
            aux_metadata = aux_saved.get("metadata") or aux_result.get("metadata") or {}
            if aux_saved and aux_metadata:
                artifact_registrations[model_name] = {
                    "status": "registered",
                    "version": aux_result.get("version") or candidate_version,
                    "gcs_path": aux_saved.get("weights_path") or aux_metadata.get("artifact_path"),
                    "metadata_path": aux_saved.get("metadata_path") or aux_metadata.get("metadata_path"),
                    "checksum": aux_saved.get("checksum") or aux_metadata.get("checksum"),
                    "feature_policy_version": aux_metadata.get("feature_policy_schema_version"),
                    "feature_policy": aux_metadata.get("feature_policy"),
                    "model_cpcv": aux_metadata.get("model_cpcv"),
                    "oos_ic": (aux_result.get("ic_tracking", {}).get(model_name) or {}).get("oos_ic"),
                    "metadata": aux_metadata,
                }

        result["stages"]["train"] = {
            "status": summarize_training_stage_status(coverage),
            "requested_groups": requested_train_groups,
            "raw_requested_groups": raw_requested_train_groups,
            "suppressed_train_groups": suppressed_train_groups,
            "candidate_version": candidate_version,
            "group_coverage": coverage,
            "predict_only_models": predict_only_models,
            "sequence_report": sequence_report,
            "total_samples": total_samples,
            "ic_tracking": merged_ic,
            "circuit_breaker": circuit_breaker,
            "challenger_registrations": {
                **(tree_result.get("challenger_registrations") or {}),
                **challenger_registrations,
            },
            "artifact_registrations": artifact_registrations,
            "suppressed_legacy_challenger_registrations": suppressed_legacy_challenger_registrations,
            "tree_elapsed_s": tree_result.get("elapsed_s"),
            "aux_train": {
                k: {
                    "status": "ok" if "error" not in v else "error",
                    "metadata": v.get("metadata"),
                    "saved": v.get("saved"),
                    "version": v.get("version"),
                    "ic_tracking": v.get("ic_tracking"),
                    "elapsed_s": v.get("elapsed_s"),
                    "type": v.get("type"),
                }
                for k, v in aux_train.items()
            },
        }
        if artifact_lifecycle_only and not requested_train_groups:
            result["stages"]["train"]["status"] = "ok"
            result["stages"]["train"]["reason"] = "artifact_lifecycle_only_no_train_groups"

        if artifact_lifecycle_targets:
            lifecycle_results: dict[str, dict] = {}
            lifecycle_errors: dict[str, str] = {}
            # Stage time is the orchestrator's wait after the train groups (the critical-path
            # cost of lifecycle); per-target times below carry each child's own duration.
            lifecycle_t0 = time.time()

            def _validate_timesfm_config() -> dict:
                import hashlib
                import json
                from app.model_serving_contract import load_pool
                from google.cloud import storage as _gcs

                pool = load_pool() or {}
                entry = (pool.get("models") or {}).get("TimesFM") or {}
                version = str(entry.get("version") or "").strip()
                gcs_path = str(entry.get("gcs_path") or "").strip()
                if not version or not gcs_path:
                    raise RuntimeError("TimesFM model_pool entry missing version or gcs_path")
                bucket_name = _get_gcs_bucket_name()
                if not bucket_name:
                    raise RuntimeError("GCS bucket not configured")
                bucket = _gcs.Client().bucket(bucket_name)
                config_blob = bucket.blob(gcs_path)
                if not config_blob.exists():
                    raise RuntimeError(f"TimesFM config artifact missing in GCS: {gcs_path}")

                def _load_json_blob(path: str, *, required: bool) -> dict:
                    if not path:
                        if required:
                            raise RuntimeError("TimesFM required JSON artifact path is empty")
                        return {}
                    blob = bucket.blob(path)
                    if not blob.exists():
                        if required:
                            raise RuntimeError(f"TimesFM required JSON artifact missing in GCS: {path}")
                        return {}
                    try:
                        loaded = json.loads(blob.download_as_text())
                    except Exception as exc:
                        if required:
                            raise RuntimeError(f"TimesFM JSON artifact invalid: {path}: {exc}") from exc
                        return {}
                    if not isinstance(loaded, dict):
                        if required:
                            raise RuntimeError(f"TimesFM JSON artifact is not an object: {path}")
                        return {}
                    return loaded

                config_bytes = config_blob.download_as_bytes()
                config_checksum = f"sha256:{hashlib.sha256(config_bytes).hexdigest()}"
                try:
                    config = json.loads(config_bytes.decode("utf-8"))
                except Exception as exc:
                    raise RuntimeError(f"TimesFM config artifact invalid: {gcs_path}: {exc}") from exc
                if not isinstance(config, dict):
                    raise RuntimeError(f"TimesFM config artifact is not an object: {gcs_path}")
                explicit_metadata_path = (
                    str(entry.get("metadata_path") or "").strip()
                    or str(config.get("metadata_path") or "").strip()
                )
                metadata_path = (
                    explicit_metadata_path
                    or f"universal/timesfm/metadata_{version}.json"
                )
                metadata = _load_json_blob(metadata_path, required=bool(explicit_metadata_path))
                evidence = {}
                for candidate in (
                    config.get("last_artifact_evidence"),
                    metadata.get("last_artifact_evidence"),
                    config.get("benchmark_evidence"),
                    metadata.get("benchmark_evidence"),
                ):
                    if isinstance(candidate, dict) and (candidate.get("oos_ic") is not None or candidate.get("after_oos_ic") is not None):
                        evidence = dict(candidate)
                        break
                oos_ic = None
                if evidence:
                    oos_ic = evidence.get("oos_ic") if evidence.get("oos_ic") is not None else evidence.get("after_oos_ic")
                model_cpcv = (
                    evidence.get("model_cpcv")
                    or config.get("model_cpcv")
                    or metadata.get("model_cpcv")
                    or metadata.get("cpcv_evidence")
                )
                metrics = {
                    key: evidence.get(key)
                    for key in (
                        "oos_ic",
                        "after_oos_ic",
                        "direction_accuracy",
                        "oos_samples",
                        "pbo",
                        "price_mae",
                        "price_rmse",
                        "p10_p90_coverage",
                    )
                    if evidence.get(key) is not None
                }
                if oos_ic is not None:
                    metrics["oos_ic"] = oos_ic
                result = {
                    "status": "ok" if evidence else "warning",
                    "model": "TimesFM",
                    "version": version,
                    "artifact_path": gcs_path,
                    "metadata_path": metadata_path if metadata else None,
                    "artifact_type": "foundation_forecast_config",
                    "checksum": config_checksum,
                    "candidate_type": "timesfm_l175_l2_feature_release",
                    "release_stage": "timesfm_l2_feature_release",
                    "direct_alpha_blocked": True,
                    "producer_contract": "timesfm-l2-sidecar-immutable-candidate-v1",
                    "note": "TimesFM is config-backed foundation runtime; no local retrain is run.",
                }
                if not evidence:
                    result["warning"] = "timesfm_oos_evidence_missing"
                    result["validation_status"] = "evidence_missing_non_blocking"
                if metrics:
                    result["metrics"] = metrics
                if oos_ic is not None:
                    result["oos_ic"] = oos_ic
                    result["last_artifact_evidence"] = evidence
                if isinstance(model_cpcv, dict):
                    result["model_cpcv"] = model_cpcv
                return result

            for target in artifact_lifecycle_targets:
                target = str(target).strip()
                if not target:
                    continue
                target_t0 = time.time()
                collected = None

                def _target_timing(error=None) -> dict:
                    if not lifecycle_dispatch.dispatched(target):
                        return {"elapsed_s": round(time.time() - target_t0, 3)}
                    return {"elapsed_s": lifecycle_dispatch.elapsed_s(target, collected, error),
                            "wall_since_dispatch_s": lifecycle_dispatch.wall_since_dispatch_s(target)}
                try:
                    if lifecycle_dispatch.dispatched(target):
                        collected = lifecycle_results[target] = lifecycle_dispatch.collect(target)
                    elif target in ("GNN", "TabM", "PatchTST", "iTransformer", "ALSTM", "ModernNCA", "MASTER"):
                        lifecycle_results[target] = _lifecycle_call(*_lifecycle_spec(target))
                    elif target == "TimesFM":
                        lifecycle_results[target] = _validate_timesfm_config()
                    else:
                        lifecycle_results[target] = {
                            "status": "skipped",
                            "model": target,
                            "reason": "unsupported_artifact_lifecycle_target",
                        }
                    if isinstance(lifecycle_results.get(target), dict) and lifecycle_results[target].get("error"):
                        raise RuntimeError(str(lifecycle_results[target].get("error")))
                    lifecycle_results[target].update(_target_timing())
                    print(f"[Orchestrator] Artifact lifecycle ok target={target}")
                except Exception as e:
                    lifecycle_errors[target] = str(e)
                    lifecycle_results[target] = {
                        "status": "error",
                        "model": target,
                        "error": str(e),
                        **_target_timing(e),
                    }
                    print(f"[Orchestrator] Artifact lifecycle failed target={target}: {e}")

            result["stages"]["artifact_lifecycle"] = {
                "status": "error" if lifecycle_errors else "ok",
                "targets": artifact_lifecycle_targets,
                "contracts": artifact_lifecycle_contracts,
                "results": lifecycle_results,
                "errors": lifecycle_errors,
                "elapsed_s": round(time.time() - lifecycle_t0, 3),
                "model_pool_write_mode": "sequential",
            }
            partial_results["artifact_lifecycle"] = {
                "elapsed_s": result["stages"]["artifact_lifecycle"]["elapsed_s"],
                "results": lifecycle_results,
            }
            if lifecycle_errors:
                result["stages"]["train"]["status"] = "error"
                result["stages"]["train"]["error"] = "artifact_lifecycle_failed"

            oof_resume = payload.get("oof_lifecycle_resume") if isinstance(payload.get("oof_lifecycle_resume"), dict) else {}
            if str(oof_resume.get("cadence") or "").strip().lower() == "monthly":
                sidecar_t0 = time.time()
                try:
                    sidecar_result = _validate_timesfm_config()
                    result["stages"]["timesfm_l2_feature_release"] = {
                        "status": "candidate_ready",
                        "producer_contract": "timesfm-l2-sidecar-immutable-candidate-v1",
                        "results": {"TimesFM": sidecar_result},
                        "elapsed_s": round(time.time() - sidecar_t0, 3),
                        "production_effect": False,
                    }
                except Exception as exc:
                    result["stages"]["timesfm_l2_feature_release"] = {
                        "status": "blocked",
                        "producer_contract": "timesfm-l2-sidecar-immutable-candidate-v1",
                        "results": {},
                        "error": str(exc),
                        "elapsed_s": round(time.time() - sidecar_t0, 3),
                        "production_effect": False,
                    }

        if circuit_breaker:
            print("[Orchestrator] Circuit breaker: weak model IC detected; ensemble will auto-zero-weight affected models")

        # Write merged ic_tracking.json to GCS (both containers skip GCS write when models_filter set)
        try:
            from google.cloud import storage as _gcs
            import json as _json
            from datetime import datetime as _dt, timezone as _tz
            _bucket_name = _get_gcs_bucket_name()
            if not _bucket_name:
                raise RuntimeError("GCS bucket not configured")
            _bucket = _gcs.Client().bucket(_bucket_name)
            _now_utc = _dt.now(_tz.utc)
            _ic_record = {
                "computed_at": _now_utc.isoformat().replace("+00:00", "Z"),
                "models": merged_ic,
                "circuit_breaker": circuit_breaker,
                "total_samples": total_samples,
                "source": "orchestrator_merged",
            }
            _ic_json = _json.dumps(_ic_record, indent=2)
            _bucket.blob(f"{gcs_prefix}/ic_tracking.json").upload_from_string(
                _ic_json, content_type="application/json"
            )
            _month = _now_utc.strftime("%Y-%m")
            _bucket.blob(f"{gcs_prefix}/ic_history/{_month}.json").upload_from_string(
                _ic_json, content_type="application/json"
            )
            print(f"[Orchestrator] IC tracking saved (breaker={'ON' if circuit_breaker else 'OFF'}, {len(merged_ic)} models)")
        except Exception as e:
            print(f"[Orchestrator] IC tracking GCS save failed: {e}")

        # SHAP audit is governance evidence, not a blocker for model artifacts.
        # Default to deferred spawn so monthly retrain callback is not held by
        # a dashboard audit that can be inspected separately.
        try:
            shap_mode = str(
                payload.get("shap_audit_mode")
                or os.environ.get("UNIVERSAL_SHAP_AUDIT_MODE", "deferred")
            ).strip().lower()
            if artifact_lifecycle_only and not payload.get("shap_audit_mode"):
                shap_mode = "skip"
            print(f"[Orchestrator] Auto-triggering SHAP audit mode={shap_mode}...")
            shap_t0 = time.time()
            if shap_mode == "skip":
                result["stages"]["shap"] = {
                    "status": "skipped",
                    "mode": "skip",
                    "reason": "artifact_lifecycle_only",
                    "elapsed_s": round(time.time() - shap_t0, 1),
                }
            elif shap_mode == "inline":
                shap_result = (journal.call("shap", shap_feature_audit.spawn, {"shap_samples": 10000})
                               if journal is not None else shap_feature_audit.remote({"shap_samples": 10000}))
                result["stages"]["shap"] = {
                    "status": "ok",
                    "mode": "inline",
                    "elapsed_s": round(time.time() - shap_t0, 1),
                    "keep_count": shap_result.get("keep_count"),
                }
            else:
                if journal is not None:
                    journal.spawn("shap", shap_feature_audit.spawn, {"shap_samples": 10000})
                else:
                    shap_feature_audit.spawn({"shap_samples": 10000})
                result["stages"]["shap"] = {
                    "status": "deferred",
                    "mode": "spawn",
                    "elapsed_s": round(time.time() - shap_t0, 1),
                }
        except Exception as e:
            print(f"[Orchestrator] SHAP failed (non-blocking): {e}")
            result["stages"]["shap"] = {"status": "error", "error": str(e)}

    except Exception as e:
        print(f"[Orchestrator] Train failed: {e}")
        result["stages"]["train"] = {"status": "error", "error": str(e)}
        # The serial path never started lifecycle children on this failure; leave their
        # stage as planned and adopt none of their results. Early children exist only with
        # a journal, which keeps them recorded under this run_id (see abandon).
        lifecycle_dispatch.abandon()
    except BaseException:
        # Input cancellation / interpreter exit: same rule, then let it propagate.
        lifecycle_dispatch.abandon()
        raise

    if is_release_train:
        try:
            from services.active8_release_training_contract import (
                normalize_release_raw_artifact_receipt,
                validate_release_artifact_receipts,
                validate_release_training_contract,
            )
            registrations = dict(((result.get("stages") or {}).get("train") or {}).get("artifact_registrations") or {})
            lifecycle = dict(((result.get("stages") or {}).get("artifact_lifecycle") or {}).get("results") or {})
            receipts = {}
            for model_name in validate_release_training_contract(release_training_contract)["models"]:
                receipts[model_name] = normalize_release_raw_artifact_receipt(
                    registrations.get(model_name) or lifecycle.get(model_name)
                )
            result["stages"]["release_model_completion"] = validate_release_artifact_receipts(
                contract=release_training_contract,
                receipts=receipts,
            )
        except Exception as exc:
            result.setdefault("stages", {})["release_model_completion"] = {"status": "error", "error": str(exc)}
            result.setdefault("stages", {}).setdefault("train", {})["status"] = "error"
            # Keep the training failure that caused the incomplete receipts visible.
            result["stages"]["train"]["error"] = (
                result["stages"]["train"].get("error") or "active8_release_completion_incomplete"
            )

    elapsed = round(time.time() - t0, 1)
    result["total_elapsed_s"] = elapsed
    payload_out = build_retrain_followup_payload(
        run_id=run_id,
        lock_key=lock_key,
        run_date=run_date,

        batch_count=batch_count,
        gcs_prefix=gcs_prefix,
        candidate_version=candidate_version,
        window_id=window_id,
        result=result,
        partial_results=partial_results,
        elapsed_s=elapsed,
        candidate_type=payload.get("candidate_type"),
        promotion_eligible_models=payload.get("promotion_eligible_models"),
        oof_promotion_evidence=payload.get("oof_promotion_evidence"),
        oof_lifecycle_resume=payload.get("oof_lifecycle_resume"),
    )
    result["durable_followup_payload"] = payload_out
    if followup_webhook_url:
        try:
            import httpx
            headers = {"Content-Type": "application/json"}
            token = _retrain_followup_token()
            if token:
                headers["X-Service-Token"] = token
            resp = httpx.post(
                followup_webhook_url,
                json=payload_out,
                headers=headers,
                timeout=httpx.Timeout(120.0, connect=15.0),
                follow_redirects=True,
            )
            if resp.status_code < 200 or resp.status_code >= 300:
                raise RuntimeError(f"followup webhook returned HTTP {resp.status_code}")
            result["followup"] = {
                "status_code": resp.status_code,
                "url": sanitize_callback_url(resp.url),
                "payload_status": payload_out["status"],
            }
            print(f"[Orchestrator] followup webhook -> HTTP {resp.status_code}")
        except Exception as e:
            safe_error = sanitize_callback_error(e, locals().get("token"))
            result["followup"] = {
                "error": safe_error,
                "url": sanitize_callback_url(followup_webhook_url),
            }
            print(f"[Orchestrator] followup webhook failed: {safe_error}")
    print(f"[Orchestrator] Flow B complete in {elapsed}s")
    return result


@app.function(
    cpu=2,
    memory=8192,
    gpu="L4",
    timeout=7200,
    scaledown_window=60,
    max_containers=1,
)
def research_model_benchmark(payload: dict) -> dict:
    """Run research-only model-family benchmark executor.

    This function may use GPU for benchmark adapters, but it must never promote
    models or mutate production artifacts. Results are returned to the
    controller as fold metrics / PBO / cost / data-slice evidence.
    """
    _setup_env()
    from app.research_model_benchmark_runtime import run_research_model_benchmark

    return run_research_model_benchmark(payload)


@app.function(
    cpu=1,
    memory=1024,
    timeout=600,
    scaledown_window=60,
    max_containers=2,
)
def breeze2_research_context(payload: dict) -> dict:
    """Build Breeze2 research-context evidence for debate/screener callers."""
    _setup_env()
    from app.breeze2_context import build_breeze2_research_context

    return build_breeze2_research_context({
        **payload,
        "allowed_use": "research_context_only",
        "mutation_allowed": False,
    })


@app.function(
    cpu=2,
    memory=16384,
    gpu="L4",
    timeout=900,
    scaledown_window=60,
    max_containers=1,
)
def breeze2_reason_generation(payload: dict) -> dict:
    """Generate Breeze2 shadow reasons; never writes trading state."""
    _setup_env()
    from app.breeze2_reason_generation import generate_breeze2_reason_generation

    return generate_breeze2_reason_generation({
        **payload,
        "allowed_use": "reason_shadow_only",
        "mutation_allowed": False,
        "real_trading_allowed": False,
    })


@app.function(
    cpu=1,                       # 1 CPU per prediction container.
    memory=2048,                 # 2GB is sufficient for CPU prediction runtime.
    timeout=300,                 # 5 min buffer for tail inference and cold start.
    min_containers=0,            # Scale to zero outside scheduled warmup windows.
    scaledown_window=900,        # Keep warmup containers alive through the TW 22:00 pipeline.
    max_containers=20,           # Bound fan-out to control Modal concurrency and cost.
)
def predict_single_stock(payload: dict) -> dict:
    """Prediction v2: regression models plus IC-weighted rank-to-signal.
    No v1 fallback: v2 failures must surface as errors for control-plane visibility.
    """
    _setup_env()
    from app.use_cases import predict_stock_v2, PredictRequest
    try:
        req = PredictRequest(**payload)
        return predict_stock_v2(req)
    except Exception as e_v2:
        import traceback
        print(f"[predict_single_stock] v2 failed for {payload.get('symbol', '?')}: {type(e_v2).__name__}: {e_v2}")
        print(traceback.format_exc())
        return {
            "stock_id": payload.get("stock_id", 0),
            "symbol": payload.get("symbol", "?"),
            "error": f"v2: {type(e_v2).__name__}: {e_v2}",
            "signal": "NO_SIGNAL",
            "direction": "neutral",
            "confidence": 0.0,
        }


@app.function(
    cpu=2,
    memory=8192,
    timeout=900,
    min_containers=0,
    scaledown_window=900,
    max_containers=4,
)
def predict_batch_v2(payload: dict) -> dict:
    """Chunked v2 prediction.

    Production controller uses this chunked contract by default. Set
    MODAL_PREDICT_BATCH_V2=0 only as an emergency fallback to single-stock map.
    """
    _setup_env()
    from app.batch_prediction import predict_stock_v2_batch_with_metrics

    payloads = payload.get("payloads") or []
    batch = predict_stock_v2_batch_with_metrics(payloads)
    results = batch["results"]
    return {
        "results": results,
        "n_input": len(payloads),
        "n_error": sum(1 for r in results if r.get("error")),
        "metrics": batch.get("metrics", {}),
    }


def _persist_pipeline_prediction_bundle(input_payload: dict, bundle: dict) -> dict:
    import hashlib
    import json
    import re
    from google.api_core.exceptions import PreconditionFailed
    from google.cloud import storage

    bucket_name = _get_gcs_bucket_name()
    if not bucket_name:
        raise RuntimeError("pipeline_modal_result_bucket_missing")
    run_date = str(input_payload.get("run_date") or bundle.get("run_date") or "unknown")[:10]
    run_id = re.sub(
        r"[^A-Za-z0-9._-]+",
        "-",
        str(input_payload.get("run_id") or bundle.get("run_id") or "unknown"),
    ).strip("-")[:160]
    encoded = json.dumps(bundle, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")
    checksum = hashlib.sha256(encoded).hexdigest()
    path = f"pipeline-v2/modal-results/{run_date}/{run_id}-{checksum[:16]}.json"
    blob = storage.Client().bucket(bucket_name).blob(path)
    try:
        blob.upload_from_string(
            encoded,
            content_type="application/json",
            if_generation_match=0,
        )
    except PreconditionFailed:
        existing = blob.download_as_bytes()
        if hashlib.sha256(existing).hexdigest() != checksum:
            raise ValueError("pipeline_modal_result_idempotency_checksum_mismatch")
    return {
        "schema_version": "pipeline-modal-result-reference-v1",
        "result_gcs_uri": f"gs://{bucket_name}/{path}",
        "result_checksum": checksum,
        "result_bytes": len(encoded),
    }

def _post_pipeline_prediction_callback(input_payload: dict, bundle: dict, elapsed_s: float) -> dict:
    import json
    import time
    import urllib.error
    import urllib.request

    callback_url = str(input_payload.get("callback_url") or "").strip()
    token = str(input_payload.get("callback_token") or _controller_callback_token()).strip()
    if not callback_url or not token:
        return {"status": "skipped", "reason": "callback_url_or_token_missing"}
    body = {
        "schema_version": "pipeline-modal-prediction-callback-v2",
        "run_date": input_payload.get("run_date"),
        "run_id": input_payload.get("run_id"),
        "state_gcs_uri": input_payload.get("state_gcs_uri"),
        "elapsed_s": elapsed_s,
        "result_gcs_uri": bundle["durable_handoff"]["result_gcs_uri"],
        "result_checksum": bundle["durable_handoff"]["result_checksum"],
        "result_summary": {
            "n_input": bundle.get("n_input"),
            "stage_timings": bundle.get("stage_timings") or {},
            "capacity_contract": bundle.get("capacity_contract") or {},
            "request_transport": bundle.get("request_transport") or {},
        },
    }
    req = urllib.request.Request(
        callback_url,
        data=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "X-Service-Token": token,
        },
        method="POST",
    )
    last_error: dict | None = None
    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                text = resp.read().decode("utf-8", errors="replace")
                return {"status": "ok", "code": resp.status, "attempt": attempt, "text": text[:500]}
        except urllib.error.HTTPError as exc:
            last_error = {
                "status": "error",
                "code": exc.code,
                "attempt": attempt,
                "text": exc.read().decode("utf-8", errors="replace")[:500],
            }
        except Exception as exc:
            last_error = {
                "status": "error",
                "attempt": attempt,
                "error": sanitize_callback_error(exc, token),
            }
        time.sleep(min(attempt * 2, 5))
    return last_error or {"status": "error", "error": "unknown_callback_failure"}


def _post_pipeline_prediction_error_callback(input_payload: dict, error: Exception, elapsed_s: float) -> dict:
    import json
    import time
    import urllib.error
    import urllib.request

    callback_url = str(input_payload.get("callback_url") or "").strip()
    token = str(input_payload.get("callback_token") or _controller_callback_token()).strip()
    if not callback_url or not token:
        return {"status": "skipped", "reason": "callback_url_or_token_missing"}
    safe_error = sanitize_callback_error(error, token)
    body = {
        "schema_version": "pipeline-modal-prediction-callback-v2",
        "status": "error",
        "run_date": input_payload.get("run_date"),
        "run_id": input_payload.get("run_id"),
        "state_gcs_uri": input_payload.get("state_gcs_uri"),
        "elapsed_s": elapsed_s,
        "error": safe_error,
        "summary": f"Modal prediction failed: {safe_error[:300]}",
    }
    req = urllib.request.Request(
        callback_url,
        data=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "X-Service-Token": token,
        },
        method="POST",
    )
    last_error: dict | None = None
    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                text = resp.read().decode("utf-8", errors="replace")
                return {"status": "ok", "code": resp.status, "attempt": attempt, "text": text[:500]}
        except urllib.error.HTTPError as exc:
            last_error = {
                "status": "error",
                "code": exc.code,
                "attempt": attempt,
                "text": exc.read().decode("utf-8", errors="replace")[:500],
            }
        except Exception as exc:
            last_error = {
                "status": "error",
                "attempt": attempt,
                "error": sanitize_callback_error(exc, token),
            }
        time.sleep(min(attempt * 2, 5))
    return last_error or {"status": "error", "error": "unknown_callback_failure"}


def _hydrate_pipeline_prediction_request_reference(payload: dict) -> dict:
    if payload.get("schema_version") == "pipeline-modal-prediction-request-v1":
        manifest = payload.get('serving_manifest')
        if isinstance(manifest, dict) and manifest.get('active8_nav_inference') is not None:
            raise ValueError('active8_nav_inference_requires_generation_bound_request')
        return payload
    if payload.get("schema_version") != "pipeline-modal-prediction-request-ref-v1":
        raise ValueError("pipeline_modal_request_reference_schema_invalid")

    import gzip
    import hashlib
    import json
    from google.cloud import storage

    run_date = str(payload.get("run_date") or "")[:10]
    run_id = str(payload.get("run_id") or "").strip()
    state_gcs_uri = str(payload.get("state_gcs_uri") or "").strip()
    expected_source_sha = str(payload.get("expected_source_sha") or "").strip().lower()
    request_gcs_uri = str(payload.get("request_gcs_uri") or "").strip()
    request_sha = str(payload.get("request_sha256") or "").strip().lower()
    compressed_sha = str(payload.get("request_compressed_sha256") or "").strip().lower()
    callback_url = str(payload.get("callback_url") or "").strip()
    callback_token = str(payload.get("callback_token") or "").strip()
    try:
        generation = int(payload.get("request_generation"))
        compressed_bytes = int(payload.get("request_compressed_bytes"))
        uncompressed_bytes = int(payload.get("request_uncompressed_bytes"))
        n_input = int(payload.get("n_input"))
        max_symbols = int(payload.get("max_symbols"))
    except (TypeError, ValueError) as exc:
        raise ValueError("pipeline_modal_request_reference_numeric_invalid") from exc
    if (
        len(run_date) != 10
        or not run_id
        or not state_gcs_uri.startswith("gs://")
        or len(expected_source_sha) != 40
        or any(character not in "0123456789abcdef" for character in expected_source_sha)
        or len(request_sha) != 64
        or len(compressed_sha) != 64
        or any(character not in "0123456789abcdef" for character in request_sha + compressed_sha)
        or not callback_url
        or not callback_token
        or generation <= 0
        or compressed_bytes <= 0
        or compressed_bytes > 128 * 1024 * 1024
        or uncompressed_bytes <= 0
        or uncompressed_bytes > 512 * 1024 * 1024
        or n_input <= 0
        or max_symbols <= 0
        or max_symbols > 2000
        or n_input > max_symbols
    ):
        raise ValueError("pipeline_modal_request_reference_identity_invalid")

    bucket_name = get_gcs_bucket_name()
    prefix = f"gs://{bucket_name}/"
    safe_run_id = "".join(
        character if character.isalnum() or character in {"-", "_", "."} else "_"
        for character in run_id
    )
    expected_path_fragment = f"/{run_date}/{safe_run_id}/modal_request/{request_sha}.json.gz"
    if not request_gcs_uri.startswith(prefix) or expected_path_fragment not in request_gcs_uri:
        raise ValueError("pipeline_modal_request_reference_uri_invalid")
    blob_name = request_gcs_uri.removeprefix(prefix)
    compressed = storage.Client().bucket(bucket_name).blob(blob_name).download_as_bytes(
        if_generation_match=generation,
    )
    if len(compressed) != compressed_bytes:
        raise ValueError("pipeline_modal_request_reference_compressed_size_mismatch")
    if hashlib.sha256(compressed).hexdigest() != compressed_sha:
        raise ValueError("pipeline_modal_request_reference_compressed_checksum_mismatch")
    raw = gzip.decompress(compressed)
    if len(raw) != uncompressed_bytes:
        raise ValueError("pipeline_modal_request_reference_size_mismatch")
    if hashlib.sha256(raw).hexdigest() != request_sha:
        raise ValueError("pipeline_modal_request_reference_checksum_mismatch")
    durable = json.loads(raw)
    if (
        durable.get("schema_version") != "pipeline-modal-prediction-request-v1"
        or durable.get("callback_url") is not None
        or durable.get("callback_token") is not None
        or str(durable.get("run_date") or "")[:10] != run_date
        or str(durable.get("run_id") or "").strip() != run_id
        or str(durable.get("state_gcs_uri") or "").strip() != state_gcs_uri
        or str(durable.get("expected_source_sha") or "").strip().lower() != expected_source_sha
        or len(durable.get("payloads") or []) != n_input
    ):
        raise ValueError("pipeline_modal_request_reference_payload_mismatch")
    from services.pipeline_sequence_transport import expand_sequence_subsets
    durable = expand_sequence_subsets(durable)
    return {
        **durable,
        "callback_url": callback_url,
        "callback_token": callback_token,
        "request_transport": {
            "schema_version": "pipeline-modal-prediction-request-ref-v1",
            "request_gcs_uri": request_gcs_uri,
            "request_generation": str(generation),
            "request_sha256": request_sha,
            "request_compressed_sha256": compressed_sha,
            "request_uncompressed_bytes": uncompressed_bytes,
            "request_compressed_bytes": compressed_bytes,
            "n_input": n_input,
            "max_symbols": max_symbols,
        },
    }



def _run_active8_sequence_shadow_candidates(
    *,
    candidate_series_by_model: dict,
    candidate_entries: dict,
    candidate_identities: dict,
    predictors: dict,
) -> dict:
    """Execute registry-owned sequence candidates without serving influence."""
    candidate_outputs: dict[str, dict] = {}
    for model_name, predictor in predictors.items():
        entry = candidate_entries.get(model_name)
        if not isinstance(entry, dict):
            continue
        identity = candidate_identities.get(model_name)
        if not isinstance(identity, dict):
            candidate_outputs[model_name] = {
                "status": "failed",
                "error": "candidate_identity_missing",
                "results": [],
            }
            continue
        series = candidate_series_by_model.get(model_name) or []
        expected_symbols = [
            str(row.get("symbol") or row.get("stock_id") or "").strip()
            for row in series
            if isinstance(row, dict) and (row.get("symbol") or row.get("stock_id"))
        ]
        if not expected_symbols:
            candidate_outputs[model_name] = {
                "status": "insufficient_sequence_input",
                "error": "candidate_sequence_contract_unmet",
                "identity": identity,
                "results": [],
                "n_input": 0,
                "n_success": 0,
            }
            continue
        try:
            results = predictor(
                series_list=series,
                horizon_used=5,
                version=str(identity.get("version") or ""),
                artifact_identity={"model": model_name, **identity},
            )
            observed = [
                str(row.get("symbol") or "").strip()
                for row in results
                if isinstance(row, dict) and not row.get("error")
            ]
            exact = (
                len(results) == len(expected_symbols)
                and len(observed) == len(expected_symbols)
                and len(set(observed)) == len(observed)
                and set(observed) == set(expected_symbols)
            )
            if not exact:
                raise RuntimeError("candidate_sequence_result_cardinality_mismatch")
            enriched = [
                {
                    **row,
                    "artifact_id": identity.get("artifact_id"),
                    "artifact_checksum": identity.get("checksum"),
                    "candidate_type": entry.get("candidate_type"),
                    "production_effect": False,
                    "vote_weight": 0.0,
                }
                for row in results
            ]
            candidate_outputs[model_name] = {
                "status": "complete",
                "identity": identity,
                "results": enriched,
                "n_input": len(expected_symbols),
                "n_success": len(enriched),
            }
        except Exception as exc:  # noqa: BLE001 - shadow cannot block champion.
            candidate_outputs[model_name] = {
                "status": "failed",
                "identity": identity,
                "error": f"{type(exc).__name__}: {exc}",
                "results": [],
                "n_input": len(expected_symbols),
                "n_success": 0,
            }
    return {
        "schema_version": "active8-sequence-shadow-bundle-v1",
        "production_effect": False,
        "vote_weight": 0.0,
        "candidates": candidate_outputs,
    }


def _pipeline_runtime_expected_symbols(
    model_name: str,
    expected_symbols: list[str],
    sequence_rows: list[dict],
) -> list[str]:
    """Resolve the canonical symbol owner for each runtime alpha family."""
    if model_name in ("GNN", "ALSTM", "ModernNCA", "ModernNCA_MKT16O", "MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"):
        return list(expected_symbols)
    return [
        str(row.get("symbol") or row.get("stock_id") or "").strip()
        for row in sequence_rows
        if isinstance(row, dict)
        and (row.get("symbol") or row.get("stock_id"))
    ]


def _assert_pipeline_bundle_rows(model_name: str, rows: object, *, expected: list[str], feature_models: list[str],
                                 require_rank: bool, r33: bool) -> None:
    """Every expected symbol exactly once. Outside R33 any row error or missing feature rank
    fails the bundle; under R33 they are that symbol's coverage (z=0 / prediction_missing,
    same as the controller closure), and only the structure fails closed."""
    model_expected_set = set(expected)
    if not expected or len(model_expected_set) != len(expected):
        raise ValueError(f"pipeline_modal_{model_name.lower()}_expected_symbol_contract_invalid")
    if not isinstance(rows, list):
        raise ValueError(f"pipeline_modal_{model_name.lower()}_results_not_list")
    observed: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"pipeline_modal_{model_name.lower()}_row_invalid")
        symbol = str(row.get("symbol") or row.get("stock_id") or "").strip()
        if not symbol or (row.get("error") and not r33):
            raise ValueError(f"pipeline_modal_{model_name.lower()}_row_error:{symbol or '<missing>'}")
        observed.append(symbol)
        if require_rank and not r33:
            rank_scores = row.get("rank_scores")
            for feature_model in feature_models:
                value = rank_scores.get(feature_model) if isinstance(rank_scores, dict) else None
                try:
                    valid = value is not None and math.isfinite(float(value))
                except (TypeError, ValueError):
                    valid = False
                if not valid:
                    raise ValueError(
                        f"pipeline_modal_feature_rank_missing:{symbol}:{feature_model}"
                    )
    if (
        len(rows) != len(expected)
        or len(set(observed)) != len(observed)
        or set(observed) != model_expected_set
    ):
        raise ValueError(f"pipeline_modal_{model_name.lower()}_cardinality_mismatch")


def _compute_pipeline_prediction_bundle(payload: dict) -> dict:
    """Same L3 engine without publication or callback side effects."""
    _setup_env()
    import time
    import traceback

    from app.batch_prediction import (
        predict_gnn_graphsage_batch,
        predict_stock_v2_chunked_with_metrics,
    )
    from app.dlinear_universal import dlinear_batch_predict
    from app.itransformer_universal import itransformer_batch_predict
    from app.patchtst_universal import patchtst_batch_predict
    from app.serving_resolver import (
        active8_shadow_candidate_identities,
        build_pool_from_frozen_manifest,
        serving_manifest_coverage,
        serving_manifest_identities,
    )

    started = time.time()
    expected_source_sha = str(payload.get("expected_source_sha") or "").strip()
    modal_source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip()
    sha_values = (expected_source_sha, modal_source_sha)
    if any(
        len(value) != 40
        or value != value.lower()
        or any(character not in "0123456789abcdef" for character in value)
        for value in sha_values
    ):
        raise ValueError("pipeline_modal_source_sha_missing")
    if modal_source_sha != expected_source_sha:
        raise ValueError(
            "pipeline_modal_source_sha_mismatch:"
            f"expected={expected_source_sha}:actual={modal_source_sha}"
        )
    payloads = payload.get("payloads") or []
    sequence_model_series_by_model = payload.get("sequence_model_series_by_model") or {}
    sequence_model_contracts = payload.get("sequence_model_contracts") or {}
    sequence_series = payload.get("sequence_series") or []
    active_versions = payload.get("active_versions") or {}
    model_status = payload.get("model_status") or {}

    serving_manifest = payload.get("serving_manifest")
    serving_manifest_digest = str(payload.get("serving_manifest_digest") or "").strip().lower()
    frozen_pool = build_pool_from_frozen_manifest(
        serving_manifest,
        expected_digest=serving_manifest_digest,
        l2_sidecar_context={"version": active_versions.get("TimesFM")},
    )
    slot_identities = serving_manifest_identities(serving_manifest)
    serving_identities = serving_manifest_identities(serving_manifest, serving_only=True)
    coverage = serving_manifest_coverage(serving_manifest)
    active8_shadow_identities = active8_shadow_candidate_identities(serving_manifest)
    dispatched_slots = payload.get("slot_artifact_identities")
    if not isinstance(dispatched_slots, dict) or dispatched_slots != slot_identities:
        raise ValueError("pipeline_modal_slot_artifact_identity_dispatch_mismatch")
    dispatched_identities = payload.get("active_artifact_identities")
    if not isinstance(dispatched_identities, dict) or dispatched_identities != serving_identities:
        raise ValueError("pipeline_modal_active_artifact_identity_dispatch_mismatch")
    dispatched_shadow_identities = payload.get("active8_shadow_artifact_identities")
    if (
        not isinstance(dispatched_shadow_identities, dict)
        or dispatched_shadow_identities != active8_shadow_identities
    ):
        raise ValueError("pipeline_modal_active8_shadow_identity_dispatch_mismatch")
    if payload.get("serving_coverage") != coverage:
        raise ValueError("pipeline_modal_serving_coverage_dispatch_mismatch")
    serving_versions = {
        model_name: str(identity.get("version") or "")
        for model_name, identity in serving_identities.items()
    }
    manifest_rows = {
        str(row.get("model") or ""): row
        for row in (serving_manifest.get("models") or [])
        if isinstance(row, dict)
    }
    for model_name, row in manifest_rows.items():
        dispatched_status = str(model_status.get(model_name) or "").strip()
        effective_status = str(row.get("effective_status") or "").strip()
        if dispatched_status != effective_status:
            raise ValueError(
                f"pipeline_modal_model_status_dispatch_mismatch:{model_name}"
            )
        expected_version = serving_versions.get(model_name)
        dispatched_version = str(active_versions.get(model_name) or "").strip()
        if expected_version is not None and dispatched_version != expected_version:
            raise ValueError(
                f"pipeline_modal_active_version_dispatch_mismatch:{model_name}"
            )
        if expected_version is None and dispatched_version:
            raise ValueError(
                f"pipeline_modal_excluded_version_dispatch_present:{model_name}"
            )

    def _is_active(model_name: str) -> bool:
        return str(model_status.get(model_name) or "").strip() in {"active", "degraded"}

    def _artifact_identity(model_name: str) -> dict:
        identity = serving_identities.get(model_name)
        if not isinstance(identity, dict):
            raise ValueError(f"pipeline_modal_serving_identity_missing:{model_name}")
        return {"model": model_name, **identity}


    def _skip(reason: str) -> dict:
        return {"error": reason, "results": []}

    def _sequence_input(model_name: str) -> list[dict]:
        rows = sequence_model_series_by_model.get(model_name) or []
        return rows if isinstance(rows, list) else []

    def _sequence_skip(model_name: str) -> dict:
        if not _is_active(model_name):
            return _skip(f"{model_name} retired by model_pool")
        contract = sequence_model_contracts.get(model_name) or {}
        return _skip(
            f"{model_name} sequence contract unmet "
            f"(required={contract.get('seq_len') or 'unknown'} usable=0)"
        )

    expected_symbols = [
        str(row.get("symbol") or row.get("stock_id") or "").strip()
        for row in payloads
        if isinstance(row, dict)
    ]
    expected_symbols = [symbol for symbol in expected_symbols if symbol]
    if (
        not expected_symbols
        or len(set(expected_symbols)) != len(expected_symbols)
    ):
        raise ValueError("pipeline_modal_expected_symbol_contract_invalid")

    from app.r33_prep_rows import stage_runner
    from app.model_store import _get_bucket
    # R33-NEW-11: the feature, GNN, ModernNCA and MASTER stages read the sealed prep rows, loaded once.
    _with_r33_prep = stage_runner(frozen_pool, payload, payloads, bucket_factory=_get_bucket)

    def _feature() -> list[dict]:
        return _with_r33_prep(_feature_rows)

    def _feature_rows() -> list[dict]:
        raw_chunk_size = payload.get("predict_batch_v2_chunk_size")
        try:
            chunk_size = int(raw_chunk_size or len(payloads) or 1)
        except (TypeError, ValueError):
            chunk_size = len(payloads) or 1
        chunk_size = max(1, chunk_size)
        return predict_stock_v2_chunked_with_metrics(
            payloads,
            chunk_size=chunk_size,
            batch_contract=payload.get("predict_batch_v2_contract") or {},
            pool_snapshot=frozen_pool,
        )

    def _gnn() -> dict:
        if not _is_active("GNN"):
            return _skip("GNN retired by model_pool")
        return _with_r33_prep(lambda: predict_gnn_graphsage_batch(payloads, pool_snapshot=frozen_pool))

    from app.pipeline_prediction_stages import SCOPE, namespace
    stage_journal = SCOPE.get()
    stage_namespace = namespace(payload) if stage_journal is not None else None

    _timexer_receipts: dict[bool, dict] = {}

    def _timexer_predict(*, shadow: bool = False, **kwargs):
        # The validated research recipe is CUDA/high precision. Keep the
        # expensive GPU allocation separate from CPU feature/graph stages.
        # A shadow candidate waits for the GPU only up to its shorter limit.
        gpu_input = {**kwargs, "feature_source": payload.get("timexer_feature_source"),
            "signal_date": payload["run_date"],
            "expected_sessions": payload.get("expected_sessions")}
        if payload.get("timexer_pit_feature_sources"):
            # Only on days with a PIT-trained TimeXer, so legacy stage digests are unchanged.
            gpu_input["pit_feature_sources"] = payload["timexer_pit_feature_sources"]
        result = (stage_journal.gpu(gpu_input, shadow=shadow) if stage_journal is not None
                  else timexer_universal_predict.remote(gpu_input))
        if isinstance(result, dict) and isinstance(result.get("receipt"), dict):
            _timexer_receipts[shadow] = result["receipt"]
        return result["results"]

    def _timexer() -> dict:
        series = _sequence_input("TimeXer")
        if not _is_active("TimeXer") or not series:
            return _sequence_skip("TimeXer")
        results = _timexer_predict(series_list=series, horizon_used=5,
            version=active_versions["TimeXer"], artifact_identity=_artifact_identity("TimeXer"))
        receipt = _timexer_receipts.get(False)
        return {"results":results, "n_input":len(series),
                "n_success":sum(row.get("available") is True for row in results),
                **({"receipt": receipt} if isinstance(receipt, dict) else {})}

    def _dlinear() -> dict:
        series = _sequence_input("DLinear")
        if not _is_active("DLinear") or not series:
            return _sequence_skip("DLinear")
        results = dlinear_batch_predict(
            series_list=series,
            horizon_used=5,
            version=active_versions.get("DLinear", "v1"),
            artifact_identity=_artifact_identity("DLinear"),
        )
        return {"results": results, "n_input": len(series), "n_success": sum(1 for r in results if not r.get("error"))}

    def _patchtst() -> dict:
        series = _sequence_input("PatchTST")
        if not _is_active("PatchTST") or not series:
            return _sequence_skip("PatchTST")
        results = patchtst_batch_predict(
            series_list=series,
            horizon_used=5,
            version=active_versions.get("PatchTST", "v1"),
            artifact_identity=_artifact_identity("PatchTST"),
            signal_date=payload.get("run_date"),
        )
        return {"results": results, "n_input": len(series), "n_success": sum(1 for r in results if not r.get("error"))}

    def _itransformer() -> dict:
        series = _sequence_input("iTransformer")
        if not _is_active("iTransformer") or not series:
            return _sequence_skip("iTransformer")
        results = itransformer_batch_predict(
            series_list=series,
            horizon_used=5,
            version=active_versions.get("iTransformer", "v1"),
            artifact_identity=_artifact_identity("iTransformer"),
            signal_date=payload.get("run_date"),
        )
        return {"results": results, "n_input": len(series), "n_success": sum(1 for r in results if not r.get("error"))}

    def _alstm() -> dict:
        # Alpha360 windows from the payloads' sealed price-capture rows; one row per payload symbol.
        if not _is_active("ALSTM"):
            return _skip("ALSTM retired by model_pool")
        from app.alstm_training import alstm_batch_predict
        entry = (frozen_pool.get("models") or {}).get("ALSTM") or {}
        identity = _artifact_identity("ALSTM")
        if str(entry.get("version") or "") != str(identity.get("version") or ""):
            raise ValueError("pipeline_modal_alstm_pool_identity_mismatch")
        return alstm_batch_predict(
            payloads,
            signal_date=str(payload["run_date"]),
            entry=entry,
            expected_sessions=payload.get("expected_sessions"),
        )

    def _modernnca(alias: str = "ModernNCA") -> dict:
        if not _is_active(alias):
            return _skip(f"{alias} retired by model_pool")
        from app.modernnca_training import modernnca_batch_predict
        entry = (frozen_pool.get("models") or {}).get(alias) or {}
        identity = _artifact_identity(alias)
        if str(entry.get("version") or "") != str(identity.get("version") or ""):
            raise ValueError(f"pipeline_modal_{alias.lower()}_pool_identity_mismatch")
        return _with_r33_prep(
            lambda: modernnca_batch_predict(
                payloads,
                signal_date=str(payload["run_date"]),
                entry={**entry, "model_name": alias},
            )
        )

    def _master(alias: str = "MASTER") -> dict:
        if not _is_active(alias):
            return _skip(f"{alias} retired by model_pool")
        from app.master_training import master_batch_predict
        entry = (frozen_pool.get("models") or {}).get(alias) or {}
        identity = _artifact_identity(alias)
        if str(entry.get("version") or "") != str(identity.get("version") or ""):
            raise ValueError(f"pipeline_modal_{alias.lower()}_pool_identity_mismatch")
        prep_sources = payload.get("r33_feature_prep_sources")
        prep_source = prep_sources.get("base") if isinstance(prep_sources, dict) else None
        return _with_r33_prep(
            lambda: master_batch_predict(
                payloads,
                signal_date=str(payload["run_date"]),
                entry={**entry, "model_name": alias},
                source=prep_source,
            )
        )

    def _active8_sequence_shadows() -> dict:
        return _run_active8_sequence_shadow_candidates(
            candidate_series_by_model=(
                payload.get("active8_shadow_sequence_series_by_model") or {}
            ),
            candidate_entries=frozen_pool.get("active8_shadow_candidates") or {},
            candidate_identities=active8_shadow_identities,
            predictors={
                "DLinear": dlinear_batch_predict,
                "TimeXer": lambda **kwargs: _timexer_predict(shadow=True, **kwargs),
                "PatchTST": lambda **kwargs: patchtst_batch_predict(signal_date=payload.get("run_date"), **kwargs),
                "iTransformer": lambda **kwargs: itransformer_batch_predict(signal_date=payload.get("run_date"), **kwargs),
            },
        )

    stages = {
        "predict_batch_v2": (_feature, True),
        "gnn_graphsage_universal_predict": (_gnn, _is_active("GNN")),
        "dlinear_universal_predict": (_dlinear, _is_active("DLinear")),
        "timexer_universal_predict": (_timexer, _is_active("TimeXer")),
        "patchtst_universal_predict": (_patchtst, _is_active("PatchTST")),
        "itransformer_universal_predict": (_itransformer, _is_active("iTransformer")),
        "alstm_universal_predict": (_alstm, _is_active("ALSTM")),
        "modernnca_universal_predict": (lambda: _modernnca("ModernNCA"), _is_active("ModernNCA")),
        "modernnca_mkt16o_universal_predict": (lambda: _modernnca("ModernNCA_MKT16O"), _is_active("ModernNCA_MKT16O")),
        "master_universal_predict": (lambda: _master("MASTER"), _is_active("MASTER")),
        "master_resid3_universal_predict": (lambda: _master("MASTER_RESID3"), _is_active("MASTER_RESID3")),
        "master_mkt16o_universal_predict": (lambda: _master("MASTER_MKT16O"), _is_active("MASTER_MKT16O")),
        "master_resid3_mkt16o_universal_predict": (lambda: _master("MASTER_RESID3_MKT16O"), _is_active("MASTER_RESID3_MKT16O")),
        "active8_sequence_shadow_predict": (_active8_sequence_shadows, False),
    }
    outputs: dict[str, object] = {}
    timings: dict[str, dict] = {}

    def _run_stage(name: str, fn, required_alpha: bool):
        t0 = time.time()
        print(
            f"[PipelinePredictionBundle] stage_start name={name} required_alpha={required_alpha}",
            flush=True,
        )
        try:
            result = fn()
            status = "skipped" if isinstance(result, dict) and result.get("error") and result.get("results") == [] else "ok"
            timing = {
                "wall_sec": round(time.time() - t0, 3),
                "required_alpha": required_alpha,
                "status": status,
                "error": result.get("error") if isinstance(result, dict) else None,
            }
            print(
                f"[PipelinePredictionBundle] stage_end name={name} status={status} "
                f"wall_sec={timing['wall_sec']}",
                flush=True,
            )
            return name, result, timing
        except Exception as exc:  # noqa: BLE001
            timing = {
                "wall_sec": round(time.time() - t0, 3),
                "required_alpha": required_alpha,
                "status": "exception",
                "error": f"{type(exc).__name__}: {exc}",
            }
            print(
                f"[PipelinePredictionBundle] stage_end name={name} status=exception "
                f"wall_sec={timing['wall_sec']} error={timing['error']}",
                flush=True,
            )
            return name, {"error": f"{type(exc).__name__}: {exc}", "trace": traceback.format_exc()[:2000], "results": []}, timing

    for name, (fn, required_alpha) in stages.items():
        stage_name, result, timing = (stage_journal.cpu(stage_namespace, name,
            lambda: _run_stage(name, fn, required_alpha)) if stage_journal is not None
            else _run_stage(name, fn, required_alpha))
        outputs[stage_name] = result
        timings[stage_name] = timing

    feature_output = outputs.get("predict_batch_v2")
    feature_rows = (
        feature_output.get("results")
        if isinstance(feature_output, dict)
        else feature_output
    )
    if not isinstance(feature_rows, list):
        raise ValueError("pipeline_modal_feature_results_not_list")
    feature_models = [
        name for name in ("LightGBM", "XGBoost", "ExtraTrees", "TabM")
        if _is_active(name)
    ]

    from app.active8_ensemble_runtime import R33_KIND
    r33_bundle = (frozen_pool.get("active8_ensemble") or {}).get("kind") == R33_KIND

    def _assert_exact_rows(
        model_name: str,
        rows: object,
        *,
        expected: list[str] | None = None,
        require_rank: bool = False,
    ) -> None:
        _assert_pipeline_bundle_rows(model_name, rows, expected=expected_symbols if expected is None else expected,
                                     feature_models=feature_models, require_rank=require_rank, r33=r33_bundle)

    _assert_exact_rows("feature", feature_rows, require_rank=True)
    runtime_output_keys = {
        "GNN": "gnn_graphsage_universal_predict",
        "DLinear": "dlinear_universal_predict",
        "TimeXer": "timexer_universal_predict",
        "PatchTST": "patchtst_universal_predict",
        "iTransformer": "itransformer_universal_predict",
        "ALSTM": "alstm_universal_predict",
        "ModernNCA": "modernnca_universal_predict",
        "ModernNCA_MKT16O": "modernnca_mkt16o_universal_predict",
        "MASTER": "master_universal_predict",
        "MASTER_RESID3": "master_resid3_universal_predict",
        "MASTER_MKT16O": "master_mkt16o_universal_predict",
        "MASTER_RESID3_MKT16O": "master_resid3_mkt16o_universal_predict",
    }
    for model_name, output_key in runtime_output_keys.items():
        if not _is_active(model_name):
            continue
        output = outputs.get(output_key)
        rows = output.get("results") if isinstance(output, dict) else None
        model_symbols = _pipeline_runtime_expected_symbols(
            model_name,
            expected_symbols,
            _sequence_input(model_name),
        )
        _assert_exact_rows(model_name, rows, expected=model_symbols)

    elapsed_s = round(time.time() - started, 3)
    feature_wall_sec = float((timings.get("predict_batch_v2") or {}).get("wall_sec") or 0.0)
    try:
        feature_chunk_size = max(1, int(payload.get("predict_batch_v2_chunk_size") or len(payloads) or 1))
    except (TypeError, ValueError):
        feature_chunk_size = len(payloads) or 1
    capacity_status = "healthy" if elapsed_s <= 900 else ("watch" if elapsed_s <= 1800 else "breached")
    capacity_contract = {
        "schema_version": "pipeline-modal-capacity-v1",
        "status": capacity_status,
        "input_count": len(payloads),
        "max_symbols": 2000,
        "feature_chunk_size": feature_chunk_size,
        "feature_chunk_count": math.ceil(len(payloads) / feature_chunk_size) if payloads else 0,
        "feature_symbols_per_sec": round(len(payloads) / feature_wall_sec, 3) if feature_wall_sec > 0 else None,
        "bundle_timeout_sec": 3600,
        "bundle_elapsed_sec": elapsed_s,
        "timeout_headroom_ratio": round(3600 / elapsed_s, 3) if elapsed_s > 0 else None,
        "request_transport": payload.get("request_transport") or {
            "schema_version": "pipeline-modal-inline-request-v1"
        },
    }
    bundle = {
        "schema_version": "pipeline-modal-prediction-bundle-v1",
        "run_date": payload.get("run_date"),
        "run_id": payload.get("run_id"),
        "state_gcs_uri": payload.get("state_gcs_uri"),
        "serving_manifest_digest": serving_manifest_digest,
        "slot_artifact_identities": slot_identities,
        "active_artifact_identities": serving_identities,
        "active8_shadow_artifact_identities": active8_shadow_identities,
        "active_artifact_versions": serving_versions,
        "serving_coverage": coverage,
        "modal_source_sha": modal_source_sha,
        "elapsed_s": elapsed_s,
        "predict_batch_v2_results": (outputs.get("predict_batch_v2") or {}).get("results") if isinstance(outputs.get("predict_batch_v2"), dict) else (outputs.get("predict_batch_v2") or []),
        "predict_batch_v2_raw": outputs.get("predict_batch_v2") or {},
        "gnn_graphsage_raw": outputs.get("gnn_graphsage_universal_predict") or {"results": []},
        "dlinear_raw": outputs.get("dlinear_universal_predict") or {"results": []},
        "timexer_raw": outputs.get("timexer_universal_predict") or {"results": []},
        "patchtst_raw": outputs.get("patchtst_universal_predict") or {"results": []},
        "itransformer_raw": outputs.get("itransformer_universal_predict") or {"results": []},
        "alstm_raw": outputs.get("alstm_universal_predict") or {"results": []},
        "modernnca_raw": outputs.get("modernnca_universal_predict") or {"results": []},
        "modernnca_mkt16o_raw": outputs.get("modernnca_mkt16o_universal_predict") or {"results": []},
        "master_raw": outputs.get("master_universal_predict") or {"results": []},
        "master_resid3_raw": outputs.get("master_resid3_universal_predict") or {"results": []},
        "master_mkt16o_raw": outputs.get("master_mkt16o_universal_predict") or {"results": []},
        "master_resid3_mkt16o_raw": outputs.get("master_resid3_mkt16o_universal_predict") or {"results": []},
        "active8_sequence_shadow_raw": outputs.get("active8_sequence_shadow_predict")
        or {
            "schema_version": "active8-sequence-shadow-bundle-v1",
            "production_effect": False,
            "vote_weight": 0.0,
            "candidates": {},
        },
        "stage_timings": timings,
        "sequence_dataset": payload.get("sequence_dataset_meta") or {},
        "sequence_input_contract": payload.get("sequence_input_contract") or {},
        "n_input": len(payloads),
        "capacity_contract": capacity_contract,
        "request_transport": payload.get("request_transport") or {},
    }
    return bundle


def _pipeline_prediction_bundle_impl(payload: dict) -> dict:
    """One parent publication, including separately identified NAV predictions."""
    import time
    from app.paired_nav_inference import run_candidate_bundles
    from app.paired_nav_atomic_inference import run_atomic_slates, atomic_inference_failure, ATOMIC_RESULT_SCHEMA
    from app.pipeline_prediction_stages import SCOPE
    journal = SCOPE.get()
    saved, _ = journal.store.read(journal.root + '/cpu/final/publication') if journal else (None, 0)
    if saved is not None:
        bundle = saved['value']
        bundle['callback_status'] = _post_pipeline_prediction_callback(payload, bundle, bundle['elapsed_s'])
        return bundle
    started = time.monotonic()
    bundle = _compute_pipeline_prediction_bundle(payload)
    try:
        nav = run_candidate_bundles(payload, compute=_compute_pipeline_prediction_bundle)
    except Exception as exc:
        nav = {'schema_version': 'paired-nav-l3-inference-v1', 'status': 'failed',
               'production_effect': False, 'error_type': type(exc).__name__, 'bundles': {}}
    if nav is not None:
        bundle['paired_nav_l3_inference'] = nav
    try:
        atomic = run_atomic_slates(payload, compute=_compute_pipeline_prediction_bundle, formal_bundle=bundle)
    except Exception as exc:
        atomic = {'schema_version': ATOMIC_RESULT_SCHEMA, 'status': 'failed',
                  'production_effect': False, 'nav_maturity_credit': 0, 'promotion_allowed': False,
                  **atomic_inference_failure(exc), 'slates': {}}
    if atomic is not None:
        bundle['paired_nav_atomic_inference'] = atomic
    if nav is not None or atomic is not None:
        bundle['elapsed_s'] = round(time.monotonic() - started, 3)
        capacity = bundle.get('capacity_contract')
        if isinstance(capacity, dict):
            elapsed = bundle['elapsed_s']
            capacity['status'] = 'healthy' if elapsed <= 900 else ('watch' if elapsed <= 1800 else 'breached')
            capacity['bundle_elapsed_sec'] = elapsed
            capacity['timeout_headroom_ratio'] = round(capacity['bundle_timeout_sec'] / elapsed, 3) if elapsed > 0 else None
    from app.pipeline_prediction_stages import SCOPE
    journal = SCOPE.get()
    if journal is not None:
        bundle["elapsed_s"] = round(journal.elapsed(), 3)
        capacity = bundle.get("capacity_contract")
        if isinstance(capacity, dict):
            elapsed = bundle["elapsed_s"]
            capacity.update(bundle_elapsed_sec=elapsed,
                status="healthy" if elapsed <= 900 else ("watch" if elapsed <= 1800 else "breached"),
                timeout_headroom_ratio=round(capacity["bundle_timeout_sec"] / elapsed, 3) if elapsed else None)
    def publish():
        bundle["durable_handoff"] = _persist_pipeline_prediction_bundle(payload, bundle)
        return bundle
    # Redelivered continuations send exactly the same immutable final artifact.
    bundle = journal.cpu('final', 'publication', publish) if journal is not None else publish()
    bundle["callback_status"] = _post_pipeline_prediction_callback(payload, bundle, bundle['elapsed_s'])
    return bundle


def _cancel_gpu_call(function_call_id: str) -> None:
    """Best effort: drop a GPU request that outlived its queue limit."""
    modal.FunctionCall.from_id(function_call_id).cancel()


@app.function(
    cpu=4,
    memory=8192,
    timeout=3600,
    min_containers=0,
    scaledown_window=900,
    max_containers=2,
)
def pipeline_prediction_bundle(payload: dict) -> dict:
    """Run Modal predictions and always close the parent pipeline on terminal failure."""
    import time

    started = time.time()
    callback_payload = payload or {}
    journal = None
    try:
        # Hydration reads the generation-bound request artifact from GCS, so
        # initialize the Modal GCS credential contract before that first read.
        _setup_env()
        hydrated_payload = _hydrate_pipeline_prediction_request_reference(callback_payload)
        callback_payload = hydrated_payload
        from app.pipeline_prediction_stages import Journal, GCSStore, Suspended, REF_SCHEMA
        from app.pipeline_stage_telemetry import observe_prediction
        if payload.get('schema_version') != REF_SCHEMA:
            with observe_prediction(hydrated_payload):
                return _pipeline_prediction_bundle_impl(hydrated_payload)
        from google.cloud import storage
        journal = Journal(GCSStore(storage.Client().bucket(_get_gcs_bucket_name())), payload,
                          cancel=_cancel_gpu_call)
        try:
            with journal.driver(), observe_prediction(hydrated_payload):
                result = _pipeline_prediction_bundle_impl(hydrated_payload)
                if result.get('callback_status', {}).get('status') == 'ok':
                    journal.store.put(journal.root + '/terminal', {'status': 'callback_accepted'})
                return result
        except Suspended as pending:
            # Release the driver lease before dispatch; the CPU call returns immediately.
            # A queued request is reused, never re-sent; only a missing receipt re-sends
            # the same token (bounded), and execution CAS runs it once.
            if pending.dispatch is not None:
                try:
                    call = timexer_universal_predict.spawn(pending.dispatch)
                except Exception:
                    # An RPC failure does not prove rejection. The durable claim
                    # remains fenced; the existing watchdog recovers expired work.
                    call = None
                if call is not None:
                    try:
                        journal.dispatched(pending.dispatch, call.object_id)
                    except Exception as exc:
                        print(f"[PipelinePredictionBundle] gpu_dispatch_receipt_failed {type(exc).__name__}",
                              flush=True)
            return {'status': 'waiting_gpu', 'run_id': payload['run_id'],
                'stage_root': journal.root, 'elapsed_s': round(journal.elapsed(), 3)}
    except Exception as exc:
        callback = _post_pipeline_prediction_error_callback(
            callback_payload,
            exc,
            round(time.time() - started, 3),
        )
        if callback.get("status") != "ok":
            raise RuntimeError(f"pipeline_modal_error_callback_unclosed:{callback}") from exc
        if journal is not None:
            journal.store.put(journal.root + '/terminal', {'status': 'error_callback_accepted'})
        raise




@app.function(
    cpu=1,
    memory=2048,
    timeout=300,
    min_containers=0,
    scaledown_window=900,
    max_containers=2,
)
def strategy_similarity_evidence(payload: dict) -> dict:
    """L1.25 strategy similarity graph evidence owned by Modal/Python."""
    _setup_env()
    from app.strategy_similarity_evidence import build_strategy_similarity_evidence

    return build_strategy_similarity_evidence(payload or {})


@app.function(
    cpu=2,
    memory=8192,
    timeout=900,
    min_containers=0,
    scaledown_window=900,
    max_containers=1,
)
def gnn_graphsage_universal_predict(payload: dict) -> dict:
    """Full-universe GraphSAGE prediction for the GNN alpha family."""
    _setup_env()
    from app.batch_prediction import predict_gnn_graphsage_batch

    return predict_gnn_graphsage_batch(payload.get("payloads") or [])


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=16384,
    gpu="L4",
    timeout=7200,
    scaledown_window=60,
    max_containers=1,
)
def train_gnn_graphsage_universal(payload: dict) -> dict:
    """Formal GraphSAGE artifact training and model_pool registration."""
    billing_start = _input_billing_start()
    try:
        _setup_env()
        cache_receipt = _prepare_training_input_cache_for_payload(payload)
        from app.gnn_training import train_graphsage_universal

        result = train_graphsage_universal(payload or {})
        result["training_input_cache"] = cache_receipt
        result["container_elapsed_s"] = _container_elapsed_s(billing_start)
    except BaseException as exc:
        _tag_container_time(exc, billing_start)  # still raised as before
        raise
    return result


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=16384,
    gpu="L4",
    timeout=7200,
    scaledown_window=60,
    max_containers=1,
)
def train_tabm_universal(payload: dict) -> dict:
    """Formal TabM torch artifact training and model_pool registration."""
    billing_start = _input_billing_start()
    try:
        _setup_env()
        cache_receipt = _prepare_training_input_cache_for_payload(payload)
        from app.tabm_training import train_tabm_universal as _train_tabm_universal
    except BaseException as exc:
        _tag_container_time(exc, billing_start)  # still raised as before
        raise

    try:
        result = _train_tabm_universal(payload or {})
        result["training_input_cache"] = cache_receipt
        result["container_elapsed_s"] = _container_elapsed_s(billing_start)
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_tabm_universal",
                "training_input_cache": cache_receipt, "container_elapsed_s": _container_elapsed_s(billing_start)}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=32768,                # prep rows (2.4M) + Alpha360 panel + the 200k-row norm sample (float64 360 cols).
    gpu="L4",
    timeout=10800,               # early stop (patience 20) of up to 200 epochs; the research fold stopped at 21.
    scaledown_window=60,
    max_containers=2,            # one fold per concurrent walk-forward window.
)
def train_alstm_universal(payload: dict) -> dict:
    """Formal ALSTM (Alpha360 window) fold OOF or deployment full fit (Wei 2026-12-06)."""
    billing_start = _input_billing_start()
    try:
        _setup_env()
        cache_receipt = _prepare_training_input_cache_for_payload(payload)
        from app.alstm_training import train_alstm_universal as _train_alstm_universal
    except BaseException as exc:
        _tag_container_time(exc, billing_start)
        raise
    try:
        result = _train_alstm_universal(payload or {})
        result["training_input_cache"] = cache_receipt
        result["container_elapsed_s"] = _container_elapsed_s(billing_start)
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_alstm_universal",
                "training_input_cache": cache_receipt, "container_elapsed_s": _container_elapsed_s(billing_start)}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=32768,
    gpu="L4",
    timeout=7200,
    scaledown_window=60,
    max_containers=2,
)
def train_modernnca_universal(payload: dict) -> dict:
    """Formal ModernNCA (pool + mkt16 + RG + metric bank) fold OOF or deployment full fit (Card #713-D2/D4)."""
    billing_start = _input_billing_start()
    try:
        _setup_env()
        cache_receipt = _prepare_training_input_cache_for_payload(payload)
        from app.modernnca_training import train_modernnca_universal as _train_modernnca_universal
    except BaseException as exc:
        _tag_container_time(exc, billing_start)
        raise
    try:
        result = _train_modernnca_universal(payload or {})
        result["training_input_cache"] = cache_receipt
        result["container_elapsed_s"] = _container_elapsed_s(billing_start)
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_modernnca_universal",
                "training_input_cache": cache_receipt, "container_elapsed_s": _container_elapsed_s(billing_start)}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=32768,
    gpu="L4",
    timeout=10800,
    scaledown_window=60,
    max_containers=2,
)
def train_master_universal(payload: dict) -> dict:
    """Formal MASTER (28ch x T20 + mkt16 gate, 5d / Resid3) fold OOF or deployment full fit (Card #713-D3/D4)."""
    billing_start = _input_billing_start()
    try:
        _setup_env()
        cache_receipt = _prepare_training_input_cache_for_payload(payload)
        from app.master_training import train_master_universal as _train_master_universal
    except BaseException as exc:
        _tag_container_time(exc, billing_start)
        raise
    try:
        result = _train_master_universal(payload or {})
        result["training_input_cache"] = cache_receipt
        result["container_elapsed_s"] = _container_elapsed_s(billing_start)
        return result
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_master_universal",
                "training_input_cache": cache_receipt, "container_elapsed_s": _container_elapsed_s(billing_start)}


@app.function(
    cpu=1,
    memory=4096,                 # prep: build_feature_matrix; an R33 1532-session batch peaked at 1.7 GB.
    timeout=600,                 # 10 min per batch
    scaledown_window=60,
    max_containers=3,            # Parallel prep batches.
)
def prep_universal_batch(payload: dict) -> dict:
    """Prepare universal feature batch and persist npz artifacts."""
    import time
    deadline = time.monotonic() + 600 * 0.9  # PIT variants never risk this function's timeout.
    _setup_env()
    from app.use_cases import prep_universal_batch_with_variants as _prep, UniversalPrepRequest
    try:
        req = UniversalPrepRequest(**payload)
        return _prep(req, deadline=deadline)
    except Exception as e:
        return {"error": str(e), "batch_index": payload.get("batch_index", -1)}


# ~23 nightly batches of ~60 s each: 8 containers finish in three waves instead of eight.
# Prep only touches GCS and the controller callback. An R33 1532-session batch peaked at 1.7 GB.
@app.function(cpu=1, memory=4096, timeout=1900, scaledown_window=60, max_containers=8)
def prep_universal_batch_event(payload: dict) -> dict:
    """Prepare one immutable batch, publish completion, notify the pipeline."""
    import time
    deadline = time.monotonic() + 1900 * 0.9  # PIT variants never risk this function's timeout.
    _setup_env()
    from google.cloud import storage
    from app.pipeline_input_prep import execute_event
    from app.use_cases import prep_universal_batch_with_variants as prepare, UniversalPrepRequest
    return execute_event(payload, bucket=storage.Client().bucket(payload['bucket']),
        prep=lambda request: prepare(UniversalPrepRequest(**request), deadline=deadline), token=_controller_callback_token(),
        input_id=modal.current_input_id(), function_call_id=modal.current_function_call_id())


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    gpu="L4",                    # Sequence training can use GPU; tree-only groups run in CPU split jobs.
    memory=4096,
    timeout=7200,
    scaledown_window=60,
    max_containers=1,
)
def train_universal_from_gcs(payload: dict) -> dict:
    """Train all universal models from prepared GCS batches.

    Compatibility single-container path for Cloud Run direct train calls.
    """
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    try:
        req = UniversalTrainRequest(**payload)
        train_result = _train(req)
        train_result["training_input_cache"] = cache_receipt
    except Exception as e:
        return {"error": str(e), "type": "universal", "training_input_cache": cache_receipt}

    # Auto-trigger SHAP dashboard (Modal internal, no Cloud Run dependency)
    auto_audit = payload.get("auto_audit", True)
    if auto_audit and "error" not in train_result:
        try:
            shap_mode = str(
                payload.get("shap_audit_mode")
                or os.environ.get("UNIVERSAL_SHAP_AUDIT_MODE", "deferred")
            ).strip().lower()
            print(f"[TrainUniversal] Auto-triggering SHAP dashboard audit mode={shap_mode}...")
            if shap_mode == "inline":
                shap_result = shap_feature_audit.remote({"shap_samples": 10000})
                train_result["shap_result"] = shap_result
                print(f"[TrainUniversal] SHAP done: {shap_result.get('keep_count', '?')} features kept")
            else:
                shap_feature_audit.spawn({"shap_samples": 10000})
                train_result["shap_result"] = {"status": "deferred", "mode": "spawn"}
        except Exception as e:
            print(f"[TrainUniversal] SHAP auto-trigger failed (non-blocking): {e}")
            train_result["shap_error"] = str(e)

    return train_result


# Split training: tree models run on CPU; sequence models use their own artifact paths.

@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=4096,
    timeout=5400,
    scaledown_window=60,
    max_containers=4,
)
def train_tree_model(payload: dict) -> dict:
    """CPU-only: one governed tree ensemble member for opt-in fan-out."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    try:
        req = UniversalTrainRequest(**payload)
        result = _train(req)
        result["training_input_cache"] = cache_receipt
        return result
    except Exception as e:
        return {
            "error": str(e),
            "type": "tree_model",
            "tree_split_model": payload.get("tree_split_model"),
            "training_input_cache": cache_receipt,
        }


@app.function(
    cpu=1,
    memory=1024,
    timeout=1800,
    scaledown_window=60,
    max_containers=2,
)
def train_tree_models_split_parent(payload: dict) -> dict:
    """Low-memory reducer for split tree retrain children."""
    _setup_env()
    from app.training_finalizer import reduce_tree_model_child_results
    from app.training_policy import build_tree_model_child_payloads
    try:
        child_payloads = build_tree_model_child_payloads(payload)
        print(
            "[TrainTreeSplitParent] spawning children="
            f"{list(child_payloads.keys())} version={payload.get('output_model_version')}"
        )
        from app.training_call_journal import release_journal
        journal = release_journal(payload, scope="tree_children", bucket_name=_get_gcs_bucket_name())
        handles = {
            model_name: (journal.spawn(model_name, train_tree_model.spawn, child_payload)
                         if journal is not None else train_tree_model.spawn(child_payload))
            for model_name, child_payload in child_payloads.items()
        }
        child_results = {
            model_name: handle.get()
            for model_name, handle in handles.items()
        }
        combined_artifact, artifact_error = _combine_tree_child_oos_artifacts(child_results, payload)
        reduced = reduce_tree_model_child_results(
            child_results,
            combined_oos_artifact=combined_artifact,
            oos_artifact_error=artifact_error,
            required_models=list(child_payloads),
        )
        print(
            "[TrainTreeSplitParent] reduced children="
            f"{list(child_results.keys())} error={reduced.get('error')}"
        )
        return reduced
    except Exception as e:
        return {"error": str(e), "type": "tree_models_split_parent"}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=4096,
    timeout=5400,                # 90 min for four tree models sequentially on CPU.
    scaledown_window=60,
    max_containers=1,
)
def train_tree_models(payload: dict) -> dict:
    """CPU-only: LightGBM + XGBoost + ExtraTrees."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    from app.training_finalizer import reduce_tree_model_child_results
    from app.training_policy import build_group_train_payload, build_tree_model_child_payloads
    try:
        if _tree_model_split_enabled(payload):
            child_payloads = build_tree_model_child_payloads(payload)
            from app.training_call_journal import release_journal
            journal = release_journal(payload, scope="tree_children", bucket_name=_get_gcs_bucket_name())
            handles = {
                model_name: (journal.spawn(model_name, train_tree_model.spawn, child_payload)
                             if journal is not None else train_tree_model.spawn(child_payload))
                for model_name, child_payload in child_payloads.items()
            }
            child_results = {
                model_name: handle.get()
                for model_name, handle in handles.items()
            }
            combined_artifact, artifact_error = _combine_tree_child_oos_artifacts(child_results, payload)
            return reduce_tree_model_child_results(
                child_results,
                combined_oos_artifact=combined_artifact,
                oos_artifact_error=artifact_error,
                required_models=list(child_payloads),
            )
        req = UniversalTrainRequest(**build_group_train_payload(payload, "tree"))
        result = _train(req)
        result["training_input_cache"] = cache_receipt
        return result
    except Exception as e:
        return {"error": str(e), "type": "tree_models", "training_input_cache": cache_receipt}


# R33 expanding fold (2.36M rows x 131) peaked at 11.3 GiB while loading its 23 prep batches.
@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=16384,
    timeout=3600,   # 60 min per window for tree models on short train windows.
    scaledown_window=60,
    max_containers=3,   # allow 3 windows in parallel for tree path
)
def train_wf_tree_window(payload: dict) -> dict:
    """CPU-only walk-forward: LightGBM + XGBoost + ExtraTrees for one window.

    payload: window_id, train_start, train_end, test_start, test_end, batch_count,
             feature_pool_path (2026-04-19 N2: per-window pool to eliminate look-ahead)
    """
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    try:
        # app.wf_tree_fold: the same request fields a research tree arm (app.research_tree) trains on.
        from app.wf_tree_fold import wf_tree_request_fields
        req = UniversalTrainRequest(**wf_tree_request_fields(payload))
        result = _train(req)
        result["training_input_cache"] = cache_receipt
        return result
    except Exception as e:
        import traceback
        return {
            "error": str(e),
            "trace": traceback.format_exc()[:2000],
            "window_id": payload.get("window_id"),
            "type": "wf_tree",
            "training_input_cache": cache_receipt,
        }


# W4(a) market-conditioner challengers (app.market_conditioner): own functions and container pools,
# so they never queue behind or ahead of the release models (R3). OOF only; no full-fit.
# 12/06: 900 s timed out on the sequential capture reads (now prefetched in parallel); 1800 s is headroom.
@app.function(cpu=2, memory=4096, timeout=1800, scaledown_window=60, max_containers=1)
def build_market_conditioner_block(payload: dict) -> dict:
    """Market blocks from the prep's sealed capture, off the 1-CPU/2-GB orchestrator."""
    _setup_env()
    from google.cloud import storage
    from app.market_conditioner import build_blocks
    return build_blocks(storage.Client().bucket(_get_gcs_bucket_name()), payload["prep_manifest"])


@app.function(cpu=2, memory=4096, timeout=1800, scaledown_window=60, max_containers=1)
def precheck_market_conditioner_release(payload: dict) -> dict:
    """N13 pre-seal precheck (read-only): can each servable challenger's arm build and cover its
    full-fit block from the release prep? payload: dataset_snapshot {manifest_path, manifest_checksum},
    through (the full-fit's last signal date), optional aliases. Never reads OOF performance."""
    _setup_env()
    from google.cloud import storage
    from app.market_conditioner_release import market_challenger_block_precheck
    return market_challenger_block_precheck(
        storage.Client().bucket(_get_gcs_bucket_name()), payload.get("dataset_snapshot"),
        through=str(payload.get("through") or ""), aliases=payload.get("aliases"))


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=16384,        # apply_block copies the prep matrix twice; the R33 mkt16 fold peaked at 12.0 GiB.
    timeout=3600,
    scaledown_window=60,
    max_containers=21,   # 6 tree slots x 7 folds in two waves; separate from train_wf_tree_window's 3.
)
def train_wf_tree_market_challenger(payload: dict) -> dict:
    """One tree model, one market arm, one fold; OOF under the slot alias."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.market_conditioner import challenger_identity, tree_challenger_result, tree_request_fields
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    try:
        identity = challenger_identity(payload)
        result = _train(UniversalTrainRequest(**tree_request_fields(payload, identity)), market_conditioner=identity)
        return {**tree_challenger_result(result, identity), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"error": str(e)[:2000], "type": "wf_tree_market_challenger", "training_input_cache": cache_receipt}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=16384,
    gpu="L4",
    timeout=3600,
    scaledown_window=60,
    max_containers=7,   # GpuGate: one input while the champion runs, TAIL_GPU_PARALLEL once it is done.
)
def train_tabm_market_challenger(payload: dict) -> dict:
    """TabM, one market arm, one fold; OOF under the slot alias."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.market_conditioner import challenger_identity, tabm_challenger_payload, tabm_challenger_result
    from app.tabm_training import train_tabm_universal as _train_tabm_universal
    try:
        identity = challenger_identity(payload)
        result = _train_tabm_universal(tabm_challenger_payload(payload, identity), market_conditioner=identity)
        return {**tabm_challenger_result(result, identity), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"error": str(e)[:2000], "type": "tabm_market_challenger", "training_input_cache": cache_receipt}


# N13: full-fit of a servable market-conditioner challenger the roster selection admitted. Own
# functions, so a challenger never queues in the release tree group's one container.
@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=16384,        # as train_wf_tree_market_challenger: apply_block copies the prep matrix.
    timeout=5400,        # as train_tree_models (R33 full-fit tree: holdout fit + full-history refit).
    scaledown_window=60,
    max_containers=6,    # the six tree challengers of S in parallel.
)
def train_tree_market_challenger_release(payload: dict) -> dict:
    """One tree challenger full-fit: the base family on the release payload plus its arm, saved
    and registered under the alias (app.market_conditioner_release)."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.market_conditioner_release import release_identity, release_result
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    alias = str(payload.get("oof_model_alias") or "")
    try:
        identity = release_identity(alias, payload.get("market_conditioner") or {})
        fields = {key: value for key, value in payload.items() if key != "market_conditioner"}
        result = _train(UniversalTrainRequest(**fields), market_conditioner=identity)
        return {**release_result(alias, result), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"model": alias, "error": str(e)[:2000], "type": "tree_market_challenger_release",
                "training_input_cache": cache_receipt}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=16384,
    gpu="L4",
    timeout=7200,        # as train_tabm_universal.
    scaledown_window=60,
    max_containers=3,    # the three TabM challengers of S in parallel.
)
def train_tabm_market_challenger_release(payload: dict) -> dict:
    """TabM challenger full-fit under the alias (app.market_conditioner_release)."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.market_conditioner_release import release_identity, release_result
    from app.tabm_training import train_tabm_universal as _train_tabm_universal
    alias = str(payload.get("oof_model_alias") or "")
    try:
        identity = release_identity(alias, payload.get("market_conditioner") or {})
        fields = {key: value for key, value in payload.items() if key != "market_conditioner"}
        result = _train_tabm_universal(fields, market_conditioner=identity)
        return {**release_result(alias, result), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"model": alias, "error": str(e)[:2000], "type": "tabm_market_challenger_release",
                "training_input_cache": cache_receipt}


# Wei 2026-12-06: data-variant challengers (app.variant_challengers, LightGBM_NOETF). Fold OOF and full-fit on
# their own functions, so a variant never queues in train_wf_tree_window's or the release tree group's containers.
@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    # As train_research_arm_cpu, which ran this transform (LightGBM_NOETF) on the 11/5 cohort's folds.
    cpu=8,
    memory=24576,
    timeout=3600,
    scaledown_window=60,
    max_containers=7,   # one per fold
)
def train_wf_tree_variant_challenger(payload: dict) -> dict:
    """One tree data variant, one fold; OOF under the slot alias."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.variant_challengers import fold_request_fields, fold_result, identity
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    try:
        ident = identity(payload, release=False)
        result = _train(UniversalTrainRequest(**fold_request_fields(payload, ident)), variant_challenger=ident)
        return {**fold_result(result, ident), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"error": str(e)[:2000], "type": "wf_tree_variant_challenger", "training_input_cache": cache_receipt}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=8,
    memory=24576,
    timeout=5400,        # as train_tree_models (R33 full-fit tree: holdout fit + full-history refit).
    scaledown_window=60,
    max_containers=2,
)
def train_tree_variant_challenger_release(payload: dict) -> dict:
    """One tree data-variant full-fit: the base family on the release payload plus its transform, saved and
    registered under the alias (app.variant_challengers)."""
    _setup_env()
    cache_receipt = _prepare_training_input_cache_for_payload(payload)
    from app.variant_challengers import identity, release_result
    from app.use_cases import train_universal_from_gcs as _train, UniversalTrainRequest
    alias = str(payload.get("oof_model_alias") or "")
    try:
        ident = identity(payload, release=True)
        result = _train(UniversalTrainRequest(**payload), variant_challenger=ident)
        return {**release_result(alias, result), "training_input_cache": cache_receipt}
    except Exception as e:
        return {"model": alias, "error": str(e)[:2000], "type": "tree_variant_challenger_release",
                "training_input_cache": cache_receipt}


@app.function(
    cpu=1,
    memory=2048,
    timeout=300,   # 5 min for market-level HMM.
    scaledown_window=60,
    max_containers=3,
)
def train_wf_hmm_window(payload: dict) -> dict:
    """Train HMM on historical window and save snapshot to walk_forward/w{id}/."""
    _setup_env()
    from app.regime import RegimeDetector, build_market_feature_matrix
    from app.hmm_input_contract import CONTRACT_HASH, validate_environment
    try:
        window_id = payload["window_id"]
        train_end = payload["train_end"]
        market_env = payload["market_env"]
        # KD-03: the env is cut at the window's last qualified session; anything later is lookahead.
        input_date = str(market_env.get("requested_run_date") or "")
        if input_date and input_date > train_end:
            return {"error": f"HMM_WINDOW_LOOKAHEAD:{input_date}>{train_end}", "window_id": window_id}
        # A broken contract (version, checksum, missing field) is an error, never "too little history":
        # build_market_feature_matrix swallows these and would report them as got 0.
        try:
            validate_environment(market_env)
        except (ValueError, KeyError, TypeError) as exc:
            return {"error": f"HMM_INPUT_INVALID:{type(exc).__name__}:{exc}", "window_id": window_id}

        feat_mat = build_market_feature_matrix(market_env)
        if feat_mat is None or len(feat_mat) < 30:
            return {
                "status": "not_trained",
                "reason": f"insufficient_pit_history:got {len(feat_mat) if feat_mat is not None else 0}, need >=30",
                "history_days": len(feat_mat) if feat_mat is not None else 0,
                "hmm_input_date": input_date or None,
                "window_id": window_id,
            }

        detector = RegimeDetector().fit(feat_mat, input_contract=CONTRACT_HASH,
                                        training_input_checksum=market_env["hmm_input_checksum"])
        if not detector._trained:
            return {"error": "HMM fit did not converge", "window_id": window_id}

        gcs_prefix = f"walk_forward/w{window_id}"
        cohort_id = str(payload.get("cohort_id") or "").strip()
        digest_source_ref = f"{cohort_id}:w{window_id}" if cohort_id else f"train_wf_hmm_window:w{window_id}"
        saved = detector.save_to_gcs(
            gcs_prefix=gcs_prefix,
            extra_metadata={
                "window_id": window_id,
                "train_end": train_end,
                "hmm_input_date": input_date,
                "history_days": len(feat_mat),
            },
            digest_source_ref=digest_source_ref,
        )
        identity = getattr(detector, "saved_artifact_identity", None) or {}
        return {
            "window_id": window_id,
            "gcs_prefix": gcs_prefix,
            "n_components": detector.n_components,
            "history_days": len(feat_mat),
            "hmm_input_date": input_date,
            "saved": saved,
            "artifact_path": identity.get("artifact_path"),
            "artifact_generation": identity.get("generation"),
            "artifact_sha256": identity.get("sha256"),
            "digest_registration": identity.get("digest_registration"),
        }
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "window_id": payload.get("window_id")}


def _load_verified_oof_resume_windows(
    payload: dict,
    *,
    bucket,
    requested_windows: list[dict],
    models: list[str],
) -> tuple[dict[int, dict], dict | None]:
    """Verify parent fold artifacts before any retraining is spawned."""
    resume_path = str(payload.get("resume_manifest_path") or "").strip()
    if not resume_path:
        return {}, None

    import hashlib
    import io
    import json
    import numpy as np

    parent_raw = bucket.blob(resume_path).download_as_bytes()
    parent = json.loads(parent_raw.decode("utf-8"))
    unsigned = {key: value for key, value in parent.items() if key != "manifest_checksum"}
    expected_manifest_checksum = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    if parent.get("schema_version") != "active8-oof-cohort-manifest-v5":
        raise ValueError("active8_oof_resume_manifest_schema_invalid")
    if parent.get("manifest_checksum") != expected_manifest_checksum:
        raise ValueError("active8_oof_resume_manifest_checksum_mismatch")
    if parent.get("status") != "ready" or parent.get("generation_mode") != "purged_oof":
        raise ValueError("active8_oof_resume_manifest_not_ready")
    if list(parent.get("model_set") or []) != list(models):
        raise ValueError("active8_oof_resume_model_set_mismatch")
    expected_target = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
    from app.formal_feature_contract import cohort_semantic
    expected_feature_semantic = cohort_semantic(parent)
    if cohort_semantic(payload) != expected_feature_semantic:
        raise ValueError("active8_oof_resume_profile_mismatch")
    expected_imputation_semantic = "prior_252_row_median_then_zero_v2"
    producer_source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
    if len(producer_source_sha) != 40 or any(char not in "0123456789abcdef" for char in producer_source_sha):
        raise ValueError("active8_oof_resume_source_sha_missing")
    prep_lineage = parent.get("prep_manifest") or {}
    if (
        prep_lineage.get("feature_semantic_version") != expected_feature_semantic
        or prep_lineage.get("feature_imputation_semantic") != expected_imputation_semantic
    ):
        raise ValueError("active8_oof_resume_feature_lineage_mismatch")
    if parent.get("target_semantic_version") != expected_target:
        raise ValueError("active8_oof_resume_target_semantic_mismatch")
    if parent.get("score_semantic_version") != "same-market-same-date-average-tie-percentile-rank-v2":
        raise ValueError("active8_oof_resume_score_semantic_mismatch")
    parent_prep_prefix = str(parent.get("prep_gcs_prefix") or "").rstrip("/")
    parent_prep_checksum = str((parent.get("prep_manifest") or {}).get("manifest_checksum") or "")
    parent_sequence_prefix = str(parent.get("sequence_gcs_prefix") or "").rstrip("/")
    parent_sequence_checksum = str((parent.get("sequence_manifest") or {}).get("artifact_checksum") or "")
    if (
        not parent_prep_prefix
        or len(parent_prep_checksum) != 64
        or not parent_sequence_prefix
        or len(parent_sequence_checksum) != 64
    ):
        raise ValueError("active8_oof_resume_parent_input_lineage_missing")

    from services.active8_release_model_profiles import (
        MODEL_PROFILE_SCHEMA_VERSION,
        model_profile as active8_model_profile,
    )
    resume_profile_schema = str(
        payload.get("model_profile_schema_version")
        or parent.get("model_profile_schema_version")
        or MODEL_PROFILE_SCHEMA_VERSION
    )
    expected_gnn_n_seeds: int | None = None
    if "GNN" in models:
        try:
            gnn_req = active8_model_profile("GNN", schema_version=resume_profile_schema).get("required_effective_config") or {}
            if gnn_req.get("n_seeds") is not None:
                expected_gnn_n_seeds = int(gnn_req["n_seeds"])
        except ValueError:
            expected_gnn_n_seeds = None

    requested_by_split = {
        (
            str(window["train_start"]), str(window["train_end"]),
            str(window["test_start"]), str(window["test_end"]),
        ): window
        for window in requested_windows
    }
    from services.oof_fold_lineage import verified_fold_producer_sha
    fold_source_cache: dict = {}
    reused: dict[int, dict] = {}
    parent_cohort_id = str(parent.get("cohort_id") or "")
    parent_manifest_checksum = str(parent["manifest_checksum"])
    for parent_window in parent.get("windows") or []:
        fold_producer_source_sha = verified_fold_producer_sha(
            parent, parent_window, bucket=bucket, cache=fold_source_cache,
        )
        train_range = list(parent_window.get("train_range") or [None, None])
        test_range = list(parent_window.get("test_range") or [None, None])
        split = tuple(str(value or "") for value in (*train_range, *test_range))
        requested = requested_by_split.get(split)
        if requested is None:
            raise ValueError(f"active8_oof_resume_fold_split_mismatch:{split}")
        window_id = int(requested["window_id"])
        fold_id = f"w{window_id}"
        source_fold_id = str(
            parent_window.get("source_fold_id") or f"w{int(parent_window['window_id'])}"
        )
        source_cohort_id = str(parent_window.get("source_cohort_id") or parent_cohort_id)
        source_manifest_checksum = str(
            parent_window.get("source_manifest_checksum") or parent_manifest_checksum
        )
        metrics = parent_window.get("model_metrics") or {}
        for model_name in models:
            model = metrics.get(model_name) or {}
            artifact_path = str(model.get("oof_artifact") or "")
            artifact_checksum = str(model.get("artifact_checksum") or "")
            if model.get("status") != "ready" or not artifact_path or len(artifact_checksum) != 64:
                raise ValueError(f"active8_oof_resume_model_missing:{fold_id}:{model_name}")
            try:
                coverage = float(model.get("coverage"))
            except (TypeError, ValueError):
                raise ValueError(
                    f"active8_oof_resume_coverage_missing:{fold_id}:{model_name}"
                ) from None
            if not math.isfinite(coverage) or coverage < 0.0 or coverage > 1.0:
                raise ValueError(
                    f"active8_oof_resume_coverage_invalid:{fold_id}:{model_name}"
                )
            coverage_semantics = str(
                model.get("coverage_gate_semantics") or ""
            ).strip()
            coverage_mode = str(model.get("coverage_mode") or "").strip()
            if not coverage_semantics or coverage_semantics == "unspecified":
                raise ValueError(
                    f"active8_oof_resume_coverage_semantics_missing:{fold_id}:{model_name}"
                )
            if not coverage_mode:
                raise ValueError(
                    f"active8_oof_resume_coverage_mode_missing:{fold_id}:{model_name}"
                )
            from app.oof_npz_safe import load_oof_npz

            artifact_raw = bucket.blob(artifact_path).download_as_bytes()
            if hashlib.sha256(artifact_raw).hexdigest() != artifact_checksum:
                raise ValueError(f"active8_oof_resume_artifact_checksum_mismatch:{fold_id}:{model_name}")
            artifact = load_oof_npz(artifact_raw, legacy=True)
            metadata = json.loads(str(artifact["metadata"].item()))
            expected_metadata = {
                "schema_version": "active8-oof-predictions-v2",
                "generation_mode": "purged_oof",
                "feature_semantic_version": expected_feature_semantic,
                "feature_imputation_semantic": expected_imputation_semantic,
                "producer_source_sha": fold_producer_source_sha,
                "cohort_id": source_cohort_id,
                "fold_id": source_fold_id,
                "model_name": model_name,
                "target_semantic_version": expected_target,
            }
            for key, value in expected_metadata.items():
                if metadata.get(key) != value:
                    raise ValueError(
                        f"active8_oof_resume_artifact_metadata_mismatch:{fold_id}:{model_name}:{key}"
                    )
            if model_name == "GNN" and expected_gnn_n_seeds is not None:
                split_meta_in_oof = metadata.get("split_metadata") if isinstance(metadata.get("split_metadata"), dict) else {}
                actual_n_seeds = split_meta_in_oof.get("n_seeds")
                if isinstance(actual_n_seeds, bool) or actual_n_seeds != expected_gnn_n_seeds:
                    raise ValueError(
                        f"active8_oof_resume_n_seeds_mismatch:{fold_id}:{model_name}:"
                        f"expected={expected_gnn_n_seeds}:actual={actual_n_seeds}"
                    )
                if "n_seeds" in model:
                    metric_n_seeds = model.get("n_seeds")
                    if isinstance(metric_n_seeds, bool) or metric_n_seeds != expected_gnn_n_seeds:
                        raise ValueError(
                            f"active8_oof_resume_n_seeds_mismatch:{fold_id}:{model_name}:"
                            f"expected={expected_gnn_n_seeds}:actual={metric_n_seeds}"
                        )
        reused_window = json.loads(json.dumps(parent_window, default=str))
        reused_window["window_id"] = window_id
        reused_window["source_fold_id"] = source_fold_id
        reused_window["source_producer_source_sha"] = fold_producer_source_sha
        reused_window["source_cohort_id"] = source_cohort_id
        reused_window["source_manifest_checksum"] = source_manifest_checksum
        reused_window["source_prep_gcs_prefix"] = str(
            parent_window.get("source_prep_gcs_prefix") or parent_prep_prefix
        )
        reused_window["source_prep_manifest_checksum"] = str(
            parent_window.get("source_prep_manifest_checksum") or parent_prep_checksum
        )
        reused_window["source_sequence_gcs_prefix"] = str(
            parent_window.get("source_sequence_gcs_prefix") or parent_sequence_prefix
        )
        reused_window["source_sequence_manifest_checksum"] = str(
            parent_window.get("source_sequence_manifest_checksum") or parent_sequence_checksum
        )
        reused_window["reused_from_parent"] = True
        reused[window_id] = reused_window

    return reused, {
        "path": resume_path,
        "cohort_id": parent_cohort_id,
        "checksum": parent_manifest_checksum,
        "verified_fold_ids": sorted(reused),
        "verification": "split_model_semantic_artifact_sha256_metadata_v1",
    }

def _r33_outer_test_fold_evidence(profile_schema: str) -> bool:
    """R33 OOF tree folds use outer-test evidence; nested CPCV stays on full-fit/legacy profiles.

    R33 checks (leakage/inversion/tail guard) never read fold CPCV, and the manifest only needs
    its coverage contract; the two nested 15-split CPCVs were ~88% of a 3356 s smoke tree fold.
    """
    from app.formal_feature_contract import R33_PROFILE
    return profile_schema == R33_PROFILE


def _oof_challenger_slots(profile_schema: str) -> dict:
    """R33 lifecycle challenger slots: app.challenger_models.LIFECYCLE_SLOTS (W2, PR #71) united with
    app.market_conditioner.LIFECYCLE_SLOTS (W4(a)); a module that is absent or fails schedules none."""
    from app.formal_feature_contract import R33_PROFILE
    if profile_schema != R33_PROFILE:
        return {}
    slots = {}
    try:
        from app.challenger_models import LIFECYCLE_SLOTS
        slots.update(LIFECYCLE_SLOTS)
    except ImportError:
        pass
    try:
        from app.market_conditioner import LIFECYCLE_SLOTS as MARKET_SLOTS
        slots.update({name: spec for name, spec in MARKET_SLOTS.items() if name not in slots})
    except Exception as exc:  # noqa: BLE001 - a challenger module never stops the release folds (R2).
        print(f"[WF-Orchestrator] market conditioner slots unavailable: {exc}")
    try:  # Wei 12/06: data-variant challengers (app.variant_challengers, e.g. lgbm_noetf)
        from app.variant_challengers import LIFECYCLE_SLOTS as VARIANT_SLOTS
        slots.update({name: spec for name, spec in VARIANT_SLOTS.items() if name not in slots})
    except Exception as exc:  # noqa: BLE001 - R2, as above.
        print(f"[WF-Orchestrator] variant challenger slots unavailable: {exc}")
    return slots


def _oof_challenger_trainers(slots: dict | None = None) -> dict:
    """Slot -> (Modal fold trainer, slot payload_config); slots whose function is absent stay unsupported."""
    found = globals()
    return {name: (found[spec["modal_function"]], dict(spec.get("payload_config") or {}))
            for name, spec in (slots or {}).items() if spec.get("modal_function") in found}

def _oof_coverage_contract(model_cpcv: object) -> dict | None:
    if not isinstance(model_cpcv, dict):
        return None
    raw = model_cpcv.get("coverage_gate_value")
    semantics = str(model_cpcv.get("coverage_gate_semantics") or "").strip()
    if raw is None:
        raw = model_cpcv.get("coverage_mean")
        semantics = semantics or "coverage_mean"
    try:
        coverage = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(coverage) or coverage < 0.0 or coverage > 1.0:
        return None
    policy = model_cpcv.get("policy")
    policy = policy if isinstance(policy, dict) else {}
    coverage_mode = str(policy.get("coverage_mode") or "").strip()
    if not semantics or semantics == "unspecified" or not coverage_mode:
        return None
    return {
        "coverage": coverage,
        "coverage_gate_semantics": semantics,
        "coverage_mode": coverage_mode,
    }


def _wf_fold_train_payload(payload: dict, window: dict, *, cohort_id: str, batch_count, full137, feature_semantic: str,
                           generation_mode: str) -> dict:
    """The payload every fold trainer of one walk-forward window starts from (formal families, market
    challengers and research arms alike)."""
    from app.formal_feature_contract import FEATURE131_SEMANTIC
    wid = window["window_id"]
    return {
        "window_id": wid,
        "train_start": window["train_start"],
        "train_end": window["train_end"],
        "test_start": window["test_start"],
        "test_end": window["test_end"],
        "batch_count": batch_count,
        "skip_feature_pool": full137,
        "feature_release_mode": ("approved_full131_v1" if feature_semantic == FEATURE131_SEMANTIC else "accepted_ab_full137") if full137 else None,
        "feature_semantic_version": feature_semantic,
        "generation_mode": generation_mode,
        "cohort_id": cohort_id,
        "fold_id": f"w{wid}",
        "output_model_version": f"{cohort_id}-w{wid}",
        "version": f"{cohort_id}-w{wid}",
        "prep_gcs_prefix": str(payload.get("prep_gcs_prefix") or "universal"),
        "gcs_prefix": str(payload.get("prep_gcs_prefix") or "universal"),
        "sequence_gcs_prefix": str(payload.get("sequence_gcs_prefix") or payload.get("prep_gcs_prefix") or "universal"),
        "sequence_batch_count": int(payload.get("sequence_batch_count") or 5),
        "validation_folds": int(payload.get("sequence_validation_folds") or 8),

        "register_challengers": False,
    }


def _spawn_research_arms(payload: dict, windows: list, *, manifest: dict, manifest_path: str, profile_schema: str,
                         fold_cohort_id: str, batch_count, full137, feature_semantic: str, generation_mode: str,
                         timexer_fields: dict | None = None, prep_manifest_checksum: str | None = None):
    """Spawn research_arm_orchestrator for an R33 cohort; returns the call id or None. Never raises: a research
    arm must not fail or delay the formal walk-forward (its outcome lives under research_ab/ only).
    timexer_fields: the run_date / dataset_snapshot the formal TimeXer fold payload adds (TimeXer arms only).
    prep_manifest_checksum: the prep manifest every formal fold read; the market arms' blocks must come from it."""
    try:
        from app.formal_feature_contract import R33_PROFILE
        from app.research_arms import enabled_arms
        if profile_schema != R33_PROFILE:
            return None
        if manifest.get("status") != "ready":
            print("[WF-Orchestrator] research arms not spawned: manifest not ready")
            return None
        arms = enabled_arms(payload)
        if not arms:
            print("[WF-Orchestrator] research arms disabled")
            return None
        from services.active8_release_model_profiles import release_model_payload
        from app.research_arms import RESEARCH_ARMS
        families = {RESEARCH_ARMS[name].base_model for name in arms}
        request = {
            "cohort_id": str(manifest["cohort_id"]),
            "manifest_path": manifest_path,
            "manifest_checksum": manifest.get("manifest_checksum"),
            "spawned_at": time.time(),
            "arms": arms,
            "fold_payloads": [_wf_fold_train_payload(payload, window, cohort_id=fold_cohort_id, batch_count=batch_count,
                                                     full137=full137, feature_semantic=feature_semantic,
                                                     generation_mode=generation_mode) for window in windows],
            "family_payloads": {name: {**release_model_payload(name, schema_version=profile_schema),
                                       **((timexer_fields or {}) if name == "TimeXer" else {})}
                                for name in sorted(families)},
            **({"prep_manifest_checksum": prep_manifest_checksum} if prep_manifest_checksum else {}),
            **{key: payload[key] for key in ("research_arms_deadline_utc", "research_arms_gpu_parallel",
                                             "research_arms_timexer_parallel", "research_arms_max_wait_s")
               if payload.get(key) is not None},
        }
        # Bounded: a hung spawn RPC must not hold the formal walk-forward's return.
        from concurrent.futures import ThreadPoolExecutor
        pool = ThreadPoolExecutor(max_workers=1)
        try:
            call = pool.submit(research_arm_orchestrator.spawn, request).result(timeout=60)
        finally:
            pool.shutdown(wait=False)
        call_id = getattr(call, "object_id", None)
        print(f"[WF-Orchestrator] research arms spawned call={call_id} arms={arms}")
        return call_id
    except Exception as exc:  # noqa: BLE001 - research only; the formal result is already published.
        print(f"[WF-Orchestrator] research arms not spawned: {type(exc).__name__}: {str(exc)[:300]}")
        return None


# Research A/B arms (app.research_arms, C28-11 / KD-10 / KD-11): own functions and container pools, so a
# research input never queues in a formal family's pool (GNN / TabM / PatchTST / iTransformer each run on one
# container); the runner starts them only once the formal full-fit is settled. Fold OOF only, never released.
@app.function(cpu=1, memory=4096, timeout=86400, scaledown_window=60, max_containers=1)
def research_arm_orchestrator(request: dict) -> dict:
    """Waits for the formal full-fit, trains every (arm, fold), writes receipts and the pairwise report under
    research_ab/<cohort_id>/ (app.research_ab_runner). Never touches the manifest, S, full-fit or a pointer."""
    _setup_env()
    import asyncio
    from google.cloud import storage
    from app.research_ab_runner import run
    bucket = storage.Client().bucket(_get_gcs_bucket_name())
    functions = {"train_research_arm_gpu": train_research_arm_gpu, "train_research_arm_cpu": train_research_arm_cpu,
                 "train_research_arm_timexer": train_research_arm_timexer}

    async def launch(name: str, payload: dict):
        return await functions[name].spawn.aio(payload)

    async def market_blocks(base_models: list[str]) -> dict:
        from app.research_market_arms import cohort_blocks
        return await asyncio.to_thread(cohort_blocks, bucket, request, base_models)
    return asyncio.run(run(request, bucket=bucket, launch=launch, market_blocks=market_blocks))


def _research_arm_fold(payload: dict, *, gpu: bool) -> dict:
    from app.research_arms import spec_of
    try:
        spec = spec_of(payload)
        if spec is None:
            raise ValueError("research_arm_spec_missing")
        base = spec["base_model"]
        if gpu and base == "GNN":
            from app.gnn_training import train_graphsage_universal
            _prepare_training_input_cache_for_payload(payload)
            return train_graphsage_universal(payload)
        if gpu and base == "TabM":
            from app.tabm_training import train_tabm_universal as _train_tabm
            _prepare_training_input_cache_for_payload(payload)
            return _train_tabm(payload)
        if gpu and base == "PatchTST":
            # The formal entrypoint's own body (same kwargs), run in this container.
            return train_patchtst_universal.local(payload)
        if gpu and base == "iTransformer":
            from app.itransformer_training import train_itransformer_universal as _train_itr
            cache = _open_training_input_cache()
            try:
                return _train_itr(payload)
            finally:
                _close_training_input_cache(cache, "train_research_arm_gpu")
        if gpu and base == "TimeXer":
            # The formal train_timexer_universal body (app.timexer_job.run) in this container.
            from app.timexer_job import run as _run_timexer
            cache = _open_training_input_cache()
            try:
                return _run_timexer(payload)
            finally:
                _close_training_input_cache(cache, "train_research_arm_timexer")
        if not gpu and base in ("LightGBM", "ExtraTrees"):
            # Tree arms (data side): app.research_tree.train_research_tree_fold(payload) owns the tree fold.
            from app.research_tree import train_research_tree_fold
            _prepare_training_input_cache_for_payload(payload)
            return train_research_tree_fold(payload)
        raise ValueError(f"research_arm_base_unsupported:{base}:gpu={gpu}")
    except Exception as e:  # noqa: BLE001 - a research fold reports, never raises (its receipt records it)
        import traceback
        return {"error": f"{type(e).__name__}:{str(e)[:1500]}", "trace": traceback.format_exc()[-2000:],
                "model": ((payload or {}).get("research_arm") or {}).get("alias")}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=4,
    memory=16384,
    gpu="L4",
    timeout=3600,       # app.research_arms.FUNCTION_TIMEOUT_S
    scaledown_window=60,
    max_containers=2,   # research_ab_runner.DEFAULT_GPU_PARALLEL: at most two research L4s at a time.
    single_use_containers=True,  # one fold per container: no cache build-up across families
)
def train_research_arm_gpu(payload: dict) -> dict:
    """One research arm, one fold, on a GNN / TabM / PatchTST / iTransformer base."""
    billing_start = _input_billing_start()
    _setup_env()
    result = _research_arm_fold(payload, gpu=True)
    result = result if isinstance(result, dict) else {"error": "research_arm_result_invalid"}
    result["container_elapsed_s"] = _container_elapsed_s(billing_start)
    return result


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    # The 11/5 cohort's w6 LightGBM fold peaked at 11.0-13.0 GiB RSS per data arm locally (ADJTECH reads the
    # raw prices too; SUSPLABEL brings dropped rows back); 24 GiB leaves room for a longer expanding fold.
    # 8 CPUs: more headroom under FUNCTION_TIMEOUT_S than the formal fold's 2 (SUSPLABEL took 374 s locally).
    cpu=8,
    memory=24576,
    timeout=3600,       # app.research_arms.FUNCTION_TIMEOUT_S
    scaledown_window=60,
    max_containers=4,   # research_ab_runner.DEFAULT_CPU_PARALLEL
    single_use_containers=True,
)
def train_research_arm_cpu(payload: dict) -> dict:
    """One research arm, one fold, on a LightGBM / ExtraTrees base."""
    billing_start = _input_billing_start()
    _setup_env()
    result = _research_arm_fold(payload, gpu=False)
    result = result if isinstance(result, dict) else {"error": "research_arm_result_invalid"}
    result["container_elapsed_s"] = _container_elapsed_s(billing_start)
    return result


# TimeXer arms: the formal train_timexer_universal's resources (L4, 2 CPU, 16 GiB); its R33 folds took 58-100 min
# (11/07 cohort), so the timeout is app.research_arms.FUNCTION_TIMEOUTS's 3 h, not the 1 h of the other arms.
@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    cpu=2,
    memory=16384,
    gpu="L4",
    timeout=10800,      # app.research_arms.FUNCTION_TIMEOUTS[TIMEXER_FUNCTION]
    scaledown_window=60,
    max_containers=4,   # research_ab_runner.DEFAULT_TIMEXER_PARALLEL
    single_use_containers=True,
)
def train_research_arm_timexer(payload: dict) -> dict:
    """One research arm, one fold, on a TimeXer base."""
    billing_start = _input_billing_start()
    _setup_env()
    result = _research_arm_fold(payload, gpu=True)
    result = result if isinstance(result, dict) else {"error": "research_arm_result_invalid"}
    result["container_elapsed_s"] = _container_elapsed_s(billing_start)
    return result


@app.function(
    cpu=1,
    memory=2048,
    timeout=28800,   # 8 hour cap after adding per-window feature selection.
                     # 14 windows * max(FS/train) / concurrent=2 needs multi-hour headroom.
                     # 8hr gives headroom for FS variance + late SHAP audit
    scaledown_window=60,
    max_containers=1,   # only one orchestrator at a time
)
def walk_forward_orchestrator(payload: dict) -> dict:
    """Walk-forward orchestrator for active-8 coverage across windows.

    Every Active-8 model is retrained inside each purged fold and must publish
    immutable OOF predictions with symbol/date/label-known lineage.

    payload:
        windows: list of {window_id, train_start, train_end, test_start, test_end}
        hmm_windows: {window_id: {"env": HMM contract env cut at train_end} | {"status": "not_trained", ...}}
        batch_count: int - number of prep batches.
        models: list[str]
        concurrent_windows: int (default 2)
        start_date: str (for GCS path)
        end_date: str

    Returns: {gcs_path, aggregate}
    Fire-and-forget: ml-controller calls .spawn() and returns immediately.
    """
    _setup_env()
    import time
    import json
    import asyncio
    from services.active8_release_model_profiles import MODEL_PROFILE_SCHEMA_VERSION, model_profiles
    from app.alpha_model_roster import model_order

    t0 = time.time()
    windows = payload["windows"]
    hmm_windows = payload.get("hmm_windows") or {}
    batch_count = payload.get("batch_count", 5)
    profile_schema = payload.get("model_profile_schema_version") or MODEL_PROFILE_SCHEMA_VERSION
    from app.formal_feature_contract import semantic_for_profile, FEATURE131_SEMANTIC, prep_feature_names, predeclared_full_release
    feature_semantic = semantic_for_profile(profile_schema)
    active8_models = list(model_order(model_profiles(schema_version=profile_schema),complete=True))
    full137 = predeclared_full_release(feature_semantic, active8_models)
    native_retrain_models = list(active8_models)
    raw_models = payload.get("models") or active8_models
    models = []
    for model in raw_models:
        name = str(model or "").strip()
        if name and name not in models:
            models.append(name)
    model_coverage = {
        "schema_version": "walk-forward-active8-coverage-v1",
        "requested_models": models,
        "active8_models": active8_models,
        "native_retrain_models": [m for m in models if m in native_retrain_models],
        "artifact_lifecycle_required_models": [],
        "unsupported_models": [m for m in models if m not in active8_models],
        "coverage_mode": (
            "unsupported_models_requested"
            if any(m not in active8_models for m in models)
            else "active8_purged_oof_retrain"
        ),
    }
    from app.oof_challengers import normalize_challengers, challenger_metric
    challenger_slots = _oof_challenger_slots(payload.get("model_profile_schema_version") or "")
    # An explicit list (controller R33_OOF_CHALLENGER_MODELS) overrides the profile's slots; the
    # controller kill switch (R33_OOF_CHALLENGERS_DISABLED) runs none, since [] falls back to the slots.
    challenger_models = ([] if payload.get("challenger_models_disabled") else
                         normalize_challengers(payload.get("challenger_models") or list(challenger_slots), active8_models))
    if challenger_models:
        model_coverage["challenger_models"] = challenger_models
    concurrent = int(payload.get("concurrent_windows", 2))
    # Card #1066 (Item 1 & Item 3): Colab single-GPU fold-by-fold mode and fail-closed tail cap.
    # Modal leaves both unset (False) so its dispatch order, concurrency, and tail-cap semantics remain 100% identical.
    fold_by_fold = bool(payload.get("fold_by_fold", False))
    tail_cap_fail_closed = bool(payload.get("challenger_tail_cap_fail_closed", fold_by_fold))
    start_date = payload["start_date"]
    end_date = payload["end_date"]
    generation_mode = "purged_oof"
    cohort_id = str(payload.get("cohort_id") or f"active8-oof-{start_date}-{end_date}")

    # Fail before spawning expensive fold jobs when the shared prep artifact is
    # from the legacy era and cannot identify executable OOF outcomes.
    try:
        import io as _io
        import numpy as _np
        from google.cloud import storage as _storage

        prep_prefix = str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/")
        prep_bucket = _storage.Client().bucket(_get_gcs_bucket_name())
        import hashlib as _hashlib
        from app.features import FEATURE_IMPUTATION_SEMANTIC_VERSION, FEATURE_SEMANTIC_VERSION

        producer_source_sha = str(os.environ.get("STOCKVISION_SOURCE_SHA") or "").strip().lower()
        if len(producer_source_sha) != 40 or any(char not in "0123456789abcdef" for char in producer_source_sha):
            raise ValueError("active8_oof_source_sha_missing")

        prep_manifest_path = f"{prep_prefix}/prep/manifest.json"
        prep_manifest = json.loads(
            prep_bucket.blob(prep_manifest_path).download_as_text().lstrip("\ufeff")
        )
        prep_unsigned = {
            key: value for key, value in prep_manifest.items() if key != "manifest_checksum"
        }
        prep_manifest_checksum = _hashlib.sha256(
            json.dumps(prep_unsigned, sort_keys=True).encode("utf-8")
        ).hexdigest()
        if (
            prep_manifest.get("schema_version") != "active8-canonical-adjusted-prep-v3"
            or prep_manifest.get("status") != "ready"
            or prep_manifest.get("feature_semantic_version") != feature_semantic
            or prep_manifest.get("feature_imputation_semantic") != FEATURE_IMPUTATION_SEMANTIC_VERSION
            or prep_manifest.get("producer_source_sha") != producer_source_sha
            or prep_manifest.get("output_gcs_prefix") != prep_prefix
            or prep_manifest.get("manifest_checksum") != prep_manifest_checksum
            or prep_manifest.get("target_semantic_version")
            != "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
            or float(prep_manifest.get("roundtrip_cost_bps") or 0.0) != 18.0
        ):
            raise ValueError("active8_oof_prep_manifest_contract_invalid")
        batch_rows = [int(value) for value in (prep_manifest.get("batch_rows") or [])]
        output_checksums = dict(prep_manifest.get("output_checksums") or {})
        expected_paths = [f"{prep_prefix}/prep/batch_{idx}.npz" for idx in range(len(batch_rows))]
        if (
            not batch_rows
            or len(batch_rows) != int(batch_count)
            or sum(batch_rows) != int(prep_manifest.get("output_rows") or 0)
            or sorted(output_checksums) != sorted(expected_paths)
        ):
            raise ValueError("active8_oof_prep_batch_inventory_invalid")
        for path in expected_paths:
            raw = prep_bucket.blob(path).download_as_bytes()
            if _hashlib.sha256(raw).hexdigest() != str(output_checksums.get(path) or ""):
                raise ValueError(f"active8_oof_prep_batch_checksum_mismatch:{path}")
        prep_manifest_evidence = {
            "path": prep_manifest_path,
            "manifest_checksum": prep_manifest_checksum,
            "schema_version": prep_manifest["schema_version"],
            "output_rows": int(prep_manifest.get("output_rows") or 0),
            "batch_count": len(batch_rows),
            "target_semantic_version": prep_manifest["target_semantic_version"],
            "feature_semantic_version": prep_manifest["feature_semantic_version"],
            "feature_imputation_semantic": prep_manifest["feature_imputation_semantic"],
            "producer_source_sha": prep_manifest["producer_source_sha"],
            "roundtrip_cost_bps": float(prep_manifest["roundtrip_cost_bps"]),
            "verification": "manifest_and_all_batch_sha256_v1",
            # C28-02: the availability contract the cohort's windows were trained under.
            **({"pit_contract_version": prep_manifest["pit_contract_version"]}
               if prep_manifest.get("pit_contract_version") is not None else {}),
        }
        prep_blob = prep_bucket.blob(f"{prep_prefix}/prep/batch_0.npz")
        if not prep_blob.exists():
            raise ValueError("active8_oof_prep_batch_missing")
        prep_npz = _np.load(_io.BytesIO(prep_blob.download_as_bytes()), allow_pickle=True)
        required_arrays = {
            "X", "y", "target_returns", "dates", "symbols", "markets",
            "label_known_dates",
        }
        missing_arrays = sorted(required_arrays - set(prep_npz.files))
        if missing_arrays:
            raise ValueError(f"active8_oof_prep_lineage_missing:{','.join(missing_arrays)}")
        sequence_prefix = str(
            payload.get("sequence_gcs_prefix") or "universal/sequence_long/latest"
        ).strip().rstrip("/")
        sequence_batch_count = int(payload.get("sequence_batch_count") or 0)
        sequence_manifest_path = f"{sequence_prefix}/prep/sequence_manifest.json"
        sequence_manifest_raw = prep_bucket.blob(sequence_manifest_path).download_as_bytes()
        sequence_manifest = json.loads(sequence_manifest_raw.decode("utf-8").lstrip("\ufeff"))
        if (
            sequence_batch_count < 1
            or sequence_manifest.get("contract") != "sequence_records_v3"
            or sequence_manifest.get("target_semantic_version")
            != "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
            or str(sequence_manifest.get("output_gcs_prefix") or "").rstrip("/")
            != sequence_prefix
        ):
            raise ValueError("active8_oof_sequence_manifest_contract_invalid")
        sequence_batch_checksums = {}
        valid_sequence_records = 0
        for index in range(sequence_batch_count):
            path = f"{sequence_prefix}/prep/batch_{index}.npz"
            raw = prep_bucket.blob(path).download_as_bytes()
            sequence_batch_checksums[path] = _hashlib.sha256(raw).hexdigest()
            sequence_npz = _np.load(_io.BytesIO(raw), allow_pickle=True)
            if "sequence_records" not in sequence_npz.files:
                raise ValueError(f"active8_oof_sequence_v3_records_missing:{path}")
            valid_sequence_records += sum(
                1 for record in list(sequence_npz["sequence_records"])
                if isinstance(record, dict)
                and record.get("symbol")
                and len(record.get("dates") or [])
                == len(record.get("open") or [])
                == len(record.get("close") or [])
                and record.get("target_semantic_version")
                == "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
            )
        if valid_sequence_records < 10:
            raise ValueError("active8_oof_sequence_records_v3_insufficient")
        sequence_manifest_evidence = {
            "path": sequence_manifest_path,
            "artifact_checksum": _hashlib.sha256(sequence_manifest_raw).hexdigest(),
            "schema_version": sequence_manifest.get("schema_version"),
            "contract": sequence_manifest["contract"],
            "target_semantic_version": sequence_manifest["target_semantic_version"],
            "batch_count": sequence_batch_count,
            "batch_checksums": sequence_batch_checksums,
            "valid_records": valid_sequence_records,
            "verification": "manifest_bytes_and_all_batch_sha256_v1",
        }
    except Exception as exc:
        return {
            "status": "failed_preflight",
            "error": str(exc),
            "cohort_id": cohort_id,
            "required_action": "rebuild_universal_prep_with_active8_oof_lineage_v1",
        }

    try:
        reused_windows, parent_manifest = _load_verified_oof_resume_windows(
            payload,
            bucket=prep_bucket,
            requested_windows=windows,
            models=models,
        )
    except Exception as exc:
        return {
            "status": "failed_preflight",
            "error": str(exc),
            "cohort_id": cohort_id,
            "required_action": "repair_or_remove_invalid_resume_manifest",
        }
    try:
        from app.oof_artifact_recovery import recover_completed_oof_windows

        recoverable_windows = [
            window for window in windows if int(window["window_id"]) not in reused_windows
        ]
        recovery_kwargs: dict = dict(
            bucket=prep_bucket,
            requested_windows=recoverable_windows,
            models=models,
            cohort_id=cohort_id,
            prep_prefix=prep_prefix,
            prep_manifest_checksum=prep_manifest_checksum,
            sequence_prefix=sequence_prefix,
            sequence_manifest_checksum=sequence_manifest_evidence["artifact_checksum"],
            model_coverage=model_coverage,
            # R33: every family must carry the full attestation for this runtime and prep.
            r33_lineage=({"producer_source_sha": producer_source_sha, "feature_semantic_version": feature_semantic}
                         if _r33_outer_test_fold_evidence(profile_schema) else None),
        )
        recovery_diagnostics: dict[int, str] = {}
        if fold_by_fold:
            recovery_kwargs.update(
                challenger_models=challenger_models,
                challenger_slots=challenger_slots,
                require_challengers_for_recovery=True,
                recovery_diagnostics=recovery_diagnostics,
            )
        artifact_recovered = recover_completed_oof_windows(**recovery_kwargs)
        reused_windows.update(artifact_recovered)
        if fold_by_fold and recovery_diagnostics:
            print(
                f"[WF-Orchestrator] Colab fold recovery diagnostics: "
                f"{json.dumps({f'w{k}': v for k, v in sorted(recovery_diagnostics.items())}, sort_keys=True)}"
            )
    except Exception as exc:
        return {
            "status": "failed_preflight",
            "error": str(exc),
            "cohort_id": cohort_id,
            "required_action": "repair_corrupt_exact_fold_artifacts",
        }
    pending_windows = [
        window for window in windows if int(window["window_id"]) not in reused_windows
    ]

    market_state: dict = {}

    async def _market_blocks() -> dict:
        try:
            return await build_market_conditioner_block.remote.aio({"prep_manifest": prep_manifest})
        except Exception as exc:  # noqa: BLE001 - only the market challengers depend on it (R2).
            return {"error": f"{type(exc).__name__}:{str(exc)[:300]}"}

    async def _market_challenger(trainer, slot_payload: dict, **gated) -> dict:
        """W4(a): waits for the shared block, then trains; the remote call is cancelled at the gate's tail cap."""
        from app.market_conditioner import run_challenger
        return await run_challenger(trainer, slot_payload, market_state["blocks"], **gated)

    class _ColabFoldSealError(RuntimeError):
        def __init__(self, *, window_id: int, reason: str) -> None:
            self.window_id = int(window_id)
            self.reason = str(reason)
            super().__init__(f"fold_seal_failed:w{self.window_id}:{self.reason}")

    class _ColabChallengerFailedError(RuntimeError):
        def __init__(
            self,
            *,
            window_id: int,
            slot_name: str,
            model_name: str,
            reason: str,
            attempts: int,
        ) -> None:
            self.window_id = int(window_id)
            self.slot_name = str(slot_name)
            self.model_name = str(model_name)
            self.reason = str(reason)
            self.attempts = int(attempts)
            super().__init__(
                f"challenger_failed_twice:w{self.window_id}:{self.model_name}:{self.reason}"
            )

    class _ColabCoreModelFailedError(RuntimeError):
        def __init__(
            self,
            *,
            window_id: int,
            model_name: str,
            reason: str,
            attempts: int,
            is_timeout: bool = False,
        ) -> None:
            self.window_id = int(window_id)
            self.model_name = str(model_name)
            self.reason = str(reason)
            self.attempts = int(attempts)
            self.is_timeout = bool(is_timeout)
            if self.is_timeout:
                prefix = "core_model_timeout"
            elif self.attempts >= 2:
                prefix = "core_model_failed_twice"
            else:
                prefix = "core_model_failed"
            self.error_code = f"{prefix}:w{self.window_id}:{self.model_name}:{self.reason}"
            super().__init__(self.error_code)

    def _core_family_failure_reason(model_name: str, res: object) -> str | None:
        if not isinstance(res, dict):
            return f"invalid_result_type:{type(res).__name__}"
        if res.get("error"):
            return str(res.get("error")).strip() or "core_model_error"
        tracking = (res.get("ic_tracking") or {}).get(model_name) or {}
        oof_artifact = res.get("oof_artifact") or {}
        if not oof_artifact.get("path"):
            return "oof_artifact_missing"
        if not _oof_coverage_contract(tracking.get("model_cpcv")):
            return "oof_coverage_evidence_missing"
        return None

    async def _run_colab_core_family_model(
        model_name: str,
        fn,
        model_payload: dict,
        *,
        wid: int,
    ) -> dict:
        """Colab fold-by-fold only: retry a failed core model once (non-timeout), fail-closed on 2nd failure."""
        from app.market_conditioner import CHALLENGER_ATTEMPTS

        attempts = 0
        while True:
            attempts += 1
            try:
                res = await fn.remote.aio(dict(model_payload))
            except (TimeoutError, asyncio.TimeoutError) as exc:
                reason = str(exc).strip() or type(exc).__name__
                print(
                    f"[ColabCore] {model_name} w{wid} timed out on attempt {attempts}: {reason}; "
                    "stopping immediately (Colab fail-closed)"
                )
                raise _ColabCoreModelFailedError(
                    window_id=wid,
                    model_name=model_name,
                    reason=reason,
                    attempts=attempts,
                    is_timeout=True,
                ) from exc
            except Exception as exc:  # noqa: BLE001
                res = {"error": str(exc).strip() or type(exc).__name__}
            fail_reason = _core_family_failure_reason(model_name, res)
            if fail_reason is None:
                return res
            if attempts >= CHALLENGER_ATTEMPTS:
                print(
                    f"[ColabCore] {model_name} w{wid} failed after {attempts} attempt(s): {fail_reason}; "
                    "stopping immediately (Colab fail-closed)"
                )
                raise _ColabCoreModelFailedError(
                    window_id=wid,
                    model_name=model_name,
                    reason=fail_reason,
                    attempts=attempts,
                )
            print(
                f"[ColabCore] {model_name} w{wid} failed "
                f"({fail_reason[:200]}); sending it once more"
            )

    def _tree_bundle_first_failure(res: object, requested_trees: list[str]) -> tuple[str, str] | None:
        if not isinstance(res, dict):
            return (requested_trees[0], f"invalid_result_type:{type(res).__name__}")
        if res.get("error"):
            return (requested_trees[0], str(res.get("error")).strip() or "tree_bundle_error")
        tree_oof = {
            row.get("model_name"): row
            for row in ((res.get("oos_artifact") or {}).get("individual_artifacts") or [])
            if isinstance(row, dict)
        }
        results_map = res.get("results") if isinstance(res.get("results"), dict) else {}
        for m in requested_trees:
            m_res = results_map.get(m)
            if not isinstance(m_res, dict):
                return (m, "tree_model_result_missing")
            if m_res.get("error"):
                return (m, str(m_res.get("error")).strip() or "tree_model_error")
            if m_res.get("skipped"):
                return (m, str(m_res.get("reason") or "tree_model_skipped").strip())
            artifact = tree_oof.get(m) or {}
            if not artifact.get("path"):
                return (m, "oof_artifact_missing")
            if not _oof_coverage_contract(m_res.get("model_cpcv")):
                return (m, "oof_coverage_evidence_missing")
        return None

    async def _run_colab_core_tree_bundle(
        tree_payload: dict,
        requested_trees: list[str],
        *,
        wid: int,
    ) -> dict:
        """Colab fold-by-fold only: retry a failed tree bundle once (non-timeout), fail-closed on 2nd failure."""
        from app.market_conditioner import CHALLENGER_ATTEMPTS

        attempts = 0
        while True:
            attempts += 1
            try:
                res = await train_wf_tree_window.remote.aio(dict(tree_payload))
            except (TimeoutError, asyncio.TimeoutError) as exc:
                reason = str(exc).strip() or type(exc).__name__
                print(
                    f"[ColabCore] {requested_trees[0]} w{wid} timed out on attempt {attempts}: {reason}; "
                    "stopping immediately (Colab fail-closed)"
                )
                raise _ColabCoreModelFailedError(
                    window_id=wid,
                    model_name=requested_trees[0],
                    reason=reason,
                    attempts=attempts,
                    is_timeout=True,
                ) from exc
            except Exception as exc:  # noqa: BLE001
                res = {"error": str(exc).strip() or type(exc).__name__}
            failed = _tree_bundle_first_failure(res, requested_trees)
            if failed is None:
                return res
            failed_model, fail_reason = failed
            if attempts >= CHALLENGER_ATTEMPTS:
                print(
                    f"[ColabCore] {failed_model} w{wid} failed after {attempts} attempt(s): {fail_reason}; "
                    "stopping immediately (Colab fail-closed)"
                )
                raise _ColabCoreModelFailedError(
                    window_id=wid,
                    model_name=failed_model,
                    reason=fail_reason,
                    attempts=attempts,
                )
            print(
                f"[ColabCore] {failed_model} w{wid} failed "
                f"({fail_reason[:200]}); sending it once more"
            )

    def _challenger_alias(slot_name: str) -> str:
        slot_cfg = (challenger_slots.get(slot_name) or {}).get("payload_config") or {}
        alias = str(slot_cfg.get("oof_model_alias") or "").strip()
        if not alias:
            from app.alpha_model_roster import R33_CHALLENGER_SLOTS
            alias = str(R33_CHALLENGER_SLOTS.get(slot_name) or "").strip()
        return alias or str(slot_name)

    async def _run_colab_non_market_challenger(
        trainer,
        slot_payload: dict,
        *,
        slot_name: str,
        wid: int,
    ) -> dict:
        """Colab fold-by-fold only: retry a failed non-market challenger once (CHALLENGER_ATTEMPTS=2)."""
        from app.market_conditioner import CHALLENGER_ATTEMPTS

        alias = str(slot_payload.get("oof_model_alias") or _challenger_alias(slot_name))
        attempts = 0
        while True:
            attempts += 1
            try:
                res = await trainer.remote.aio(slot_payload)
            except Exception as exc:  # noqa: BLE001
                res = {"error": str(exc) or type(exc).__name__}
            res = res if isinstance(res, dict) else {}
            if res.get("unsupported"):
                return {**res, "attempts": attempts}
            if challenger_metric(res)["status"] == "ready" or attempts >= CHALLENGER_ATTEMPTS:
                return {**res, "attempts": attempts}
            print(
                f"[ColabChallenger] {alias} w{wid} failed "
                f"({str(res.get('error') or 'oof_artifact_missing')[:200]}); sending it once more"
            )

    def _challenger_outcome(r) -> dict:
        outcome = ({"status": "unsupported", "reason": r["unsupported"]}
                   if isinstance(r, dict) and r.get("unsupported") else challenger_metric(r))
        # W4(a): calls sent for a market challenger (a failed one is sent once more).
        return {**outcome, "attempts": r["attempts"]} if isinstance(r, dict) and "attempts" in r else outcome

    # 2026-04-19 N2: per-window FS gates tree training to eliminate look-ahead
    fs_max_rounds = int(payload.get("fs_max_rounds", 60))
    fs_force_refresh = bool(payload.get("fs_force_refresh", False))

    async def _run_one(window: dict) -> dict:
        """Run feature selection, HMM, and tree training for one window."""
        wid = window["window_id"]
        gcs_prefix = f"walk_forward/oof_cohorts/{cohort_id}/w{wid}"  # app.wf_tree_fold.wf_fold_gcs_prefix
        result = {
            "window_id": wid,
            "train_range": [window["train_start"], window["train_end"]],
            "test_range": [window["test_start"], window["test_end"]],
            "model_metrics": {},
            "model_coverage": model_coverage,
            "source_prep_gcs_prefix": prep_prefix,
            "source_prep_manifest_checksum": prep_manifest_checksum,
            "source_producer_source_sha": producer_source_sha,
            "source_sequence_gcs_prefix": sequence_prefix,
            "source_sequence_manifest_checksum": sequence_manifest_evidence["artifact_checksum"],
        }

        for model_name in model_coverage["unsupported_models"]:
            result["model_metrics"][model_name] = {
                "status": "unsupported",
                "oos_ic": None,
                "reason": "model_not_in_active8_walk_forward_contract",
            }

        train_payload = _wf_fold_train_payload(
            payload, window, cohort_id=cohort_id, batch_count=batch_count, full137=full137,
            feature_semantic=feature_semantic, generation_mode=generation_mode)
        from services.active8_release_model_profiles import release_model_payload as active8_model_payload

        def _family_payload(model_name: str) -> dict:
            model_payload = {**train_payload, **active8_model_payload(model_name, schema_version=profile_schema)}
            if model_name == "TimeXer":
                model_payload.update(run_date=payload.get("knowledge_cutoff_date") or prep_manifest["source_business_date"],dataset_snapshot={
                    "manifest_path":prep_manifest_path,"manifest_checksum":prep_manifest_checksum})
            return model_payload

        # TimeXer reads only the sealed prep snapshot (no FS pool, no HMM result), and its fold is the window's
        # longest L4 call: it is sent here, before FS and HMM are awaited and so before every other GPU family.
        # Same payload and the same place in the gather below; only the send moves earlier.
        early_calls = {}
        if "TimeXer" in models:
            if fold_by_fold:
                early_calls["TimeXer"] = asyncio.ensure_future(
                    _run_colab_core_family_model(
                        "TimeXer", train_timexer_universal, _family_payload("TimeXer"), wid=wid
                    )
                )
            else:
                early_calls["TimeXer"] = asyncio.ensure_future(
                    train_timexer_universal.remote.aio(_family_payload("TimeXer")))

        # Step 0: per-window feature selection prevents future leakage in the tree path.
        # Tree training requires this pool for the same window.
        fs_ok = False
        try:
            fs_payload = {
                "window_id": wid,
                "train_end_date": window["train_end"],
                "gcs_prefix": gcs_prefix,
                "prep_gcs_prefix": str(payload.get("prep_gcs_prefix") or "universal"),
                "max_rounds": fs_max_rounds,
                "force_refresh": fs_force_refresh,
            }
            if full137:
                from app.features import FEATURE_COLS
                declared_features = prep_feature_names(feature_semantic, FEATURE_COLS)
                fs_result = {"selection_method": "predeclared_full131" if feature_semantic == FEATURE131_SEMANTIC else "predeclared_full137", "feature_pool": {
                    "tree_active": sorted(declared_features), "active": sorted(declared_features)},
                    "model_profile_schema_version": profile_schema}
            else:
                fs_result = await feature_selection_per_window.remote.aio(fs_payload)
            result["fs_result"] = fs_result
            fs_ok = not bool(fs_result.get("error"))
            if fs_ok:
                pool_summary = (
                    fs_result.get("feature_pool", {}).get("tree_active")
                    or fs_result.get("feature_pool", {}).get("active")
                    or []
                )
                if not pool_summary and fs_result.get("skipped"):
                    pool_summary = [None] * (fs_result.get("tree_active_count") or 0)
                result["fs_tree_active_count"] = len(pool_summary)
            else:
                print(f"[WF-Orchestrator] w{wid} FS failed: {fs_result.get('error')} -> tree blocked")
        except Exception as e:
            print(f"[WF-Orchestrator] w{wid} FS crashed: {e}")
            result["fs_result"] = {"error": str(e)}

        # Step 1: HMM (record-only). KD-03: the controller cuts one contract env per window.
        try:
            hmm_window = hmm_windows.get(str(wid)) or {
                "status": "not_trained", "reason": "hmm_window_env_missing", "history_days": 0}
            if "env" not in hmm_window:
                result["hmm_result"] = {**hmm_window, "window_id": wid}
            else:
                result["hmm_result"] = await train_wf_hmm_window.remote.aio({
                    "window_id": wid,
                    "train_end": window["train_end"],
                    "market_env": hmm_window["env"],
                    "cohort_id": cohort_id,
                })
        except Exception as e:
            print(f"[WF-Orchestrator] w{wid} HMM crashed: {e}")
            result["hmm_result"] = {"error": str(e)}

        # Step 2+3: active tree family
        requested = set(models)
        requested_trees = [m for m in models if m in {"LightGBM", "XGBoost", "ExtraTrees"}]
        need_tree = bool(requested_trees)
        tasks = []
        if need_tree:
            if fs_ok:
                # Explicit per-window pool path (<gcs_prefix>/feature_pool.json), the tree subset and the
                # R33 outer-test evidence; a research tree arm builds its fold payload the same way.
                from app.wf_tree_fold import wf_tree_fold_payload
                tree_payload = wf_tree_fold_payload(
                    train_payload, models=requested,
                    outer_test_evidence=_r33_outer_test_fold_evidence(profile_schema))
                if fold_by_fold:
                    tasks.append((
                        "tree",
                        _run_colab_core_tree_bundle(tree_payload, requested_trees, wid=wid),
                    ))
                else:
                    tasks.append(("tree", train_wf_tree_window.remote.aio(tree_payload)))
            else:
                result["tree_result"] = {
                    "error": "feature_selection_required",
                    "reason": "per-window feature selection failed or produced no valid pool",
                    "fs_result": result.get("fs_result"),
                }
                if fold_by_fold:
                    for leftover in early_calls.values():
                        if not leftover.done():
                            leftover.cancel()
                    if early_calls:
                        await asyncio.gather(*early_calls.values(), return_exceptions=True)
                    fs_err = str((result.get("fs_result") or {}).get("error") or "feature_selection_required").strip()
                    raise _ColabCoreModelFailedError(
                        window_id=wid,
                        model_name=requested_trees[0],
                        reason=f"feature_selection_required:{fs_err}",
                        attempts=1,
                    )
        family_tasks = (
            ("TabM", train_tabm_universal),
            ("GNN", train_gnn_graphsage_universal),
            ("DLinear", train_dlinear_universal),
            ("TimeXer", train_timexer_universal),
            ("PatchTST", train_patchtst_universal),
            ("iTransformer", train_itransformer_universal),
            ("ALSTM", train_alstm_universal),
            ("ModernNCA", train_modernnca_universal),
            ("MASTER", train_master_universal),
        )
        for model_name, fn in family_tasks:
            if model_name in requested:
                if fold_by_fold:
                    tasks.append((
                        model_name,
                        early_calls.pop(model_name, None)
                        or _run_colab_core_family_model(
                            model_name, fn, _family_payload(model_name), wid=wid
                        ),
                    ))
                else:
                    tasks.append((model_name, early_calls.pop(model_name, None) or fn.remote.aio(_family_payload(model_name))))
        gate = market_state.get("gate")
        if gate is not None:
            # Champion calls start now so the gate can see when they finish; gathered below as before.
            tasks = [(kind, asyncio.ensure_future(call)) for kind, call in tasks]
            gate.track(wid, gpu=[f for kind, f in tasks if kind in dict(family_tasks) and kind not in market_state["exempt"]])
        challenger_trainers = _oof_challenger_trainers(challenger_slots)
        challenger_results = {}
        for name in challenger_models:
            if name in challenger_trainers:
                trainer, slot_config = challenger_trainers[name]
                if slot_config.get("market_conditioner_arm") and "blocks" in market_state:
                    slot_payload = {
                        **train_payload, **active8_model_payload(slot_config["challenger_model"], schema_version=profile_schema),
                        **slot_config, "oof_challenger": True}
                    # Outside the window's gather, so the window's champion results are final without them. L4
                    # challengers wait for a ticket (one at a time while the champion runs, TAIL_GPU_PARALLEL after);
                    # every challenger still waiting or running TAIL_CAP_S after the champion is done is cancelled.
                    ticket = (gate.ticket((market_state["arms"].index(slot_config["market_conditioner_arm"]), wid))
                              if challenger_slots[name]["modal_function"] in market_state["gpu_functions"] else None)
                    market_state["deferred"].append((wid, name, asyncio.ensure_future(_market_challenger(
                        trainer, slot_payload, budget_s=None, gate=gate, ticket=ticket))))
                    continue
                # The slot trainer reports the model it resolved (e.g. LinearNeutralSize) in result["model"].
                # A data variant (app.variant_challengers) trains on its base family's fold payload, as a
                # market challenger does.
                family_payload = (active8_model_payload(slot_config["challenger_model"], schema_version=profile_schema)
                                  if slot_config.get("data_variant") else {})
                slot_call_payload = {**train_payload, **family_payload, **slot_config, "oof_challenger": True}
                if fold_by_fold:
                    tasks.append((
                        "challenger:" + name,
                        _run_colab_non_market_challenger(
                            trainer, slot_call_payload, slot_name=name, wid=wid
                        ),
                    ))
                else:
                    tasks.append(("challenger:" + name, trainer.remote.aio(slot_call_payload)))
            else:
                challenger_results[name] = {"status": "unsupported", "reason": "challenger_trainer_not_registered"}
        if tasks:
            if fold_by_fold:
                futs = [(kind, asyncio.ensure_future(call)) for kind, call in tasks]
                fut_to_idx = {fut: idx for idx, (_kind, fut) in enumerate(futs)}
                pending = set(fut_to_idx.keys())
                raw = [None] * len(futs)
                core_abort_exc: _ColabCoreModelFailedError | None = None
                try:
                    while pending:
                        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                        for fut in done:
                            idx = fut_to_idx[fut]
                            try:
                                raw[idx] = fut.result()
                            except _ColabCoreModelFailedError as core_exc:
                                if core_abort_exc is None:
                                    core_abort_exc = core_exc
                            except BaseException as exc:
                                raw[idx] = exc
                        if core_abort_exc is not None:
                            if gate is not None:
                                gate.closed.set()
                            for rem in pending:
                                if not rem.done():
                                    rem.cancel()
                            if pending:
                                await asyncio.gather(*pending, return_exceptions=True)
                            pending.clear()
                            raise core_abort_exc
                except BaseException:
                    if gate is not None:
                        gate.closed.set()
                    for rem in pending:
                        if not rem.done():
                            rem.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                    raise
                task_pairs = futs
            else:
                raw = await asyncio.gather(*[t[1] for t in tasks], return_exceptions=True)
                task_pairs = tasks
            for (kind, _), r in zip(task_pairs, raw):
                if kind.startswith("challenger:"):
                    challenger_results[kind.removeprefix("challenger:")] = _challenger_outcome(r)
                    continue
                if isinstance(r, BaseException):
                    print(f"[WF-Orchestrator] w{wid} {kind} crashed: {r}")
                    result[f"{kind}_result"] = {"error": str(r)}
                else:
                    result[f"{kind}_result"] = r

        # Consolidate per-model metrics
        for partial in [result.get("tree_result") or {}]:
            if not partial or partial.get("error"):
                continue
            tree_oof = {
                row.get("model_name"): row
                for row in ((partial.get("oos_artifact") or {}).get("individual_artifacts") or [])
            }
            for model_name, m in (partial.get("results") or {}).items():
                if m.get("skipped") or m.get("error"):
                    continue
                artifact = tree_oof.get(model_name) or {}
                coverage = _oof_coverage_contract(m.get("model_cpcv"))
                result["model_metrics"][model_name] = {
                    "status": "ready" if artifact.get("path") and coverage else "failed",
                    "oos_ic": m.get("oos_ic"),
                    "train_samples": m.get("train"),
                    "test_samples": m.get("test"),
                    "oof_artifact": artifact.get("path"),
                    "artifact_checksum": artifact.get("payload_checksum"),
                    **(coverage or {}),
                    "reason": (
                        None if artifact.get("path") and coverage
                        else "oof_coverage_evidence_missing" if artifact.get("path")
                        else "oof_artifact_missing"
                    ),
                }
        for model_name, _fn in family_tasks:
            if model_name not in requested:
                continue
            partial = result.get(f"{model_name}_result") or {}
            tracking = (partial.get("ic_tracking") or {}).get(model_name) or {}
            oof_artifact = partial.get("oof_artifact") or {}
            coverage = _oof_coverage_contract(tracking.get("model_cpcv"))
            if partial.get("error") or not oof_artifact.get("path") or not coverage:
                result["model_metrics"][model_name] = {
                    "status": "failed",
                    "oos_ic": tracking.get("oos_ic"),
                    "reason": (
                        partial.get("error")
                        or ("oof_coverage_evidence_missing" if oof_artifact.get("path") else "oof_artifact_missing")
                    ),
                }
                continue
            partial_meta = partial.get("metadata") if isinstance(partial.get("metadata"), dict) else {}
            result["model_metrics"][model_name] = {
                "status": "ready",
                "oos_ic": tracking.get("oos_ic"),
                "test_samples": tracking.get("oos_samples"),
                "oof_artifact": oof_artifact.get("path"),
                "artifact_checksum": oof_artifact.get("payload_checksum"),
                **({"metadata_path": str(partial["metadata_path"])}
                   if str(partial.get("metadata_path") or "").strip() else {}),
                **({"n_seeds": int(partial_meta["n_seeds"])}
                   if isinstance(partial_meta.get("n_seeds"), int) and not isinstance(partial_meta.get("n_seeds"), bool) else {}),
                **coverage,
            }
        from app.oof_forward_source_contract import assess_fold_forward_sources

        missing_models = [
            model_name for model_name in models
            if (result["model_metrics"].get(model_name) or {}).get("status") != "ready"
            or model_name not in result["model_metrics"]
        ]
        if fold_by_fold and missing_models:
            first_missing = missing_models[0]
            missing_reason = str(
                (result["model_metrics"].get(first_missing) or {}).get("reason")
                or "core_model_missing"
            ).strip()
            raise _ColabCoreModelFailedError(
                window_id=wid,
                model_name=first_missing,
                reason=missing_reason,
                attempts=2,
            )
        forward_source_contract = assess_fold_forward_sources(
            result,
            cohort_id=cohort_id,
        )
        result["forward_source_contract"] = forward_source_contract
        result["fold_blockers"] = list(forward_source_contract["reasons"])
        result["oof_fold_ready"] = not missing_models and forward_source_contract["ready"]
        result["missing_oof_models"] = missing_models
        if challenger_results:
            # GCS-only evidence; never a release-model metric or fold readiness vote.
            result["challenger_metrics"] = challenger_results
        return result

    async def _orchestrate() -> list[dict]:
        has_market_challengers = bool(
            pending_windows
            and any(
                (challenger_slots.get(name) or {}).get("payload_config", {}).get("market_conditioner_arm")
                for name in challenger_models
            )
        )
        if fold_by_fold:
            # Card #1066 Item 1 (Colab single-GPU): execute strictly fold-by-fold.
            # Each fold completes ALL primary models + variant challengers + market challengers
            # (including TabM_MKT9) via its own per-fold GpuGate(1) before the next fold starts.
            # Within a fold, CPU tree models still run concurrently with that fold's GPU models.
            from app.oof_artifact_recovery import (
                purge_incomplete_fold_artifacts,
                write_sealed_fold_completion_record,
            )

            tail_cap_s = None
            _timexer_backlog = None
            if has_market_challengers:
                from app.market_conditioner import (
                    ChallengerTailCapExceededError,
                    GATE_EXEMPT_GPU_FAMILIES,
                    GPU_ARM_ORDER,
                    GPU_CHALLENGER_FUNCTIONS,
                    GpuGate,
                    MarketConditionerBlockUnavailableError,
                    conditioner_for_arm,
                    is_tail_cap_exceeded_outcome,
                    resolve_tail_cap_s,
                )
                # Must-Fix 4 (Card #1066): On Colab fold-by-fold mode, fail closed BEFORE fold 1
                # completes if market conditioner blocks cannot be built for any scheduled arm
                # (never publish manifest.json or mark oof_cohort_ready=True with missing market models).
                blocks_result = await _market_blocks()
                if not isinstance(blocks_result, dict) or blocks_result.get("error"):
                    err_detail = (
                        blocks_result.get("error")
                        if isinstance(blocks_result, dict)
                        else f"invalid_type:{type(blocks_result).__name__}"
                    )
                    raise MarketConditionerBlockUnavailableError(
                        f"colab_market_conditioner_block_failed:{err_detail}"
                    )
                for slot_name in challenger_models:
                    slot_arm = (
                        (challenger_slots.get(slot_name) or {})
                        .get("payload_config", {})
                        .get("market_conditioner_arm")
                    )
                    if not slot_arm:
                        continue
                    _cond, arm_reason = conditioner_for_arm(slot_arm, blocks_result)
                    if arm_reason:
                        raise MarketConditionerBlockUnavailableError(
                            f"colab_market_conditioner_block_unavailable:{slot_name}:{slot_arm}:{arm_reason}"
                        )
                blocks_fut = asyncio.get_running_loop().create_future()
                blocks_fut.set_result(blocks_result)
                market_state["blocks"] = blocks_fut

                async def _timexer_backlog_fn() -> int:
                    return (await train_timexer_universal.get_current_stats.aio()).backlog

                _timexer_backlog = _timexer_backlog_fn
                tail_cap_s = resolve_tail_cap_s(payload)

            results: list[dict] = []
            for w in pending_windows:
                wid = w["window_id"]
                fold_gate = None
                if has_market_challengers:
                    fold_gate = GpuGate(1, backlog=_timexer_backlog, tail_cap_s=tail_cap_s)
                    market_state.update(
                        gate=fold_gate,
                        deferred=[],
                        arms=list(GPU_ARM_ORDER),
                        gpu_functions=GPU_CHALLENGER_FUNCTIONS,
                        exempt=GATE_EXEMPT_GPU_FAMILIES,
                    )
                try:
                    purged = purge_incomplete_fold_artifacts(
                        prep_bucket,
                        cohort_id=cohort_id,
                        window_id=wid,
                        prep_prefix=prep_prefix,
                        models=models,
                        challenger_models=challenger_models,
                        challenger_slots=challenger_slots,
                    )
                    if purged:
                        print(f"[WF-Orchestrator] Purged {len(purged)} stale/corrupt artifact(s) for w{wid} before recompute")
                    print(f"[WF-Orchestrator] Starting window {wid} (fold_by_fold=True)")
                    r = await _run_one(w)
                    print(f"[WF-Orchestrator] Finished window {wid} "
                          f"(ic={[(k, v.get('oos_ic')) for k, v in r.get('model_metrics',{}).items()]})")
                    # Claude Ruling Suggestion 1 (Colab only): if any non-market challenger exhausted
                    # its retries (failed twice) on this fold, stop immediately before next fold.
                    for slot_name in challenger_models:
                        ch_out = (r.get("challenger_metrics") or {}).get(slot_name)
                        if isinstance(ch_out, dict) and ch_out.get("status") != "ready":
                            fail_model = _challenger_alias(slot_name)
                            fail_reason = str(ch_out.get("reason") or "challenger_failed").strip()
                            fail_attempts = int(ch_out.get("attempts") or 0)
                            print(
                                f"[WF-Orchestrator] w{wid} challenger {fail_model} (slot={slot_name}) "
                                f"failed after {fail_attempts} attempt(s): {fail_reason}; "
                                "stopping immediately (Colab fail-closed)"
                            )
                            raise _ColabChallengerFailedError(
                                window_id=wid,
                                slot_name=str(slot_name),
                                model_name=fail_model,
                                reason=fail_reason,
                                attempts=fail_attempts,
                            )
                    fold_deferred = list(market_state.get("deferred") or ())
                    if fold_deferred and fold_gate is not None:
                        fold_gate.champion_done.set()
                        outcomes = await asyncio.gather(
                            *[f for _, _, f in fold_deferred], return_exceptions=True
                        )
                        timed_out_slots: list[str] = []
                        failed_market_slots: list[tuple[str, dict]] = []
                        for (_d_wid, name, _), outcome_raw in zip(fold_deferred, outcomes):
                            outcome = _challenger_outcome(outcome_raw)
                            r.setdefault("challenger_metrics", {})[name] = outcome
                            if is_tail_cap_exceeded_outcome(outcome):
                                timed_out_slots.append(str(name))
                            elif outcome.get("status") != "ready":
                                failed_market_slots.append((str(name), outcome))
                        if tail_cap_fail_closed and timed_out_slots:
                            raise ChallengerTailCapExceededError(
                                f"challenger_tail_cap_exceeded:w{wid}:"
                                f"{','.join(sorted(timed_out_slots))}:tail_cap_s={tail_cap_s}"
                            )
                        if failed_market_slots:
                            fail_slot, fail_outcome = failed_market_slots[0]
                            fail_model = _challenger_alias(fail_slot)
                            fail_reason = str(fail_outcome.get("reason") or "challenger_failed").strip()
                            fail_attempts = int(fail_outcome.get("attempts") or 0)
                            print(
                                f"[WF-Orchestrator] w{wid} market challenger {fail_model} (slot={fail_slot}) "
                                f"failed after {fail_attempts} attempt(s): {fail_reason}; "
                                "stopping immediately (Colab fail-closed)"
                            )
                            raise _ColabChallengerFailedError(
                                window_id=wid,
                                slot_name=fail_slot,
                                model_name=fail_model,
                                reason=fail_reason,
                                attempts=fail_attempts,
                            )
                    # Card #1066 SA Ruling #2 & CR r2 Must-Fix 2: Write the sealed per-fold completion
                    # record LAST (only after every base model & challenger artifact for this fold is on
                    # GCS/outbox). On Colab mode, a sealing failure MUST fail-closed immediately so we
                    # never swallow the bug and run remaining folds unsealed.
                    all_challengers_ready = all(
                        ((r.get("challenger_metrics") or {}).get(slot) or {}).get("status") == "ready"
                        for slot in challenger_models
                    )
                    if r.get("oof_fold_ready") is True and all_challengers_ready:
                        try:
                            sealed = write_sealed_fold_completion_record(
                                prep_bucket,
                                fold_result=r,
                                window=w,
                                models=models,
                                challenger_models=challenger_models,
                                challenger_slots=challenger_slots,
                                cohort_id=cohort_id,
                                prep_prefix=prep_prefix,
                                prep_manifest_checksum=prep_manifest_checksum,
                                sequence_prefix=sequence_prefix,
                                sequence_manifest_checksum=sequence_manifest_evidence["artifact_checksum"],
                                producer_source_sha=producer_source_sha,
                                feature_semantic_version=feature_semantic,
                            )
                            print(
                                f"[WF-Orchestrator] Sealed fold record w{wid}: "
                                f"path={sealed['path']} artifacts={sealed['artifact_count']} "
                                f"sha={sealed['record_checksum'][:12]}"
                            )
                        except Exception as seal_exc:  # noqa: BLE001
                            print(
                                f"[WF-Orchestrator] w{wid} fold seal failed "
                                f"({type(seal_exc).__name__}: {seal_exc}); "
                                "stopping immediately (Colab fail-closed)"
                            )
                            raise _ColabFoldSealError(
                                window_id=wid,
                                reason=f"{type(seal_exc).__name__}:{seal_exc}",
                            ) from seal_exc
                    results.append(r)
                finally:
                    for _, _, fut in list(market_state.get("deferred") or ()):
                        if not fut.done():
                            fut.cancel()
                    if fold_gate is not None:
                        fold_gate.cancel_watchers()
                    market_state["deferred"] = []
            return results

        # Modal default path (100% identical to origin/main): concurrent windows + cohort-wide GpuGate.
        sem = asyncio.Semaphore(concurrent)
        if has_market_challengers:
            from app.market_conditioner import (
                ChallengerTailCapExceededError,
                GATE_EXEMPT_GPU_FAMILIES, GPU_ARM_ORDER, GPU_CHALLENGER_FUNCTIONS, GpuGate,
                is_tail_cap_exceeded_outcome, resolve_tail_cap_s,
            )
            market_state["blocks"] = asyncio.ensure_future(_market_blocks())
            async def _timexer_backlog() -> int:  # TimeXer inputs still waiting for an L4 (any caller in the workspace)
                return (await train_timexer_universal.get_current_stats.aio()).backlog
            tail_cap_s = resolve_tail_cap_s(payload)
            market_state.update(gate=GpuGate(len(pending_windows), backlog=_timexer_backlog, tail_cap_s=tail_cap_s),
                                deferred=[], arms=list(GPU_ARM_ORDER),
                                gpu_functions=GPU_CHALLENGER_FUNCTIONS, exempt=GATE_EXEMPT_GPU_FAMILIES)

        async def _bounded(w):
            async with sem:
                print(f"[WF-Orchestrator] Starting window {w['window_id']}")
                r = await _run_one(w)
                print(f"[WF-Orchestrator] Finished window {w['window_id']} "
                      f"(ic={[(k, v.get('oos_ic')) for k, v in r.get('model_metrics',{}).items()]})")
                return r

        results = await asyncio.gather(*[_bounded(w) for w in pending_windows])
        if market_state.get("deferred"):
            # Every window returned, so the champion results are final; the challengers' tail starts here.
            market_state["gate"].champion_done.set()
            by_id = {r["window_id"]: r for r in results}
            outcomes = await asyncio.gather(*[f for _, _, f in market_state["deferred"]], return_exceptions=True)
            timed_out: list[str] = []
            for (wid, name, _), r in zip(market_state["deferred"], outcomes):
                outcome = _challenger_outcome(r)
                by_id[wid].setdefault("challenger_metrics", {})[name] = outcome
                if is_tail_cap_exceeded_outcome(outcome):
                    timed_out.append(f"w{wid}:{name}")
            if tail_cap_fail_closed and timed_out:
                raise ChallengerTailCapExceededError(
                    f"challenger_tail_cap_exceeded:{','.join(sorted(timed_out))}:tail_cap_s={tail_cap_s}"
                )
        return results

    # B1: prewarm shared training input cache in a short-lived US container before fold fan-out.
    # Performance only: failure degrades cleanly to direct GCS reads in child trainers, and the
    # receipt is logged only so manifest/fold checksums never depend on cache state.
    if pending_windows:
        if str(os.environ.get("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "1")).strip() in {
            "0",
            "false",
            "False",
        }:
            prewarm_receipt = {
                "status": "disabled",
                "schema_version": "modal-training-input-cache-v1",
                "cache_role": "performance_only",
                "production_effect": False,
                "prune_policy": "skip_on_walk_forward_prewarm",
                "pruned": False,
                "elapsed_s": 0.0,
                "bytes": 0,
                "disk_hits": 0,
                "misses": 0,
                **_training_input_cache_location(),
            }
        else:
            prewarm_started = time.monotonic()
            try:
                prewarm_receipt = prewarm_walk_forward_training_input_cache.remote({
                    "prep_gcs_prefix": prep_prefix,
                    "batch_count": int(batch_count),
                    "sequence_gcs_prefix": sequence_prefix,
                    "sequence_batch_count": int(sequence_batch_count),
                    "prep_manifest_path": prep_manifest_path,
                    "sequence_manifest_path": sequence_manifest_path,
                })
            except Exception as exc:
                prewarm_receipt = {
                    "status": "degraded",
                    "schema_version": "modal-training-input-cache-v1",
                    "cache_role": "performance_only",
                    "source_authority": "gcs_direct",
                    "production_effect": False,
                    "prune_policy": "skip_on_walk_forward_prewarm",
                    "pruned": False,
                    "elapsed_s": round(time.monotonic() - prewarm_started, 3),
                    "bytes": 0,
                    "disk_hits": 0,
                    "misses": 0,
                    "error": f"{type(exc).__name__}:{str(exc)[:300]}",
                    **_training_input_cache_location(),
                }
        print(
            f"[WF-Orchestrator] training_input_cache_prewarm "
            f"{json.dumps(prewarm_receipt, sort_keys=True, default=str)}",
            flush=True,
        )

    try:
        new_results = asyncio.run(_orchestrate())
    except _ColabFoldSealError as exc:
        return {
            "status": "failed",
            "error": f"fold_seal_failed:w{exc.window_id}:{exc.reason}",
            "cohort_id": cohort_id,
            "failed_window_id": exc.window_id,
            "fold_id": f"w{exc.window_id}",
            "required_action": "resume_oof_cohort_to_recompute_failed_fold",
        }
    except _ColabChallengerFailedError as exc:
        return {
            "status": "failed",
            "error": f"challenger_failed_twice:w{exc.window_id}:{exc.model_name}:{exc.reason}",
            "cohort_id": cohort_id,
            "failed_window_id": exc.window_id,
            "fold_id": f"w{exc.window_id}",
            "failed_slot": exc.slot_name,
            "failed_model": exc.model_name,
            "failure_reason": exc.reason,
            "attempts": exc.attempts,
            "required_action": "resume_oof_cohort_to_recompute_failed_fold",
        }
    except _ColabCoreModelFailedError as exc:
        return {
            "status": "failed",
            "error": exc.error_code,
            "cohort_id": cohort_id,
            "failed_window_id": exc.window_id,
            "fold_id": f"w{exc.window_id}",
            "failed_model": exc.model_name,
            "failure_reason": exc.reason,
            "attempts": exc.attempts,
            "required_action": "resume_oof_cohort_to_recompute_failed_fold",
        }
    new_by_id = {int(row["window_id"]): row for row in new_results}
    all_results = [
        reused_windows.get(int(window["window_id"]))
        or new_by_id[int(window["window_id"])]
        for window in windows
    ]

    # Aggregate
    per_model = {}
    n_err = 0
    for wr in all_results:
        if not wr.get("model_metrics"):
            n_err += 1
            continue
        for mname, m in wr["model_metrics"].items():
            if m.get("oos_ic") is None:
                continue
            per_model.setdefault(mname, []).append(float(m["oos_ic"]))

    summary = {}
    for mname, ics in per_model.items():
        import statistics
        if not ics:
            continue
        summary[mname] = {
            "n_windows": len(ics),
            "mean_ic": sum(ics) / len(ics),
            "std_ic": statistics.stdev(ics) if len(ics) >= 2 else 0.0,
            "min_ic": min(ics),
            "max_ic": max(ics),
            "positive_share": sum(1 for ic in ics if ic > 0) / len(ics),
            "ic_per_window": ics,
        }

    from app.model_validation import build_model_cpcv_evidence
    from app.oof_lineage import oof_date_cluster_rank_ic_from_bytes

    date_ic_cache: dict[str, list[dict]] = {}

    def _date_cluster_ics(path: str) -> list[dict]:
        if path not in date_ic_cache:
            raw = prep_bucket.blob(path).download_as_bytes()
            evidence = oof_date_cluster_rank_ic_from_bytes(raw)
            date_ic_cache[path] = list(evidence.get("date_cluster_ics") or [])
        return date_ic_cache[path]

    from app.oof_forward_source_contract import assess_orchestrator_roster_policy
    roster_policy = assess_orchestrator_roster_policy(
        profile_schema=profile_schema,
        models=models,
        active8_models=active8_models,
    )
    per_model_promotion_evidence = {}
    for model_name in roster_policy["evidence_models"]:
        fold_metrics = []
        artifact_contract_gaps = []
        for window_result in all_results:
            metrics = (window_result.get("model_metrics") or {}).get(model_name) or {}
            if metrics.get("oos_ic") is None:
                continue
            artifact_path = str(metrics.get("oof_artifact") or "").strip()
            if metrics.get("status") != "ready" or not artifact_path:
                artifact_contract_gaps.append(f"w{window_result['window_id']}")
                continue
            canonical_date_ics = _date_cluster_ics(artifact_path)
            canonical_fold_ic = (
                sum(float(row["rank_ic"]) for row in canonical_date_ics) / len(canonical_date_ics)
                if canonical_date_ics
                else None
            )
            if canonical_fold_ic is None:
                artifact_contract_gaps.append(f"w{window_result['window_id']}:date_market_ic_missing")
                continue
            fold_metrics.append({
                "fold_id": f"w{window_result['window_id']}",
                "oos_ic": canonical_fold_ic,
                "reported_oos_ic": metrics.get("oos_ic"),
                "test_rows": sum(int(row.get("test_rows") or 0) for row in canonical_date_ics),
                "coverage": float(metrics.get("coverage") or 0.0),
                "coverage_gate_semantics": metrics.get("coverage_gate_semantics"),
                "coverage_mode": metrics.get("coverage_mode"),
                "date_cluster_ics": canonical_date_ics,
                "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
            })
        evidence = build_model_cpcv_evidence(
            model=model_name,
            fold_metrics=fold_metrics,
            stage="promotion",
            method="outer_purged_walk_forward_rank_ic",
        )
        if artifact_contract_gaps:
            evidence["decision"] = "FAIL"
            evidence["passed"] = False
            evidence["serving_disposition"] = "FAIL"
            evidence["failed_gates"] = sorted(set([
                *(evidence.get("failed_gates") or []),
                "oof_fold_artifact_contract",
            ]))
            evidence["artifact_contract_gap_folds"] = artifact_contract_gaps
        per_model_promotion_evidence[model_name] = evidence

    # N13: a servable challenger the roster selection admits full-fits like a family, so it needs the
    # same outer-OOF evidence; kept under its own key so the family aggregate (eligibility, readiness)
    # is unchanged.
    from app.market_conditioner_release import challenger_promotion_evidence
    challenger_evidence = challenger_promotion_evidence(all_results, _date_cluster_ics, build_model_cpcv_evidence)

    # 2026-04-19 N2: aggregate per-window FS stats
    fs_stats = []
    for wr in all_results:
        fs_r = wr.get("fs_result") or {}
        if fs_r.get("error"):
            fs_stats.append({"window_id": wr.get("window_id"), "status": "error", "error": fs_r.get("error")})
        elif fs_r.get("skipped"):
            fs_stats.append({
                "window_id": wr.get("window_id"),
                "status": "cached",
                "tree_active_count": fs_r.get("tree_active_count"),
            })
        elif fs_r:
            pool_active = (
                fs_r.get("feature_pool", {}).get("tree_active")
                or fs_r.get("feature_pool", {}).get("active")
                or []
            )
            fs_stats.append({
                "window_id": wr.get("window_id"),
                "status": "computed",
                "tree_active_count": len(pool_active),
                "elapsed_s": fs_r.get("elapsed_s"),
            })

    aggregate = {
        "n_windows_total": len(all_results),
        "n_windows_errored": n_err,
        "per_model": summary,
        "model_coverage": model_coverage,
        "fs_stats": fs_stats,
        "elapsed_s": round(time.time() - t0, 1),
        "cohort_id": cohort_id,
        "generation_mode": generation_mode,
        "oof_ready_folds": sum(1 for row in all_results if row.get("oof_fold_ready")),
        "oof_failed_folds": [
            row.get("window_id") for row in all_results if not row.get("oof_fold_ready")
        ],
        "reused_fold_ids": sorted(reused_windows),
        "new_fold_ids": sorted(new_by_id),
        "reused_folds": len(reused_windows),
        "new_folds": len(new_by_id),
        "per_model_promotion_evidence": per_model_promotion_evidence,
        **({"challenger_promotion_evidence": challenger_evidence} if challenger_evidence else {}),
        "full_fit_eligible_models": [
            model_name
            for model_name, evidence in per_model_promotion_evidence.items()
            if evidence.get("decision") == "PASS"
        ],
        "full_fit_blocked_models": {
            model_name: evidence.get("failed_gates") or []
            for model_name, evidence in per_model_promotion_evidence.items()
            if evidence.get("decision") != "PASS"
        },
    }
    aggregate["oof_cohort_ready"] = (
        aggregate["oof_ready_folds"] == len(all_results)
        and not aggregate["oof_failed_folds"]
        and not model_coverage["unsupported_models"]
        and roster_policy["roster_ready"]
    )

    # Persist to GCS
    try:
        from google.cloud import storage
        bucket_name = _get_gcs_bucket_name()
        if not bucket_name:
            raise RuntimeError("GCS bucket not configured")
        bucket = storage.Client().bucket(bucket_name)
        import hashlib
        from app.oof_manifest_publisher import publish_oof_manifest

        manifest = {
            "schema_version": "active8-oof-cohort-manifest-v5",

            "cohort_id": cohort_id,
            "start_date": start_date,
            "end_date": end_date,
            "train_window_days": payload.get("train_window_days", 60),
            "test_window_days": payload.get("test_window_days", 30),
            "generation_mode": generation_mode,
            "target_semantic_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
            "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
            "model_set": models,
            "model_profile_schema_version":profile_schema,
            "prep_gcs_prefix": str(payload.get("prep_gcs_prefix") or "universal"),
            "prep_manifest": prep_manifest_evidence,
            "sequence_gcs_prefix": str(
                payload.get("sequence_gcs_prefix") or "universal/sequence_long/latest"
            ),
            "sequence_batch_count": int(payload.get("sequence_batch_count") or 5),
            "sequence_manifest": sequence_manifest_evidence,
            "model_set_signature": hashlib.sha256("|".join(models).encode("utf-8")).hexdigest(),
            "windows": all_results,
            "parent_manifest": parent_manifest,
            "aggregate": aggregate,
            "status": "ready" if aggregate["oof_cohort_ready"] else "failed",
        }
        publication = publish_oof_manifest(bucket, manifest)
        manifest = publication["manifest"]
        cohort_id = str(manifest["cohort_id"])
        aggregate["cohort_id"] = cohort_id
        gcs_path = str(publication["path"])
        print(
            f"[WF-Orchestrator] Published gs://{bucket.name}/{gcs_path} "
            f"mode={publication['publication_mode']}"
        )
    except Exception as e:
        print(f"[WF-Orchestrator] Persist failed: {e}")
        raise RuntimeError(f"active8_oof_manifest_persist_failed:{e}") from e

    # Research A/B arms (app.research_arms): only after the formal manifest exists, fire-and-forget, and
    # nothing they do (or fail to do) is written into the manifest or this return value.
    _spawn_research_arms(payload, windows, manifest=manifest, manifest_path=gcs_path, profile_schema=profile_schema,
                         fold_cohort_id=str(payload.get("cohort_id") or f"active8-oof-{start_date}-{end_date}"),
                         batch_count=batch_count, full137=full137, feature_semantic=feature_semantic,
                         generation_mode=generation_mode,
                         timexer_fields={"run_date": payload.get("knowledge_cutoff_date") or prep_manifest.get("source_business_date"),
                                         "dataset_snapshot": {"manifest_path": prep_manifest_path,
                                                              "manifest_checksum": prep_manifest_checksum}},
                         prep_manifest_checksum=prep_manifest_checksum)

    return {
        "gcs_path": gcs_path,
        "aggregate": aggregate,
        "manifest_checksum": manifest["manifest_checksum"],
        "publication_mode": publication["publication_mode"],
        "elapsed_s": round(time.time() - t0, 1),
    }


@app.function(
    gpu="L4",
    memory=4096,
    timeout=1800,                # 30 min for SHAP on selected samples.
    scaledown_window=60,
    max_containers=1,
)
def shap_feature_audit(payload: dict) -> dict:
    """Run SHAP feature importance audit."""
    _setup_env()
    from app.use_cases import run_shap_audit
    try:
        shap_samples = payload.get("shap_samples", 5000)
        return run_shap_audit(shap_samples=shap_samples)
    except Exception as e:
        return {"error": str(e), "type": "shap_audit"}


# Feature Selection Pipeline Modal wrapper.

@app.function(
    cpu=4,                       # Target permutation rounds are CPU-bound.
    memory=8192,                 # Spearman corr + LightGBM on full 960K samples
    timeout=7200,                # 120 min for signal gate, clustering, target permutation, K sweep, and diversity guard.
    scaledown_window=60,
    max_containers=1,
)
def feature_selection_pipeline(payload: dict) -> dict:
    """Run feature selection: signal gate, clustering, target permutation,
    IC/ICIR scoring, Optuna K Pareto sweep, and diversity guard.

    Reads prep .npz from GCS, writes feature_pool.json to GCS.
    """
    _setup_env()
    from app.feature_selection import run_feature_selection_pipeline
    from app.training_policy import FeatureSelectionPolicy, build_feature_selection_run_kwargs
    selection_params = FeatureSelectionPolicy.from_env().to_selection_params(payload)
    try:
        return run_feature_selection_pipeline(
            **build_feature_selection_run_kwargs(selection_params),
            dry_run=payload.get("dry_run", False),
            train_end_date=payload.get("train_end_date"),
            gcs_prefix=payload.get("gcs_prefix"),
        )
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc(), "type": "feature_selection"}


@app.function(
    cpu=2,
    memory=4096,
    timeout=1800,
    scaledown_window=60,
    max_containers=1,
)
def build_finlab_long_sequence_prep(payload: dict) -> dict:
    """Hydrate existing FinLab 3Y/5Y artifacts into sequence-only prep batches."""
    _setup_env()
    from app.long_history_sequence_prep import build_finlab_long_history_sequence_prep

    try:
        return build_finlab_long_history_sequence_prep(payload or {})
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "finlab_long_sequence_prep"}


@app.function(
    cpu=4,
    memory=12288,  # R33 full roster (2.4M rows x 131) peaked at 5.6 GiB.
    timeout=1800,
    scaledown_window=60,
    max_containers=1,
)
def rebuild_canonical_adjusted_prep(payload: dict) -> dict:
    """Rewrite immutable Active-8 labels/ranks from canonical adjusted FinLab bars."""
    _setup_env()
    from app.canonical_adjusted_prep import rebuild_canonical_adjusted_prep as _rebuild

    try:
        return _rebuild(payload or {})
    except Exception as e:
        import traceback
        return {
            "error": str(e),
            "trace": traceback.format_exc()[:4000],
            "type": "canonical_adjusted_prep",
        }


@app.function(
    cpu=4,
    memory=8192,
    timeout=3600,
    scaledown_window=60,
    max_containers=1,
)
def build_frozen_oof_forward_extension(payload: dict) -> dict:
    """Run immutable forward inference only; no training or promotion."""
    _setup_env()
    from app.oof_forward_extension import build_frozen_forward_extension, _verify_base_manifest

    try:
        from app.model_store import _get_bucket
        manifest = _verify_base_manifest(_get_bucket(), payload["base_manifest_path"])
        if "TimeXer" in (manifest.get("model_set") or []):
            return build_frozen_oof_forward_extension_gpu.remote(payload)
        return build_frozen_forward_extension(payload or {})
    except Exception as exc:
        import traceback
        return {
            "error": str(exc),
            "trace": traceback.format_exc()[:4000],
            "type": "frozen_oof_forward_extension",
        }

@app.function(gpu="L4", cpu=4, memory=8192, timeout=3600, max_containers=1)
def build_frozen_oof_forward_extension_gpu(payload: dict) -> dict:
    _setup_env()
    from app.oof_forward_extension import build_frozen_forward_extension
    return build_frozen_forward_extension(payload)


# 2026-04-19 ML_POOL Stage 0.2: DLinear universal training (one-shot)
@app.function(
    gpu="L4",
    memory=8192,
    timeout=1800,             # 30 min for universal sequence training.
    scaledown_window=60,
    max_containers=1,
)
def train_dlinear_universal(payload: dict) -> dict:
    """One-shot universal DLinear training across all stocks' close series.

    payload:
        series_close: list[list[float]]   raw close per stock
        seq_len/pred_len/kernel/n_epochs/batch_size/lr/val_ratio: hyperparams
        version: GCS save tag (default "v1")
        device: "cuda" (default if GPU avail) or "cpu"

    Returns:
        {"saved": {weights_path, metadata_path}, "metadata": {...}}
    """
    _setup_env()
    from app.dlinear_universal import train_dlinear, save_to_gcs
    try:
        import torch
        device = payload.get("device") or ("cuda" if torch.cuda.is_available() else "cpu")
        sequence_records = payload.get("sequence_records") or []
        if not sequence_records:
            from app.research_benchmarks.common import load_sequence_dataset

            sequence_records = load_sequence_dataset(payload or {}).records
        if str(payload.get("generation_mode") or "native").strip().lower() == "purged_oof":
            import json
            from app.model_store import _get_bucket

            prep_prefix = str(payload.get("gcs_prefix") or "").strip().rstrip("/")
            market_blob = _get_bucket().blob(f"{prep_prefix}/prep/symbol_market.json")
            if not market_blob.exists():
                raise ValueError("dlinear_oof_canonical_market_map_missing")
            market_by_symbol = json.loads(market_blob.download_as_text())
            sequence_records = [
                {**record, "market_type": market_by_symbol.get(str(record.get("symbol") or ""))}
                for record in sequence_records
                if market_by_symbol.get(str(record.get("symbol") or "")) in {"LISTED", "OTC", "EMERGING"}
            ]
        print(
            f"[DLinearTrain] starting series={len(sequence_records)} "
            f"seq_len={payload.get('seq_len', 512)} device={device}"
        )
        from app.deployment_refit import requested as deployment_refit_requested
        result = train_dlinear(
            series_close=payload.get("series_close") or [],
            sequence_records=sequence_records or None,
            seq_len=payload.get("seq_len", 512),
            pred_len=payload.get("pred_len", 5),
            kernel=payload.get("kernel", 25),
            n_epochs=payload.get("n_epochs", 30),
            batch_size=payload.get("batch_size", 256),
            lr=payload.get("lr", 1e-3),
            val_ratio=payload.get("val_ratio", 0.15),
            device=device,
            model_cpcv_policy=payload.get("model_cpcv_policy") or None,
            train_start=payload.get("train_start"),
            train_end=payload.get("train_end"),
            test_start=payload.get("test_start"),
            test_end=payload.get("test_end"),
            seed=int(payload.get("seed") or 42),
            full_fit=deployment_refit_requested(payload),
            knowledge_cutoff_date=payload.get("as_of_date") or payload.get("run_date"),
        )
        if result.get("error"):
            return result
        from app.training_policy import build_model_training_config_attestation

        training_config_attestation = build_model_training_config_attestation(
            "DLinear",
            payload,
            {
                "seq_len": payload.get("seq_len", 512),
                "pred_len": payload.get("pred_len", 5),
                "kernel": payload.get("kernel", 25),
                "n_epochs": payload.get("n_epochs", 30),
                "batch_size": payload.get("batch_size", 256),
                "lr": payload.get("lr", 1e-3),
                "val_ratio": payload.get("val_ratio", 0.15),
                "device": str(device),
                "seed": int(payload.get("seed") or 42),
                "reproducibility": result["metadata"].get("reproducibility"),
                "target_semantic_version": result["metadata"].get("target_semantic_version"),
            },
        )
        if training_config_attestation is not None:
            result["metadata"]["model_training_config_attestation"] = training_config_attestation
        version = payload.get("output_model_version") or payload.get("version", "v1")
        result["metadata"]["version"] = version
        result["metadata"]["model_pool_version"] = version
        saved = save_to_gcs(result["_state_dict_torch"], result["metadata"], version=version)
        oof_artifact = None
        if str(payload.get("generation_mode") or "native").strip().lower() == "purged_oof":
            import numpy as np
            from app.model_store import _get_bucket
            from app.oof_lineage import save_oof_prediction_artifact

            oof = result.get("oof_predictions") or {}
            oof_artifact = save_oof_prediction_artifact(
                bucket=_get_bucket(),
                gcs_prefix=str(payload.get("gcs_prefix") or "universal"),
                cohort_id=str(payload.get("cohort_id") or ""),
                fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
                model_name="DLinear",
                artifact_version=str(version),
                raw_scores=np.asarray(oof.get("raw_scores") or [], dtype=float),
                targets=np.asarray(oof.get("targets") or [], dtype=float),
                dates=np.asarray(oof.get("dates") or [], dtype=object),
                symbols=np.asarray(oof.get("symbols") or [], dtype=object),
                markets=np.asarray(oof.get("markets") or [], dtype=object),
                label_known_dates=np.asarray(oof.get("label_known_dates") or [], dtype=object),
                split_metadata={
                    "method": "explicit_signal_date_with_actual_label_purge",
                    "score_semantic_version": oof.get("score_semantic_version"),
                    "checkpoint_selection": result["metadata"].get("checkpoint_selection"),
                    "train_range": [payload.get("train_start"), payload.get("train_end")],
                    "test_range": [payload.get("test_start"), payload.get("test_end")],
                },
            )
        print(
            f"[DLinearTrain] done version={version} "
            f"oos_ic={result.get('ic_tracking', {}).get('DLinear', {}).get('oos_ic')}"
        )
        tracking = dict(result.get("ic_tracking", {}))
        dlinear_tracking = dict(tracking.get("DLinear") or {})
        dlinear_tracking.setdefault("model_cpcv", result["metadata"].get("model_cpcv"))
        tracking["DLinear"] = dlinear_tracking
        return {
            "saved": saved,
            "metadata": result["metadata"],
            "ic_tracking": tracking,
            "version": version,
            "elapsed_s": result["metadata"].get("elapsed_s"),
            "type": "dlinear_universal",
            "oof_artifact": oof_artifact,
        }
    except Exception as e:
        import traceback
        print(f"[DLinearTrain] failed: {e}")
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_dlinear_universal"}


# 2026-04-19 ML_POOL Stage 0.2: DLinear batch predict
@app.function(
    cpu=2,
    memory=2048,             # DLinear is tiny, just linear layers
    timeout=300,             # 5 min cap for whole watchlist
    scaledown_window=300,    # keep model warm 5 min
    max_containers=1,
)
def dlinear_universal_predict(payload: dict) -> dict:
    """Batch DLinear forecast for the watchlist.

    payload:
        series_list: list of {symbol: str, prices: list[float]}
        version: GCS model version (default "v1")
        horizon_used: which pred_len step to report (default 5)

    Returns:
        {"results": [{...}], "n_input": int, "n_success": int}
        If model is not in GCS yet, all rows return "weights not in GCS".
    """
    _setup_env()
    from app.dlinear_universal import dlinear_batch_predict
    try:
        results = dlinear_batch_predict(
            series_list=payload.get("series_list") or [],
            horizon_used=payload.get("horizon_used", 5),
            version=payload.get("version", "v1"),
        )
        return {"results": results, "n_input": len(payload.get("series_list") or []),
                "n_success": sum(1 for r in results if not r.get("error"))}
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "dlinear_universal_predict"}


# 2026-04-19 ML_POOL Stage 0.3: PatchTST universal training
@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    gpu="L4",
    memory=8192,
    timeout=3600,             # 60 min for ~1500 stocks ? ~330k windows ? 30 epochs
    scaledown_window=60,
    max_containers=1,
)
def train_patchtst_universal(payload: dict) -> dict:
    """One-shot NeuralForecast PatchTST training across all stocks' close series."""
    _setup_env()
    cache = _open_training_input_cache()
    from app.patchtst_universal import train_patchtst
    try:
        result = train_patchtst(
            series_close=payload.get("series_close") or [],
            sequence_records=payload.get("sequence_records") or None,
            seq_len=payload.get("seq_len", 512),
            pred_len=payload.get("pred_len", 5),
            n_epochs=payload.get("n_epochs", 30),
            batch_size=payload.get("batch_size", 256),
            val_ratio=payload.get("val_ratio", 0.15),
            version=payload.get("output_model_version") or payload.get("version", "v1"),
            max_steps=payload.get("max_steps"),
            seed=int(payload.get("seed") or 42),
            model_cpcv_policy=payload.get("model_cpcv_policy") or None,


            gcs_prefix=payload.get("gcs_prefix"),
            sequence_gcs_prefix=payload.get("sequence_gcs_prefix"),
            sequence_batch_count=payload.get("sequence_batch_count"),
            batch_count=payload.get("batch_count"),
            max_series=payload.get("max_series"),
            max_prep_stale_days=payload.get("max_prep_stale_days"),
            run_date=payload.get("run_date"),
            as_of_date=payload.get("as_of_date"),
            signal_date_max=payload.get("signal_date_max"),
            label_known_at_max=payload.get("label_known_at_max"),
            **({"pit_certification": payload["pit_certification"]} if payload.get("pit_certification") is not None else {}),
            **({"pit_contract_version": payload["pit_contract_version"]} if payload.get("pit_contract_version") is not None else {}),
            generation_mode=payload.get("generation_mode"),
            feature_semantic_version=payload.get("feature_semantic_version"),
            persist_oof_artifact=payload.get("persist_oof_artifact", True),
            research_source_bundle_checksum=payload.get("research_source_bundle_checksum"),
            oof_training_history_mode=payload.get("oof_training_history_mode"),
            trainer_deterministic=payload.get("trainer_deterministic", True),
            learning_rate=payload.get("learning_rate"),
            windows_batch_size=payload.get("windows_batch_size"),
            inference_windows_batch_size=payload.get("inference_windows_batch_size"),
            scaler_type=payload.get("scaler_type"),
            step_size=payload.get("step_size"),
            patch_len=payload.get("patch_len"),
            stride=payload.get("stride"),
            revin=payload.get("revin"),
            hidden_size=payload.get("hidden_size"),
            encoder_layers=payload.get("encoder_layers"),
            n_heads=payload.get("n_heads"),
            linear_hidden_size=payload.get("linear_hidden_size"),
            dropout=payload.get("dropout"),
            # R33 attestation and complete-horizon training both key off this flag.
            nf_require_complete_horizon=payload.get("nf_require_complete_horizon"),
            candidate_type=payload.get("candidate_type"),
            release_training_contract=payload.get("release_training_contract"),
            dataset_snapshot=payload.get("dataset_snapshot"),
            cohort_id=payload.get("cohort_id"),
            fold_id=payload.get("fold_id") or payload.get("window_id"),
            train_start=payload.get("train_start"),
            train_end=payload.get("train_end"),
            test_start=payload.get("test_start"),
            test_end=payload.get("test_end"),
            label_horizon_days=payload.get("label_horizon_days") or 5,
            # Research arms only (app.research_arms); a formal payload never carries the key.
            **({"research_arm": payload["research_arm"]} if payload.get("research_arm") is not None else {}),
        )
        if result.get("error"):
            return result
        return {
            "saved": result.get("saved"),
            "metadata": result["metadata"],
            "ic_tracking": result.get("ic_tracking", {}),
            "version": result.get("version"),
            "elapsed_s": result.get("elapsed_s"),
            "type": result.get("type", "neuralforecast_patchtst_universal"),

            "oof_artifact": result.get("oof_artifact"),
            "oof_evidence_path": result.get("oof_evidence_path"),
            "oof_evidence_checksum": result.get("oof_evidence_checksum"),
            "asof_prediction_artifact": result.get("asof_prediction_artifact"),
            "fold_model_artifact": result.get("fold_model_artifact"),
            "model_cpcv": result.get("model_cpcv"),
            "allowed_use": result.get("allowed_use"),
            "production_effect": result.get("production_effect"),
            "research_source_bundle_checksum": result.get("research_source_bundle_checksum"),
            "metrics": result.get("metrics"),
        }
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_patchtst_universal"}
    finally:
        _close_training_input_cache(cache, "train_patchtst_universal")


# 2026-04-19 ML_POOL Stage 0.3: PatchTST batch predict
@app.function(
    cpu=2,
    memory=4096,             # PatchTST is small (~1MB weights), but transformer needs torch overhead
    timeout=300,
    scaledown_window=300,
    max_containers=1,
)
def patchtst_universal_predict(payload: dict) -> dict:
    """Batch PatchTST forecast for the watchlist."""
    _setup_env()
    from app.patchtst_universal import patchtst_batch_predict
    try:
        results = patchtst_batch_predict(
            series_list=payload.get("series_list") or [],
            horizon_used=payload.get("horizon_used", 5),
            version=payload.get("version", "v1"),
            signal_date=payload.get("signal_date") or payload.get("run_date"),
        )
        return {"results": results, "n_input": len(payload.get("series_list") or []),
                "n_success": sum(1 for r in results if not r.get("error"))}
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "patchtst_universal_predict"}


# L3 sequence family: iTransformer artifact-backed batch predict.
@app.function(
    cpu=2,
    memory=4096,
    timeout=300,
    scaledown_window=300,
    max_containers=1,
)
def itransformer_universal_predict(payload: dict) -> dict:
    """Batch iTransformer forecast for the watchlist."""
    _setup_env()
    from app.itransformer_universal import itransformer_batch_predict
    try:
        results = itransformer_batch_predict(
            series_list=payload.get("series_list") or [],
            horizon_used=payload.get("horizon_used", 5),
            version=payload.get("version", "v1"),
            signal_date=payload.get("signal_date") or payload.get("run_date"),
        )
        return {"results": results, "n_input": len(payload.get("series_list") or []),
                "n_success": sum(1 for r in results if not r.get("error"))}
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "itransformer_universal_predict"}


@app.function(
    volumes=TRAINING_INPUT_CACHE_VOLUMES,
    gpu="L4",
    memory=8192,
    timeout=3600,
    scaledown_window=60,
    max_containers=1,
)
def train_itransformer_universal(payload: dict) -> dict:
    """Formal iTransformer artifact training and model_pool registration."""
    _setup_env()
    from app.itransformer_training import train_itransformer_universal as _train_itransformer_universal

    cache = _open_training_input_cache()
    try:
        return _train_itransformer_universal(payload or {})
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "train_itransformer_universal"}
    finally:
        _close_training_input_cache(cache, "train_itransformer_universal")


# L2 feature sidecar: TimesFM config-backed batch predict.
@app.function(
    gpu="L4",
    memory=8192,
    timeout=600,
    scaledown_window=300,
    max_containers=1,
)
def timesfm_universal_predict(payload: dict) -> dict:
    """Batch TimesFM forecast for the watchlist."""
    _setup_env()
    from app.timesfm_universal import timesfm_batch_predict
    try:
        results = timesfm_batch_predict(
            series_list=payload.get("series_list") or [],
            horizon_used=payload.get("horizon_used", 5),
            version=payload.get("version", "v1"),
            sequence_contract_points=payload.get("sequence_contract_points"),
            expected_checksum=payload.get("expected_checksum"),
        )
        return {"results": results, "n_input": len(payload.get("series_list") or []),
                "n_success": sum(1 for r in results if not r.get("error")),
                "n_error": sum(1 for r in results if r.get("error"))}
    except Exception as e:
        import traceback
        return {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "timesfm_universal_predict"}


# 2026-04-20 ML_POOL Stage 6.2: state-space batch predict (KalmanFilter + MarkovSwitching)
def _post_state_space_shadow_callback(input_payload: dict, result: dict, elapsed_s: float) -> dict | None:
    callback_url = str(input_payload.get("callback_url") or "").strip()
    if not callback_url:
        return None
    try:
        import httpx

        headers = {"Content-Type": "application/json"}
        token = str(input_payload.get("callback_token") or "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        payload_out = {
            "schema_version": "state-space-shadow-callback-v1",
            "run_date": input_payload.get("run_date"),
            "run_id": input_payload.get("run_id"),
            "source": "modal_state_space_shadow",
            "function_name": "state_space_universal_predict",
            "function_call_id": input_payload.get("function_call_id"),
            "horizon": input_payload.get("horizon", 5),
            "version_by_model": input_payload.get("version_by_model") or {},
            "elapsed_s": elapsed_s,
            "series_meta": [
                {
                    "symbol": row.get("symbol"),
                    "stock_id": row.get("stock_id"),
                }
                for row in (input_payload.get("series_list") or [])
                if isinstance(row, dict)
            ],
            "result": result,
        }
        resp = httpx.post(
            callback_url,
            json=payload_out,
            headers=headers,
            timeout=20,
            follow_redirects=True,
        )
        if resp.status_code < 200 or resp.status_code >= 300:
            raise RuntimeError(f"shadow callback returned HTTP {resp.status_code}")
        return {"ok": True, "status_code": resp.status_code, "url": sanitize_callback_url(resp.url)}
    except Exception as exc:  # noqa: BLE001 - shadow callback must never hide compute output.
        safe_error = sanitize_callback_error(exc, locals().get("token"))
        print(f"[StateSpaceUniversal] shadow callback failed: {safe_error}")
        return {"ok": False, "error": safe_error, "url": sanitize_callback_url(callback_url)}


@app.function(
    cpu=2,
    memory=2048,
    timeout=600,             # 10 min for per-stock state-space loop.
    scaledown_window=300,    # keep hyperparam cache warm
    max_containers=1,
)
def state_space_universal_predict(payload: dict) -> dict:
    """Batch state-space forecast (KalmanFilter or MarkovSwitching).

    payload:
        model_name: 'KalmanFilter' or 'MarkovSwitching'
        series_list: list of {symbol: str, prices: list[float]}
        horizon: int (default 5)
        version: hyperparams version (default 'v1')

    Returns: {"results": [...], "n_input": int, "n_success": int}
    """
    _setup_env()
    import time
    from app.state_space_universal import state_space_batch_predict, state_space_overlays_batch_predict
    t0 = time.time()
    try:
        model_names = payload.get("model_names")
        if isinstance(model_names, list) and model_names:
            result = state_space_overlays_batch_predict(
                model_names=[str(name) for name in model_names],
                series_list=payload.get("series_list") or [],
                horizon=payload.get("horizon", 5),
                version_by_model=payload.get("version_by_model") or {},
            )
        else:
            results = state_space_batch_predict(
                model_name=payload.get("model_name", "KalmanFilter"),
                series_list=payload.get("series_list") or [],
                horizon=payload.get("horizon", 5),
                version=payload.get("version", "v1"),
            )
            result = {"results": results, "n_input": len(payload.get("series_list") or []),
                      "n_success": sum(1 for r in results if not r.get("error"))}
    except Exception as e:
        import traceback
        result = {"error": str(e), "trace": traceback.format_exc()[:2000], "type": "state_space_universal_predict"}
    elapsed_s = round(time.time() - t0, 3)
    result["elapsed_s"] = elapsed_s
    callback_status = _post_state_space_shadow_callback(payload, result, elapsed_s)
    if callback_status is not None:
        result["shadow_callback"] = callback_status
    return result


@app.function(
    cpu=4,
    memory=8192,
    timeout=3600,                # 60 min cap for walk-forward window subset.
    scaledown_window=60,
    max_containers=3,            # parallel windows
)
def feature_selection_per_window(payload: dict) -> dict:
    """Walk-forward window-scoped feature selection.

    Filters prep data to train_end_date before running the pipeline,
    so the resulting pool reflects only the train horizon (no look-ahead).
    Writes to {gcs_prefix}/feature_pool.json (no monthly snapshot).

    payload:
        window_id (int)
        train_end_date (str, ISO date)
        gcs_prefix (str, e.g., "walk_forward/w0")
        max_rounds (int, default from FeatureSelectionPolicy window policy)
        force_refresh (bool, legacy) - accepted; exact input evidence cache owns reuse
    """
    _setup_env()
    import time
    from app.feature_selection import run_feature_selection_pipeline

    t0 = time.time()
    window_id = payload.get("window_id")
    train_end_date = payload["train_end_date"]
    gcs_prefix = payload["gcs_prefix"].rstrip("/")
    prep_gcs_prefix = str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/")
    from app.training_policy import FeatureSelectionPolicy, build_feature_selection_run_kwargs
    selection_params = FeatureSelectionPolicy.from_env().to_window_selection_params(payload)

    # The native evidence cache verifies prep bytes, cutoff and policy. A pool
    # merely existing at this path cannot prove label availability or lineage.
    try:
        result = run_feature_selection_pipeline(
            **build_feature_selection_run_kwargs(selection_params),
            train_end_date=train_end_date,
            gcs_prefix=gcs_prefix,
            prep_gcs_prefix=prep_gcs_prefix,
        )
        # Annotate for orchestrator aggregate
        result["window_id"] = window_id
        result["gcs_prefix"] = gcs_prefix
        result["elapsed_s"] = round(time.time() - t0, 1)
        return result
    except Exception as e:
        import traceback
        return {
            "error": str(e),
            "trace": traceback.format_exc()[:2000],
            "window_id": window_id,
            "gcs_prefix": gcs_prefix,
            "type": "feature_selection_per_window",
        }


@app.function(
    cpu=1,
    memory=1024,
    timeout=60,
    scaledown_window=60,
    max_containers=5,
)
def update_arf_reward(payload: dict) -> dict:
    """Update ARF/LinUCB reward state."""
    _setup_env()
    from app.use_cases import update_arf, ARFUpdateRequest
    try:
        req = ARFUpdateRequest(**payload)
        return update_arf(req)
    except Exception as e:
        return {"error": str(e)}


def _post_worker_scheduler_callback(payload: dict, result: dict, status: str, summary: str, duration_ms: int, error: str | None = None, *, timeout: int = 30, max_attempts: int = 3) -> dict:
    import json
    import os
    import time
    import urllib.error
    import urllib.request

    controller_callback_url = str(payload.get("controller_callback_url") or "").strip()
    controller_token = str(payload.get("controller_token") or os.environ.get("ML_CONTROLLER_TOKEN") or os.environ.get("ML_CONTROLLER_SECRET") or "").strip()
    callback_url = controller_callback_url or str(payload.get("callback_url") or "").strip()
    use_controller_callback = bool(controller_callback_url and controller_token)
    if not callback_url:
        worker_url = str(os.environ.get("STOCKVISION_WORKER_URL") or "").strip().rstrip("/")
        if worker_url:
            callback_url = f"{worker_url}/api/admin/scheduler-callback"
    callback_token = str(payload.get("callback_token") or os.environ.get("STOCKVISION_AUTH_TOKEN") or "").strip()
    if not callback_url or not callback_token:
        if not use_controller_callback:
            return {"status": "skipped", "reason": "callback_url_or_token_missing"}

    body = {
        "task": str(payload.get("callback_task") or "finlab-v4-backfill"),
        "status": status,
        "summary": summary,
        "duration_ms": duration_ms,
        "run_id": str(payload.get("run_id") or result.get("run_id") or ""),
        "run_date": payload.get("run_date"),
        "force": bool(payload.get("force")),
        "dispatch_attempt": int(payload.get("dispatch_attempt") or result.get("dispatch_attempt") or 1),
        "continue_evening_chain": bool(payload.get("continue_evening_chain")),
        "daily_source_refresh": bool(payload.get("daily_source_refresh")),
        "callback_mode": payload.get("callback_mode"),
        "result": {
            "run_id": result.get("run_id"),
            "summary": result.get("summary"),
            "requested_lanes": result.get("requested_lanes") or payload.get("lanes"),
            "canonical_d1_apply": result.get("canonical_d1_apply"),
            **(
                {"stock_id_validation_alerts": result.get("stock_id_validation_alerts")}
                if result.get("stock_id_validation_alerts")
                else {}
            ),
            "force": bool(payload.get("force")),
            "continue_evening_chain": bool(payload.get("continue_evening_chain")),
            "daily_source_refresh": bool(payload.get("daily_source_refresh")),
            "callback_mode": payload.get("callback_mode"),
            "dispatch_attempt": int(payload.get("dispatch_attempt") or result.get("dispatch_attempt") or 1),
        },
        "metadata": {
            "daily_source_refresh": bool(payload.get("daily_source_refresh")),
            "callback_mode": payload.get("callback_mode"),
            "requested_lanes": result.get("requested_lanes") or payload.get("lanes"),
            "dispatch_attempt": int(payload.get("dispatch_attempt") or result.get("dispatch_attempt") or 1),
        },
    }
    if error:
        body["error"] = error
    if result.get("stage_progress"):
        body["metadata"]["stage_progress"] = result["stage_progress"]
    req = urllib.request.Request(
        callback_url,
        data=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8"),
        headers=(
            {
                "X-Controller-Token": controller_token,
                "Content-Type": "application/json",
                "User-Agent": "stockvision-modal/1.0",
            }
            if use_controller_callback
            else {
                "Authorization": f"Bearer {callback_token}",
                "Content-Type": "application/json",
                "User-Agent": "stockvision-modal/1.0",
            }
        ),
        method="POST",
    )
    last_error: dict | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                text = resp.read().decode("utf-8", errors="replace")
                return {"status": "ok", "code": resp.status, "attempt": attempt, "text": text[:500]}
        except urllib.error.HTTPError as exc:
            last_error = {"status": "error", "code": exc.code, "attempt": attempt, "text": exc.read().decode("utf-8", errors="replace")[:500]}
        except Exception as exc:
            last_error = {
                "status": "error",
                "attempt": attempt,
                "error": sanitize_callback_error(exc, callback_token, controller_token),
            }
        if attempt < max_attempts:
            time.sleep(min(attempt * 2, 5))
    return last_error or {"status": "error", "error": "unknown_callback_failure"}


def _write_finlab_macro_context_to_d1() -> dict:
    import json
    import sys

    for path in ("/root", "/root/tools"):
        if path not in sys.path:
            sys.path.insert(0, path)

    from tools import finlab_macro_context_snapshot
    from tools import finlab_v4_remote_backfill

    finlab_macro_context_snapshot.login_finlab()
    rows = finlab_macro_context_snapshot.collect_snapshot()
    canonical_rows = finlab_macro_context_snapshot.collect_canonical_regime_context_rows(rows)
    statements = finlab_macro_context_snapshot.build_d1_upsert_statements(rows, canonical_rows)
    result = finlab_v4_remote_backfill.d1_batch_execute(
        statements,
        timeout=60.0,
        chunk_size=50,
        domain=finlab_v4_remote_backfill.market_owner_domain(),
    )
    return {"rows": len(rows), "canonical_rows": len(canonical_rows), "writeback": result}


def _write_external_evidence_to_d1(payload: dict, result: dict | None = None) -> dict:
    import contextlib
    import io
    import json
    import sys

    for path in ("/root", "/root/tools"):
        if path not in sys.path:
            sys.path.insert(0, path)

    target_date = str(payload.get("run_date") or (result or {}).get("target_date") or "").strip()
    if target_date:
        os.environ["TARGET_DATE"] = target_date
        os.environ.setdefault("AS_OF_DATE", target_date)

    from tools import materialize_external_evidence_once

    if target_date:
        materialize_external_evidence_once.TARGET_DATE = target_date
        materialize_external_evidence_once.AS_OF_DATE = os.environ.get("AS_OF_DATE", target_date)

    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout):
        materialize_external_evidence_once.main()
    output = stdout.getvalue()
    parsed: dict = {}
    for line in reversed([line.strip() for line in output.splitlines() if line.strip()]):
        try:
            candidate = json.loads(line)
        except Exception:
            continue
        if isinstance(candidate, dict):
            parsed = candidate
            break
    return {
        "status": "ok",
        "target_date": materialize_external_evidence_once.TARGET_DATE,
        "as_of_date": materialize_external_evidence_once.AS_OF_DATE,
        "summary": parsed,
        "stdout_tail": output[-4000:],
    }


@app.function(
    cpu=1,
    memory=512,
    timeout=120,
    scaledown_window=30,
    max_containers=1,
)
def gcs_writer_canary(payload: dict | None = None) -> dict:
    """Verify the dedicated Modal writer can create, read, and delete one object."""
    _setup_env()
    from google.cloud import storage
    from app.gcs_preflight import verify_gcs_object_lifecycle

    payload = payload or {}
    bucket_name = str(
        payload.get("gcs_bucket")
        or _get_gcs_bucket_name()
        or ""
    ).strip()
    if not bucket_name:
        raise RuntimeError("modal_gcs_writer_canary_bucket_not_configured")
    result = verify_gcs_object_lifecycle(
        storage.Client().bucket(bucket_name),
        workload="modal-gcs-writer",
        run_id=str(payload.get("run_id") or "manual"),
    )
    if payload.get("finlab_capture_upload"):
        from tools.finlab_gcs_upload import verify_capture_upload
        result["capture_upload"] = verify_capture_upload(storage.Client().bucket(bucket_name))
    return result


@app.function(
    cpu=2,
    memory=4096,
    timeout=7200,
    scaledown_window=60,
    max_containers=1,
)
def finlab_v4_backfill(payload: dict) -> dict:
    """Run FinLab canonical backfill on Modal and callback Worker on completion."""
    _setup_env()
    import contextlib
    import io
    import json
    import shutil
    import sys
    import time
    import traceback
    import uuid
    from pathlib import Path

    for path in ("/root", "/root/tools"):
        if path not in sys.path:
            sys.path.insert(0, path)
    from tools.finlab_capture_guard import callback_error, clear_deadline, install_deadline, redact

    started = time.time()
    run_id = str(payload.get("run_id") or "auto")
    dispatch_attempt = int(payload.get("dispatch_attempt") or 1)
    # Daily captures took 20-30 min (11/11-11/17). A fetch still running after the budget stops and
    # reports, instead of Modal killing the call at timeout=7200 without any callback.
    daily_capture = bool(payload.get("daily_refresh") or payload.get("continue_evening_chain"))
    deadline_seconds = 3600.0 if daily_capture else 6600.0
    try:
        deadline_seconds = float(payload.get("capture_deadline_seconds") or deadline_seconds)
    except (TypeError, ValueError):
        pass
    install_deadline(min(max(deadline_seconds, 60.0), 6600.0))
    # Each call writes its own directory. The run dir must stay named <run_id> (it is the capture_id),
    # so a resend of the same run_id that lands on this warm container cannot find the previous
    # attempt's output (daily_composition_output_already_exists).
    output_root = Path(str(payload.get("output_dir") or "/tmp/finlab_remote_backfill")) / f"attempt-{dispatch_attempt}-{uuid.uuid4().hex[:12]}"
    controller_env = {
        "FINLAB_CONTROLLER_D1_QUERY_URL": payload.get("controller_d1_query_url"),
        "FINLAB_CONTROLLER_D1_BATCH_URL": payload.get("controller_d1_batch_url"),
        "FINLAB_CONTROLLER_TOKEN": payload.get("controller_token"),
        "ML_CONTROLLER_TOKEN": payload.get("controller_token"),
        "CF_D1_MARKET_DB_ID": payload.get("cf_d1_market_db_id"),
        "CF_D1_CORE_DB_ID": payload.get("cf_d1_core_db_id"),
        "MULTI_D1_ACTIVE_DOMAINS": payload.get("multi_d1_active_domains"),
    }
    for key, value in controller_env.items():
        if value:
            os.environ[key] = str(value)
    print(
        f"[finlab_v4_backfill] start run_id={run_id} "
        f"dispatch_attempt={dispatch_attempt} "
        f"controller_proxy={bool(payload.get('controller_d1_query_url') and payload.get('controller_token'))} "
        f"controller_callback={bool(payload.get('controller_callback_url') and payload.get('controller_token'))}",
        flush=True,
    )
    start_callback = _post_worker_scheduler_callback(
        payload,
        {"run_id": run_id, "dispatch_attempt": dispatch_attempt},
        "running",
        f"FinLab V4 backfill started run_id={run_id} dispatch_attempt={dispatch_attempt}",
        0,
    )
    argv = [
        "finlab_v4_remote_backfill.py",
        "--years", str(int(payload.get("years") or 3)),
        "--run-id", run_id,
        "--output-dir", str(output_root),
        "--gcs-prefix", str(payload.get("gcs_prefix") or "finlab/v4/backfill"),
        "--canonical-window-days", str(int(payload.get("canonical_window_days") or 7)),
        "--canonical-d1-chunk-size", str(int(payload.get("canonical_d1_chunk_size") or 250)),
    ]
    if payload.get("write_d1", True):
        argv.append("--write-d1")
    if payload.get("gcs_bucket"):
        argv.extend(["--gcs-bucket", str(payload["gcs_bucket"])])
    elif payload.get("GCS_BUCKET_NAME"):
        argv.extend(["--gcs-bucket", str(payload["GCS_BUCKET_NAME"])])
    if payload.get("apply_canonical_d1", True):
        argv.append("--apply-canonical-d1")
    if payload.get("canonical_start_date"):
        argv.extend(["--canonical-start-date", str(payload["canonical_start_date"])])
    if payload.get("canonical_end_date"):
        argv.extend(["--canonical-end-date", str(payload["canonical_end_date"])])
    if payload.get("source_start_date"):
        argv.extend(["--source-start-date", str(payload["source_start_date"])])
    if payload.get("source_end_date"):
        argv.extend(["--source-end-date", str(payload["source_end_date"])])
    if payload.get("daily_refresh") or payload.get("continue_evening_chain"):
        argv.append("--daily-refresh")
    if payload.get("require_official_market_summary"):
        argv.append("--require-official-market-summary")
    if payload.get("canonical_datasets"):
        argv.extend(["--canonical-datasets", str(payload["canonical_datasets"])])
    if payload.get("canonical_limit_per_dataset"):
        argv.extend(["--canonical-limit-per-dataset", str(int(payload["canonical_limit_per_dataset"]))])
    if payload.get("lanes"):
        argv.extend(["--lanes", str(payload["lanes"])])
    if payload.get("key_scope_json"):
        argv.extend(["--key-scope-json", str(payload["key_scope_json"])])
    if payload.get("reuse_successful_artifacts"):
        argv.append("--reuse-successful-artifacts")
    if payload.get("canonical_keep_existing_when_null"):
        argv.extend(["--canonical-keep-existing-when-null", str(payload["canonical_keep_existing_when_null"])])
    if payload.get("canonical_dry_run"):
        argv.append("--canonical-dry-run")

    old_argv = sys.argv
    stdout = io.StringIO()
    from tools.finlab_stage_progress import StageProgress, install, reset
    def emit_stage(value):
        response = _post_worker_scheduler_callback(
            {**payload, 'callback_task': 'finlab-progress'}, {'stage_progress': value},
            'running', 'FinLab stage progress', 0, timeout=3, max_attempts=1)
        if response.get('status') != 'ok':
            print('[finlab-stage] telemetry_delivery_failed', file=sys.stderr, flush=True)
    stage_progress = StageProgress(run_id, payload.get('run_date'), dispatch_attempt, emit_stage)
    stage_token = install(stage_progress)
    try:
        stage_progress.start('acquire')
        from tools import finlab_v4_remote_backfill
        from google.cloud import storage
        from app.gcs_preflight import verify_gcs_object_lifecycle

        bucket_name = str(
            payload.get("gcs_bucket")
            or payload.get("GCS_BUCKET_NAME")
            or _get_gcs_bucket_name()
            or ""
        ).strip()
        if not bucket_name:
            raise RuntimeError("finlab_v4_gcs_bucket_not_configured")
        # Daily captures still validate the complete training history. Reuse
        # immutable official responses across containers instead of fetching
        # three years of per-session breadth on every evening run.
        os.environ.setdefault("GCS_BUCKET_NAME", bucket_name)
        os.environ.setdefault("FINLAB_OFFICIAL_HISTORY_CACHE_PREFIX", "finlab/v4/official-history-cache/v1")
        gcs_preflight = verify_gcs_object_lifecycle(
            storage.Client().bucket(bucket_name),
            workload="finlab-v4-backfill",
            run_id=run_id,
        )
        from tools.finlab_gcs_upload import verify_capture_upload
        gcs_preflight["capture_upload"] = verify_capture_upload(storage.Client().bucket(bucket_name))

        sys.argv = argv
        if payload.get("monthly_release_asof") is True:
            # HL1-1#B2: the monthly revenue release has its own entry; the shared tool's main() is unchanged.
            from tools import finlab_revenue_monthly_release
            with contextlib.redirect_stdout(stdout):
                exit_code = finlab_revenue_monthly_release.main()
        else:
            with contextlib.redirect_stdout(stdout):
                exit_code = finlab_v4_remote_backfill.main()
        output = stdout.getvalue()
        result = {
            "exit_code": exit_code,
            "stdout_tail": output[-4000:],
            "gcs_preflight": gcs_preflight,
        }
        for line in reversed([line.strip() for line in output.splitlines() if line.strip()]):
            try:
                parsed = json.loads(line)
            except Exception:
                continue
            if isinstance(parsed, dict):
                result.update(parsed)
                break
        if payload.get("write_d1", True) and payload.get("post_writebacks", True) is False:
            # M6: a taxonomy-only refresh owns neither the daily macro context nor that day's evidence.
            result["macro_context_writeback"] = {"status": "skipped", "reason": "post_writebacks_false"}
            result["external_evidence_writeback"] = {"status": "skipped", "reason": "post_writebacks_false"}
        elif payload.get("write_d1", True):
            try:
                result["macro_context_writeback"] = _write_finlab_macro_context_to_d1()
            except Exception as exc:
                result["macro_context_writeback"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
            try:
                result["external_evidence_writeback"] = _write_external_evidence_to_d1(payload, result)
            except Exception as exc:
                result["external_evidence_writeback"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
        else:
            result["macro_context_writeback"] = {"status": "skipped", "reason": "write_d1_false"}
            result["external_evidence_writeback"] = {"status": "skipped", "reason": "write_d1_false"}
        result["continue_evening_chain"] = bool(payload.get("continue_evening_chain"))
        result["dispatch_attempt"] = dispatch_attempt
        result["start_callback"] = start_callback
        duration_ms = int((time.time() - started) * 1000)
        macro_error = isinstance(result.get("macro_context_writeback"), dict) and result["macro_context_writeback"].get("status") == "error"
        external_error = isinstance(result.get("external_evidence_writeback"), dict) and result["external_evidence_writeback"].get("status") == "error"
        # External evidence is supplemental to the FinLab canonical refresh; do not
        # block the evening-chain callback after canonical D1 apply succeeds.
        backfill_ready = str(result.get("backfill_status") or "").strip().lower() == "ready"
        status = "success" if int(exit_code or 0) == 0 and backfill_ready and not macro_error else "error"
        stock_id_alerts = result.get("stock_id_validation_alerts") or []
        stock_id_alert_suffix = f" stock_id_validation_alerts={len(stock_id_alerts)}" if stock_id_alerts else ""
        summary = (
            f"FinLab V4 backfill run_id={result.get('run_id', run_id)} "
            f"status={result.get('backfill_status', 'ready')} "
            f"canonical={result.get('canonical_d1_apply') is not None} "
            f"rows={result.get('summary', {}).get('finlab_rows', 'n/a')} "
            f"macro_context={result.get('macro_context_writeback', {}).get('status', 'ok')} "
            f"external_evidence={result.get('external_evidence_writeback', {}).get('status', 'ok')}"
            f"{stock_id_alert_suffix}"
        )
        callback = _post_worker_scheduler_callback(payload, result, status, summary, duration_ms)
        result["callback"] = callback
        stage_progress.finish('completed' if status == 'success' and callback.get('status') == 'ok'
                              else 'failed' if status == 'error' else 'waiting')
        result['stage_progress'] = stage_progress.snapshot()
        result["status"] = status
        result["duration_ms"] = duration_ms
        return result
    except (Exception, SystemExit) as exc:
        duration_ms = int((time.time() - started) * 1000)
        # The summary keeps the `<type>: <message>` head the Worker classifier reads; the error adds
        # the innermost frames so the run log shows where it failed.
        error, error_detail = callback_error(exc)
        trace = redact(traceback.format_exc())[-4000:]
        print(f"[finlab_v4_backfill] error run_id={run_id} dispatch_attempt={dispatch_attempt} "
              f"{error_detail}\n{trace}", file=sys.stderr, flush=True)
        result = {
            "status": "error",
            "run_id": run_id,
            "error": error_detail,
            "trace": trace,
            "stdout_tail": stdout.getvalue()[-4000:],
            "continue_evening_chain": bool(payload.get("continue_evening_chain")),
            "duration_ms": duration_ms,
            "dispatch_attempt": dispatch_attempt,
            "start_callback": start_callback,
        }
        result["callback"] = _post_worker_scheduler_callback(payload, result, "error", error, duration_ms, error=error_detail)
        stage_progress.finish('failed')
        result['stage_progress'] = stage_progress.snapshot()
        return result
    finally:
        reset(stage_token)
        clear_deadline()
        sys.argv = old_argv
        # Only this call's directory. Artifacts are in GCS, where a later attempt's reuse finds them.
        shutil.rmtree(output_root, ignore_errors=True)


# Sealed R33 training capture (K15). Separate from finlab_v4_backfill so the
# daily pool, callbacks, and D1 writes stay untouched. Sizing: trial d took
# 13,473 s locally (official-history cache gaps); 28,800 s leaves 2.1x. Peak
# memory of a 3y capture was never measured; the 16 GiB request covers the
# measured broker-normalize delta (+1.96 GB on 20M rows) plus the six lanes'
# frames (~30M raw rows in trial d) with room, and peak RSS is returned.
# nonpreemptible: CPU-only function (Modal bills CPU/memory at 3x list); a
# preemption restart would rerun hours of capture. A restart of the same call
# still re-enters through the run-id claim.
@app.function(
    cpu=2,
    memory=16384,
    timeout=28800,
    scaledown_window=60,
    max_containers=1,
    retries=0,
    nonpreemptible=True,
)
def finlab_v4_training_capture(payload: dict) -> dict:
    """Run one GCS-only FinLab training capture: no D1, no Worker/controller callbacks."""
    _setup_env()
    import contextlib
    import io
    import json
    import resource
    import sys
    import time

    for path in ("/root", "/root/tools"):
        if path not in sys.path:
            sys.path.insert(0, path)
    from app.finlab_training_capture import (
        FINLAB_AUTH_ENV_NAMES,
        claim_run,
        scrub_training_capture_env,
        training_capture_argv,
        training_capture_gcs_prefix,
    )
    from app.gcs_preflight import verify_gcs_object_lifecycle
    from google.cloud import storage
    from tools.finlab_gcs_upload import verify_capture_upload

    started = time.time()
    removed_env = scrub_training_capture_env(os.environ)
    # Imported after the scrub; its CORE_SPECS is the lane set the tool accepts.
    from tools import finlab_v4_remote_backfill
    bucket_name = str(payload.get("gcs_bucket") or _get_gcs_bucket_name() or "").strip()
    argv = training_capture_argv(payload, bucket_name=bucket_name,
                                 known_lanes={spec.lane for spec in finlab_v4_remote_backfill.CORE_SPECS})
    run_id = str(payload["run_id"])
    bucket = storage.Client().bucket(bucket_name)
    claim = claim_run(bucket, gcs_prefix=training_capture_gcs_prefix(payload), run_id=run_id,
                      function_call_id=modal.current_function_call_id(), input_id=modal.current_input_id(),
                      source_sha=os.environ.get("STOCKVISION_SOURCE_SHA"))
    os.environ.setdefault("GCS_BUCKET_NAME", bucket_name)
    os.environ.setdefault("FINLAB_OFFICIAL_HISTORY_CACHE_PREFIX", "finlab/v4/official-history-cache/v1")
    gcs_preflight = verify_gcs_object_lifecycle(bucket, workload="finlab-v4-training-capture", run_id=run_id)
    gcs_preflight["capture_upload"] = verify_capture_upload(bucket)
    print(f"[finlab_v4_training_capture] start run_id={run_id} claim={claim['state']} argv={argv[1:]} "
          f"removed_env={removed_env}", flush=True)

    old_argv = sys.argv
    stdout = io.StringIO()
    try:
        sys.argv = argv
        with contextlib.redirect_stdout(stdout):
            exit_code = finlab_v4_remote_backfill.main()
    except SystemExit as exc:
        raise RuntimeError(f"finlab_training_capture_exit:{exc}") from exc
    finally:
        sys.argv = old_argv
    output = stdout.getvalue()
    result: dict = {}
    for line in reversed([line.strip() for line in output.splitlines() if line.strip()]):
        try:
            parsed = json.loads(line)
        except Exception:
            continue
        if isinstance(parsed, dict):
            result.update(parsed)
            break
    ready = str(result.get("backfill_status") or "").strip().lower() == "ready"
    result.update({
        "status": "success" if int(exit_code or 0) == 0 and ready else "error",
        "exit_code": exit_code,
        "argv": argv[1:],
        "gcs_preflight": gcs_preflight,
        "claim": claim,
        "removed_env_names": removed_env,
        "finlab_auth_env_names": [name for name in FINLAB_AUTH_ENV_NAMES if os.environ.get(name)],
        "peak_rss_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
        "duration_s": round(time.time() - started, 1),
        "stdout_tail": output[-4000:],
    })
    print(f"[finlab_v4_training_capture] done run_id={run_id} status={result['status']} "
          f"backfill_status={result.get('backfill_status')} peak_rss_mb={result['peak_rss_mb']} "
          f"duration_s={result['duration_s']}", flush=True)
    return result


# ASGI web endpoint for warmup, health, IC audit, and Optuna routes.

@app.function(
    cpu=2,            # 2026-04-07 bumped: Optuna 200 trials needs CPU
    memory=4096,      # Optuna routes join paper orders and predictions.
    timeout=1800,     # Optuna signal/SLTP trials can take several minutes.
    scaledown_window=60,
    max_containers=2,
    secrets=[ml_service_token_secret],
)
@modal.concurrent(max_inputs=4)
@modal.asgi_app()
def fastapi_app():
    """ASGI endpoint for warmup, health, IC audit, and Optuna routes."""
    _setup_env()
    from app.main import app as fastapi_application
    return fastapi_application


# L4 first, A10 (Modal's name for the A10G) only when no L4 can be scheduled. On 10/29 and
# 11/11 the L4-only request waited over 2 h for capacity, the run failed and Paper lost a day.
# Both cards run the fp32 weights with TF32 matmuls (matmul_precision 'high'); scores are not
# bit-identical across the two. 11/13 replay of the sealed 11/10 and 11/12 inputs: A10 vs L4
# max|d score| 1.8e-4 (median score 0.019), Spearman 0.999996, at most 3 rank shifts, no sign flips.
# timeout=900 counts execution only; queueing is bounded by the stage journal's queue limit.
@app.function(gpu=["L4", "A10"], cpu=2, memory=8192, timeout=900, max_containers=1, scaledown_window=60)
def timexer_universal_predict(payload: dict) -> dict:
    """Immutable official TimeXer inference; no fit or publication side effects."""
    _setup_env()
    import sys
    from app.timexer_inference import batch_predict
    from app.pipeline_prediction_stages import GPU_SCHEMA, GCSStore, run_gpu_stage
    _batch_with_receipt = getattr(sys.modules.get("app.timexer_inference"), "batch_predict_with_receipt", None)
    def _call_timexer(source):
        if callable(_batch_with_receipt):
            return _batch_with_receipt(**source)
        return batch_predict(**source), None
    def predict(source):
        if payload.get('schema_version') == GPU_SCHEMA:
            expected = payload['reference'].get('expected_source_sha')
            if not expected or os.environ.get('STOCKVISION_SOURCE_SHA') != expected:
                raise ValueError('pipeline_stage_gpu_source_sha_mismatch')
        rows, receipt = _call_timexer(source)
        return {"results": rows, "n_input": len(source["series_list"]),
                "n_success": sum(row.get("available") is True for row in rows),
                **({"receipt": receipt} if isinstance(receipt, dict) else {})}
    if payload.get('schema_version') == GPU_SCHEMA:
        from google.cloud import storage
        return run_gpu_stage(GCSStore(storage.Client().bucket(_get_gcs_bucket_name())), payload,
            predict=predict, resume=pipeline_prediction_bundle.spawn)
    results, receipt = _call_timexer(payload)
    return {"results":results, "n_input":len(payload["series_list"]),
            "n_success":sum(row.get("available") is True for row in results),
            **({"receipt": receipt} if isinstance(receipt, dict) else {})}


# Steps replay on device-resident windows from one Python thread: the R33 run used 1 of 8 requested cores.
@app.function(volumes=TRAINING_INPUT_CACHE_VOLUMES, gpu="L4", cpu=2, memory=16384, timeout=21600, max_containers=7,
              scaledown_window=60)
def train_timexer_universal(payload: dict) -> dict:
    """Official TimeXer OOF/full-fit; candidate files never confer serving authority."""
    _setup_env()
    cache = _open_training_input_cache()
    try:
        from app.timexer_job import run
        return run(payload)
    finally:
        _close_training_input_cache(cache, "train_timexer_universal")


@app.function(cpu=8, memory=8192, timeout=3600,
              max_containers=1, scaledown_window=10, retries=0)
def train_l4_tabpack_candidate(payload: dict) -> dict:
    _setup_env()
    from app.l4_tabpack_job import run
    return run(payload)


@app.function(cpu=8, memory=16384, timeout=7200,
              max_containers=1, scaledown_window=10, retries=0)
def train_l4_mlp_median_candidate(payload: dict) -> dict:
    _setup_env()
    from app.l4_mlp_job import run
    return run(payload)


@app.function(cpu=4, memory=12288, timeout=1800, scaledown_window=60, max_containers=1, retries=0)
def rebuild_canonical_adjusted_prep_event(payload: dict) -> dict:
    _setup_env()
    from app.oof_adjusted_prep_event import run
    return run(payload, token=_controller_callback_token())


@app.function(image=tabpack_image, gpu='L4', cpu=8, memory=8192, timeout=3600,
              max_containers=1, scaledown_window=10, retries=0)
def fit_l4_tabpack_gpu(payload: dict) -> dict:
    _setup_env()
    from app.l4_tabpack_stages import run_stage
    return run_stage(payload, 'gpu')


@app.function(cpu=8, memory=8192, timeout=1800, max_containers=1, scaledown_window=10, retries=0)
def finalize_l4_tabpack_candidate(payload: dict) -> dict:
    _setup_env()
    from app.l4_tabpack_stages import run_stage
    return run_stage(payload, 'finalize')


@app.function(cpu=8, memory=16384, timeout=7200, max_containers=1,
              scaledown_window=10, retries=0)
def l4_native_prediction(payload: dict) -> dict:
    _setup_env()
    from google.cloud import storage
    from app.l4_native_observation import run_reference
    bucket=storage.Client().bucket(get_gcs_bucket_name())
    return run_reference(payload, read=lambda path:bucket.blob(path).download_as_bytes(),
                         compute=_compute_pipeline_prediction_bundle)


@app.function(image=tabpack_image, gpu='L4', cpu=(8,8), memory=(16384,16384),
              timeout=28800, max_containers=3, scaledown_window=2, retries=0)
def fit_l4_r2_seed(payload: dict) -> dict:
    """Six-hour fit budget plus two-hour independent checkpoint verification."""
    _setup_env()
    from app.l4_r2_job import run
    return run(payload)
