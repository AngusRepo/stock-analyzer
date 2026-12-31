"""Shim bootstrap, zero-credential guard, Modal code layout, and execution receipt (`#663-C2`).

Implements SPEC §2.3 & SUBCARDS C2:
- `assert_zero_vm_credentials`: fail-closed pre-flight check ensuring ZERO GCS/CF/controller/
  Modal/FinLab/TOTP credentials exist in VM environment variables or credential key files.
- `setup_modal_code_layout`: replicates `modal_app.py:146-157` directory & file layout locally.
- `compute_shim_tree_sha256`: deterministic SHA-256 over `scripts/r33_colab/shim/` excluding
  `__pycache__/`, `*.pyc`, `*.pyo`, and `tests/`.
- `ShimRuntime`: unified context manager activating zero-cred guard, `net_guard`, `gcs_shim`,
  `modal_shim`, `TaskScheduler`, deterministic env vars (`modal_app.py:139-143`), and
  `STOCKVISION_SOURCE_SHA = producer_sha`.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Collection, Iterable, Literal, Mapping

from .bucket_guard import BucketSource
from .exceptions import VmCredentialLeakError
from .gcs_shim.mirror import (
    DEFAULT_MIRROR_BUCKET_NAME,
    GcsShimConfig,
    LocalGcsStore,
    install_gcs_shim,
    uninstall_gcs_shim,
)
from .modal_shim.api import install_modal_shim, uninstall_modal_shim
from .net_guard import install_net_guard, uninstall_net_guard
from .scheduler import (
    ChildBootstrapConfig,
    DEFAULT_GPU_TOKENS,
    DEFAULT_RAM_BUDGET_MB,
    TaskScheduler,
    normalize_mem_map,
)

SHIM_RECEIPT_SCHEMA_VERSION = "r33-colab-shim-execution-receipt-v1"
DEFAULT_PRODUCER_RUNTIME = "colab-l4"

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")

# Exact deterministic env vars from `ml-service/modal_app.py:139-143`.
DETERMINISTIC_ML_ENV: Mapping[str, str] = {
    "PYTHONHASHSEED": "42",
    "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
    "TORCH_FLOAT32_MATMUL_PRECISION": "high",
}

FORBIDDEN_CREDENTIAL_ENV_EXACT: frozenset[str] = frozenset({
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_APPLICATION_CREDENTIALS_JSON",
    "GOOGLE_APPLICATION_CREDENTIALS_PATH",
    "GCP_WIF_PROJECT_NUMBER",
    "GCP_WIF_PROJECT_ID",
    "GCP_WIF_POOL_ID",
    "GCP_WIF_PROVIDER_ID",
    "GCP_WIF_SERVICE_ACCOUNT",
    "MODAL_TOKEN_ID",
    "MODAL_TOKEN_SECRET",
    "MODAL_IDENTITY_TOKEN",
    "CF_API_TOKEN",
    "CF_ACCOUNT_ID",
    "CF_D1_DB_ID",
    "CF_D1_LEARNING_DB_ID",
    "CLOUDFLARE_API_TOKEN",
    "CLOUDFLARE_ACCOUNT_ID",
    "ML_CONTROLLER_TOKEN",
    "ML_CONTROLLER_SECRET",
    "INTERNAL_TOKEN",
    "STOCKVISION_AUTH_TOKEN",
    "RETRAIN_CALLBACK_TOKEN",
    "ML_SERVICE_SECRET",
    "FINLAB_API_KEY",
    "FINLAB_REFRESH_TOKEN",
    "FINLAB_SESSION_ID",
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "COLAB_SECRET",
    "TOTP_SECRET",
})

FORBIDDEN_CREDENTIAL_ENV_PREFIXES: tuple[str, ...] = (
    "GOOGLE_APPLICATION_",
    "GCP_WIF_",
    "CLOUDFLARE_",
    "CF_",
    "ML_CONTROLLER_",
    "MODAL_TOKEN_",
    "FINLAB_",
    "COLAB_SECRET",
)

FORBIDDEN_CREDENTIAL_ENV_TOKENS: tuple[str, ...] = (
    "CREDENTIAL",
    "PRIVATE_KEY",
    "API_KEY",
    "SECRET",
    "PASSWORD",
    "TOTP",
    "AUTH_TOKEN",
)


def default_vm_credential_paths() -> tuple[Path, ...]:
    """Standard GCP/Modal/Colab credential file paths that MUST NOT exist on a Colab VM."""
    home = Path.home()
    return (
        Path("/tmp/gcs-credentials.json"),
        Path("/tmp/gcp-wif.json"),
        Path("/tmp/modal-identity-token.jwt"),
        Path("/content/.config/application_default_credentials.json"),
        Path("/content/.config/gcloud/application_default_credentials.json"),
        home / ".config" / "gcloud" / "application_default_credentials.json",
        home / ".modal.toml",
    )


def _is_forbidden_env_key(key: str) -> bool:
    upper = str(key or "").strip().upper()
    if not upper:
        return False
    if upper in FORBIDDEN_CREDENTIAL_ENV_EXACT:
        return True
    if any(upper.startswith(prefix) for prefix in FORBIDDEN_CREDENTIAL_ENV_PREFIXES):
        return True
    if any(tok in upper for tok in FORBIDDEN_CREDENTIAL_ENV_TOKENS):
        return True
    return False


def assert_zero_vm_credentials(
    *,
    env: Mapping[str, str] | None = None,
    check_paths: Iterable[str | os.PathLike[str]] | None = None,
    check_default_vm_paths: bool = False,
) -> None:
    """Fail-closed check ensuring zero GCS/CF/controller/Modal/FinLab credentials exist.

    Never echoes credential values in error messages (only offending variable names or paths).
    """
    source_env = os.environ if env is None else env
    offending_vars: list[str] = []
    for key, value in sorted(source_env.items()):
        if not str(value or "").strip():
            continue
        if _is_forbidden_env_key(key):
            offending_vars.append(str(key))

    paths_to_scan: list[Path] = []
    if check_default_vm_paths:
        paths_to_scan.extend(default_vm_credential_paths())
    if check_paths is not None:
        paths_to_scan.extend(Path(p) for p in check_paths)

    offending_files: list[str] = []
    for path in paths_to_scan:
        if path.exists():
            offending_files.append(str(path))

    if offending_vars or offending_files:
        parts: list[str] = []
        if offending_vars:
            parts.append(f"env={','.join(sorted(set(offending_vars)))}")
        if offending_files:
            parts.append(f"files={','.join(sorted(set(offending_files)))}")
        raise VmCredentialLeakError(f"vm_credentials_detected:{';'.join(parts)}")


def compute_shim_tree_sha256(shim_root: Path | None = None) -> str:
    """Compute a deterministic SHA-256 over `scripts/r33_colab/shim/` (excluding `__pycache__` and `tests/`)."""
    root = Path(shim_root).resolve() if shim_root is not None else Path(__file__).resolve().parent
    if not root.is_dir():
        raise FileNotFoundError(f"shim_root_missing:{root}")

    entries: list[tuple[str, Path]] = []
    for fp in root.rglob("*"):
        if not fp.is_file():
            continue
        rel = fp.relative_to(root)
        parts = rel.parts
        if not parts:
            continue
        if parts[0] == "tests":
            continue
        if any(part == "__pycache__" or part.startswith(".") for part in parts):
            continue
        if fp.suffix in {".pyc", ".pyo"}:
            continue
        entries.append((rel.as_posix(), fp))

    if not entries:
        raise ValueError(f"shim_tree_empty:{root}")

    hasher = hashlib.sha256()
    for rel_posix, fp in sorted(entries, key=lambda item: item[0]):
        raw = fp.read_bytes()
        hasher.update(rel_posix.encode("utf-8"))
        hasher.update(b"\x00")
        hasher.update(str(len(raw)).encode("ascii"))
        hasher.update(b"\x00")
        hasher.update(raw)
        hasher.update(b"\n")
    return hasher.hexdigest()


def normalize_producer_sha(producer_sha: str) -> str:
    cleaned = str(producer_sha or "").strip().lower()
    if not _HEX40_RE.fullmatch(cleaned):
        raise ValueError(f"invalid_producer_sha:{producer_sha!r}:expected_40_hex")
    return cleaned


def _symlink_or_replace(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.is_symlink() or dst.is_file():
        dst.unlink()
    elif dst.is_dir():
        # Leave an already-materialized real directory untouched only if it's already a link target;
        # otherwise avoid destructive rmtree and raise.
        raise FileExistsError(f"modal_layout_target_is_real_dir:{dst}")
    os.symlink(str(src.resolve()), str(dst))


def setup_modal_code_layout(repo_root: Path, layout_root: Path) -> Path:
    """Replicate `modal_app.py:146-157` container `/root/*` layout under `layout_root`.

    Creates symlinks without mutating any repository file:
    - `<repo>/ml-service/scripts` -> `<layout_root>/scripts`
    - `<repo>/tools` -> `<layout_root>/tools`
    - `<repo>/ml-controller/services` -> `<layout_root>/services`
    - `<repo>/schemas` -> `<layout_root>/schemas`
    - `<repo>/data/feature_registry` -> `<layout_root>/data/feature_registry`
    - `<repo>/data/finlab_source_contract.json` -> `<layout_root>/data/finlab_source_contract.json`
    - `<repo>/ml-controller/strategy_mining_job_main.py` -> `<layout_root>/strategy_mining_job_main.py`
    - `<repo>/output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv` -> same rel path
    - `<repo>/ml-service/app` -> `<layout_root>/app`
    - `<repo>/ml-service/modal_app.py` -> `<layout_root>/modal_app.py`
    """
    repo = Path(repo_root).resolve()
    root = Path(layout_root).resolve()
    root.mkdir(parents=True, exist_ok=True)

    required_mounts: tuple[tuple[Path, Path], ...] = (
        (repo / "ml-service" / "scripts", root / "scripts"),
        (repo / "tools", root / "tools"),
        (repo / "ml-controller" / "services", root / "services"),
        (repo / "schemas", root / "schemas"),
        (repo / "data" / "feature_registry", root / "data" / "feature_registry"),
        (repo / "data" / "finlab_source_contract.json", root / "data" / "finlab_source_contract.json"),
        (repo / "ml-service" / "app", root / "app"),
        (repo / "ml-service" / "modal_app.py", root / "modal_app.py"),
    )
    optional_mounts: tuple[tuple[Path, Path], ...] = (
        (repo / "ml-controller" / "strategy_mining_job_main.py", root / "strategy_mining_job_main.py"),
        (
            repo / "output" / "feature_universe_triage" / "formal137_pairwise_similarity_long_20260617.csv",
            root / "output" / "feature_universe_triage" / "formal137_pairwise_similarity_long_20260617.csv",
        ),
    )

    for src, dst in required_mounts:
        if not src.exists():
            raise FileNotFoundError(f"modal_layout_source_missing:{src}")
        _symlink_or_replace(src, dst)
    for src, dst in optional_mounts:
        if src.exists():
            _symlink_or_replace(src, dst)
    return root


@dataclasses.dataclass(frozen=True)
class ShimRuntimeConfig:
    """Full configuration for activating the R33 Colab execution shim."""

    producer_sha: str
    staged_dir: Path
    outbox_dir: Path
    state_dir: Path | None = None
    repo_root: Path | None = None
    layout_root: Path | None = None
    stage_list: tuple[str, ...] | None = None
    writable_prefixes: tuple[str, ...] = ()
    discover_reads: bool = False
    strict_exists: bool = True
    gpu_tokens: int = DEFAULT_GPU_TOKENS
    ram_budget_mb: int = DEFAULT_RAM_BUDGET_MB
    max_workers: int = 8
    cpu_map: Mapping[str, int | float] = dataclasses.field(default_factory=dict)
    mem_map: Mapping[str, int | float] = dataclasses.field(default_factory=dict)
    execution_mode: Literal["auto", "process", "thread"] = "auto"
    bucket_name: str = DEFAULT_MIRROR_BUCKET_NAME
    bucket_source: BucketSource = "sentinel"
    producer_runtime: str = DEFAULT_PRODUCER_RUNTIME
    gpu_type: str | None = None
    enable_net_guard: bool = True
    check_default_vm_credential_paths: bool = False
    credential_paths_to_check: tuple[Path, ...] = ()
    affinity_hook: Callable[[set[int]], None] | None = None
    rss_log_path: Path | None = None
    task_preflight_check: Callable[[], None] | None = None


class ShimRuntime:
    """Context manager bootstrapping the complete R33 Colab execution shim."""

    def __init__(self, config: ShimRuntimeConfig) -> None:
        self.config = config
        if config.bucket_source not in {"staged_manifest", "sentinel"}:
            raise ValueError("invalid_bucket_source")
        self._normalized_mem_map = normalize_mem_map(config.mem_map)
        self.producer_sha = normalize_producer_sha(config.producer_sha)
        self.shim_tree_sha256 = compute_shim_tree_sha256()
        self.gcs_store: LocalGcsStore | None = None
        self.scheduler: TaskScheduler | None = None
        self.layout_root: Path | None = None
        self._owns_layout_dir = False
        self._saved_env: dict[str, str | None] = {}
        self._added_sys_paths: list[str] = []
        self._started_mono: float = 0.0

    def __enter__(self) -> ShimRuntime:
        # 1. Fail-closed zero-credential assertion BEFORE installing anything.
        assert_zero_vm_credentials(
            env=os.environ,
            check_paths=self.config.credential_paths_to_check,
            check_default_vm_paths=self.config.check_default_vm_credential_paths,
        )
        self._started_mono = time.monotonic()

        # 2. Optional Modal container code layout mirroring `modal_app.py:146-157`.
        extra_sys_paths: list[str] = []
        if self.config.repo_root is not None:
            if self.config.layout_root is not None:
                self.layout_root = setup_modal_code_layout(self.config.repo_root, self.config.layout_root)
                self._owns_layout_dir = False
            else:
                tmp_layout = Path(tempfile.mkdtemp(prefix="r33_modal_layout_")).resolve()
                self.layout_root = setup_modal_code_layout(self.config.repo_root, tmp_layout)
                self._owns_layout_dir = True
            extra_sys_paths.extend([
                str(self.layout_root),
                str(Path(self.config.repo_root).resolve()),
            ])

        for p in reversed(extra_sys_paths):
            if p not in sys.path:
                sys.path.insert(0, p)
                self._added_sys_paths.append(p)

        # 3. Deterministic ML env vars + STOCKVISION_SOURCE_SHA + non-secret mirror bucket sentinel.
        env_updates: dict[str, str] = {
            **DETERMINISTIC_ML_ENV,
            "STOCKVISION_SOURCE_SHA": self.producer_sha,
            "GCS_BUCKET_NAME": self.config.bucket_name,
            "STOCKVISION_MODAL_TRAINING_CACHE_ENABLED": "0",
        }
        if self.config.repo_root is not None:
            env_updates["STOCKVISION_MODAL_REPO_ROOT"] = str(Path(self.config.repo_root).resolve())

        for key, val in env_updates.items():
            self._saved_env[key] = os.environ.get(key)
            os.environ[key] = val

        # 4. Install outbound network blocker.
        if self.config.enable_net_guard:
            install_net_guard()

        # 5. Install local GCS mirror shim.
        gcs_cfg = GcsShimConfig(
            staged_dir=self.config.staged_dir,
            outbox_dir=self.config.outbox_dir,
            state_dir=self.config.state_dir,
            stage_list=self.config.stage_list,
            writable_prefixes=self.config.writable_prefixes,
            discover_reads=self.config.discover_reads,
            strict_exists=self.config.strict_exists,
            bucket_name=self.config.bucket_name,
        )
        self.gcs_store = install_gcs_shim(gcs_cfg)

        # 6. Install Modal shim + TaskScheduler (forwarding bootstrap config to child processes).
        child_bootstrap = ChildBootstrapConfig(
            gcs_config_payload=gcs_cfg.to_env_payload(),
            net_guard_enabled=bool(self.config.enable_net_guard),
            sys_path=tuple(sys.path),
            env_overrides=dict(env_updates),
            cpu_map={str(k): int(v) for k, v in self.config.cpu_map.items()},
            mem_map=dict(self._normalized_mem_map),
            gpu_tokens=int(self.config.gpu_tokens),
            ram_budget_mb=int(self.config.ram_budget_mb),
        )
        self.scheduler = TaskScheduler(
            gpu_tokens=self.config.gpu_tokens,
            ram_budget_mb=self.config.ram_budget_mb,
            max_workers=self.config.max_workers,
            cpu_map=self.config.cpu_map,
            mem_map=self._normalized_mem_map,
            execution_mode=self.config.execution_mode,
            bootstrap_config=child_bootstrap,
            affinity_hook=self.config.affinity_hook,
            rss_log_path=self.config.rss_log_path,
            preflight_check=self.config.task_preflight_check,
        )
        install_modal_shim(scheduler=self.scheduler)
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            uninstall_modal_shim(shutdown_scheduler=True)
        finally:
            try:
                uninstall_gcs_shim()
            finally:
                if self.config.enable_net_guard:
                    uninstall_net_guard()
                for key, old in self._saved_env.items():
                    if old is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = old
                self._saved_env.clear()
                for p in self._added_sys_paths:
                    while p in sys.path:
                        sys.path.remove(p)
                self._added_sys_paths.clear()
                if self._owns_layout_dir and self.layout_root is not None and self.layout_root.exists():
                    layout_prefix = str(self.layout_root.resolve())
                    for mod_name, mod_obj in list(sys.modules.items()):
                        if mod_obj is None:
                            continue
                        mod_file = getattr(mod_obj, "__file__", None) or ""
                        raw_mod_path = getattr(mod_obj, "__path__", None)
                        try:
                            mod_paths = list(raw_mod_path) if raw_mod_path is not None else []
                        except TypeError:
                            # Guard against non-iterable custom __path__ proxies (e.g. torch.classes._ClassNamespace).
                            mod_paths = []
                        if mod_file.startswith(layout_prefix) or any(
                            str(p).startswith(layout_prefix) for p in mod_paths
                        ):
                            sys.modules.pop(mod_name, None)
                    # Remove only symlinks & empty directories we created.
                    for item in sorted(self.layout_root.rglob("*"), reverse=True):
                        if item.is_symlink() or item.is_file():
                            item.unlink(missing_ok=True)
                        elif item.is_dir():
                            try:
                                item.rmdir()
                            except OSError:
                                pass
                    try:
                        self.layout_root.rmdir()
                    except OSError:
                        pass

    def build_execution_receipt(
        self,
        *,
        run_mode: str,
        cohort_id: str | None = None,
        run_key: str | None = None,
        run_id: str | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build a VM-side execution receipt recording `shim_tree_sha256` & outbox file digests."""
        outbox_files = self.gcs_store.list_outbox_files() if self.gcs_store is not None else {}
        elapsed_s = round(max(0.0, time.monotonic() - self._started_mono), 3) if self._started_mono else 0.0
        receipt: dict[str, Any] = {
            "schema_version": SHIM_RECEIPT_SCHEMA_VERSION,
            "run_mode": str(run_mode),
            "producer_runtime": self.config.producer_runtime,
            "producer_source_sha": self.producer_sha,
            "shim_tree_sha256": self.shim_tree_sha256,
            "shim_sha256": self.shim_tree_sha256,
            "bucket_source": self.config.bucket_source,
            "elapsed_s": elapsed_s,
            "net_guard": {
                "enabled": bool(self.config.enable_net_guard),
                "scope": "python_tcp_udp_http_loopback_only",
            },
            "outbox_file_count": len(outbox_files),
            "files": {
                path: {"sha256": digest, "producer_runtime": self.config.producer_runtime}
                for path, digest in sorted(outbox_files.items())
            },
        }
        if cohort_id:
            receipt["cohort_id"] = str(cohort_id)
        if run_key:
            receipt["run_key"] = str(run_key)
        if run_id:
            receipt["run_id"] = str(run_id)
        if self.config.gpu_type:
            receipt["gpu_type"] = str(self.config.gpu_type)
        if self.scheduler is not None:
            receipt["scheduler"] = {
                "gpu_tokens_total": self.scheduler.gpu_tokens_total,
                "ram_budget_mb_total": self.scheduler.ram_budget_mb_total,
                "peak_gpu_in_use": self.scheduler.peak_gpu_in_use,
                "peak_ram_in_use_mb": self.scheduler.peak_ram_in_use_mb,
                "total_submitted": self.scheduler.total_submitted,
                "mem_map_applied": dict(sorted(self.scheduler.mem_map.items())),
                "task_peak_rss_mb": self.scheduler.task_peak_rss_summary(),
            }
        if self.gcs_store is not None:
            blocked_writes = self.gcs_store.blocked_writes()
            if blocked_writes:
                receipt["blocked_writes"] = blocked_writes
        if extra:
            receipt["extra"] = dict(extra)
        return receipt

    def write_execution_receipt(
        self,
        output_path: Path,
        *,
        run_mode: str,
        cohort_id: str | None = None,
        run_key: str | None = None,
        run_id: str | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        receipt = self.build_execution_receipt(
            run_mode=run_mode,
            cohort_id=cohort_id,
            run_key=run_key,
            run_id=run_id,
            extra=extra,
        )
        dest = Path(output_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.parent / f".{dest.name}.tmp"
        tmp.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, dest)
        return receipt


__all__ = [
    "DEFAULT_PRODUCER_RUNTIME",
    "DETERMINISTIC_ML_ENV",
    "FORBIDDEN_CREDENTIAL_ENV_EXACT",
    "FORBIDDEN_CREDENTIAL_ENV_PREFIXES",
    "FORBIDDEN_CREDENTIAL_ENV_TOKENS",
    "SHIM_RECEIPT_SCHEMA_VERSION",
    "ShimRuntime",
    "ShimRuntimeConfig",
    "assert_zero_vm_credentials",
    "compute_shim_tree_sha256",
    "default_vm_credential_paths",
    "normalize_producer_sha",
    "setup_modal_code_layout",
]
