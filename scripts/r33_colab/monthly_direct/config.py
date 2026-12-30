"""Configuration, single-source constants, secrets validation, and redaction for monthly_direct.

Implements Card #1042 SPEC.md + REVIEW.md (B1, B3, B4, B5, D1, D2, E1, F4).
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
from pathlib import Path
import re
import sys
from typing import Any, Iterable, Literal, Mapping

from scripts.r33_colab.poller.c3_adapter import C3AdapterConfig
from scripts.r33_colab.poller.keychain import (
    PollerSecretsConfig,
    PollerSecretsConfigError,
    load_poller_secrets_config,
)
from scripts.r33_colab.poller.redact import (
    REDACTED_BUCKET,
    REDACTED_PROJECT,
    REDACTED_SECRET,
    REDACTED_TOKEN,
    REDACTED_WEBHOOK,
    redact_sensitive_text,
)
from scripts.r33_colab.runner import (
    DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU,
    HARD_PUBLIC_API_MAX_RUNTIME_S,
    HARD_PUBLIC_API_SESSION_CU_CAP,
)
from scripts.r33_colab.runner.boot_ledger import (
    DEFAULT_BOOT_COOLDOWN_S,
    DEFAULT_DAILY_BOOT_CAP,
    DEFAULT_GOOGLE_DAY_BOOT_CAP,
    DEFAULT_ROLLING_4H_BOOT_CAP,
    resolve_boot_attempts_ledger_path,
)
from scripts.r33_colab.runner.ledger import (
    A100_CU_PER_HOUR,
    GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_POLL_INTERVAL_MAX_S,
    GPU_WAIT_POLL_INTERVAL_MIN_S,
    MONTHLY_TOTAL_CU_CAP,
    STAGE_CU_CAPS,
    resolve_gpu_cu_per_hour,
)

TargetKind = Literal["formal", "shadow"]
RequestKind = Literal["oof", "full_fit"]
AuthMode = Literal["start", "resume"]

AUTHORIZATION_SOURCE = "wei_chat_recorded_by_m1c"
REQUIRED_RECORDED_BY = "M1-c"
REQUIRED_BOOT_BACKEND = "public_api"
REQUIRED_GPU_TYPE = "A100"
REQUIRED_PUBLIC_API_MAX_RUNTIME_S = int(HARD_PUBLIC_API_MAX_RUNTIME_S)  # 108000 (30h)

DEFAULT_AUTH_MAX_AGE_SECONDS = 24 * 3600
POST_AUTH_TIMEOUT_SECONDS = 36 * 3600
POST_AUTH_WARN_SECONDS = 28 * 3600
SUPERVISOR_POLL_INTERVAL_SECONDS = 5 * 60  # 300s
LOW_REMAINING_BOOTS_WARN_THRESHOLD = 3
DEFAULT_MIN_DISK_FREE_BYTES = 10 * 1024 * 1024 * 1024  # 10 GiB

# Default conservative A100 OOF / full-fit CU estimates (used for D1 1.15x headroom check).
DEFAULT_ESTIMATED_OOF_CU_A100 = 282.0  # ~24h * 11.77 CU/h
DEFAULT_ESTIMATED_FULL_FIT_CU_A100 = 40.0  # ~3.4h * 11.77 CU/h
OOF_STAGE_RESERVE_FOR_FULL_FIT_CU = float(STAGE_CU_CAPS["monthly_full_fit"])  # 200.0
OOF_STAGE_MAX_CAP_CU = float(STAGE_CU_CAPS["monthly_oof"])  # 600.0
FULL_FIT_STAGE_MAX_CAP_CU = float(STAGE_CU_CAPS["monthly_full_fit"])  # 200.0

SHADOW_COHORT_PREFIX = "shadow-"
OFFICIAL_EQUIVALENCE_TABLE_REL_PATH = Path("ml-controller") / "services" / "r33_colab_equivalence_v1.json"
DEFAULT_CONSUMED_GRANTS_DIR = (
    Path.home() / ".local" / "state" / "stockvision" / "r33_monthly_direct_consumed_grants"
)

_GENERIC_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_GENERIC_URL_RE = re.compile(r"https?://[^\s'\"<>)\]}]+", re.IGNORECASE)
_REDACTED_EMAIL = "<REDACTED_EMAIL>"
_REDACTED_URL = "<REDACTED_URL>"


class MonthlyDirectError(RuntimeError):
    """Fail-closed error with machine-readable error code."""

    def __init__(self, code: str, message: str, *, details: Mapping[str, Any] | None = None) -> None:
        self.code = str(code)
        self.details = dict(details or {})
        super().__init__(f"{self.code}: {message}")


def derive_shadow_prefix(cohort_id: str) -> str:
    """Derive deterministic GCS shadow prefix solely from shadow cohort_id (SPEC §審查後修正 #3 / E1)."""
    clean = str(cohort_id or "").strip()
    if not clean.startswith(SHADOW_COHORT_PREFIX) or "/" in clean or "\\" in clean or ".." in clean:
        raise MonthlyDirectError(
            "invalid_shadow_cohort_id",
            f"Shadow target requires cohort_id starting with {SHADOW_COHORT_PREFIX!r}, got {cohort_id!r}",
        )
    return f"shadow/{clean}"


def validate_target_and_cohort(
    *,
    target: str,
    cohort_id: str,
    manual_shadow_prefix: str | None = None,
) -> tuple[TargetKind, str | None]:
    """Enforce E1 / SPEC §審查後修正 #3 shadow/formal separation."""
    norm_target = str(target or "").strip().lower()
    if norm_target not in {"formal", "shadow"}:
        raise MonthlyDirectError("invalid_target", f"target must be 'formal' or 'shadow', got {target!r}")
    if manual_shadow_prefix is not None and str(manual_shadow_prefix).strip():
        raise MonthlyDirectError(
            "manual_shadow_prefix_forbidden",
            "Manual --shadow-prefix is forbidden; upload prefix is determined strictly by frozen target",
        )
    clean_cohort = str(cohort_id or "").strip()
    if not clean_cohort or "/" in clean_cohort or "\\" in clean_cohort or ".." in clean_cohort:
        raise MonthlyDirectError("invalid_cohort_id", f"Invalid cohort_id: {cohort_id!r}")
    if norm_target == "shadow":
        if not clean_cohort.startswith(SHADOW_COHORT_PREFIX):
            raise MonthlyDirectError(
                "shadow_cohort_prefix_required",
                f"Shadow target requires cohort_id starting with {SHADOW_COHORT_PREFIX!r}",
            )
        return "shadow", derive_shadow_prefix(clean_cohort)
    if clean_cohort.startswith(SHADOW_COHORT_PREFIX):
        raise MonthlyDirectError(
            "formal_rejects_shadow_cohort",
            f"Formal target rejects shadow cohort_id {clean_cohort!r}",
        )
    return "formal", None


def redact_monthly_text(
    text: str,
    *,
    extra_secrets: Iterable[str] = (),
    bucket_names: Iterable[str] = (),
    redact_urls: bool = True,
) -> str:
    """Scrub secrets, bucket names, webhook URLs, tokens, GCP projects, emails, and URLs (SPEC §行為 #11)."""
    if not text:
        return ""
    out = redact_sensitive_text(
        str(text),
        extra_secrets=extra_secrets,
        bucket_names=bucket_names,
    )
    out = _GENERIC_EMAIL_RE.sub(_REDACTED_EMAIL, out)
    if redact_urls:
        out = _GENERIC_URL_RE.sub(_REDACTED_URL, out)
    return out


def redact_monthly_structure(
    value: Any,
    *,
    extra_secrets: Iterable[str] = (),
    bucket_names: Iterable[str] = (),
) -> Any:
    """Recursively redact any string in nested dicts/lists/tuples."""
    if isinstance(value, str):
        return redact_monthly_text(
            value,
            extra_secrets=extra_secrets,
            bucket_names=bucket_names,
        )
    if isinstance(value, dict):
        return {
            str(k): redact_monthly_structure(
                v,
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            redact_monthly_structure(v, extra_secrets=extra_secrets, bucket_names=bucket_names)
            for v in value
        ]
    if isinstance(value, tuple):
        return tuple(
            redact_monthly_structure(v, extra_secrets=extra_secrets, bucket_names=bucket_names)
            for v in value
        )
    return value


def validate_secrets_config_file(
    secrets_config_path: Path | None,
    *,
    repo_root: Path,
    expected_uid: int | None = None,
) -> PollerSecretsConfig:
    """Validate mandatory B3 secrets config file (outside repo, 0600, owned by current user, non-symlink)."""
    if secrets_config_path is None or not str(secrets_config_path).strip():
        raise MonthlyDirectError(
            "secrets_config_path_required",
            "secrets_config_path is mandatory (never falls back to macOS Keychain)",
        )
    target = Path(secrets_config_path)
    if target.is_symlink():
        raise MonthlyDirectError("secrets_config_is_symlink", "secrets_config_path must not be a symlink")
    try:
        resolved_secret = target.resolve()
        resolved_repo = Path(repo_root).resolve()
        if resolved_secret.is_relative_to(resolved_repo):
            raise MonthlyDirectError(
                "secrets_config_inside_repo",
                "secrets_config_path must reside outside the git repository",
            )
    except MonthlyDirectError:
        raise
    except OSError as exc:
        raise MonthlyDirectError("secrets_config_unreadable", f"Failed to resolve secrets path: {type(exc).__name__}") from None

    try:
        return load_poller_secrets_config(
            target,
            expected_uid=expected_uid,
            require_owner_uid=True,
        )
    except PollerSecretsConfigError as exc:
        raise MonthlyDirectError(str(exc), f"Invalid secrets config: {exc}") from None


@dataclass(frozen=True)
class MonthlyDirectConfig:
    """Immutable non-secret configuration for monthly_direct operations."""

    repo_root: Path
    runs_root: Path
    secrets_config_path: Path
    boot_attempts_ledger: Path | None = None
    consumed_grants_dir: Path | None = None
    consumed_grants_dir_override: Path | None = None
    lock_receipt_path: Path | None = None
    lock_sha256: str = ""
    shim_sha256: str = ""
    producer_source_sha: str = ""
    boot_backend: str = REQUIRED_BOOT_BACKEND
    gpu_type: str = REQUIRED_GPU_TYPE
    public_api_max_runtime_s: int = REQUIRED_PUBLIC_API_MAX_RUNTIME_S
    public_api_session_cu_cap: float | None = None
    sibling_runs_roots: tuple[Path, ...] = ()
    no_shadow_runs: bool = False
    python_bin: str = sys.executable
    colab_bin: str = "colab"
    cohorts_prefix: str = "walk_forward/oof_cohorts/"
    equivalence_table_path: Path | None = None
    min_disk_free_bytes: int = DEFAULT_MIN_DISK_FREE_BYTES
    estimated_oof_cu: float = DEFAULT_ESTIMATED_OOF_CU_A100
    estimated_full_fit_cu: float = DEFAULT_ESTIMATED_FULL_FIT_CU_A100
    shadow_heartbeat_disabled: bool = False
    supervisor_poll_interval_s: float = float(SUPERVISOR_POLL_INTERVAL_SECONDS)
    worker_stale_timeout_seconds: float = 900.0
    extra_runner_config: Mapping[str, Any] = field(default_factory=dict)

    @property
    def resolved_consumed_grants_dir(self) -> Path:
        if self.consumed_grants_dir is not None:
            return Path(self.consumed_grants_dir)
        return Path(DEFAULT_CONSUMED_GRANTS_DIR)

    @property
    def producer_runtime(self) -> str:
        return f"colab-{str(self.gpu_type or REQUIRED_GPU_TYPE).strip().lower()}"

    @property
    def effective_session_cu_cap(self) -> float:
        if self.public_api_session_cu_cap is not None:
            return float(self.public_api_session_cu_cap)
        eff_gpu = str(self.gpu_type or REQUIRED_GPU_TYPE).strip().upper()
        return float(
            DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU.get(eff_gpu, HARD_PUBLIC_API_SESSION_CU_CAP)
        )

    def effective_summary(self) -> dict[str, Any]:
        """Return B5 redacted summary of effective runtime settings."""
        return {
            "boot_backend": str(self.boot_backend).strip().lower(),
            "gpu_type": str(self.gpu_type).strip().upper(),
            "producer_runtime": self.producer_runtime,
            "public_api_max_runtime_s": int(self.public_api_max_runtime_s),
            "public_api_session_cu_cap": self.effective_session_cu_cap,
            "gpu_cu_per_hour": resolve_gpu_cu_per_hour(
                str(self.gpu_type).strip().upper(), allow_conservative_fallback=True
            ),
            "monthly_total_cu_cap": float(MONTHLY_TOTAL_CU_CAP),
            "daily_boot_cap": int(DEFAULT_DAILY_BOOT_CAP),
            "google_day_boot_cap": int(DEFAULT_GOOGLE_DAY_BOOT_CAP),
            "rolling_4h_boot_cap": int(DEFAULT_ROLLING_4H_BOOT_CAP),
            "boot_cooldown_s": float(DEFAULT_BOOT_COOLDOWN_S),
            "gpu_wait_max_attempts": int(GPU_WAIT_MAX_ATTEMPTS),
            "gpu_wait_poll_interval_min_s": float(GPU_WAIT_POLL_INTERVAL_MIN_S),
            "gpu_wait_poll_interval_max_s": float(GPU_WAIT_POLL_INTERVAL_MAX_S),
            "lock_receipt_path": str(self.lock_receipt_path) if self.lock_receipt_path else None,
            "lock_sha256": str(self.lock_sha256 or "").strip(),
            "shim_sha256": str(self.shim_sha256 or "").strip(),
            "producer_source_sha": str(self.producer_source_sha or "").strip(),
            "enforce_isolation": False,
            "expected_user": None,
            "forbidden_users": [],
            "keychain_path": None,
            "shared_boot_group": None,
            "public_api_watchdog_enabled": True,
            "public_api_watchdog_launchd": False,
            "public_api_watchdog_require_launchagent_ready": False,
            "public_api_watchdog_card_issue_number": None,
        }

    def build_c3_adapter_config(
        self,
        *,
        target: TargetKind,
        shadow_prefix: str | None = None,
        stage_cu_cap_override: float | None = None,
        max_boot_attempts: int | None = None,
    ) -> C3AdapterConfig:
        """Build B1/B4/B5/D1/E1/F4-compliant C3AdapterConfig for DetachedC3RunnerAdapter."""
        merged_extra: dict[str, Any] = dict(self.extra_runner_config or {})
        # B4: Non-LaunchAgent watchdog, Discord-only (NEVER post GitHub comments as Wei).
        merged_extra["public_api_watchdog_enabled"] = True
        merged_extra["public_api_watchdog_launchd"] = False
        merged_extra["public_api_watchdog_require_launchagent_ready"] = False
        merged_extra["public_api_watchdog_card_issue_number"] = None
        merged_extra["public_api_watchdog_board_repo"] = None
        merged_extra["public_api_watchdog_secrets_config_path"] = str(self.secrets_config_path)
        # F4: Derive producer_runtime from config (e.g. colab-a100), never hardcoded L4.
        merged_extra["producer_runtime"] = self.producer_runtime
        # D1: Pass sibling_runs_roots and stage_cu_cap_override to C3 runner.
        if self.sibling_runs_roots:
            merged_extra["sibling_runs_roots"] = [str(Path(p)) for p in self.sibling_runs_roots]
        if stage_cu_cap_override is not None:
            merged_extra["stage_cu_cap_override"] = float(stage_cu_cap_override)
        # E1: Isolate shadow worker GCS heartbeat away from formal path.
        if target == "shadow":
            if self.shadow_heartbeat_disabled:
                merged_extra["disable_gcs_heartbeat"] = True
                merged_extra.pop("heartbeat_prefix", None)
            else:
                if not shadow_prefix:
                    raise MonthlyDirectError(
                        "shadow_prefix_missing",
                        "Shadow adapter config requires non-empty shadow_prefix",
                    )
                merged_extra["disable_gcs_heartbeat"] = False
                merged_extra["heartbeat_prefix"] = str(shadow_prefix).strip().strip("/")
        else:
            merged_extra.pop("disable_gcs_heartbeat", None)
            merged_extra.pop("heartbeat_prefix", None)

        eff_max_attempts = (
            int(max_boot_attempts)
            if max_boot_attempts is not None
            else int(GPU_WAIT_MAX_ATTEMPTS)
        )
        return C3AdapterConfig(
            runs_root=Path(self.runs_root),
            repo_root=Path(self.repo_root),
            lock_receipt_path=Path(self.lock_receipt_path) if self.lock_receipt_path is not None else None,
            lock_sha256=str(self.lock_sha256 or "").strip(),
            shim_sha256=str(self.shim_sha256 or "").strip(),
            producer_source_sha=str(self.producer_source_sha or "").strip(),
            # B1: Dedicated-user isolation explicitly disabled on Wei's existing account.
            enforce_isolation=False,
            expected_user=None,
            forbidden_users=(),
            keychain_path=None,
            shared_boot_group=None,
            # B3: Mandatory secrets config file (no Keychain fallback).
            secrets_config_path=Path(self.secrets_config_path),
            state_path=None,
            config_path=None,
            board_repo="",
            python_bin=str(self.python_bin),
            colab_bin=str(self.colab_bin),
            worker_stale_timeout_seconds=float(self.worker_stale_timeout_seconds),
            # B5: Explicit Public API + A100 + 108000s + explicit boot ledger.
            boot_backend=str(self.boot_backend).strip().lower(),
            gpu_type=str(self.gpu_type).strip().upper(),
            boot_attempts_ledger=(
                Path(self.boot_attempts_ledger) if self.boot_attempts_ledger is not None else None
            ),
            public_api_max_runtime_s=int(self.public_api_max_runtime_s),
            public_api_session_cu_cap=self.effective_session_cu_cap,
            gpu_wait_poll_interval_s=float(GPU_WAIT_POLL_INTERVAL_MIN_S),
            gpu_wait_max_attempts=eff_max_attempts,
            extra_runner_config=merged_extra,
        )


def resolve_default_boot_ledger() -> Path:
    """Resolve COLAB_BOOT_LEDGER or shared default boot ledger path."""
    return resolve_boot_attempts_ledger_path()


def validate_consumed_grants_dir(config: MonthlyDirectConfig, *, target: TargetKind) -> Path:
    """SA #2: Enforce fixed global consumed-grants dir in formal mode; custom dir allowed only in shadow."""
    resolved_dir = config.resolved_consumed_grants_dir
    if target == "formal":
        fixed_dir = Path(DEFAULT_CONSUMED_GRANTS_DIR).resolve()
        if config.consumed_grants_dir_override is not None or resolved_dir.resolve() != fixed_dir:
            raise MonthlyDirectError(
                "formal_custom_consumed_grants_dir_forbidden",
                "Custom --consumed-grants-dir is forbidden in formal mode; fixed global directory is mandatory",
            )
    return resolved_dir


def default_official_equivalence_table_path(repo_root: Path) -> Path:
    """Return the official repo A100/L4 equivalence table path."""
    return Path(repo_root) / OFFICIAL_EQUIVALENCE_TABLE_REL_PATH


def resolve_equivalence_table(
    config: MonthlyDirectConfig,
    *,
    target: TargetKind,
) -> tuple[Path, str, str]:
    """SA #4: Enforce official repo equivalence table in formal mode; allow shadow override with SHA stamp."""
    if config.equivalence_table_path is not None:
        if target == "formal":
            raise MonthlyDirectError(
                "formal_equivalence_table_override_forbidden",
                "Passing --equivalence-table is forbidden in formal mode; official repo table is mandatory",
            )
        table_path = Path(config.equivalence_table_path)
        source = "shadow_override"
    else:
        table_path = default_official_equivalence_table_path(config.repo_root)
        source = "official_repo"

    if not table_path.is_file():
        raise MonthlyDirectError(
            "equivalence_table_missing",
            f"Equivalence table file not found ({source}): {table_path.name}",
        )
    try:
        table_sha = hashlib.sha256(table_path.read_bytes()).hexdigest()
    except OSError as exc:
        raise MonthlyDirectError(
            "equivalence_table_unreadable",
            f"Failed to read equivalence table ({source}): {type(exc).__name__}",
        ) from None
    return table_path, source, table_sha
