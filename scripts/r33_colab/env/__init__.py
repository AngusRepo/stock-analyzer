"""#663-C1: Colab pinned venv builder & runtime environment probe aligned to Modal dependency image."""
from __future__ import annotations

import importlib
from typing import Any

_BUILD_LOCK_EXPORTS = frozenset({
    "ALLOWED_NON_ML_IMAGE_ENV_VARS",
    "BOOTSTRAP_BUILD_PACKAGES",
    "DEFAULT_LOCK_DIR",
    "DEFAULT_LOCK_FILE",
    "DEFAULT_LOCK_RECEIPT_FILE",
    "DEFAULT_LOCK_SHA256_FILE",
    "DEFAULT_PYTHON_VERSION",
    "DEFAULT_UV_VERSION",
    "NO_BUILD_ISOLATION_PACKAGES",
    "NON_RUNTIME_PACKAGE_WHITELIST",
    "REQUIRED_GPU_NAME",
    "REQUIRED_MODAL_ENV_VARS",
    "LockError",
    "build_colab_venv",
    "canonicalize_pkg_name",
    "compute_lock_sha256",
    "extract_modal_app_env",
    "extract_modal_app_image_from_id",
    "generate_lock_artifacts",
    "parse_lock_file",
    "parse_lock_text",
    "verify_lock_receipt_against_modal_app",
    "verify_lock_sha256",
    "write_lock_sha256",
})

_PROBE_EXPORTS = frozenset({
    "ProbeResult",
    "collect_env_probe",
    "compare_freeze_against_lock",
    "compare_two_session_probes",
    "run_probe_and_validate",
})

__all__ = sorted(_BUILD_LOCK_EXPORTS | _PROBE_EXPORTS)


def __getattr__(name: str) -> Any:
    if name in _BUILD_LOCK_EXPORTS:
        mod = importlib.import_module("scripts.r33_colab.env.build_lock")
        return getattr(mod, name)
    if name in _PROBE_EXPORTS:
        mod = importlib.import_module("scripts.r33_colab.env.probe")
        return getattr(mod, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
