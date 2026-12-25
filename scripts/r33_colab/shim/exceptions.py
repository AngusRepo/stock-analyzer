"""Fail-closed exception hierarchy for the R33 Colab execution shim (`#663-C2`)."""
from __future__ import annotations


class ShimError(RuntimeError):
    """Base error raised by the R33 Colab execution shim."""


class UnsupportedModalApiError(ShimError, AttributeError):
    """Raised fail-closed when code accesses an unimplemented Modal API."""


class UnsupportedGcsApiError(ShimError, AttributeError):
    """Raised fail-closed when code accesses an unimplemented GCS API."""


class ColabStageMissingError(ShimError, FileNotFoundError):
    """Raised fail-closed when a read targets a path outside the staged mirror / stage list.

    Message format MUST carry `colab_stage_missing:<path>` per SPEC §2.3 & C2.
    """

    def __init__(self, path: str) -> None:
        self.missing_path = str(path)
        super().__init__(f"colab_stage_missing:{self.missing_path}")


class OutboundNetworkBlockedError(ShimError, ConnectionError):
    """Raised fail-closed when any outbound network call is attempted inside the shim."""


class VmCredentialLeakError(ShimError):
    """Raised fail-closed when any GCS/CF/controller/broker credential is present in VM env or files."""


class SchedulerConfigError(ShimError, ValueError):
    """Raised fail-closed for invalid scheduler configuration (e.g. gpu_tokens > 3)."""


class FunctionTimeoutError(ShimError, TimeoutError):
    """Modal `FunctionTimeoutError`-compatible exception raised when a task exceeds its timeout."""


class FunctionCancelledError(ShimError):
    """Modal `InputCancellation`-compatible exception raised when a cancelled call is awaited/read."""


class RemoteExecutionError(ShimError):
    """Raised when a remote-shimmed function fails with an unpicklable or remote error."""


class FullFitArtifactSaveError(ShimError):
    """Raised fail-closed when full-fit model artifact save fails, is blocked, or is missing from outbox."""
