"""Write-time artifact digest registration client (Card #668 SPEC §8.1).

Posts expected (artifact_path, generation, sha256) tuples to Worker ops D1
via POST /api/admin/artifact-digests so verification trusts ops D1 rather than
same-bucket GCS sidecars. Never logs or returns auth tokens or bucket names.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request

_REQUEST_TIMEOUT_SECONDS = 10.0
_MAX_ATTEMPTS = 3
_RETRY_BACKOFF_SECONDS = (1.0, 2.0)

_sleep = time.sleep
_urlopen = urllib.request.urlopen


def register(
    artifact_path: str,
    generation: str,
    sha256: str,
    artifact_kind: str,
    source_ref: str,
    registered_by: str = "modal",
) -> str:
    """Register an expected artifact digest with Worker admin API.

    Returns "registered" on HTTP 200/201, or "failed:<reason>" on any failure.
    Never raises and never includes secret tokens or bucket names in its return value.
    """
    worker_url = (os.environ.get("STOCKVISION_WORKER_URL") or "").strip().rstrip("/")
    auth_token = (os.environ.get("STOCKVISION_AUTH_TOKEN") or "").strip()
    if not worker_url or not auth_token:
        return "failed:missing_env"

    endpoint = f"{worker_url}/api/admin/artifact-digests"
    payload = json.dumps(
        {
            "artifact_path": artifact_path,
            "generation": str(generation),
            "sha256": sha256,
            "artifact_kind": artifact_kind,
            "source_ref": source_ref,
            "registered_by": registered_by,
        },
        ensure_ascii=False,
    ).encode("utf-8")

    last_reason = "failed:unknown"
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        req = urllib.request.Request(
            endpoint,
            data=payload,
            headers={
                "Authorization": f"Bearer {auth_token}",
                "Content-Type": "application/json",
                "User-Agent": "stockvision-modal/1.0",
            },
            method="POST",
        )
        retryable = False
        try:
            with _urlopen(req, timeout=_REQUEST_TIMEOUT_SECONDS) as resp:
                status = int(getattr(resp, "status", 0) or resp.getcode() or 0)
            if status in (200, 201):
                return "registered"
            last_reason = f"failed:http_{status}"
            retryable = status >= 500 or status == 429
        except urllib.error.HTTPError as exc:
            status = int(getattr(exc, "code", 0) or 0)
            last_reason = f"failed:http_{status}"
            retryable = status >= 500 or status == 429
        except Exception as exc:
            last_reason = f"failed:{type(exc).__name__}"
            retryable = True

        if not retryable or attempt >= _MAX_ATTEMPTS:
            return last_reason
        backoff = _RETRY_BACKOFF_SECONDS[min(attempt - 1, len(_RETRY_BACKOFF_SECONDS) - 1)]
        _sleep(backoff)

    return last_reason
