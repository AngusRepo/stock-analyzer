"""Read-only expected artifact digest lookup via Worker ops D1 API (Card #668 SPEC §1.3 + §8.1).

Controller only reads expected digests; write-time registration lives in ml-service
(`app/artifact_digest_client.py`) and operator backfill lives in `tools/register_walk_forward_hmm_digests.py`.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import re
from typing import Optional
from urllib.parse import urlencode

from services import worker_config_client

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_LOOKUP_TIMEOUT_SECONDS = 10.0


def _run_async(coro):
    """Run an async coroutine safely from sync code, even inside a running event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def expected(artifact_path: str, generation: str) -> Optional[str]:
    """Fetch the expected lowercase hex sha256 for (artifact_path, generation).

    Returns:
        64-char lowercase hex sha256 when registered in ops D1.
        None when Worker returns HTTP 404 (not registered).

    Raises:
        WorkerConfigClientError / RuntimeError / ValueError on Worker outage, auth failure,
        network error, or malformed response payload (fail-closed).
    """
    query = urlencode({"path": artifact_path, "generation": str(generation)})
    api_path = f"/api/admin/artifact-digests?{query}"
    try:
        payload = _run_async(
            worker_config_client.worker_fetch(
                api_path,
                method="GET",
                timeout=_LOOKUP_TIMEOUT_SECONDS,
            )
        )
    except worker_config_client.WorkerConfigClientError as exc:
        if exc.status_code == 404:
            return None
        raise

    sha256 = str((payload or {}).get("sha256") or "").strip()
    if not _SHA256_RE.fullmatch(sha256):
        raise ValueError("invalid_expected_digest_payload")
    return sha256
