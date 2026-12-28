"""SA #1：「停止沒有停成」標記的 GCS 存放處。只給 controller 用，execution-gateway 映像檔不含 GCS 套件。"""

from __future__ import annotations

import json
import os
import threading
from typing import Any, Callable, Mapping

PAUSE_PENDING_STORE_TIMEOUT_SECONDS = 1.5


class PendingPauseGcsStore:
    """「停止沒有停成」的標記放 GCS：controller 會縮到 0 台、也會同時跑多台，只放記憶體會不見。

    只存時間、原因代碼和提醒次數。每次讀寫都有總時限；失敗只記 log，不影響停止流程。
    """

    PATH = "live/pause_retry_pending.json"

    def __init__(self, bucket: Any = None) -> None:
        self._bucket = bucket

    def _blob(self) -> Any | None:
        if self._bucket is None:
            name = (os.environ.get("RETRAIN_LOCK_BUCKET") or os.environ.get("GCS_BUCKET_NAME") or "").strip()
            if not name:
                return None
            from google.cloud import storage

            self._bucket = storage.Client().bucket(name)
        return self._bucket.blob(self.PATH)

    @staticmethod
    def _bounded(fn: Callable[[], Any]) -> Any:
        box: dict[str, Any] = {}

        def _run() -> None:
            try:
                box["value"] = fn()
            except BaseException as exc:  # noqa: BLE001 - re-raised on the caller thread
                box["error"] = exc

        worker = threading.Thread(target=_run, name="live-pause-pending-store", daemon=True)
        worker.start()
        worker.join(PAUSE_PENDING_STORE_TIMEOUT_SECONDS)
        if worker.is_alive():
            raise TimeoutError("pause_pending_store_timeout")
        if "error" in box:
            raise box["error"]
        return box["value"]

    def load(self) -> tuple[dict[str, Any] | None, int]:
        """(內容, generation)；沒有檔案回 (None, 0)。"""

        def _load() -> tuple[dict[str, Any] | None, int]:
            blob = self._blob()
            if blob is None:
                return None, 0
            try:
                raw = blob.download_as_bytes(timeout=PAUSE_PENDING_STORE_TIMEOUT_SECONDS, retry=None)
            except Exception as exc:
                if exc.__class__.__name__ == "NotFound":
                    return None, 0
                raise
            return dict(json.loads(raw)), int(blob.generation or 0)

        return self._bounded(_load)

    def save(self, doc: Mapping[str, Any], *, generation: int | None = None) -> None:
        def _save() -> None:
            blob = self._blob()
            if blob is None:
                return
            kwargs: dict[str, Any] = {} if generation is None else {"if_generation_match": generation}
            blob.upload_from_string(
                json.dumps(dict(doc), sort_keys=True),
                content_type="application/json",
                timeout=PAUSE_PENDING_STORE_TIMEOUT_SECONDS,
                retry=None,
                **kwargs,
            )

        self._bounded(_save)


def attach_to_controller() -> None:
    from services import execution_submission_control as control

    control._DEFAULT_PAUSE_RETRY_TRACKER.use_store(PendingPauseGcsStore())
