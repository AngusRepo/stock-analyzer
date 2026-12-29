"""Shared KV I/O, bounded edge-cache readback, and Worker-compatible config snapshot helpers.

Moved from ``tools/r33_cutover_switch.py`` (SPEC §5 P2, board#838) so both the manual cutover CLI
and the Cloud Run auto-promotion engine share identical KV write/readback and snapshot-hashing
behavior without depending on ``tools/activate_l4_policy.py`` or ``tools/release/runtime_context.py``.

Snapshot hashing is implemented in pure Python matching ``worker/src/lib/tradingConfig.ts``
(``canonicalJson`` + ``hashConfig``) and ``tools/activate_l4_policy.py`` (``SNAPSHOT_HASH_JS``)
so ``ml-controller`` produces byte-compatible snapshot IDs without spawning a subprocess.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
import os
import re
import time
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote
import urllib.request

try:
    import httpx
except ModuleNotFoundError:  # allow pure unit tests without httpx
    httpx = None

KV_ENDPOINT = (
    "https://api.cloudflare.com/client/v4/accounts/{account}"
    "/storage/kv/namespaces/{namespace}/values/"
)
KV_READBACK_WINDOW_SECONDS = 90
KV_READBACK_INTERVAL_SECONDS = 5

AUTO_PROMOTION_MODE_KEY = "ml:r33:auto_promotion:mode"
VALID_AUTO_PROMOTION_MODES = frozenset({"off", "dry_run", "on"})

SNAPSHOT_INDEX_KEY = "trading:config:snapshot_index"
SNAPSHOT_MAX_ENTRIES = 100


def _cf_kv_env() -> tuple[str, str, str]:
    account = str(os.environ.get("CF_ACCOUNT_ID") or "").strip()
    namespace = str(os.environ.get("CF_KV_NAMESPACE_ID") or "").strip()
    token = str(os.environ.get("CF_API_TOKEN") or "").strip()
    missing = [
        name
        for name, val in (
            ("CF_ACCOUNT_ID", account),
            ("CF_KV_NAMESPACE_ID", namespace),
            ("CF_API_TOKEN", token),
        )
        if not val
    ]
    if missing:
        raise RuntimeError(f"kv_env_missing:{','.join(missing)}")
    return account, namespace, token


def kv_read(key: str) -> Any:
    """Strict JSON KV read via ``services.kv_client``."""
    from services import kv_client

    return kv_client.get_json(key, default=None, strict=True)


def kv_read_raw(key: str) -> str | None:
    """Strict raw-text KV read via ``services.kv_client``."""
    from services import kv_client

    return kv_client.get(key, strict=True)


def parse_auto_promotion_mode(raw: Any) -> str:
    """Normalize ``ml:r33:auto_promotion:mode`` fail-closed to ``off|dry_run|on``.

    Missing, non-string, JSON non-string, or unrecognized values all map to ``off``
    (SPEC §5 P2 / §6). Accepts either plain string (``on``) or JSON-quoted string (``"on"``).
    """
    if not isinstance(raw, str):
        return "off"
    stripped = raw.strip()
    if stripped in VALID_AUTO_PROMOTION_MODES:
        return stripped
    if len(stripped) >= 2 and stripped[0] == '"' and stripped[-1] == '"':
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            return "off"
        if isinstance(parsed, str) and parsed.strip() in VALID_AUTO_PROMOTION_MODES:
            return parsed.strip()
    return "off"


def read_auto_promotion_mode(*, read_raw: Callable[[str], Any] | None = None) -> str:
    """Read and validate ``ml:r33:auto_promotion:mode`` fail-closed."""
    reader = read_raw or kv_read_raw
    return parse_auto_promotion_mode(reader(AUTO_PROMOTION_MODE_KEY))


def kv_readback_eventually(
    key: str,
    value: Any,
    *,
    read: Callable[[str], Any] | None = None,
    window: float = KV_READBACK_WINDOW_SECONDS,
    interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """True once ``key`` reads back as ``value`` within ``window`` seconds.

    Cloudflare KV REST reads can remain edge-cached for up to ~60s after a prior read of the
    same key, so every cutover write retries readback up to ``window`` before failing closed.
    """
    reader = read or kv_read
    deadline = clock() + window
    while True:
        if reader(key) == value:
            return True
        if clock() >= deadline:
            return False
        sleep(interval)


def merged_config_readback_eventually(
    expected_config: dict[str, Any],
    *,
    load_merged_config: Callable[[], dict[str, Any]],
    window: float = KV_READBACK_WINDOW_SECONDS,
    interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[bool, str | None]:
    """Poll Worker-merged trading config up to ``window`` seconds until its digest matches.

    Cloudflare KV edge cache can serve the pre-write config for ~60s even with ``?fresh=1``;
    post-write checks (and H1) share this 90s bounded helper, whereas pre-write ``check_prior``
    stays single-read fail-closed (SPEC §14-5).
    """
    from services.paired_nav_journal import digest

    expected_digest = digest(expected_config)
    deadline = clock() + window
    last_digest: str | None = None
    while True:
        merged = load_merged_config()
        last_digest = digest(merged)
        if last_digest == expected_digest:
            return True, last_digest
        if clock() >= deadline:
            return False, last_digest
        sleep(interval)


def active_approval_readback_eventually(
    admission: dict[str, Any],
    expected_approval: dict[str, Any],
    *,
    verify_active_approval: Callable[[dict[str, Any]], dict[str, Any] | None],
    window: float = KV_READBACK_WINDOW_SECONDS,
    interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[bool, dict[str, Any] | None]:
    """Poll ``verify_active_approval(admission)`` up to ``window`` seconds after a grant write."""
    from services.paired_nav_journal import digest

    expected_digest = digest(expected_approval)
    deadline = clock() + window
    last_approval: dict[str, Any] | None = None
    while True:
        try:
            current = verify_active_approval(admission)
        except Exception:
            current = None
        last_approval = current if isinstance(current, dict) else None
        if last_approval is not None and digest(last_approval) == expected_digest:
            return True, last_approval
        if clock() >= deadline:
            return False, last_approval
        sleep(interval)


def _http_kv_request(
    url: str,
    *,
    method: str,
    token: str,
    body: Any,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": f"Bearer {token}"}
    payload_bytes: bytes | None = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload_bytes = json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")

    if httpx is not None:
        resp = httpx.request(method, url, headers=headers, content=payload_bytes, timeout=timeout)
        try:
            parsed = resp.json() if resp.text else {}
        except ValueError:
            parsed = {}
        return resp.status_code, parsed if isinstance(parsed, dict) else {}

    req = urllib.request.Request(url, data=payload_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw_text = resp.read().decode("utf-8", errors="replace")
            status = int(resp.status)
    except HTTPError as exc:
        raw_text = exc.read().decode("utf-8", errors="replace")
        status = int(exc.code)
    except URLError as exc:
        raise RuntimeError(f"kv_write_transport_failed:{exc}") from exc
    try:
        parsed = json.loads(raw_text) if raw_text else {}
    except ValueError:
        parsed = {}
    return status, parsed if isinstance(parsed, dict) else {}


def kv_write(
    key: str,
    value: Any,
    *,
    read: Callable[[str], Any] | None = None,
    timeout: float = 30.0,
    readback_window: float = KV_READBACK_WINDOW_SECONDS,
    readback_interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """PUT (or DELETE when ``value is None``) to Cloudflare KV, then verify bounded readback."""
    account, namespace, token = _cf_kv_env()
    url = KV_ENDPOINT.format(account=account, namespace=namespace) + quote(key, safe="")
    method = "DELETE" if value is None else "PUT"
    status, body = _http_kv_request(url, method=method, token=token, body=value, timeout=timeout)
    if status != 200 or not body.get("success"):
        raise RuntimeError("kv_write_failed:" + key)
    if not kv_readback_eventually(
        key,
        value,
        read=read or kv_read,
        window=readback_window,
        interval=readback_interval,
        clock=clock,
        sleep=sleep,
    ):
        raise RuntimeError("kv_readback_failed:" + key)


def _canonical_js_number(value: int | float) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if not math.isfinite(value):
        raise ValueError(f"non_finite_snapshot_number:{value}")
    if value == 0.0:
        return "0"
    if value.is_integer() and abs(value) < 1e21:
        return str(int(value))
    return json.dumps(value, allow_nan=False)


def canonical_snapshot_json(value: Any) -> str:
    """Pure-Python canonical JSON matching ``worker/src/lib/tradingConfig.ts:canonicalJson``."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return _canonical_js_number(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(canonical_snapshot_json(item) for item in value) + "]"
    if isinstance(value, dict):
        keys = sorted(value.keys())
        return (
            "{"
            + ",".join(
                json.dumps(str(k), ensure_ascii=False) + ":" + canonical_snapshot_json(value[k])
                for k in keys
            )
            + "}"
        )
    raise TypeError(f"unsupported_snapshot_json_type:{type(value).__name__}")


def snapshot_config_hash(value: Any) -> str:
    """8-hex-char SHA-256 content hash matching ``worker/src/lib/tradingConfig.ts:hashConfig``."""
    canonical = canonical_snapshot_json(value)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:8]


def snapshot_config(
    before: Any,
    after: Any,
    source: str,
    *,
    kv_read_fn: Callable[[str], Any] | None = None,
    kv_write_fn: Callable[[str, Any], None] | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> str:
    """Write a Worker-compatible ``trading:config:snapshot:<ISO>:<hash8>`` record + index entry."""
    reader = kv_read_fn or kv_read
    writer = kv_write_fn or kv_write
    now = (now_fn or (lambda: datetime.now(timezone.utc)))()
    at = now.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    old_hash = snapshot_config_hash(before)
    new_hash = snapshot_config_hash(after)
    snapshot_id = f"trading:config:snapshot:{at}:{new_hash}"
    meta = {"source": source, "push_id": source, "prev_hash": old_hash, "new_hash": new_hash}
    snapshot = {"config": after, "meta": meta, "pushed_at": at}
    entries = reader(SNAPSHOT_INDEX_KEY) or []
    if not isinstance(entries, list):
        entries = []
    writer(snapshot_id, snapshot)
    entry = {
        "id": snapshot_id,
        "pushed_at": at,
        "source": source,
        "push_id": source,
        "hash": new_hash,
        "prev_hash": old_hash,
        "bytes": len(json.dumps(snapshot, ensure_ascii=False).encode("utf-8")),
    }
    writer(SNAPSHOT_INDEX_KEY, [entry, *entries][:SNAPSHOT_MAX_ENTRIES])
    return snapshot_id


_PROB_URL_RE = re.compile(r"(?:https?|gs)://\S+", re.IGNORECASE)


def format_probability_table_failure(exc: Exception, *, bucket_name: str | None = None) -> str:
    """Format a probability-table upload/readback error for receipt & alerts, redacting bucket/URL."""
    detail = _PROB_URL_RE.sub("<redacted-url>", str(exc))
    if isinstance(bucket_name, str) and len(bucket_name) >= 3:
        detail = re.sub(
            rf"(?<![A-Za-z0-9_-]){re.escape(bucket_name)}(?![A-Za-z0-9_-])",
            "<redacted-bucket>",
            detail,
        )
    prefix = f"{type(exc).__name__}: " if detail else type(exc).__name__
    return f"failed:{(prefix + detail)[:200]}"


def upload_probability_table_for_packet(bucket: Any, packet: dict[str, Any]) -> dict[str, Any]:
    """Shared write-once GCS uploader for ``packet['probability_table']`` (board#413 / board#838).

    Never raises: a probability-table upload/readback failure MUST NOT block ``r33-row`` cutover,
    but returns a redacted ``failed:...`` reason and ``alert`` token so callers record & alert.
    """
    prob_entry = packet.get("probability_table")
    if isinstance(prob_entry, dict) and "payload" in prob_entry:
        try:
            from services.r33_probability_table import table_bytes as prob_table_bytes

            prob_path = prob_entry["path"]
            prob_blob = bucket.blob(prob_path)
            prob_body = prob_table_bytes(prob_entry["payload"])
            try:
                prob_blob.upload_from_string(prob_body, content_type="application/json", if_generation_match=0)
            except Exception as exc:
                if type(exc).__name__ != "PreconditionFailed" and getattr(exc, "code", None) != 412:
                    raise
            if prob_blob.download_as_bytes() != prob_body:
                raise RuntimeError("stored_probability_table_differs")
            return {
                "status": "uploaded",
                "probability_table_path": prob_path,
                "alert": None,
            }
        except Exception as exc:  # noqa: BLE001 - diagnostic column must never stall r33-row cutover
            reason = format_probability_table_failure(exc, bucket_name=getattr(bucket, "name", None))
            return {
                "status": "failed",
                "probability_table": reason,
                "alert": f"probability_table_upload_failed:{reason}",
            }
    if isinstance(prob_entry, dict) and prob_entry.get("error"):
        err = str(prob_entry["error"])[:200]
        return {
            "status": "skipped",
            "probability_table": f"skipped:{err}",
            "alert": f"probability_table_prepare_failed:{err}",
        }
    return {
        "status": "skipped",
        "probability_table": "skipped:absent",
        "alert": None,
    }


def live_bundle_serving_models(bucket, live_cohort_id: str) -> list[str]:
    """Fail-closed extraction of live serving model list from the live cohort's sealed bundle.json."""
    from services.alpha_model_roster import r33_slot_order, validate_r33_roster
    from services.r33_degradation_check import extract_serving_model_order
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    live_bundle_path = f'{BUNDLE_PREFIX}/{live_cohort_id}/bundle.json'
    blob = bucket.blob(live_bundle_path)
    try:
        if hasattr(blob, 'exists') and not blob.exists():
            raise RuntimeError('r33_switch:live_bundle_missing:' + live_bundle_path)
        live_bundle = json.loads(blob.download_as_bytes().decode('utf-8'))
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError('r33_switch:live_bundle_missing:' + live_bundle_path) from exc
    if not isinstance(live_bundle, dict):
        raise RuntimeError('r33_switch:live_bundle_serving_models_invalid')

    cal_order = (live_bundle.get('calibration') or {}).get('model_order')
    art_dict = live_bundle.get('artifacts')
    cal_models = list(extract_serving_model_order(live_bundle)) if cal_order else None
    art_models = (
        list(validate_r33_roster(r33_slot_order(list(art_dict.keys()))))
        if isinstance(art_dict, dict) and art_dict
        else None
    )
    if cal_models is not None and art_models is not None and cal_models != art_models:
        raise RuntimeError('r33_switch:live_bundle_serving_models_mismatch')
    models = cal_models if cal_models is not None else art_models
    if not models:
        raise RuntimeError('r33_switch:live_bundle_serving_models_missing')
    return models
