"""Sandbox HTTP replay interceptor loaded via PYTHONPATH inside sandbox A (Card #192 PR-1).

SA Decisions D1–D4:
- D1: Only GET and the single READ_ONLY_POSTS rule (from `rules.py`) are permitted; all other
  non-GET requests fail closed with `replay_write_refused` and `os._exit(76)`.
- D2: Single decision point at `httpx.Client.send` and `httpx.AsyncClient.send` (covers
  `httpx.get`, `httpx.post`, `httpx.request`, `Client().*`, `AsyncClient().*` in httpx==0.28.1
  without double-evaluating method rules).
- D3: For the D1 read-only POST, rewrites ONLY `observed_at` to current UTC millis+Z while
  leaving every other byte of the recorded body identical.
- D4: Ignores request headers (`Authorization`, `X-Controller-Token`) when matching snapshot keys.
"""
from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import sys
from typing import Any

_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

import rules  # noqa: E402

_PATCHED = False


def _load_snapshot(path: str) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _record_miss_and_exit(miss: dict[str, Any]) -> None:
    miss_out = os.environ.get('REPIN_MISS_OUT', '').strip()
    if miss_out:
        p = Path(miss_out)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(miss, ensure_ascii=False) + '\n', encoding='utf-8')
    sys.stderr.write(f"replay_miss:{miss.get('method','')}:{miss.get('url','')}\n")
    sys.stderr.flush()
    os._exit(75)


def _refuse_write_and_exit(method: str, url: Any) -> None:
    sys.stderr.write(f'replay_write_refused:{method}:{url}\n')
    sys.stderr.flush()
    os._exit(76)


def _handle_request(request: Any, snapshot: dict[str, Any]) -> Any:
    import httpx

    method = str(request.method)
    url = request.url
    try:
        content = request.read()
    except Exception:
        content = bytes(getattr(request, 'content', b'') or b'')

    worker_host = str(snapshot.get('worker_host') or '')
    matched_post_rule = None
    if method != 'GET':
        matched_post_rule = rules.match_read_only_post_rule(
            method,
            url,
            content,
            worker_host=worker_host,
        )
        if matched_post_rule is None:
            _refuse_write_and_exit(method, url)

    # D4: key is method + URL only; request headers (Authorization / X-Controller-Token) are ignored.
    key = f'http:{method}:{url}'
    http_entries = snapshot.get('http') if isinstance(snapshot.get('http'), dict) else {}
    entry = http_entries.get(key)
    if entry is None:
        _record_miss_and_exit({'kind': 'http', 'method': method, 'url': str(url)})

    body_bytes = base64.b64decode(entry['body_b64'])
    if matched_post_rule is not None and matched_post_rule.get('rewrite_observed_at'):
        body_bytes = rules.rewrite_context_observed_at(body_bytes)

    headers = dict(entry.get('headers') or {})
    status = int(entry['status'])
    return httpx.Response(status_code=status, headers=headers, content=body_bytes, request=request)


def install_replay_hooks(snapshot_path: str | None = None) -> bool:
    global _PATCHED
    snap_path = snapshot_path if snapshot_path is not None else os.environ.get('REPIN_SNAPSHOT', '').strip()
    if not snap_path:
        return False
    snapshot = _load_snapshot(snap_path)
    import httpx

    def _sync_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        return _handle_request(request, snapshot)

    async def _async_send(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        return _handle_request(request, snapshot)

    # D2: single decision point on Client.send / AsyncClient.send (no duplicate method check).
    httpx.Client.send = _sync_send  # type: ignore[method-assign]
    httpx.AsyncClient.send = _async_send  # type: ignore[method-assign]
    _PATCHED = True
    return True


if os.environ.get('REPIN_SNAPSHOT', '').strip():
    install_replay_hooks()
