"""Shared replay / sandbox security constants and helpers for Card #192 PR-1.

Single source of truth imported by BOTH:
- `ci/repin_replay/sitecustomize.py` (inside sandbox A)
- `ci/repin_snapshot.py` (orchestrator B: recording, miss whitelist, drift re-read)
- `ci/repin_release.py` (replay sandbox env self-check)
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re
from typing import Any
from urllib.parse import urlsplit

# SA Decision D1 (2026-12-13): the ONLY non-GET endpoint permitted in replay / miss whitelist.
READ_ONLY_POSTS: tuple[dict[str, Any], ...] = (
    {
        'method': 'POST',
        'scheme': 'https',
        'raw_path': b'/api/internal/paper-native/context',
        'empty_body': True,
        'default_port_only': True,
        'rewrite_observed_at': True,
        'context_schema_version': 'native-paper-source-context-v1',
    },
)

# design.md §2.3 sandbox environment allowlist & forbidden credential keys/prefixes.
SANDBOX_ENV_WHITELIST: frozenset[str] = frozenset({
    'PATH',
    'HOME',
    'PYTHONPATH',
    'LANG',
    'TZ',
    'REPIN_SNAPSHOT',
    'REPIN_MISS_OUT',
    'REPIN_SANDBOX',
    'REPIN_SECRET_PLACEHOLDER',
    'PYTHONUTF8',
    'PYTHONIOENCODING',
    'TMPDIR',
})

SANDBOX_ENV_BLACKLIST_EXACT: frozenset[str] = frozenset({
    'ACTIONS_ID_TOKEN_REQUEST_TOKEN',
    'ACTIONS_ID_TOKEN_REQUEST_URL',
    'ACTIONS_RUNTIME_TOKEN',
    'GITHUB_TOKEN',
    'GH_TOKEN',
    'GITHUB_ACTIONS',
    'STOCKVISION_AUTH_TOKEN',
    'ML_CONTROLLER_SECRET',
    'STOCKVISION_WORKER_URL',
    'MODAL_TOKEN_ID',
    'MODAL_TOKEN_SECRET',
})

SANDBOX_ENV_BLACKLIST_PREFIXES: tuple[str, ...] = (
    'CF_',
    'GOOGLE_',
    'CLOUDSDK_',
    'ACTIONS_',
    'GITHUB_',
)

_OBSERVED_AT_BYTES_RE = re.compile(rb'("observed_at"\s*:\s*")([^"]*)(")')


def format_utc_millis(now: datetime | None = None) -> str:
    """Format UTC timestamp matching Worker `new Date().toISOString()` (`YYYY-MM-DDTHH:MM:SS.mmmZ`)."""
    dt = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return f'{dt:%Y-%m-%dT%H:%M:%S}.{dt.microsecond // 1000:03d}Z'


def _extract_url_parts(url: Any) -> tuple[str, str, int | None, bool, bool, bytes]:
    """Return (scheme, host, port, has_userinfo, has_fragment, raw_path_with_query)."""
    url_str = str(url)
    has_fragment = '#' in url_str
    # Prefer httpx.URL attributes when available so raw_path preserves exact bytes.
    if hasattr(url, 'raw_path') and hasattr(url, 'host') and hasattr(url, 'scheme'):
        scheme = str(url.scheme)
        host = str(url.host)
        port = url.port
        userinfo = getattr(url, 'userinfo', b'')
        has_userinfo = bool(userinfo)
        raw_path = bytes(url.raw_path)
        return scheme, host, port, has_userinfo, has_fragment, raw_path

    # Plain string fallback: extract exact raw path+query without percent-decoding.
    no_frag = url_str.split('#', 1)[0]
    parsed = urlsplit(no_frag)
    scheme = parsed.scheme
    host = parsed.hostname or ''
    port = parsed.port
    has_userinfo = bool(parsed.username is not None or parsed.password is not None or '@' in parsed.netloc)
    # Extract verbatim path(+query) after authority.
    scheme_sep = no_frag.find('://')
    if scheme_sep != -1:
        after_scheme = no_frag[scheme_sep + 3:]
        slash_idx = after_scheme.find('/')
        raw_path_str = after_scheme[slash_idx:] if slash_idx != -1 else ''
    else:
        raw_path_str = parsed.path + (f'?{parsed.query}' if parsed.query else '')
    return scheme, host, port, has_userinfo, has_fragment, raw_path_str.encode('ascii', errors='surrogateescape')


def match_read_only_post_rule(
    method: str,
    url: Any,
    content: bytes = b'',
    *,
    worker_host: str,
) -> dict[str, Any] | None:
    """Return the matching READ_ONLY_POSTS rule iff every D1 condition holds, else None."""
    if not worker_host:
        return None
    scheme, host, port, has_userinfo, has_fragment, raw_path = _extract_url_parts(url)
    for rule in READ_ONLY_POSTS:
        if method != rule['method']:
            continue
        if scheme != rule['scheme']:
            continue
        if host != worker_host:
            continue
        if has_userinfo or has_fragment:
            continue
        if rule.get('default_port_only', True) and port not in (None, 443):
            continue
        if raw_path != rule['raw_path']:
            continue
        if rule.get('empty_body', True) and content != b'':
            continue
        return rule
    return None


def is_allowed_read_only_post(
    method: str,
    url: Any,
    content: bytes = b'',
    *,
    worker_host: str,
) -> bool:
    return match_read_only_post_rule(method, url, content, worker_host=worker_host) is not None


def validate_context_contract(body_bytes: bytes) -> dict[str, Any]:
    """SA Decision D3: verify Worker context response contract before recording into snapshot."""
    try:
        payload = json.loads(body_bytes.decode('utf-8'))
    except Exception:
        raise ValueError('replay_context_contract_invalid') from None
    if not isinstance(payload, dict):
        raise ValueError('replay_context_contract_invalid')
    if payload.get('schema_version') != 'native-paper-source-context-v1':
        raise ValueError('replay_context_contract_invalid')
    mutations = payload.get('account_mutations')
    if type(mutations) is not int or mutations != 0:
        raise ValueError('replay_context_contract_invalid')
    if not isinstance(payload.get('observed_at'), str) or not payload['observed_at']:
        raise ValueError('replay_context_contract_invalid')
    return payload


def rewrite_context_observed_at(body_bytes: bytes, now: datetime | None = None) -> bytes:
    """SA Decision D3: replace ONLY `observed_at` with current UTC millis+Z, keeping all other bytes identical."""
    payload = json.loads(body_bytes.decode('utf-8'))
    if not isinstance(payload, dict) or not isinstance(payload.get('observed_at'), str):
        raise ValueError('replay_context_contract_invalid')
    fresh_ts = format_utc_millis(now).encode('ascii')
    matches = list(_OBSERVED_AT_BYTES_RE.finditer(body_bytes))
    if len(matches) != 1:
        raise ValueError('replay_context_contract_invalid')
    m = matches[0]
    rewritten = body_bytes[:m.start(2)] + fresh_ts + body_bytes[m.end(2):]
    # Sanity check: rewritten JSON stays valid and has the fresh timestamp.
    check = json.loads(rewritten.decode('utf-8'))
    if check.get('observed_at') != fresh_ts.decode('ascii'):
        raise ValueError('replay_context_contract_invalid')
    return rewritten


def normalize_context_for_drift(body_bytes: bytes) -> bytes:
    """SA Decision D3: mask ONLY `observed_at` for B's drift comparison; any other byte change triggers drift."""
    matches = list(_OBSERVED_AT_BYTES_RE.finditer(body_bytes))
    if len(matches) != 1:
        return body_bytes
    m = matches[0]
    return body_bytes[:m.start(2)] + b'__OBSERVED_AT__' + body_bytes[m.end(2):]


def find_forbidden_env_keys(env: dict[str, str] | Any) -> list[str]:
    """Return sorted list of env keys disallowed inside sandbox A."""
    bad: list[str] = []
    for key in env:
        if key in SANDBOX_ENV_BLACKLIST_EXACT or any(key.startswith(p) for p in SANDBOX_ENV_BLACKLIST_PREFIXES):
            bad.append(key)
    return sorted(bad)
