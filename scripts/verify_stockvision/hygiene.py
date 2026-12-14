"""Secret hygiene, output redaction, env whitelisting, and FireCuda path guard (#630 D3)."""
from __future__ import annotations

import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Iterable, Mapping, Sequence

FIRECUDA_PREFIX = "/Volumes/FireCuda/"


class ReadUnavailableError(RuntimeError):
    """Raised when a read-only CLI or probe is missing, timed out, or unreachable."""

# Minimal subprocess env whitelists: start empty, copy ONLY keys needed for each CLI.
SAFE_ENV_WHITELISTS: dict[str, tuple[str, ...]] = {
    "git": ("PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM"),
    "gh": ("PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM", "GH_CONFIG_DIR", "XDG_CONFIG_HOME"),
    "gcloud": (
        "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM",
        "CLOUDSDK_PYTHON", "CLOUDSDK_CONFIG", "CLOUDSDK_CORE_PROJECT", "GOOGLE_CLOUD_PROJECT", "XDG_CONFIG_HOME",
    ),
    "wrangler": (
        "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM",
        "CLOUDFLARE_ACCOUNT_ID", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
    ),
    "modal": (
        "PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM",
        "MODAL_PROFILE", "XDG_CONFIG_HOME",
    ),
    "python": ("PATH", "HOME", "USER", "LOGNAME", "TMPDIR", "LANG", "LC_ALL", "TERM", "PYTHONPATH"),
}

_SECRET_ENV_NAME_RE = re.compile(
    r"(TOKEN|SECRET|API_KEY|KEY|PASSWORD|PASSWD|AUTH|(?<![A-Z0-9])PAT(?![A-Z0-9])|JWT|COOKIE|CREDENTIAL)",
    re.I,
)
_SAFE_NON_SECRET_ENV_NAMES = frozenset({
    "PATH", "PYTHONPATH", "TERM", "TERM_PROGRAM", "COLORTERM", "CLOUDSDK_PYTHON", "SSH_AUTH_SOCK",
    "PUBLIC_URL", "GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT",
})

_HEADER_LINE_RE = re.compile(
    r"(?im)^((?:Authorization|X-Service-Token|X-Controller-Token|Set-Cookie|Cf-Access-Client-Secret|Cf-Access-Jwt-Assertion)\s*:\s*)(.+)$"
)
_BEARER_RE = re.compile(r"(?i)\b(Bearer\s+)([^\s'\"`<>]+)")
_QUERY_SECRET_RE = re.compile(
    r"(?i)([?&](?:token|access_token|api_key|apikey|key|secret|auth|sig|signature|password|jwt)=)([^&\s'\"`<>]+)"
)
_BARE_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_\-/])([A-Za-z0-9_\-]{32,})(?![A-Za-z0-9_\-])")
_HEX_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_SNAKE_IDENT_RE = re.compile(r"^[a-z]+(?:_[a-z0-9]+){2,}$")
_KEBAB_SCHEMA_RE = re.compile(r"^[a-z][a-z0-9]*(?:-[a-z0-9]+){2,}-v\d+$")
_KEBAB_WORD_SEG_RE = re.compile(r"^[a-z]{2,16}$")
_KEBAB_LABEL_SEG_RE = re.compile(r"^[a-z]{1,12}\d{1,2}$")
_KEBAB_NUM_SEG_RE = re.compile(r"^\d{1,8}$")
_CLOUDRUN_REV_SEQ_RE = re.compile(r"^\d{5}$")
_CLOUDRUN_REV_SUFFIX_RE = re.compile(r"^[a-z0-9]{3}$")
_KEBAB_SECRET_PREFIXES = frozenset({
    "sk", "pk", "rk", "ak", "as", "ghp", "gho", "ghu", "ghs", "ghr", "glpat", "cfut", "xoxb", "xoxp", "xoxa",
})
_KEBAB_SECRET_SEGMENTS = frozenset({
    "secret", "token", "password", "passwd", "apikey", "bearer", "jwt", "credential", "key", "auth",
})

_HOST_BUCKET_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"https?://[a-z0-9.-]*stockvision-worker[a-z0-9.-]*\.workers\.dev", re.I), "<worker-host>"),
    (re.compile(r"https?://[a-z0-9.-]*stockvision-monitoring[a-z0-9.-]*\.workers\.dev", re.I), "<monitoring-host>"),
    (re.compile(r"https?://[a-z0-9.-]*stockvision-frontend[a-z0-9.-]*\.pages\.dev", re.I), "<pages-host>"),
    (re.compile(r"https?://ml-controller[a-z0-9.-]*\.run\.app", re.I), "<controller-host>"),
    (re.compile(r"gs://[A-Za-z0-9._-]+"), "gs://<bucket>"),
    (re.compile(r"\bstockvision-models\b"), "<bucket>"),
    (re.compile(r"\b[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}\b"), "<billing-account>"),
    (re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"), "<email>"),
    (re.compile(r"\bprojects/[A-Za-z0-9_.:-]+"), "projects/<project>"),
    (re.compile(r"(?i)\b(projects?(?:\s+instance)?\s*)\[[^\]]+\]"), r"\1[<project>]"),
    (re.compile(r"\bnamespaces/[A-Za-z0-9_.:-]+"), "namespaces/<namespace>"),
)

_PROJECT_ENV_NAMES = ("GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT")


def collect_env_projects(env: Mapping[str, str] | None = None) -> list[str]:
    """Return non-empty GCP project IDs from env to mask as <project> (N5)."""
    source = os.environ if env is None else env
    values: set[str] = set()
    for name in _PROJECT_ENV_NAMES:
        val = source.get(name)
        if isinstance(val, str):
            stripped = val.strip()
            if len(stripped) >= 4:
                values.add(stripped)
    return sorted(values, key=len, reverse=True)


def _tag(value: str) -> str:
    return f"<redacted:len={len(value)}>"


def collect_env_secrets(env: Mapping[str, str] | None = None) -> list[str]:
    """Return non-empty secret-like values from env for argv guard and exact redaction."""
    source = os.environ if env is None else env
    values: set[str] = set()
    for name, val in source.items():
        if name in _SAFE_NON_SECRET_ENV_NAMES:
            continue
        if _SECRET_ENV_NAME_RE.search(name) and isinstance(val, str):
            stripped = val.strip()
            if len(stripped) >= 6:
                values.add(stripped)
    return sorted(values, key=len, reverse=True)


def secret_presence(name: str, env: Mapping[str, str] | None = None) -> str:
    """Report only whether an env secret is present and its length; never its value."""
    source = os.environ if env is None else env
    val = source.get(name, "")
    return f"name={name} present={'true' if val else 'false'} len={len(val)}"


def safe_env(
    whitelist: Sequence[str],
    env: Mapping[str, str] | None = None,
    *,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a minimal subprocess env from an empty dict using only whitelisted keys."""
    source = os.environ if env is None else env
    cleaned = {key: source[key] for key in whitelist if key in source}
    if extra:
        cleaned.update(extra)
    return cleaned


def _redact_header_line(match: re.Match[str]) -> str:
    prefix, raw_val = match.group(1), match.group(2).strip()
    bearer = re.match(r"(?i)^(Bearer\s+)([^\s'\"`<>]+)(.*)$", raw_val)
    if bearer:
        return f"{prefix}{bearer.group(1)}{_tag(bearer.group(2))}{bearer.group(3)}"
    return f"{prefix}{_tag(raw_val)}"


def _is_safe_kebab_resource_name(token: str) -> bool:
    """Allow public lowercase kebab-case GCP scheduler job and Cloud Run revision names.

    Rejects uppercase, underscores, UUIDs, mixed-hex/high-entropy segments, secret-like
    prefixes/words, and long numeric IDs so real secrets remain strictly redacted.
    """
    if "-" not in token or "_" in token or token != token.lower():
        return False
    segments = token.split("-")
    if len(segments) < 4 or any(not seg for seg in segments):
        return False
    if segments[0] in _KEBAB_SECRET_PREFIXES:
        return False
    if any(seg in _KEBAB_SECRET_SEGMENTS for seg in segments):
        return False
    if not (_KEBAB_WORD_SEG_RE.fullmatch(segments[0]) or _KEBAB_LABEL_SEG_RE.fullmatch(segments[0])):
        return False
    alpha_count = 0
    alpha_chars = 0
    last_idx = len(segments) - 1
    for i, seg in enumerate(segments):
        if _KEBAB_WORD_SEG_RE.fullmatch(seg):
            alpha_count += 1
            alpha_chars += len(seg)
        elif _KEBAB_LABEL_SEG_RE.fullmatch(seg):
            continue
        elif _KEBAB_NUM_SEG_RE.fullmatch(seg):
            continue
        elif (
            i == last_idx
            and _CLOUDRUN_REV_SEQ_RE.fullmatch(segments[i - 1])
            and _CLOUDRUN_REV_SUFFIX_RE.fullmatch(seg)
        ):
            continue
        else:
            return False
    return alpha_count >= 2 and alpha_chars >= 10


def _redact_bare_token(match: re.Match[str]) -> str:
    token = match.group(1)
    if _HEX_SHA_RE.fullmatch(token):
        return token
    if _SNAKE_IDENT_RE.fullmatch(token):
        return token
    if _KEBAB_SCHEMA_RE.fullmatch(token):
        return token
    if _is_safe_kebab_resource_name(token):
        return token
    if token.startswith("redacted:len="):
        return token
    return _tag(token)


def redact(
    text: str,
    *,
    extra_secrets: Iterable[str] = (),
    env: Mapping[str, str] | None = None,
) -> str:
    """Redact headers, Bearer tokens, URL query secrets, opaque tokens, hosts, buckets, and billing IDs."""
    result = str(text or "")
    # 1. Exact matches of known secrets (longest first)
    known = sorted(
        {s for s in (*collect_env_secrets(env), *(extra_secrets or ())) if isinstance(s, str) and len(s) >= 6},
        key=len,
        reverse=True,
    )
    for secret in known:
        if secret in result:
            result = result.replace(secret, _tag(secret))
    # 2. Sensitive HTTP headers
    result = _HEADER_LINE_RE.sub(_redact_header_line, result)
    # 3. Bearer tokens
    result = _BEARER_RE.sub(lambda m: f"{m.group(1)}{_tag(m.group(2))}" if not m.group(2).startswith("<redacted:") else m.group(0), result)
    # 4. Sensitive URL query parameters
    result = _QUERY_SECRET_RE.sub(lambda m: f"{m.group(1)}{_tag(m.group(2))}" if not m.group(2).startswith("<redacted:") else m.group(0), result)
    # 5. Hostnames, GCS buckets, GCP billing account IDs, emails, project/namespace paths, and env project IDs (N5)
    for pattern, replacement in _HOST_BUCKET_RULES:
        result = pattern.sub(replacement, result)
    for proj in collect_env_projects(env):
        if proj in result:
            result = result.replace(proj, "<project>")
    # 6. Bare opaque token-like strings (preserving 40/64-char hex SHAs & snake_case SQL identifiers)
    result = _BARE_TOKEN_RE.sub(_redact_bare_token, result)
    return result


def redact_obj(value, *, extra_secrets: Iterable[str] = (), env: Mapping[str, str] | None = None):
    """Recursively redact every string inside JSON-compatible data."""
    if isinstance(value, str):
        return redact(value, extra_secrets=extra_secrets, env=env)
    if isinstance(value, list):
        return [redact_obj(item, extra_secrets=extra_secrets, env=env) for item in value]
    if isinstance(value, dict):
        return {str(k): redact_obj(v, extra_secrets=extra_secrets, env=env) for k, v in value.items()}
    return value


def assert_firecuda_out(path: Path) -> Path:
    """Ensure --out writes strictly inside /Volumes/FireCuda/ (never on the system disk)."""
    resolved = path.expanduser().resolve()
    if not str(resolved).startswith(FIRECUDA_PREFIX):
        raise ValueError(f"output path must reside under {FIRECUDA_PREFIX}, got: {resolved}")
    return resolved


def assert_no_secret_in_argv(
    argv: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    extra_secrets: Iterable[str] = (),
) -> None:
    """Fail closed before spawning if any secret value appears in subprocess argv."""
    secrets = [s for s in (*collect_env_secrets(env), *(extra_secrets or ())) if isinstance(s, str) and len(s) >= 6]
    for arg in argv:
        text = str(arg)
        for secret in secrets:
            if secret in text:
                raise RuntimeError(f"secret_in_argv_blocked:len={len(secret)}")


def run_readonly(
    argv: Sequence[str],
    *,
    tool_kind: str,
    cwd: Path | None = None,
    timeout: int = 60,
    env: Mapping[str, str] | None = None,
    extra_env: Mapping[str, str] | None = None,
    extra_secrets: Iterable[str] = (),
    redact_stdout: bool = True,
    runner=subprocess.run,
) -> tuple[int, str, str]:
    """Run a read-only subprocess with whitelisted env, argv secret check, and separate redacted streams."""
    whitelist = SAFE_ENV_WHITELISTS[tool_kind]
    assert_no_secret_in_argv(argv, env=env, extra_secrets=extra_secrets)
    child_env = safe_env(whitelist, env=env, extra=extra_env)
    if tool_kind == "gcloud":
        cur_py = child_env.get("CLOUDSDK_PYTHON", "")
        if not cur_py or (Path(cur_py).is_absolute() and not Path(cur_py).exists()):
            py = shutil.which("python3.12") or sys.executable
            if py:
                child_env["CLOUDSDK_PYTHON"] = py
    try:
        proc = runner(
            list(argv),
            cwd=str(cwd) if cwd is not None else None,
            env=child_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired) as exc:
        cmd_name = str(argv[0]) if argv else tool_kind
        raise ReadUnavailableError(
            redact(f"{cmd_name} unavailable: {exc}", extra_secrets=extra_secrets, env=env)
        ) from exc
    stdout = redact(proc.stdout or "", extra_secrets=extra_secrets, env=env) if redact_stdout else (proc.stdout or "")
    stderr = redact(proc.stderr or "", extra_secrets=extra_secrets, env=env)
    return int(proc.returncode), stdout, stderr
