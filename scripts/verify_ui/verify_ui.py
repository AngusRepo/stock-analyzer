#!/usr/bin/env python3.12
"""Mac local UI verification harness for StockVision (#642).

Single stdlib-only entry point:
  python3.12 scripts/verify_ui/verify_ui.py <doctor|start|serve|capture|d1|stop|suite> [options]
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import tomllib
from typing import Any, Mapping, Sequence
from urllib.request import Request, urlopen

FIRECUDA_PREFIX = "/Volumes/FireCuda/"
ROOT_FORBIDDEN_CHECKOUT = "/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12"
DEFAULT_STATE_BASE = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/verify-ui")
DEFAULT_NAV_PYTHON = Path("/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python")
CHROME_BIN = Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")

DEFAULT_WORKER_PORT = 8797
DEFAULT_VITE_PORT = 5197
DEFAULT_INSPECTOR_PORT = 9239
ALLOWED_STOP_COMMS = frozenset({"node", "workerd", "python3.12", "python3", "python", "vite"})

PARENT_ENV_WHITELIST: tuple[str, ...] = (
    "PATH",
    "LANG",
    "LC_ALL",
    "TERM",
    "USER",
    "LOGNAME",
    "SHELL",
)

D1_DB_MAP: dict[str, str] = {
    "legacy": "stockvision-db",
    "core": "stockvision-core-db",
    "market": "stockvision-market-db",
    "learning": "stockvision-learning-db",
    "ops": "stockvision-ops-db",
    "execution": "stockvision-execution-db",
    "paper": "stockvision-paper-db",
    "research": "stockvision-research-db",
}

FORBIDDEN_ARGV_TOKENS: tuple[str, ...] = (
    "--remote",
    "secret",
    "deploy",
    "--test-scheduled",
)
FORBIDDEN_ARGV_PHRASES: tuple[str, ...] = (
    "kv:key put",
    "kv key put",
)

# Explicit local-only known API limits (page, api_path, status, reason, path_line).
# Matched 5xx moves from api_5xx into known_limits and is listed verbatim in report.md.
# External hosts, non-GET /api requests, exceptions, and any unlisted 5xx ALWAYS FAIL.
KNOWN_LOCAL_LIMITS: tuple[tuple[str, str, int, str, str], ...] = (
    (
        "/",
        "/api/recommendations/daily",
        500,
        "local KV lacks trading:config (E-7 GCS-only; runtime config defaults disabled)",
        "worker/src/lib/tradingConfig.ts:1336",
    ),
)

_BEARER_RE = re.compile(r"(?i)\b(Bearer\s+)(\S+)")
_BARE_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_\-/])([A-Za-z0-9_\-]{32,})(?![A-Za-z0-9_\-])")
_HEX_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_SNAKE_IDENT_RE = re.compile(r"^[a-z]+(?:_[a-z0-9]+){2,}$")
_ALLOWED_D1_SQL_RE = re.compile(r"^(?:SELECT\b|EXPLAIN\b|PRAGMA\s+table_info\b)", re.I)


def redact(text: str) -> str:
    """Mask Bearer tokens and 32+ char opaque tokens while keeping git SHAs and SQL table names."""
    out = str(text or "")
    out = _BEARER_RE.sub(lambda m: f"{m.group(1)}<redacted:len={len(m.group(2))}>", out)

    def _bare(match: re.Match[str]) -> str:
        tok = match.group(1)
        if _HEX_SHA_RE.fullmatch(tok) or _SNAKE_IDENT_RE.fullmatch(tok):
            return tok
        return f"<redacted:len={len(tok)}>"

    return _BARE_TOKEN_RE.sub(_bare, out)


def resolve_state_dir(raw: Path | None, repo: Path) -> Path:
    """Resolve --state-dir via os.path.realpath and require it to stay under /Volumes/FireCuda/."""
    target = raw if raw is not None else (DEFAULT_STATE_BASE / repo.name)
    real = Path(os.path.realpath(os.path.expanduser(str(target))))
    if not str(real).startswith(FIRECUDA_PREFIX):
        raise SystemExit(2)
    return real


def ensure_state_layout(state: Path) -> None:
    for sub in (
        "home",
        "home/.config",
        "cwd",
        "envdir",
        "tmp",
        "logs",
        "wrangler-state",
        "vite-cache",
        "cdp-profile",
        "shots",
        "runs",
    ):
        (state / sub).mkdir(parents=True, exist_ok=True)


def child_env(
    mode: str,
    *,
    state_dir: Path,
    repo: Path,
    worker_port: int = DEFAULT_WORKER_PORT,
    vite_port: int = DEFAULT_VITE_PORT,
    nav_python: Path = DEFAULT_NAV_PYTHON,
    parent_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build subprocess env from an EMPTY dict using strictly whitelisted parent keys (design D3)."""
    source = os.environ if parent_env is None else parent_env
    result: dict[str, str] = {}
    for key in PARENT_ENV_WHITELIST:
        if key in source:
            result[key] = source[key]
    result.update({
        "HOME": str(state_dir / "home"),
        "XDG_CONFIG_HOME": str(state_dir / "home" / ".config"),
        "TMPDIR": str(state_dir / "tmp"),
        "WRANGLER_LOG_PATH": str(state_dir / "logs"),
        "WRANGLER_SEND_METRICS": "false",
        "CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV": "false",
        "CLOUDFLARE_INCLUDE_PROCESS_ENV": "false",
        "BROWSER": "none",
        "NO_UPDATE_NOTIFIER": "1",
        "VERIFY_WORKER_PORT": str(worker_port),
        "VERIFY_VITE_PORT": str(vite_port),
        "VERIFY_STATE_DIR": str(state_dir),
    })
    if mode == "suite":
        result["NAV_TEST_PYTHON"] = str(nav_python)
        result["PYTHONPATH"] = f"{repo}:{repo / 'ml-controller'}"
    return result


def assert_safe_argv(argv: Sequence[str]) -> None:
    """Enforce design D3-6 forbidden argv rules and mandatory --local + --persist-to for d1 commands."""
    parts = [str(a) for a in argv]
    lower_parts = [p.lower() for p in parts]
    joined = " ".join(lower_parts)
    for tok in FORBIDDEN_ARGV_TOKENS:
        if any(p == tok or (tok.startswith("--") and p.startswith(f"{tok}=")) for p in lower_parts):
            raise ValueError(f"forbidden_argv_token:{tok}")
    for phrase in FORBIDDEN_ARGV_PHRASES:
        if phrase in joined:
            raise ValueError(f"forbidden_argv_phrase:{phrase}")
    if "d1" in lower_parts:
        idx = lower_parts.index("d1")
        sub = lower_parts[idx + 1] if idx + 1 < len(lower_parts) else ""
        if sub in ("execute", "migrations"):
            if "--local" not in lower_parts or "--persist-to" not in lower_parts:
                raise ValueError("d1_command_requires_local_and_persist_to")


def spawn_run(
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    cwd: Path,
    timeout: int = 120,
    runner=subprocess.run,
) -> subprocess.CompletedProcess[str]:
    assert_safe_argv(argv)
    return runner(
        list(argv),
        cwd=str(cwd),
        env=dict(env),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=timeout,
        shell=False,
    )


def spawn_bg(
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    cwd: Path,
    log_path: Path,
    popen=subprocess.Popen,
):
    assert_safe_argv(argv)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_fh = open(log_path, "wb")
    proc = popen(
        list(argv),
        cwd=str(cwd),
        env=dict(env),
        stdout=log_fh,
        stderr=log_fh,
        start_new_session=True,
        shell=False,
    )
    return proc, log_fh


def _toml_value(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    if isinstance(val, str):
        escaped = val.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    if isinstance(val, list):
        return "[" + ", ".join(_toml_value(x) for x in val) + "]"
    raise TypeError(f"unsupported toml value type: {type(val)}")


def _dump_toml(cfg: Mapping[str, Any]) -> str:
    lines: list[str] = []
    for k, v in cfg.items():
        if not isinstance(v, (dict, list)) or (isinstance(v, list) and (not v or not isinstance(v[0], dict))):
            lines.append(f"{k} = {_toml_value(v)}")
    for k, v in cfg.items():
        if isinstance(v, dict):
            if k == "queues":
                for subk, arr in v.items():
                    for item in arr:
                        lines.append(f"\n[[queues.{subk}]]")
                        for ik, iv in item.items():
                            lines.append(f"{ik} = {_toml_value(iv)}")
            else:
                lines.append(f"\n[{k}]")
                for ik, iv in v.items():
                    lines.append(f"{ik} = {_toml_value(iv)}")
        elif isinstance(v, list) and v and isinstance(v[0], dict):
            for item in v:
                lines.append(f"\n[[{k}]]")
                for ik, iv in item.items():
                    lines.append(f"{ik} = {_toml_value(iv)}")
    return "\n".join(lines) + "\n"


def write_derived_wrangler_config(repo: Path, state_dir: Path, *, auth_bypass: bool = False) -> Path:
    """Create <state>/wrangler.verify.toml from repo worker/wrangler.toml (design D3-5)."""
    worker_dir = (repo / "worker").resolve()
    raw = tomllib.loads((worker_dir / "wrangler.toml").read_text(encoding="utf-8"))
    raw.pop("ai", None)
    raw["main"] = str((worker_dir / raw["main"]).resolve())
    for db in raw.get("d1_databases", []):
        if "migrations_dir" in db:
            db["migrations_dir"] = str((worker_dir / db["migrations_dir"]).resolve())
    vars_block = dict(raw.get("vars") or {})
    vars_block["ENVIRONMENT"] = "development"
    vars_block["LOCAL_AUTH_BYPASS"] = "1" if auth_bypass else "0"
    vars_block["S12_RESEARCH_KBARS_URL"] = "http://127.0.0.1:9"
    raw["vars"] = vars_block
    out_path = state_dir / "wrangler.verify.toml"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(_dump_toml(raw), encoding="utf-8")
    return out_path


def _is_port_free(port: int) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def inspect_port_owner(port: int, *, runner=subprocess.run) -> list[tuple[str, str]]:
    """Return list of (pid, comm) listening on port using lsof -Fpc (never argv)."""
    lsof = "/usr/sbin/lsof" if Path("/usr/sbin/lsof").exists() else (shutil.which("lsof") or "lsof")
    proc = runner(
        [lsof, "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-Fpc"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=10,
        shell=False,
    )
    owners: list[tuple[str, str]] = []
    cur_pid = ""
    for line in (proc.stdout or "").splitlines():
        if line.startswith("p"):
            cur_pid = line[1:].strip()
        elif line.startswith("c") and cur_pid:
            owners.append((cur_pid, line[1:].strip()))
    return owners


def allocate_port(
    preferred: int,
    *,
    auto_port: bool,
    used: set[int] | None = None,
    port_free_fn=_is_port_free,
    lsof_runner=subprocess.run,
) -> int:
    taken = used or set()
    if preferred not in taken and port_free_fn(preferred):
        return preferred
    if not auto_port:
        owners = inspect_port_owner(preferred, runner=lsof_runner)
        owner_str = ", ".join(f"pid={pid} comm={comm}" for pid, comm in owners) or "unknown"
        print(f"port {preferred} 已被占用 ({owner_str})；請釋放或加上 --auto-port", file=sys.stderr)
        raise SystemExit(2)
    for candidate in range(preferred + 1, preferred + 21):
        if candidate not in taken and port_free_fn(candidate):
            return candidate
    print(f"port {preferred}..{preferred + 20} 皆被占用", file=sys.stderr)
    raise SystemExit(2)


def wrangler_cmd(repo: Path) -> list[str]:
    wrangler_js = repo / "worker" / "node_modules" / "wrangler" / "bin" / "wrangler.js"
    node = shutil.which("node") or "node"
    if wrangler_js.is_file():
        return [node, str(wrangler_js)]
    return [str(repo / "worker" / "node_modules" / ".bin" / "wrangler")]


def verify_tracked_clean_fixture(repo: Path, rel_path: str, *, env: Mapping[str, str], runner=subprocess.run) -> Path:
    """Confirm fixture SQL is git-tracked and clean vs HEAD (design D4)."""
    p1 = spawn_run(["git", "-C", str(repo), "ls-files", "--error-unmatch", rel_path], env=env, cwd=repo, runner=runner)
    if p1.returncode != 0:
        raise RuntimeError(f"untracked_fixture_blocked:{rel_path}")
    p2 = spawn_run(["git", "-C", str(repo), "diff", "--quiet", "HEAD", "--", rel_path], env=env, cwd=repo, runner=runner)
    if p2.returncode != 0:
        raise RuntimeError(f"dirty_fixture_blocked:{rel_path}")
    return (repo / rel_path).resolve()


def apply_local_schemas_and_seed(
    repo: Path,
    state_dir: Path,
    toml_path: Path,
    *,
    seed_stocks: bool,
    env: Mapping[str, str],
    runner=subprocess.run,
) -> dict[str, Any]:
    """Apply local schemas & optional seed_stocks_{0..17}.sql strictly to --local --persist-to."""
    wcmd = wrangler_cmd(repo)
    persist = str(state_dir / "wrangler-state")
    cwd = state_dir / "cwd"
    summary: dict[str, Any] = {"migrated_domains": [], "seeded_files": 0}

    # 1. Legacy DB (stockvision-db): apply bootstrap snapshot only if empty (idempotent across restarts)
    chk = spawn_run(
        [
            *wcmd, "d1", "execute", D1_DB_MAP["legacy"],
            "--local", "--persist-to", persist, "--config", str(toml_path),
            "--json", "--command",
            "SELECT COUNT(*) AS n FROM sqlite_master WHERE type='table' AND name='data_domain_cutovers'",
        ],
        env=env, cwd=cwd, runner=runner,
    )
    need_legacy = True
    if chk.returncode == 0:
        try:
            rows = json.loads(chk.stdout)[0].get("results") or []
            need_legacy = int(rows[0].get("n") or 0) == 0 if rows else True
        except Exception:
            need_legacy = True
    if need_legacy:
        snap = verify_tracked_clean_fixture(repo, "worker/bootstrap/schema.production.snapshot.sql", env=env, runner=runner)
        res = spawn_run(
            [*wcmd, "d1", "execute", D1_DB_MAP["legacy"], "--local", "--persist-to", persist, "--config", str(toml_path), "--file", str(snap)],
            env=env, cwd=cwd, timeout=180, runner=runner,
        )
        if res.returncode != 0:
            raise RuntimeError(f"legacy_schema_failed:{redact(res.stderr or res.stdout)}")
        summary["migrated_domains"].append("legacy(bootstrap)")

    # 2. Core domain: use idempotent domain-schemas/core.sql (0004 migration has duplicate column adl_value over 0001)
    core_schema = verify_tracked_clean_fixture(repo, "worker/domain-schemas/core.sql", env=env, runner=runner)
    res_core = spawn_run(
        [*wcmd, "d1", "execute", D1_DB_MAP["core"], "--local", "--persist-to", persist, "--config", str(toml_path), "--file", str(core_schema)],
        env=env, cwd=cwd, timeout=180, runner=runner,
    )
    if res_core.returncode != 0:
        raise RuntimeError(f"core_schema_failed:{redact(res_core.stderr or res_core.stdout)}")
    summary["migrated_domains"].append("core(schema)")

    # 3. Remaining 6 domain DBs: wrangler d1 migrations apply --local --persist-to
    for domain in ("market", "learning", "ops", "execution", "paper", "research"):
        res = spawn_run(
            [*wcmd, "d1", "migrations", "apply", D1_DB_MAP[domain], "--local", "--persist-to", persist, "--config", str(toml_path)],
            env=env, cwd=cwd, timeout=180, runner=runner,
        )
        if res.returncode != 0:
            raise RuntimeError(f"domain_migration_failed:{domain}:{redact(res.stderr or res.stdout)}")
        summary["migrated_domains"].append(domain)

    # 4. Optional --seed-stocks: worker/seed_stocks_{0..17}.sql -> CORE_DB
    if seed_stocks:
        for idx in range(18):
            rel = f"worker/seed_stocks_{idx}.sql"
            sql_file = verify_tracked_clean_fixture(repo, rel, env=env, runner=runner)
            res = spawn_run(
                [*wcmd, "d1", "execute", D1_DB_MAP["core"], "--local", "--persist-to", persist, "--config", str(toml_path), "--file", str(sql_file)],
                env=env, cwd=cwd, timeout=120, runner=runner,
            )
            if res.returncode != 0:
                raise RuntimeError(f"seed_stocks_failed:{rel}:{redact(res.stderr or res.stdout)}")
            summary["seeded_files"] += 1

    return summary


def _http_status(url: str, timeout: float = 2.0) -> int | None:
    try:
        with urlopen(Request(url, method="GET"), timeout=timeout) as resp:
            return int(getattr(resp, "status", 200))
    except Exception:
        return None


def _wait_ready(worker_port: int, vite_port: int, timeout_s: float = 45.0) -> tuple[bool, bool]:
    deadline = time.monotonic() + timeout_s
    w_ok = False
    v_ok = False
    while time.monotonic() < deadline:
        if not w_ok:
            w_ok = _http_status(f"http://127.0.0.1:{worker_port}/api/health") == 200
        if not v_ok:
            v_ok = _http_status(f"http://127.0.0.1:{vite_port}/") == 200
        if w_ok and v_ok:
            return True, True
        time.sleep(0.5)
    return w_ok, v_ok


def check_wrangler_log_hygiene(log_text: str) -> list[str]:
    """Verify wrangler startup log has no secret bindings or 'Using secrets defined in' (D3-7)."""
    issues: list[str] = []
    if "Using secrets defined in" in log_text:
        issues.append("wrangler_log_loaded_secrets_file")
    if '"(hidden)"' in log_text or "(hidden)" in log_text:
        issues.append("wrangler_log_contains_hidden_secret_binding")
    if "env.AI" in log_text:
        issues.append("wrangler_log_contains_remote_ai_binding")
    return issues


def _process_comm(pid: int, *, runner=subprocess.run) -> str:
    proc = runner(
        ["ps", "-o", "state=,comm=", "-p", str(pid)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=5,
        shell=False,
    )
    if proc.returncode != 0:
        return ""
    line = (proc.stdout or "").strip()
    if not line:
        return ""
    parts = line.split(None, 1)
    if len(parts) == 2:
        state, comm = parts
        if state.startswith("Z"):
            return ""
        return Path(comm.strip()).name
    return Path(parts[0].strip()).name


def stop_recorded_processes(
    state_dir: Path,
    *,
    purge: bool = False,
    runner=subprocess.run,
    killpg_fn=os.killpg,
) -> dict[str, Any]:
    """Stop ONLY process groups recorded in pids.json after checking comm whitelist (design D7)."""
    pids_path = state_dir / "pids.json"
    stopped: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    if pids_path.is_file():
        data = json.loads(pids_path.read_text(encoding="utf-8"))
        for label in ("vite", "worker"):
            entry = (data.get("processes") or {}).get(label)
            if not entry:
                continue
            pid = int(entry["pid"])
            pgid = int(entry.get("pgid", pid))
            comm = _process_comm(pid, runner=runner)
            if not comm:
                skipped.append({"label": label, "pid": pid, "reason": "not_running"})
                continue
            if comm not in ALLOWED_STOP_COMMS:
                skipped.append({"label": label, "pid": pid, "comm": comm, "reason": "comm_not_allowed"})
                continue
            try:
                killpg_fn(pgid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                skipped.append({"label": label, "pid": pid, "reason": "gone"})
                continue
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if _process_comm(pid, runner=runner):
                    time.sleep(0.2)
                    continue
                try:
                    killpg_fn(pgid, 0)
                    time.sleep(0.2)
                except (ProcessLookupError, PermissionError):
                    break
            try:
                killpg_fn(pgid, 0)
                killpg_fn(pgid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            stopped.append({"label": label, "pid": pid, "pgid": pgid, "comm": comm})
        pids_path.unlink(missing_ok=True)
    if purge:
        for sub in ("wrangler-state", "cdp-profile", "vite-cache", "tmp"):
            target = state_dir / sub
            if target.exists():
                shutil.rmtree(target)
    return {"stopped": stopped, "skipped": skipped, "purged": purge}


def validate_d1_readonly_sql(sql: str) -> str:
    """Allow ONLY a single SELECT, EXPLAIN, or PRAGMA table_info statement (design D13)."""
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if not cleaned or ";" in cleaned:
        raise ValueError("d1_sql_must_be_single_statement")
    if not _ALLOWED_D1_SQL_RE.match(cleaned):
        raise ValueError("d1_sql_must_start_with_SELECT_EXPLAIN_or_PRAGMA_table_info")
    return cleaned


def compute_worktree_diff_sha256(repo: Path, *, env: Mapping[str, str], runner=subprocess.run) -> tuple[str, str]:
    head = spawn_run(["git", "-C", str(repo), "rev-parse", "HEAD"], env=env, cwd=repo, runner=runner).stdout.strip()
    diff = spawn_run(["git", "-C", str(repo), "diff", "HEAD"], env=env, cwd=repo, runner=runner).stdout
    untracked = spawn_run(
        ["git", "-C", str(repo), "ls-files", "--others", "--exclude-standard"],
        env=env, cwd=repo, runner=runner,
    ).stdout
    digest = hashlib.sha256((diff + "\n---UNTRACKED---\n" + untracked).encode("utf-8")).hexdigest()
    return head, digest


def frontend_touched_in_branch(repo: Path, *, env: Mapping[str, str], runner=subprocess.run) -> list[str]:
    base_proc = spawn_run(["git", "-C", str(repo), "merge-base", "origin/main", "HEAD"], env=env, cwd=repo, runner=runner)
    base = base_proc.stdout.strip() if base_proc.returncode == 0 else "HEAD"
    committed = spawn_run(["git", "-C", str(repo), "diff", "--name-only", base, "HEAD"], env=env, cwd=repo, runner=runner).stdout.splitlines()
    wt_diff = spawn_run(["git", "-C", str(repo), "diff", "--name-only", "HEAD"], env=env, cwd=repo, runner=runner).stdout.splitlines()
    untracked = spawn_run(
        ["git", "-C", str(repo), "ls-files", "--others", "--exclude-standard"],
        env=env, cwd=repo, runner=runner,
    ).stdout.splitlines()
    all_paths = sorted(set(committed + wt_diff + untracked))
    return [p for p in all_paths if p.startswith("frontend/")]


def parse_node_test_spec(spec_text: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for key in ("tests", "pass", "fail", "skipped"):
        matches = re.findall(rf"ℹ\s+{key}\s+(\d+)", spec_text)
        counts[key] = int(matches[-1]) if matches else 0
    return counts


def evaluate_suite_result(
    *,
    spec_text: str,
    tsc_ok: bool,
    runner_rc: int,
    nav_python: Path,
) -> tuple[bool, dict[str, Any]]:
    counts = parse_node_test_spec(spec_text)
    reasons: list[str] = []
    if not nav_python.is_file():
        reasons.append("nav_python_missing")
    if not tsc_ok:
        reasons.append("tsc_failed")
    if counts["tests"] <= 0:
        reasons.append("tests_zero")
    if counts["fail"] > 0:
        reasons.append(f"fail={counts['fail']}")
    if counts["skipped"] > 0:
        reasons.append(f"skipped={counts['skipped']}")
    if runner_rc != 0:
        reasons.append(f"runner_rc={runner_rc}")
    return (len(reasons) == 0), {**counts, "tsc_ok": tsc_ok, "reasons": reasons}


def evaluate_capture_page(
    record: Mapping[str, Any],
    *,
    auth_mode: str,
) -> dict[str, Any]:
    """Evaluate D12 rules for one captured page record."""
    page = str(record.get("page") or "/")
    requests = list(record.get("requests") or [])
    api_responses = list(record.get("apiResponses") or [])
    exceptions = list(record.get("exceptions") or [])

    external_hosts = sorted({
        str(req.get("host") or "")
        for req in requests
        if str(req.get("host") or "") not in ("", "127.0.0.1", "localhost")
    })
    non_get_api = [
        req for req in requests
        if str(req.get("path") or "").startswith("/api") and str(req.get("method") or "GET").upper() != "GET"
    ]
    api_5xx: list[Mapping[str, Any]] = []
    known_limits: list[dict[str, Any]] = []
    for resp in api_responses:
        status_code = int(resp.get("status") or 0)
        if status_code < 500:
            continue
        raw_path = str(resp.get("path") or "")
        base_path = raw_path.split("?", 1)[0]
        matched = next(
            (lim for lim in KNOWN_LOCAL_LIMITS if lim[0] == page and lim[1] == base_path and lim[2] == status_code),
            None,
        )
        if matched is not None:
            known_limits.append({
                "page": matched[0],
                "path": base_path,
                "status": matched[2],
                "reason": matched[3],
                "path_line": matched[4],
            })
        else:
            api_5xx.append(resp)

    reasons: list[str] = []
    if external_hosts:
        reasons.append(f"external_hosts={','.join(external_hosts)}")
    if non_get_api:
        reasons.append(f"non_get_api={len(non_get_api)}")
    if api_5xx:
        reasons.append(f"api_5xx={len(api_5xx)}")
    if exceptions:
        reasons.append(f"exceptions={len(exceptions)}")

    has_app_shell = bool(record.get("hasAppShell"))
    is_unauth = bool(record.get("isUnauthorized"))
    if auth_mode == "no-auth-bypass":
        if page in ("/bot", "/obs"):
            if not is_unauth:
                reasons.append("expected_unauthorized_in_no_auth_bypass")
        else:
            if not has_app_shell or is_unauth:
                reasons.append("home_must_render_appshell")
    else:
        if not has_app_shell or is_unauth:
            reasons.append("expected_appshell_in_auth_bypass")

    return {
        "page": page,
        "viewport": str(record.get("viewport") or "1440x900"),
        "auth_mode": auth_mode,
        "status": "PASS" if not reasons else "FAIL",
        "reasons": reasons,
        "non_get_api": len(non_get_api),
        "external_hosts": len(external_hosts),
        "api_5xx": len(api_5xx),
        "known_limits": known_limits,
        "exceptions": len(exceptions),
        "screenshot": str(record.get("screenshot") or ""),
    }


def render_capture_markdown(results: Sequence[Mapping[str, Any]], verdict: str) -> str:
    """Render D12 markdown summary table plus explicit known_limits section."""
    lines = [
        "| 頁面 | viewport | auth 模式 | 結論 | 非 GET 數 | 外部 host 數 | 5xx 數 | exception 數 | 截圖路徑 |",
        "|---|---|---|---|---:|---:|---:|---:|---|",
    ]
    limit_counts: dict[tuple[str, str, int, str, str], int] = {}
    for r in results:
        lines.append(
            f"| {r['page']} | {r['viewport']} | {r['auth_mode']} | {r['status']} | "
            f"{r['non_get_api']} | {r['external_hosts']} | {r['api_5xx']} | {r['exceptions']} | `{r['screenshot']}` |"
        )
        for item in (r.get("known_limits") or []):
            key = (
                str(item.get("page") or ""),
                str(item.get("path") or ""),
                int(item.get("status") or 0),
                str(item.get("reason") or ""),
                str(item.get("path_line") or ""),
            )
            limit_counts[key] = limit_counts.get(key, 0) + 1
    if limit_counts:
        lines.append("\n## Known Local Limits（已知本機限制）")
        for (lim_page, lim_path, lim_status, lim_reason, lim_loc), count in limit_counts.items():
            lines.append(
                f"- `{lim_page}` `{lim_path}` HTTP {lim_status} ({count}x) — {lim_reason} (`{lim_loc}`)"
            )
    lines.append(f"\n總結論：{verdict}")
    return redact("\n".join(lines) + "\n")


def evaluate_suite_gate(
    *,
    frontend_files: Sequence[str],
    receipt: Mapping[str, Any] | None,
    head: str,
    diff_sha256: str,
) -> tuple[bool, str]:
    if not frontend_files:
        return True, "frontend_untouched"
    if not receipt:
        return False, "PARTIAL(suite-missing)"
    if not receipt.get("passed"):
        return False, "PARTIAL(suite-failed)"
    if receipt.get("head") != head or receipt.get("diff_sha256") != diff_sha256:
        return False, "PARTIAL(suite-stale)"
    return True, "suite_ok"


def _write_run_report(state_dir: Path, payload: Mapping[str, Any], markdown: str | None = None) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    cmd = str(payload.get("command") or "run")
    run_dir = state_dir / "runs" / f"{ts}_{cmd}"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "report.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if markdown is not None:
        (run_dir / "report.md").write_text(markdown, encoding="utf-8")
    return run_dir


def cmd_doctor(args: argparse.Namespace, repo: Path, state_dir: Path) -> int:
    ensure_state_layout(state_dir)
    issues: list[str] = []
    info: dict[str, Any] = {"repo": str(repo), "state_dir": str(state_dir)}

    if os.path.realpath(str(repo)) == ROOT_FORBIDDEN_CHECKOUT:
        issues.append("repo_is_root_checkout_use_clean_worktree")
    if not Path("/Volumes/FireCuda").is_dir():
        issues.append("firecuda_not_mounted")
    if not CHROME_BIN.is_file():
        issues.append("chrome_missing")

    # Tool versions
    env = child_env("doctor", state_dir=state_dir, repo=repo)
    node_v = spawn_run(["node", "--version"], env=env, cwd=state_dir / "cwd").stdout.strip()
    info["node"] = node_v
    m_node = re.match(r"v(\d+)", node_v)
    if not m_node or int(m_node.group(1)) < 22:
        issues.append(f"node_lt_22:{node_v}")

    wrangler_bin = repo / "worker" / "node_modules" / ".bin" / "wrangler"
    vite_bin = repo / "frontend" / "node_modules" / ".bin" / "vite"
    if not wrangler_bin.exists():
        issues.append("worker_wrangler_missing")
    else:
        wv = spawn_run([*wrangler_cmd(repo), "--version"], env=env, cwd=state_dir / "cwd").stdout.strip()
        info["wrangler"] = wv
        if "4.100.0" not in wv:
            issues.append(f"wrangler_version_mismatch:{wv}")
    if not vite_bin.exists():
        issues.append("frontend_vite_missing")

    # Derived wrangler config sanity
    toml_path = write_derived_wrangler_config(repo, state_dir, auth_bypass=bool(args.auth_bypass))
    derived = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    if "ai" in derived or (derived.get("vars") or {}).get("ENVIRONMENT") != "development":
        issues.append("derived_wrangler_config_invalid")

    # State dir size via du -sk
    du_out = spawn_run(["du", "-sk", str(state_dir)], env=env, cwd=state_dir / "cwd").stdout.strip()
    size_kb = int(du_out.split()[0]) if du_out and du_out.split()[0].isdigit() else 0
    info["state_dir_kb"] = size_kb
    if size_kb > 2 * 1024 * 1024:
        info["size_warning"] = f"state_dir exceeds 2GB ({size_kb} KB); consider `stop --purge`"

    # Running check if pids.json exists; otherwise check ports are free
    pids_path = state_dir / "pids.json"
    if pids_path.is_file():
        pids = json.loads(pids_path.read_text(encoding="utf-8"))
        wp = int(pids.get("worker_port", args.worker_port))
        vp = int(pids.get("vite_port", args.vite_port))
        info["worker_health_status"] = _http_status(f"http://127.0.0.1:{wp}/api/health")
        info["vite_home_status"] = _http_status(f"http://127.0.0.1:{vp}/")
        if info["worker_health_status"] != 200:
            issues.append("running_worker_health_not_200")
        if info["vite_home_status"] != 200:
            issues.append("running_vite_home_not_200")
        wlog = state_dir / "logs" / "wrangler.log"
        if wlog.is_file():
            issues.extend(check_wrangler_log_hygiene(wlog.read_text(encoding="utf-8", errors="replace")))
    else:
        for label, port in (
            ("worker", args.worker_port),
            ("vite", args.vite_port),
            ("inspector", args.inspector_port),
        ):
            if not _is_port_free(port):
                issues.append(f"port_busy:{label}:{port}")

    verdict = "PASS" if not issues else "FAIL"
    report = {"command": "doctor", "verdict": verdict, "issues": issues, "info": info}
    _write_run_report(state_dir, report)
    print(redact(json.dumps(report, ensure_ascii=False, indent=2)))
    return 0 if verdict == "PASS" else 1


def _start_servers(args: argparse.Namespace, repo: Path, state_dir: Path, *, foreground: bool) -> int:
    ensure_state_layout(state_dir)
    if os.path.realpath(str(repo)) == ROOT_FORBIDDEN_CHECKOUT:
        print("禁止在根目錄 checkout 執行 harness；請使用乾淨 worktree", file=sys.stderr)
        return 2

    auth_bypass = bool(args.auth_bypass)
    auth_mode = "auth-bypass" if auth_bypass else "no-auth-bypass"
    if auth_bypass:
        print("[警告] --auth-bypass 已啟用（LOCAL_AUTH_BYPASS=1）：所有本機 admin / service-token 關卡開放，僅靠 D3 隔離保護。", file=sys.stderr)

    used: set[int] = set()
    worker_port = allocate_port(args.worker_port, auto_port=args.auto_port, used=used)
    used.add(worker_port)
    vite_port = allocate_port(args.vite_port, auto_port=args.auto_port, used=used)
    used.add(vite_port)
    inspector_port = allocate_port(args.inspector_port, auto_port=args.auto_port, used=used)

    toml_path = write_derived_wrangler_config(repo, state_dir, auth_bypass=auth_bypass)
    env = child_env("start", state_dir=state_dir, repo=repo, worker_port=worker_port, vite_port=vite_port)

    schema_summary = apply_local_schemas_and_seed(
        repo, state_dir, toml_path, seed_stocks=bool(args.seed_stocks), env=env,
    )

    w_log = state_dir / "logs" / "wrangler.log"
    v_log = state_dir / "logs" / "vite.log"
    w_proc, w_fh = spawn_bg(
        [
            *wrangler_cmd(repo), "dev", "--local",
            "--config", str(toml_path),
            "--persist-to", str(state_dir / "wrangler-state"),
            "--ip", "127.0.0.1",
            "--port", str(worker_port),
            "--inspector-port", str(inspector_port),
        ],
        env=env, cwd=state_dir / "cwd", log_path=w_log,
    )
    vite_bin = str(repo / "frontend" / "node_modules" / ".bin" / "vite")
    v_proc, v_fh = spawn_bg(
        [vite_bin, "--config", str((repo / "frontend/tests/verify/vite.verify.config.mts").resolve())],
        env=env, cwd=repo / "frontend", log_path=v_log,
    )

    pids_data = {
        "auth_mode": auth_mode,
        "worker_port": worker_port,
        "vite_port": vite_port,
        "inspector_port": inspector_port,
        "processes": {
            "worker": {"pid": w_proc.pid, "pgid": os.getpgid(w_proc.pid)},
            "vite": {"pid": v_proc.pid, "pgid": os.getpgid(v_proc.pid)},
        },
    }
    (state_dir / "pids.json").write_text(json.dumps(pids_data, indent=2) + "\n", encoding="utf-8")

    w_ok, v_ok = _wait_ready(worker_port, vite_port)
    w_fh.close()
    v_fh.close()

    hygiene_issues = check_wrangler_log_hygiene(w_log.read_text(encoding="utf-8", errors="replace")) if w_log.is_file() else []
    if not (w_ok and v_ok) or hygiene_issues:
        stop_recorded_processes(state_dir, purge=False)
        report = {
            "command": "serve" if foreground else "start",
            "verdict": "FAIL",
            "auth_mode": auth_mode,
            "worker_ready": w_ok,
            "vite_ready": v_ok,
            "hygiene_issues": hygiene_issues,
        }
        _write_run_report(state_dir, report)
        print(redact(json.dumps(report, ensure_ascii=False, indent=2)), file=sys.stderr)
        return 1

    report = {
        "command": "serve" if foreground else "start",
        "verdict": "PASS",
        "auth_mode": auth_mode,
        "worker_url": f"http://127.0.0.1:{worker_port}",
        "vite_url": f"http://127.0.0.1:{vite_port}",
        "schema": schema_summary,
    }
    _write_run_report(state_dir, report)
    print(redact(json.dumps(report, ensure_ascii=False, indent=2)))

    if not foreground:
        return 0

    stopping = False

    def _handle_sig(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)
    try:
        while not stopping and w_proc.poll() is None and v_proc.poll() is None:
            time.sleep(0.5)
    finally:
        stop_recorded_processes(state_dir, purge=False)
    return 0


def cmd_capture(args: argparse.Namespace, repo: Path, state_dir: Path) -> int:
    ensure_state_layout(state_dir)
    pids_path = state_dir / "pids.json"
    if not pids_path.is_file():
        print("找不到 pids.json；請先執行 start", file=sys.stderr)
        return 2
    pids = json.loads(pids_path.read_text(encoding="utf-8"))
    vite_port = int(pids["vite_port"])
    worker_port = int(pids["worker_port"])
    auth_mode = str(pids.get("auth_mode") or "no-auth-bypass")
    pages = [p.strip() for p in args.pages.split(",") if p.strip()]
    viewports = list(args.viewport) if args.viewport else ["1440x900"]
    if args.mobile and "375x812" not in viewports:
        viewports.append("375x812")

    env = child_env("capture", state_dir=state_dir, repo=repo, worker_port=worker_port, vite_port=vite_port)
    capture_mjs = (Path(__file__).resolve().parent / "capture.mjs").resolve()
    node = shutil.which("node") or "node"
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    results: list[dict[str, Any]] = []
    raw_records: list[dict[str, Any]] = []
    for page in pages:
        slug = "home" if page == "/" else page.strip("/").replace("/", "_")
        for vp in viewports:
            w_s, h_s = vp.lower().split("x", 1)
            shot_png = state_dir / "shots" / f"{ts}_{auth_mode}_{slug}_{w_s}x{h_s}.png"
            meta_json = state_dir / "shots" / f"{ts}_{auth_mode}_{slug}_{w_s}x{h_s}.json"
            url = f"http://127.0.0.1:{vite_port}{page}"
            cmd = [
                node, str(capture_mjs),
                "--url", url,
                "--page", page,
                "--width", w_s,
                "--height", h_s,
                "--wait-ms", str(args.wait_ms),
                "--out-png", str(shot_png),
                "--out-json", str(meta_json),
                "--cdp-profile", str(state_dir / "cdp-profile"),
            ]
            if args.full:
                cmd.append("--full")
            proc = spawn_run(cmd, env=env, cwd=state_dir / "cwd", timeout=max(60, args.wait_ms // 1000 + 45))
            if proc.returncode != 0 or not meta_json.is_file():
                results.append({
                    "page": page, "viewport": vp, "auth_mode": auth_mode, "status": "FAIL",
                    "reasons": [f"capture_failed:{redact(proc.stderr or proc.stdout)[:200]}"],
                    "non_get_api": 0, "external_hosts": 0, "api_5xx": 0, "known_limits": [], "exceptions": 1, "screenshot": str(shot_png),
                })
                continue
            rec = json.loads(meta_json.read_text(encoding="utf-8"))
            raw_records.append(rec)
            results.append(evaluate_capture_page(rec, auth_mode=auth_mode))

    # Suite receipt gate when frontend/ is touched
    fe_files = frontend_touched_in_branch(repo, env=env)
    head, diff_sha = compute_worktree_diff_sha256(repo, env=env)
    receipt_path = state_dir / "suite-receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8")) if receipt_path.is_file() else None
    suite_ok, suite_note = evaluate_suite_gate(frontend_files=fe_files, receipt=receipt, head=head, diff_sha256=diff_sha)

    if any(r["status"] != "PASS" for r in results):
        verdict, code = "FAIL", 1
    elif not suite_ok:
        verdict, code = suite_note, 3
    else:
        verdict, code = "PASS", 0

    md = render_capture_markdown(results, verdict)
    payload = {
        "command": "capture",
        "verdict": verdict,
        "auth_mode": auth_mode,
        "frontend_touched": fe_files,
        "suite_gate": suite_note,
        "pages": results,
        "raw": raw_records,
    }
    run_dir = _write_run_report(state_dir, payload, md)
    print(md)
    print(f"report: {run_dir / 'report.json'}")
    return code


def cmd_d1(args: argparse.Namespace, repo: Path, state_dir: Path) -> int:
    ensure_state_layout(state_dir)
    if bool(args.sql) == bool(args.file):
        print("d1 需要 --sql 或 --file 二擇一", file=sys.stderr)
        return 2
    raw_sql = args.sql if args.sql else Path(args.file).read_text(encoding="utf-8")
    try:
        sql = validate_d1_readonly_sql(raw_sql)
    except ValueError as exc:
        print(f"拒絕非唯讀 SQL：{exc}", file=sys.stderr)
        return 2

    toml_path = state_dir / "wrangler.verify.toml"
    if not toml_path.is_file():
        toml_path = write_derived_wrangler_config(repo, state_dir, auth_bypass=False)
    env = child_env("d1", state_dir=state_dir, repo=repo)
    persist = str(state_dir / "wrangler-state")
    db_name = D1_DB_MAP[args.db]
    wcmd = wrangler_cmd(repo)

    explain_rows: list[Any] = []
    if not sql.upper().startswith("EXPLAIN"):
        ex = spawn_run(
            [
                *wcmd, "d1", "execute", db_name, "--local", "--persist-to", persist,
                "--config", str(toml_path), "--command", f"EXPLAIN QUERY PLAN {sql}", "--json",
            ],
            env=env, cwd=state_dir / "cwd",
        )
        if ex.returncode == 0:
            try:
                explain_rows = json.loads(ex.stdout)[0].get("results") or []
            except Exception:
                explain_rows = []

    proc = spawn_run(
        [
            *wcmd, "d1", "execute", db_name, "--local", "--persist-to", persist,
            "--config", str(toml_path), "--command", sql, "--json",
        ],
        env=env, cwd=state_dir / "cwd",
    )
    if proc.returncode != 0:
        print(redact(proc.stderr or proc.stdout), file=sys.stderr)
        return 1
    rows = json.loads(proc.stdout)[0].get("results") or []
    out = {"db": args.db, "database_name": db_name, "explain": explain_rows, "rows": rows}
    print(redact(json.dumps(out, ensure_ascii=False, indent=2)))
    return 0


def cmd_stop(args: argparse.Namespace, repo: Path, state_dir: Path) -> int:
    ensure_state_layout(state_dir)
    res = stop_recorded_processes(state_dir, purge=bool(args.purge))
    _write_run_report(state_dir, {"command": "stop", "verdict": "PASS", **res})
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


def cmd_suite(args: argparse.Namespace, repo: Path, state_dir: Path) -> int:
    ensure_state_layout(state_dir)
    nav_python = Path(args.nav_python)
    if not nav_python.is_file():
        print(f"NAV_TEST_PYTHON 不存在：{nav_python}", file=sys.stderr)
        return 1

    env = child_env("suite", state_dir=state_dir, repo=repo, nav_python=nav_python)
    worker_dir = repo / "worker"
    tsc_bin = str(worker_dir / "node_modules" / ".bin" / "tsc")
    tsc1 = spawn_run([tsc_bin, "--noEmit", "-p", "tsconfig.json"], env=env, cwd=worker_dir, timeout=180)
    tsc2 = spawn_run([tsc_bin, "--noEmit", "-p", "tsconfig.tests.json"], env=env, cwd=worker_dir, timeout=180)
    tsc_ok = tsc1.returncode == 0 and tsc2.returncode == 0

    files = sorted({
        *(str(p.relative_to(worker_dir)) for p in (worker_dir / "src" / "lib").glob("*.test.ts")),
        *(str(p.relative_to(worker_dir)) for p in (worker_dir / "src" / "monitoring").glob("*.test.ts")),
        *(str(p.relative_to(worker_dir)) for p in (worker_dir / "src" / "monitoring" / "judgment").glob("*.test.ts")),
        *(f"../tools/{p.name}" for p in (repo / "tools").glob("*.test.ts")),
    })
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir = state_dir / "runs" / ts
    run_dir.mkdir(parents=True, exist_ok=True)
    spec_out = run_dir / "worker.spec.txt"

    node = shutil.which("node") or "node"
    proc = spawn_run(
        [
            node, "--import", "tsx", "--test",
            "--test-concurrency=4",
            "--test-timeout=600000",
            "--test-reporter=spec",
            f"--test-reporter-destination={spec_out}",
            *files,
        ],
        env=env, cwd=worker_dir, timeout=1800,
    )
    spec_text = spec_out.read_text(encoding="utf-8", errors="replace") if spec_out.is_file() else ""
    passed, stats = evaluate_suite_result(spec_text=spec_text, tsc_ok=tsc_ok, runner_rc=proc.returncode, nav_python=nav_python)
    head, diff_sha = compute_worktree_diff_sha256(repo, env=env)
    receipt = {
        "head": head,
        "diff_sha256": diff_sha,
        "passed": passed,
        "nav_python": str(nav_python),
        "timestamp": ts,
        "files_count": len(files),
        **stats,
    }
    (state_dir / "suite-receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (run_dir / "report.json").write_text(json.dumps({"command": "suite", "verdict": "PASS" if passed else "FAIL", **receipt}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(redact(json.dumps(receipt, ensure_ascii=False, indent=2)))
    return 0 if passed else 1


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--state-dir", type=Path, default=None)
    common.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    common.add_argument("--worker-port", type=int, default=DEFAULT_WORKER_PORT)
    common.add_argument("--vite-port", type=int, default=DEFAULT_VITE_PORT)
    common.add_argument("--inspector-port", type=int, default=DEFAULT_INSPECTOR_PORT)
    common.add_argument("--auto-port", action="store_true")
    auth = common.add_mutually_exclusive_group()
    auth.add_argument("--auth-bypass", action="store_true", default=False)
    auth.add_argument("--no-auth-bypass", action="store_false", dest="auth_bypass")

    parser = argparse.ArgumentParser(description="StockVision Mac local UI verification harness (#642)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("doctor", parents=[common])

    p_start = sub.add_parser("start", parents=[common])
    p_start.add_argument("--seed-stocks", action="store_true")

    p_serve = sub.add_parser("serve", parents=[common])
    p_serve.add_argument("--seed-stocks", action="store_true")

    p_cap = sub.add_parser("capture", parents=[common])
    p_cap.add_argument("--pages", default="/,/bot,/obs")
    p_cap.add_argument("--viewport", action="append", default=[])
    p_cap.add_argument("--mobile", action="store_true")
    p_cap.add_argument("--wait-ms", type=int, default=6000)
    p_cap.add_argument("--full", action="store_true")

    p_d1 = sub.add_parser("d1", parents=[common])
    p_d1.add_argument("--db", choices=sorted(D1_DB_MAP), required=True)
    p_d1.add_argument("--sql")
    p_d1.add_argument("--file")

    p_stop = sub.add_parser("stop", parents=[common])
    p_stop.add_argument("--purge", action="store_true")

    p_suite = sub.add_parser("suite", parents=[common])
    p_suite.add_argument("--nav-python", type=Path, default=DEFAULT_NAV_PYTHON)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    repo = Path(os.path.realpath(str(args.repo)))
    state_dir = resolve_state_dir(args.state_dir, repo)
    if args.cmd == "doctor":
        return cmd_doctor(args, repo, state_dir)
    if args.cmd == "start":
        return _start_servers(args, repo, state_dir, foreground=False)
    if args.cmd == "serve":
        return _start_servers(args, repo, state_dir, foreground=True)
    if args.cmd == "capture":
        return cmd_capture(args, repo, state_dir)
    if args.cmd == "d1":
        return cmd_d1(args, repo, state_dir)
    if args.cmd == "stop":
        return cmd_stop(args, repo, state_dir)
    if args.cmd == "suite":
        return cmd_suite(args, repo, state_dir)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
