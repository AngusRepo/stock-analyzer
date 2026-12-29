"""Nine read-only production verification checks and D4 report formatters (#630, #206)."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Callable, Mapping, Sequence
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from scripts.verify_stockvision.hygiene import (
    ReadUnavailableError,
    collect_env_secrets,
    redact,
    redact_obj,
    run_readonly,
    secret_presence,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
ROOT_CHECKOUT_FALLBACK = Path("/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12")
D1_QUERIES_PATH = Path(__file__).resolve().parent / "references" / "d1-queries.sql"
GITHUB_REPO = "AngusRepo/stock-analyzer"
RUNTIME_GRANT_KEY = "ml:active8:paper_runtime_approval:v1"
RUNTIME_GRANT_PREFIX = f"{RUNTIME_GRANT_KEY}:"
NATIVE_BEHAVIOR_RELEASE_PATH = "ml-controller/services/native_execution_behavior_release.json"
REQUIRED_SCHEDULER_FIELDS = ("orphans", "missing", "retired_still_live", "parity_drift")
VERIFY_USER_AGENT = "stockvision-verify-readback"
TW_TZ = ZoneInfo("Asia/Taipei")
TW_WEEKDAYS = ("一", "二", "三", "四", "五", "六", "日")
SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
SCAN_RE = re.compile(r"\bSCAN\b", re.I)
_D1_READONLY_START_RE = re.compile(r"^\s*(?:SELECT|WITH)\b", re.I)
_D1_WRITE_KEYWORD_RE = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|ATTACH|DETACH|PRAGMA|VACUUM|REINDEX)\b",
    re.I,
)
_FAILED_CONCLUSIONS = frozenset({"failure", "cancelled", "timed_out", "action_required"})
_IN_PROGRESS_STATUSES = frozenset({"in_progress", "queued", "waiting", "pending", "requested"})
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ENSEMBLE_PIPELINE_QUERY_NAME = "ops_pipeline_execution_status"
ENSEMBLE_PREDICTIONS_QUERY_NAME = "learning_predictions_model_counts"
ENSEMBLE_ERROR_CODES = (
    "formal_layer3_active8_ensemble_unavailable",
    "formal_layer3_active8_ensemble_failed",
    "formal_layer3_active8_ensemble_incomplete",
)
WAITING_STATUS = "等待中"
# acceptPipelineL3Seal (worker/src/lib/pipelineL3SealAcceptance.ts) is the only writer of this reason. A
# `waiting` row without it is a dispatched evening run whose completion callback never arrived.
PREMARKET_WAIT_REASON = "awaiting_premarket"
OFFICIAL_HOLIDAY_SCHEDULE_SOURCES = frozenset({
    "twse.openapi.holidaySchedule",
    "twse.rwd.holidaySchedule",
})
PREMARKET_EXPECTED_COMPLETION_HM = (8, 45)
_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_WRANGLER_AUTH_ERROR_PATTERNS = (
    "cloudflare_api_token",
    "in a non-interactive environment",
    "wrangler login",
    "not logged in",
    "must be logged in",
    "unauthenticated",
    "not authenticated",
    "unable to authenticate",
    "re-authenticate",
    "authentication error",
    "code: 10000",
    "auth token has expired",
    "invalid token",
    "invalid_token",
    "invalid api token",
    "missing credentials",
    "no credentials",
    "credential",
    "unauthorized",
    "status: 401",
    "status 401",
    "http 401",
)


def _is_wrangler_auth_error(out: str, err: str) -> bool:
    """Return True when wrangler failed because Cloudflare credentials are missing or unauthenticated."""
    combined = _ANSI_ESCAPE_RE.sub("", f"{err} {out}").lower()
    return any(pat in combined for pat in _WRANGLER_AUTH_ERROR_PATTERNS)


def _is_calendar_auth_unavailable(note: str) -> bool:
    """Return True when calendar lookup could not run due to missing Cloudflare credentials or wrangler CLI."""
    return note.startswith((
        "twse_schedule_auth_unavailable:",
        "twse_schedule_cli_unavailable:",
        "holiday_kv_auth_unavailable:",
        "holiday_kv_cli_unavailable:",
    ))


class ModalUnavailableError(ReadUnavailableError):
    """Raised when the modal Python package or runtime cannot be imported/invoked."""

DEFAULT_ENDPOINTS = {
    "worker_health": "https://stockvision-worker.angus-solo-dev.workers.dev/api/health",
    "pages_provenance": "https://stockvision-frontend.pages.dev/production-provenance.json",
    "controller_base": "https://ml-controller-530028717113.asia-east1.run.app",
    "monitoring_base": "https://stockvision-monitoring.angus-solo-dev.workers.dev",
}

ALL_CHECKS = (
    "source_sha",
    "controller",
    "jobs",
    "modal",
    "d1",
    "kv",
    "scheduler",
    "cd",
    "ensemble_coverage",
)


@dataclass(frozen=True)
class D1Query:
    name: str
    db: str
    sql: str
    expected_explain: str = ""
    check: str = "d1"


@dataclass(frozen=True)
class CheckResult:
    index: int
    key: str
    label: str
    status: str  # PASS | FAIL | FAIL(scan) | unavailable | skipped | 等待中
    observed: str
    expected: str
    evidence: str  # 已證實 | 推論 | —
    meta: dict[str, Any] | None = None


def _ensure_tools_on_path(repo_root: Path) -> None:
    for candidate in (str(repo_root), str(repo_root / "tools"), str(repo_root / "ml-controller")):
        if candidate not in sys.path:
            sys.path.insert(0, candidate)


def default_http_get(
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    timeout: int = 20,
) -> tuple[int, dict[str, Any]]:
    req = Request(
        url,
        headers={
            "Accept": "application/json",
            "Cache-Control": "no-cache",
            "User-Agent": VERIFY_USER_AGENT,
            **(dict(headers) if headers else {}),
        },
        method="GET",
    )
    with urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        body = json.loads(resp.read().decode("utf-8"))
        return int(status), body


def _http_get_controller_health(
    endpoints: Mapping[str, str],
    *,
    http_get,
) -> dict[str, Any]:
    """Fetch Cloud Run /health with 40s timeout & 1 cold-start retry when using default_http_get (S-3)."""
    url = endpoints["controller_base"].rstrip("/") + "/health"
    if http_get is default_http_get:
        for attempt in range(2):
            try:
                _, body = http_get(url, timeout=40)
                return body
            except TimeoutError:
                if attempt == 1:
                    raise
    _, body = http_get(url)
    return body


def _monitoring_headers(env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Keep tokens strictly in memory for HTTP headers; never pass through argv."""
    source = os.environ if env is None else env
    headers: dict[str, str] = {}
    token = source.get("MONITORING_READ_TOKEN", "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    jwt = source.get("CF_ACCESS_JWT_ASSERTION", "").strip()
    if jwt:
        headers["Cf-Access-Jwt-Assertion"] = jwt
    cid = source.get("CF_ACCESS_CLIENT_ID", "").strip()
    csec = source.get("CF_ACCESS_CLIENT_SECRET", "").strip()
    if cid and csec:
        headers["CF-Access-Client-Id"] = cid
        headers["CF-Access-Client-Secret"] = csec
    return headers


def resolve_wrangler_cmd(repo_root: Path) -> list[str]:
    node = shutil.which("node") or "node"
    candidates = [repo_root]
    if ROOT_CHECKOUT_FALLBACK != repo_root:
        candidates.append(ROOT_CHECKOUT_FALLBACK)
    for base in candidates:
        wrangler_js = base / "worker" / "node_modules" / "wrangler" / "bin" / "wrangler.js"
        if wrangler_js.is_file():
            return [node, str(wrangler_js)]
        wrangler_bin = base / "worker" / "node_modules" / ".bin" / "wrangler"
        if wrangler_bin.exists():
            return [str(wrangler_bin)]
    return ["wrangler"]


def resolve_origin_main_sha(
    repo_root: Path,
    *,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> str:
    rc, out, err = run_readonly(
        ["git", "-C", str(repo_root), "ls-remote", "origin", "refs/heads/main"],
        tool_kind="git",
        timeout=30,
        env=env,
        runner=runner,
    )
    if rc != 0:
        raise RuntimeError(f"git ls-remote failed ({rc}): {err or out}")
    first = (out.strip().splitlines() or [""])[0].split()
    sha = first[0].strip().lower() if first else ""
    if not SHA40_RE.fullmatch(sha):
        raise RuntimeError(f"invalid origin/main sha from ls-remote: {sha!r}")
    return sha


def read_manifest_sha256_at_commit(
    repo_root: Path,
    commit_sha: str,
    *,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> str:
    """Read infra/gcp-scheduler-jobs.json via `git show <sha>:<path>` (unredacted for exact SHA-256; never printed)."""
    rc, out, err = run_readonly(
        ["git", "-C", str(repo_root), "show", f"{commit_sha}:infra/gcp-scheduler-jobs.json"],
        tool_kind="git",
        timeout=30,
        env=env,
        redact_stdout=False,
        runner=runner,
    )
    if rc != 0:
        raise ReadUnavailableError(f"git show scheduler manifest failed ({rc}): {err}")
    return hashlib.sha256(out.encode("utf-8")).hexdigest()


def read_live_runtime_admission(
    repo_root: Path,
    commit_sha: str,
    *,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Read (grant_key, release_id) from <sha>:native_execution_behavior_release.json (shared N7 + N8 helper)."""
    sha = commit_sha.strip().lower()
    if not SHA40_RE.fullmatch(sha):
        raise ReadUnavailableError(f"invalid live controller sha for runtime_admission: {sha!r}")
    cache = cached if cached is not None else {}
    store: dict[str, tuple[str, str]] = cache.setdefault("runtime_admissions", {})
    if sha in store:
        return store[sha]
    rc, out, err = run_readonly(
        ["git", "-C", str(repo_root), "show", f"{sha}:{NATIVE_BEHAVIOR_RELEASE_PATH}"],
        tool_kind="git",
        timeout=30,
        env=env,
        redact_stdout=False,
        runner=runner,
    )
    if rc != 0:
        raise ReadUnavailableError(f"git show {NATIVE_BEHAVIOR_RELEASE_PATH} failed ({rc}): {err}")
    try:
        doc = json.loads(out)
    except Exception as exc:
        raise ReadUnavailableError(f"invalid native_execution_behavior_release.json: {exc}") from exc
    grant_key = str((doc or {}).get("runtime_admission") or "").strip()
    if not grant_key.startswith(RUNTIME_GRANT_PREFIX) or len(grant_key) <= len(RUNTIME_GRANT_PREFIX):
        raise ReadUnavailableError("runtime_admission missing or invalid prefix")
    release_id = grant_key[len(RUNTIME_GRANT_PREFIX):]
    store[sha] = (grant_key, release_id)
    return grant_key, release_id


def _assert_readonly_d1_sql(sql: str, name: str) -> None:
    """Enforce single-statement SELECT/WITH read-only SQL at the code layer (S1)."""
    cleaned = sql.strip()
    if not cleaned or ";" in cleaned:
        raise ValueError(f"non-readonly or multi-statement D1 query rejected ({name})")
    if not _D1_READONLY_START_RE.match(cleaned) or _D1_WRITE_KEYWORD_RE.search(cleaned):
        raise ValueError(f"non-readonly D1 query rejected ({name})")


def load_d1_queries(path: Path = D1_QUERIES_PATH) -> list[D1Query]:
    text = path.read_text(encoding="utf-8")
    queries: list[D1Query] = []
    meta: dict[str, str] = {}
    sql_lines: list[str] = []

    def flush() -> None:
        sql = " ".join(line.strip() for line in sql_lines if line.strip()).rstrip(";").strip()
        if sql and meta.get("name") and meta.get("db"):
            _assert_readonly_d1_sql(sql, meta["name"])
            queries.append(D1Query(
                name=meta["name"],
                db=meta["db"],
                sql=sql,
                expected_explain=meta.get("expected_explain", ""),
                check=meta.get("check", "d1"),
            ))
        meta.clear()
        sql_lines.clear()

    for raw in text.splitlines():
        stripped = raw.strip()
        if not stripped:
            if sql_lines:
                flush()
            continue
        if stripped.startswith("--"):
            match = re.match(r"^--\s*(name|db|check|expected_explain)\s*:\s*(.+)$", stripped)
            if match:
                if match.group(1) == "name" and sql_lines:
                    flush()
                meta[match.group(1)] = match.group(2).strip()
            continue
        sql_lines.append(stripped)
        if stripped.endswith(";"):
            flush()
    if sql_lines:
        flush()
    return queries


def _short(sha: str | None) -> str:
    s = str(sha or "").strip()
    return s[:8] if len(s) >= 8 else (s or "<missing>")


def _extract_cloud_run_image(service: Mapping[str, Any]) -> str:
    containers = (
        (service.get("spec") or {})
        .get("template", {})
        .get("spec", {})
        .get("containers", [])
    )
    return str(containers[0].get("image", "")) if containers else ""


def _read_cloud_run_service(
    *,
    service_name: str = "ml-controller",
    region: str = "asia-east1",
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    gcloud = shutil.which("gcloud") or "gcloud"
    rc, out, err = run_readonly(
        [gcloud, "run", "services", "describe", service_name, f"--region={region}", "--format=json"],
        tool_kind="gcloud",
        timeout=60,
        env=env,
        runner=runner,
    )
    if rc != 0:
        raise ReadUnavailableError(f"gcloud run services describe failed ({rc}): {err or out}")
    return json.loads(out)


def _read_modal_provenance(
    *,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if modal_fn is not None:
        return modal_fn()
    try:
        import modal  # type: ignore
    except (ImportError, ModuleNotFoundError) as exc:
        raise ModalUnavailableError(f"modal module unavailable ({exc})") from exc
    try:
        return modal.Function.from_name("stockvision-ml", "deployment_provenance").remote()
    except Exception as exc:
        raise ReadUnavailableError(f"modal provenance read failed: {exc}") from exc


def _evaluate_unit_sha_parity(
    unit: str,
    live_sha: str,
    expected_sha: str,
    *,
    repo_root: Path,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """Per-unit selective-deployment parity check (F9 SA 12/12 correction).

    PASS iff live == expected OR (live is ancestor of expected AND 0 input changes in live..expected).
    """
    live = live_sha.strip().lower()
    exp = expected_sha.strip().lower()
    if not SHA40_RE.fullmatch(live):
        return False, "invalid_sha"
    if live == exp:
        return True, "exact"

    cache = cached if cached is not None else {}
    pair = (live, exp)

    ancestry_cache: dict[tuple[str, str], bool] = cache.setdefault("ancestry", {})
    if pair not in ancestry_cache:
        rc_anc, _, _ = run_readonly(
            ["git", "-C", str(repo_root), "merge-base", "--is-ancestor", live, exp],
            tool_kind="git",
            timeout=30,
            env=env,
            runner=runner,
        )
        ancestry_cache[pair] = rc_anc == 0
    if not ancestry_cache[pair]:
        return False, f"not_ancestor({live[:8]}!<{exp[:8]})"

    diff_cache: dict[tuple[str, str], list[str] | None] = cache.setdefault("diff_paths", {})
    if pair not in diff_cache:
        rc_diff, out_diff, _ = run_readonly(
            ["git", "-C", str(repo_root), "diff", "--name-only", f"{live}..{exp}"],
            tool_kind="git",
            timeout=30,
            env=env,
            redact_stdout=False,
            runner=runner,
        )
        diff_cache[pair] = [line.strip() for line in out_diff.splitlines() if line.strip()] if rc_diff == 0 else None
    changed_paths = diff_cache[pair]
    if changed_paths is None:
        return False, f"diff_unavailable({live[:8]}..{exp[:8]})"

    _ensure_tools_on_path(repo_root)
    if unit in ("worker", "pages", "monitoring"):
        import tools.deploy_units as du

        touched = du.touched_units(changed_paths, repo_root)
        unit_changed = bool(touched.get(unit, True))
    else:
        from tools.release import release

        if "ctl_inputs_ctx" not in cache:
            dockerfile = (repo_root / "Dockerfile").read_text(encoding="utf-8")
            modal_in = release.modal_inputs(repo_root)
            mon_iso = release.monitoring_isolated(repo_root)
            cache["ctl_inputs_ctx"] = (dockerfile, modal_in, mon_iso)
        dockerfile, modal_in, mon_iso = cache["ctl_inputs_ctx"]
        unit_changed = bool(release.controller_inputs_changed(changed_paths, dockerfile, modal_in, mon_iso))

    if not unit_changed:
        return True, "no_input_change"
    return False, f"input_changed({live[:8]}..{exp[:8]})"


def check_source_sha(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=default_http_get,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #1: per-unit source SHA parity (F9 selective deployment) + format validation via verify_production_provenance."""
    _ensure_tools_on_path(repo_root)
    from tools.verify_production_provenance import verify_production_provenance

    cache = cached if cached is not None else {}
    observed_shas: dict[str, str] = {}
    unit_reasons: dict[str, str] = {}
    errors: list[str] = []
    unavailable_notes: list[str] = []
    unavailable_units: set[str] = set()

    try:
        manifest_sha = cache.get("manifest_sha") or read_manifest_sha256_at_commit(repo_root, expected_sha, runner=runner, env=env)
        cache["manifest_sha"] = manifest_sha
    except Exception as exc:
        manifest_sha = ""
        unavailable_units.add("scheduler")
        unavailable_notes.append(f"manifest:{redact(str(exc), env=env)}")

    try:
        _, worker_health = http_get(endpoints["worker_health"])
        cache["worker_health"] = worker_health
        w_prov = worker_health.get("provenance") or {}
        observed_shas["worker"] = str(w_prov.get("sourceSha") or "").strip().lower()
        worker_version_id = str(w_prov.get("versionId") or "").strip()
    except Exception as exc:
        observed_shas["worker"] = ""
        worker_version_id = ""
        unavailable_units.add("worker")
        unavailable_notes.append(f"worker:{redact(str(exc), env=env)}")

    try:
        _, pages_prov = http_get(endpoints["pages_provenance"])
        cache["pages_prov"] = pages_prov
        observed_shas["pages"] = str(pages_prov.get("sourceSha") or "").strip().lower()
        pages_manifest_sha = str(pages_prov.get("schedulerManifestSha256") or "").strip().lower()
    except Exception as exc:
        observed_shas["pages"] = ""
        pages_manifest_sha = ""
        unavailable_units.add("pages")
        unavailable_notes.append(f"pages:{redact(str(exc), env=env)}")

    try:
        ctrl_service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = ctrl_service
        ctrl_image = _extract_cloud_run_image(ctrl_service)
    except Exception as exc:
        ctrl_image = ""
        unavailable_units.add("cloud_run_image")
        unavailable_notes.append(f"cloud_run_describe:{redact(str(exc), env=env)}")

    try:
        ctrl_health = _http_get_controller_health(endpoints, http_get=http_get)
        cache["controller_health"] = ctrl_health
        c_prov = ctrl_health.get("provenance") or {}
        observed_shas["cloud_run"] = str(c_prov.get("sourceSha") or "").strip().lower()
        ctrl_manifest_sha = str(c_prov.get("schedulerManifestSha256") or "").strip().lower()
    except Exception as exc:
        observed_shas["cloud_run"] = ""
        ctrl_manifest_sha = ""
        unavailable_units.add("cloud_run")
        unavailable_notes.append(f"cloud_run_health:{redact(str(exc), env=env)}")

    try:
        modal_prov = cache.get("modal_prov") or _read_modal_provenance(modal_fn=modal_fn)
        cache["modal_prov"] = modal_prov
        observed_shas["modal"] = str(modal_prov.get("source_sha") or "").strip().lower()
    except Exception as exc:
        observed_shas["modal"] = ""
        unavailable_units.add("modal")
        unavailable_notes.append(f"modal:{redact(str(exc), env=env)}")

    mon_headers = _monitoring_headers(env)
    mon_sha = ""
    if not mon_headers.get("Authorization"):
        # N6: do not silently omit monitoring when token is unset; mark unavailable explicitly.
        observed_shas["monitoring"] = ""
        unavailable_units.add("monitoring")
        unit_reasons["monitoring"] = "unavailable:no token"
        unavailable_notes.append("monitoring:no token")
    else:
        try:
            _, cicd_body = http_get(endpoints["monitoring_base"].rstrip("/") + "/v1/cicd/status", headers=mon_headers)
            cache["cicd_status"] = cicd_body
            for row in cicd_body.get("units") or []:
                if row.get("unit") == "monitoring":
                    mon_sha = str(row.get("live_sha") or "").strip().lower()
                    break
            observed_shas["monitoring"] = mon_sha
        except Exception as exc:
            observed_shas["monitoring"] = ""
            unavailable_units.add("monitoring")
            unavailable_notes.append(f"monitoring:{redact(str(exc), env=env)}")

    snapshot = {
        "cloud_run": {
            "source_sha": observed_shas.get("cloud_run", ""),
            "image_digest": ctrl_image,
            "scheduler_manifest_sha256": ctrl_manifest_sha,
        },
        "modal": {"source_sha": observed_shas.get("modal", "")},
        "worker": {"source_sha": observed_shas.get("worker", ""), "version_id": worker_version_id},
        "pages": {"source_sha": observed_shas.get("pages", ""), "scheduler_manifest_sha256": pages_manifest_sha},
        "scheduler": {"manifest_sha256": manifest_sha},
    }
    # F9: use verify_production_provenance for format validation & manifest parity only (not source SHA split).
    for err in verify_production_provenance(snapshot):
        if err.startswith("source SHA split:"):
            continue
        if any(
            err.startswith(f"{u}.")
            for u in unavailable_units
            if u in ("worker", "pages", "cloud_run", "modal", "scheduler")
        ):
            continue
        if "cloud_run.image_digest" in err and "cloud_run_image" in unavailable_units:
            continue
        if err.startswith("scheduler manifest split:") and (
            "scheduler" in unavailable_units
            or ("cloud_run" in unavailable_units and "cloud_run=" in err)
            or ("pages" in unavailable_units and "pages=" in err)
        ):
            continue
        errors.append(err)

    exp = expected_sha.strip().lower()
    for comp, sha in observed_shas.items():
        if comp in unavailable_units:
            unit_reasons.setdefault(comp, "unavailable")
            continue
        if not sha:
            unit_reasons[comp] = "missing"
            continue
        try:
            ok, reason = _evaluate_unit_sha_parity(
                comp, sha, exp, repo_root=repo_root, runner=runner, env=env, cached=cache,
            )
        except ReadUnavailableError as exc:
            unavailable_units.add(comp)
            unit_reasons[comp] = "unavailable"
            unavailable_notes.append(f"{comp}:{redact(str(exc), env=env)}")
            continue
        unit_reasons[comp] = reason
        if not ok:
            errors.append(f"{comp}={_short(sha)}:{reason}")

    cache["unit_live_shas"] = {k: v for k, v in observed_shas.items() if SHA40_RE.fullmatch(v)}
    cache["unit_reasons"] = dict(unit_reasons)

    summary_parts = []
    for k, v in observed_shas.items():
        reason = unit_reasons.get(k)
        if v:
            summary_parts.append(f"{k}={_short(v)}({reason})" if reason else f"{k}={_short(v)}")
        else:
            summary_parts.append(f"{k}=<{reason or 'missing'}>")
    summary = " ".join(summary_parts)

    if errors:
        detail = "; ".join(errors[:4])
        return CheckResult(
            index=1,
            key="source_sha",
            label="source SHA",
            status="FAIL",
            observed=redact(f"{summary} ({detail})", env=env),
            expected=f"{_short(exp)} or ancestor(0 input Δ)",
            evidence="已證實",
            meta={"snapshot": snapshot, "errors": errors, "unit_reasons": unit_reasons},
        )
    if unavailable_notes:
        detail = "; ".join(unavailable_notes[:4])
        return CheckResult(
            index=1,
            key="source_sha",
            label="source SHA",
            status="unavailable",
            observed=redact(f"{summary} ({detail})", env=env),
            expected=f"{_short(exp)} or ancestor(0 input Δ)",
            evidence="—",
            meta={"snapshot": snapshot, "unavailable": unavailable_notes, "unit_reasons": unit_reasons},
        )
    return CheckResult(
        index=1,
        key="source_sha",
        label="source SHA",
        status="PASS",
        observed=redact(summary, env=env),
        expected=f"{_short(exp)} or ancestor(0 input Δ)",
        evidence="已證實",
        meta={"snapshot": snapshot, "unit_reasons": unit_reasons},
    )


def check_controller(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=default_http_get,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #2: Cloud Run live revision, 100% traffic, and /health status=ok (reusing verify_cloud_run_release)."""
    _ensure_tools_on_path(repo_root)
    from tools.verify_cloud_run_release import verify_health, verify_traffic

    cache = cached if cached is not None else {}
    exp = expected_sha.strip().lower()
    try:
        service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = service
        health = cache.get("controller_health")
        if health is None:
            try:
                health = _http_get_controller_health(endpoints, http_get=http_get)
            except Exception as exc:
                raise ReadUnavailableError(f"controller /health unreachable: {exc}") from exc
            cache["controller_health"] = health
    except ReadUnavailableError as exc:
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected=f"100% ready + ok ({_short(exp)})",
            evidence="—",
        )

    try:
        status_block = service.get("status") or {}
        latest_rev = str(status_block.get("latestReadyRevisionName") or "").strip()
        image = _extract_cloud_run_image(service)
        verify_traffic(service, latest_rev)

        live_sha = str((health.get("provenance") or {}).get("sourceSha") or "").strip().lower()
        ok_parity, reason = _evaluate_unit_sha_parity(
            "cloud_run", live_sha, exp, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if not ok_parity:
            raise ValueError(f"cloud_run sha mismatch: {_short(live_sha)} ({reason})")
        verify_health(health, {"sourceSha": live_sha})
        digest_tail = image.split("@")[-1][:19] if "@sha256:" in image else "<no-digest>"
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="PASS",
            observed=redact(f"rev={latest_rev} traffic=100% health=ok sha={_short(live_sha)}({reason}) image={digest_tail}", env=env),
            expected=f"100% ready + ok ({_short(exp)})",
            evidence="已證實",
        )
    except ReadUnavailableError as exc:
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected=f"100% ready + ok ({_short(exp)})",
            evidence="—",
        )
    except Exception as exc:
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="FAIL",
            observed=redact(f"error={exc}", env=env),
            expected=f"100% ready + ok ({_short(exp)})",
            evidence="已證實",
        )


def check_application_jobs(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #3: application job ownership, image parity, and REVIEWED_JOB_RUNTIME via application_job_inventory."""
    _ensure_tools_on_path(repo_root)
    from tools.application_job_inventory import read_live_inventory, verify_inventory

    cache = cached if cached is not None else {}
    gcloud = shutil.which("gcloud") or "gcloud"
    exp = expected_sha.strip().lower()

    def gc(*argv: str) -> bytes:
        rc, out, err = run_readonly([gcloud, *argv], tool_kind="gcloud", timeout=60, env=env, runner=runner)
        if rc != 0:
            raise ReadUnavailableError(f"gcloud {' '.join(argv[:3])} failed ({rc}): {err or out}")
        return out.encode("utf-8")

    try:
        service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = service
        expected_image = _extract_cloud_run_image(service)
        controller_env, live_jobs = read_live_inventory(gc, region="asia-east1", service="ml-controller")
    except ReadUnavailableError as exc:
        return CheckResult(
            index=3,
            key="jobs",
            label="application jobs",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected="inventory ok",
            evidence="—",
        )

    try:
        live_sha = str(
            (cache.get("unit_live_shas") or {}).get("cloud_run")
            or controller_env.get("STOCKVISION_SOURCE_SHA")
            or exp
        ).strip().lower()
        ok_parity, reason = _evaluate_unit_sha_parity(
            "cloud_run", live_sha, exp, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if not ok_parity:
            raise ValueError(f"jobs sha mismatch: {_short(live_sha)} ({reason})")
        verified = verify_inventory(
            controller_env=controller_env,
            live_jobs=live_jobs,
            expected_image=expected_image,
            expected_sha=live_sha,
        )
        return CheckResult(
            index=3,
            key="jobs",
            label="application jobs",
            status="PASS",
            observed=f"verified={len(verified)} jobs sha={_short(live_sha)}({reason})",
            expected="inventory ok",
            evidence="已證實",
        )
    except ReadUnavailableError as exc:
        return CheckResult(
            index=3,
            key="jobs",
            label="application jobs",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected="inventory ok",
            evidence="—",
        )
    except Exception as exc:
        return CheckResult(
            index=3,
            key="jobs",
            label="application jobs",
            status="FAIL",
            observed=redact(f"error={exc}", env=env),
            expected="inventory ok",
            evidence="已證實",
        )


def check_modal(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #4: Modal deployment_provenance() source SHA parity (no model invoked; unavailable if modal missing)."""
    _ensure_tools_on_path(repo_root)
    from tools.verify_cloud_run_release import verify_modal_runtime

    cache = cached if cached is not None else {}
    exp = expected_sha.strip().lower()
    try:
        payload = cache.get("modal_prov") or _read_modal_provenance(modal_fn=modal_fn)
        cache["modal_prov"] = payload
    except ReadUnavailableError as exc:
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected=_short(exp),
            evidence="—",
        )

    try:
        live_sha = str(payload.get("source_sha") or "").strip().lower()
        ok_parity, reason = _evaluate_unit_sha_parity(
            "modal", live_sha, exp, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if not ok_parity:
            raise ValueError(f"modal sha mismatch: {_short(live_sha)} ({reason})")
        verify_modal_runtime(payload, live_sha)
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="PASS",
            observed=f"sha={_short(live_sha)}({reason}) (no model invoked)",
            expected=_short(exp),
            evidence="已證實",
        )
    except ReadUnavailableError as exc:
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected=_short(exp),
            evidence="—",
        )
    except Exception as exc:
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="FAIL",
            observed=redact(f"error={exc}", env=env),
            expected=_short(exp),
            evidence="已證實",
        )


def _is_evening_chain_window(now_tw: datetime, is_trading_day: bool) -> bool:
    if not is_trading_day:
        return False
    return (now_tw.hour, now_tw.minute) >= (21, 45)


def _explain_has_scan(rows: Sequence[Mapping[str, Any]]) -> bool:
    for row in rows:
        detail = str(row.get("detail") or row.get("DETAIL") or "")
        if SCAN_RE.search(detail):
            return True
    return False


def _read_holiday_kv_with_reason(
    day: date,
    *,
    repo_root: Path,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Return (state, reason) for holiday:<YYYY-MM-DD> KV key (cached per date, N2).

    state: 'set' | 'none' | 'unavailable'
    reason: 'ok' | 'auth_unavailable' | 'cli_unavailable' | 'timeout' | 'kv_error'
    """
    iso = day.isoformat()
    cache = cached if cached is not None else {}
    holidays: dict[str, str] = cache.setdefault("holidays", {})
    reasons: dict[str, str] = cache.setdefault("holiday_reasons", {})
    if iso in holidays:
        cached_state = holidays[iso]
        return cached_state, reasons.get(iso, "ok" if cached_state != "unavailable" else "kv_error")
    wrangler_cmd = resolve_wrangler_cmd(repo_root)
    try:
        rc, out, err = run_readonly(
            [*wrangler_cmd, "kv", "key", "get", "--binding=KV", "--remote", f"holiday:{iso}"],
            tool_kind="wrangler",
            cwd=repo_root / "worker",
            timeout=30,
            env=env,
            runner=runner,
        )
    except ReadUnavailableError as exc:
        reason = "cli_unavailable" if isinstance(exc.__cause__, FileNotFoundError) else "timeout"
        holidays[iso] = "unavailable"
        reasons[iso] = reason
        return "unavailable", reason
    if rc == 0:
        state = "set" if out.strip() else "none"
        reason = "ok"
    else:
        combined = f"{err} {out}".lower()
        if "404" in combined or "not found" in combined or "could not find" in combined:
            state = "none"
            reason = "ok"
        elif _is_wrangler_auth_error(out, err):
            state = "unavailable"
            reason = "auth_unavailable"
        else:
            state = "unavailable"
            reason = "kv_error"
    holidays[iso] = state
    reasons[iso] = reason
    return state, reason


def _read_holiday_kv(
    day: date,
    *,
    repo_root: Path,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> str:
    """Return 'set' | 'none' | 'unavailable' for holiday:<YYYY-MM-DD> KV key (cached per date, N2)."""
    state, _ = _read_holiday_kv_with_reason(
        day, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    return state


def resolve_is_trading_day(
    day: date,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """Trading day = Mon-Fri AND holiday:<date> absent; holiday KV read failure conservatively assumes trading day (F5)."""
    if day.weekday() >= 5:
        return False, "weekend"
    state = _read_holiday_kv(day, repo_root=repo_root, runner=runner, env=env, cached=cached)
    if state == "set":
        return False, "holiday"
    if state == "none":
        return True, "trading_day"
    return True, "holiday_read_failed_assumed_trading_day"


def _run_d1_wrangler_json(
    repo_root: Path,
    db: str,
    sql: str,
    *,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    cmd = [*resolve_wrangler_cmd(repo_root), "d1", "execute", db, "--remote", "--json", "--command", sql]
    rc, out, err = run_readonly(
        cmd,
        tool_kind="wrangler",
        cwd=repo_root / "worker",
        timeout=60,
        env=env,
        runner=runner,
    )
    if rc != 0:
        raise ReadUnavailableError(f"wrangler d1 {db} failed ({rc}): {err or out}")
    parsed = json.loads(out)
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return list(parsed[0].get("results") or [])
    return []


def check_d1(
    *,
    repo_root: Path = REPO_ROOT,
    queries_path: Path = D1_QUERIES_PATH,
    now_tw: datetime | None = None,
    is_trading_day: bool | None = None,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #5: Pre-approved read-only D1 queries with mandatory EXPLAIN QUERY PLAN (no SCAN) & evening-chain skip."""
    current_tw = now_tw or datetime.now(TW_TZ)
    td_note = ""
    if (current_tw.hour, current_tw.minute) >= (21, 45):
        if is_trading_day is None:
            effective_trading, td_note = resolve_is_trading_day(
                current_tw.date(), repo_root=repo_root, runner=runner, env=env, cached=cached,
            )
        else:
            effective_trading = is_trading_day
        if _is_evening_chain_window(current_tw, effective_trading):
            suffix = f" ({td_note})" if td_note == "holiday_read_failed_assumed_trading_day" else ""
            return CheckResult(
                index=5,
                key="d1",
                label="D1 readback",
                status="skipped",
                observed=f"skipped(window) at {current_tw.strftime('%H:%M')} TW{suffix}",
                expected="SEARCH-only queries",
                evidence="已證實",
            )
    queries = [q for q in load_d1_queries(queries_path) if q.check == "d1"]
    scan_hits: list[str] = []
    ok_summaries: list[str] = []
    unavailable_errors: list[str] = []
    errors: list[str] = []

    for q in queries:
        try:
            plan_rows = _run_d1_wrangler_json(repo_root, q.db, f"EXPLAIN QUERY PLAN {q.sql}", runner=runner, env=env)
            if not plan_rows or _explain_has_scan(plan_rows):
                scan_hits.append(q.name)
                continue
            rows = _run_d1_wrangler_json(repo_root, q.db, q.sql, runner=runner, env=env)
            ok_summaries.append(f"{q.name}={len(rows)}r")
        except ReadUnavailableError as exc:
            unavailable_errors.append(f"{q.name}:{redact(str(exc), env=env)}")
        except Exception as exc:
            errors.append(f"{q.name}:{redact(str(exc), env=env)}")

    if scan_hits:
        return CheckResult(
            index=5,
            key="d1",
            label="D1 readback",
            status="FAIL(scan)",
            observed=f"SCAN detected (not executed): {','.join(scan_hits)}",
            expected="SEARCH-only queries",
            evidence="已證實",
            meta={"scan_hits": scan_hits, "ok": ok_summaries},
        )
    if errors:
        return CheckResult(
            index=5,
            key="d1",
            label="D1 readback",
            status="FAIL",
            observed=redact("; ".join(errors), env=env),
            expected="SEARCH-only queries",
            evidence="已證實",
        )
    if unavailable_errors:
        return CheckResult(
            index=5,
            key="d1",
            label="D1 readback",
            status="unavailable",
            observed=redact("; ".join(unavailable_errors), env=env),
            expected="SEARCH-only queries",
            evidence="—",
        )
    return CheckResult(
        index=5,
        key="d1",
        label="D1 readback",
        status="PASS",
        observed=" ".join(ok_summaries),
        expected="SEARCH-only queries",
        evidence="已證實",
    )


def _next_weekday(d: date) -> date:
    nxt = d + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt


def _next_trading_day(
    d: date,
    *,
    is_holiday_fn: Callable[[date], bool],
    max_lookahead: int = 14,
) -> date:
    """Next trading day skipping weekends AND holiday:<date> KV entries (S4)."""
    nxt = d + timedelta(days=1)
    for _ in range(max_lookahead):
        if nxt.weekday() < 5 and not is_holiday_fn(nxt):
            return nxt
        nxt += timedelta(days=1)
    return _next_weekday(d)


def check_kv(
    *,
    check_date: date | None = None,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=default_http_get,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #6: holiday KV, paper runtime approval pointer presence/version only (F3), and kv-drift via monitoring Worker."""
    today = check_date or datetime.now(TW_TZ).date()
    cache = cached if cached is not None else {}
    mon_headers = _monitoring_headers(env)
    notes: list[str] = []
    errors: list[str] = []
    unavailable_notes: list[str] = []
    monitoring_confirmed = False

    # 6a. trading:config / trading:risk_config drift ONLY via monitoring Worker /v1/kv-drift (never read values)
    if not mon_headers.get("Authorization"):
        presence = secret_presence("MONITORING_READ_TOKEN", env=env)
        unavailable_notes.append(f"monitoring token unset ({presence})")
    else:
        try:
            _, drift_body = http_get(endpoints["monitoring_base"].rstrip("/") + "/v1/kv-drift", headers=mon_headers)
            monitoring_confirmed = True
            latest = drift_body.get("latest") or {}
            drift_flag = latest.get("drift")
            if drift_flag is False:
                notes.append("kv-drift=clean")
            elif drift_flag is True:
                errors.append(f"kv-drift=DRIFT({latest.get('drifted_keys') or 'unknown'})")
            else:
                errors.append(f"kv-drift=unknown(status={latest.get('status')})")
        except Exception as exc:
            unavailable_notes.append(f"kv-drift:{redact(str(exc), env=env)}")

    # 6b. Always read holiday keys (S4/S5, deduplicated per S-5) & live runtime_admission grant (N8)
    today_hol = _read_holiday_kv(today, repo_root=repo_root, runner=runner, env=env, cached=cache)
    if today_hol == "unavailable":
        unavailable_notes.append(f"holiday:{today.isoformat()}=unavailable")
    else:
        notes.append(f"holiday:{today.isoformat()}={today_hol}")
    nxt = _next_trading_day(
        today,
        is_holiday_fn=lambda d: _read_holiday_kv(d, repo_root=repo_root, runner=runner, env=env, cached=cache) == "set",
    )
    nxt_hol = _read_holiday_kv(nxt, repo_root=repo_root, runner=runner, env=env, cached=cache)
    if nxt_hol == "unavailable":
        unavailable_notes.append(f"holiday:{nxt.isoformat()}=unavailable")
    else:
        notes.append(f"holiday:{nxt.isoformat()}={nxt_hol}")

    # N8: query the live controller SHA's suffixed runtime_admission key (NEVER the legacy base key).
    live_ctl_sha = str(
        (cache.get("unit_live_shas") or {}).get("cloud_run")
        or ((cache.get("controller_health") or {}).get("provenance") or {}).get("sourceSha")
        or ""
    ).strip().lower()
    if not SHA40_RE.fullmatch(live_ctl_sha) and http_get is not None:
        try:
            ctrl_health = _http_get_controller_health(endpoints, http_get=http_get)
            cache["controller_health"] = ctrl_health
            live_ctl_sha = str(((ctrl_health or {}).get("provenance") or {}).get("sourceSha") or "").strip().lower()
        except Exception:
            live_ctl_sha = ""

    if not SHA40_RE.fullmatch(live_ctl_sha):
        unavailable_notes.append("grant=unavailable(live_controller_sha_unavailable)")
    else:
        try:
            grant_key, release_id = read_live_runtime_admission(
                repo_root, live_ctl_sha, runner=runner, env=env, cached=cache,
            )
        except ReadUnavailableError as exc:
            unavailable_notes.append(f"grant=unavailable({redact(str(exc), env=env)})")
        else:
            wrangler_cmd = resolve_wrangler_cmd(repo_root)
            try:
                rc_g, out_g, err_g = run_readonly(
                    [*wrangler_cmd, "kv", "key", "get", "--binding=KV", "--remote", grant_key],
                    tool_kind="wrangler",
                    cwd=repo_root / "worker",
                    timeout=30,
                    env=env,
                    runner=runner,
                )
            except ReadUnavailableError as exc:
                unavailable_notes.append(f"grant=unavailable({redact(str(exc), env=env)})")
            else:
                if rc_g == 0 and out_g.strip():
                    try:
                        parsed_grant = json.loads(out_g)
                        ver = (
                            parsed_grant.get("schema_version")
                            or parsed_grant.get("version")
                            or "present"
                        )
                        notes.append(f"grant=present({ver},release={release_id})")
                    except Exception:
                        notes.append(f"grant=present(len={len(out_g.strip())},release={release_id})")
                else:
                    combined_g = f"{err_g} {out_g}".lower()
                    is_not_found = (rc_g == 0 and not out_g.strip()) or (
                        "404" in combined_g or "not found" in combined_g or "could not find" in combined_g
                    )
                    if is_not_found:
                        notes.append(f"grant=absent({release_id})")
                        errors.append(f"grant=absent({grant_key})")
                    else:
                        # S-b: 5xx / network / auth error -> unavailable, not absent FAIL
                        unavailable_notes.append(f"grant=unavailable(rc={rc_g})")

    evidence_ok = "已證實（監控 Worker）" if monitoring_confirmed else "已證實"
    if errors:
        return CheckResult(
            index=6,
            key="kv",
            label="KV / kv-drift",
            status="FAIL",
            observed=redact(" ".join([*notes, *unavailable_notes, *errors]), env=env),
            expected="kv-drift=clean & grant=present",
            evidence=evidence_ok,
        )
    if unavailable_notes:
        return CheckResult(
            index=6,
            key="kv",
            label="KV / kv-drift",
            status="unavailable",
            observed=redact(" ".join([*notes, *unavailable_notes]), env=env),
            expected="kv-drift=clean & grant=present",
            evidence="—",
        )
    return CheckResult(
        index=6,
        key="kv",
        label="KV / kv-drift",
        status="PASS",
        observed=redact(" ".join(notes), env=env),
        expected="kv-drift=clean & grant=present",
        evidence="已證實（監控 Worker）",
    )


def check_scheduler(
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> CheckResult:
    """Check #7: Scheduler IaC drift readback (fail-closed on non-JSON or missing required fields, F4)."""
    tool_path = repo_root / "scripts" / "scheduler_iac_drift_readback.py"
    if not tool_path.is_file():
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="unavailable",
            observed="讀回工具未上線",
            expected="—",
            evidence="—",
        )
    try:
        rc, out, err = run_readonly(
            [sys.executable, str(tool_path), "--live-gcloud"],
            tool_kind="gcloud",
            cwd=repo_root,
            timeout=120,
            env=env,
            runner=runner,
        )
    except ReadUnavailableError as exc:
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="unavailable",
            observed=redact(f"unavailable={exc}", env=env),
            expected="0 drift/orphans/missing/retired",
            evidence="—",
        )
    if rc != 0:
        combined_sched = f"{err} {out}".lower()
        is_auth_missing = rc == 2 or any(
            pat in combined_sched
            for pat in ("credential", "gcloud auth", "not logged in", "unauthenticated", "no active account", "login")
        )
        if is_auth_missing:
            # S-4: missing gcloud credentials / exit 2 -> unavailable | —
            return CheckResult(
                index=7,
                key="scheduler",
                label="scheduler",
                status="unavailable",
                observed=redact(f"unavailable(exit={rc}): {err or out}", env=env),
                expected="0 drift/orphans/missing/retired",
                evidence="—",
            )
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="FAIL",
            observed=redact(f"exit={rc}: {err or out}", env=env),
            expected="0 drift/orphans/missing/retired",
            evidence="已證實",
        )
    try:
        data = json.loads(out)
    except Exception as exc:
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="FAIL",
            observed=redact(f"invalid_json_output ({exc})", env=env),
            expected="0 drift/orphans/missing/retired",
            evidence="已證實",
        )
    if not isinstance(data, dict):
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="FAIL",
            observed="invalid_json_output (expected object)",
            expected="0 drift/orphans/missing/retired",
            evidence="已證實",
        )
    # N3: #575 outputs parity_drift as a dict (job_id -> drifts); accept list or dict and check len() == 0.
    missing_fields = [
        f for f in REQUIRED_SCHEDULER_FIELDS
        if f not in data or not isinstance(data.get(f), (list, dict))
    ]
    if missing_fields:
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="FAIL",
            observed=f"missing_fields={','.join(missing_fields)}",
            expected="0 drift/orphans/missing/retired",
            evidence="已證實",
        )
    bad = {field: len(data[field]) for field in REQUIRED_SCHEDULER_FIELDS if len(data[field]) > 0}
    if bad:
        return CheckResult(
            index=7,
            key="scheduler",
            label="scheduler",
            status="FAIL",
            observed=redact(str(bad), env=env),
            expected="0 drift/orphans/missing/retired",
            evidence="已證實",
        )
    return CheckResult(
        index=7,
        key="scheduler",
        label="scheduler",
        status="PASS",
        observed="clean",
        expected="0 drift/orphans/missing/retired",
        evidence="已證實",
    )


def _pages_verify_skipped_main_moved(cf_job: Mapping[str, Any], verify_pages_step: Mapping[str, Any] | None) -> bool:
    """Detect Verify Pages skipped / main_moved using real gh job fields (S2/S-a)."""
    if verify_pages_step is None:
        return False
    if str(verify_pages_step.get("conclusion") or "").lower() == "skipped":
        return True
    for ann in cf_job.get("annotations") or []:
        msg = str(ann.get("message") or ann if isinstance(ann, Mapping) else ann).lower()
        if "main moved" in msg and "pages" in msg:
            return True
    return False


def _read_rollout_receipt_attempt(
    target_sha: str,
    *,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> str:
    """Best-effort read-only lookup of current.json attempt field (tools/release/release.py:476-480; N7)."""
    gcloud = shutil.which("gcloud") or "gcloud"
    try:
        rc, out, _ = run_readonly(
            [gcloud, "storage", "cat", f"gs://stockvision-models/release-receipts/{target_sha}/current.json"],
            tool_kind="gcloud",
            timeout=20,
            env=env,
            runner=runner,
        )
        if rc == 0 and out.strip():
            doc = json.loads(out)
            attempt = str((doc or {}).get("attempt") or "").strip()
            if attempt:
                return attempt
    except Exception:
        pass
    return ""


def _format_manual_rollout_reason(
    *,
    repo_root: Path,
    target_sha: str,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> str:
    """Format check 8 (a) message with real release_id from git show runtime_admission + optional receipt attempt (N7)."""
    try:
        _, release_id = read_live_runtime_admission(
            repo_root, target_sha, runner=runner, env=env, cached=cached,
        )
    except ReadUnavailableError:
        release_id = "<unavailable>"
    attempt = _read_rollout_receipt_attempt(target_sha, runner=runner, env=env)
    attempt_part = f" attempt={attempt}" if attempt else ""
    return f"沒有 CD 部署紀錄（live 由手動 new-grant rollout 部署；live={_short(target_sha)} release_id={release_id}{attempt_part}）"


def _collect_unit_live_shas(
    *,
    endpoints: Mapping[str, str],
    http_get,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Read live SHAs directly when check_cd runs standalone without check_source_sha (N4 + S-2)."""
    cache = cached if cached is not None else {}
    live_shas: dict[str, str] = {}
    unreadable: list[str] = []
    try:
        worker_health = cache.get("worker_health")
        if worker_health is None:
            _, worker_health = http_get(endpoints["worker_health"])
            cache["worker_health"] = worker_health
        sha = str(((worker_health or {}).get("provenance") or {}).get("sourceSha") or "").strip().lower()
        if SHA40_RE.fullmatch(sha):
            live_shas["worker"] = sha
        else:
            unreadable.append("worker")
    except Exception:
        unreadable.append("worker")
    try:
        pages_prov = cache.get("pages_prov")
        if pages_prov is None:
            _, pages_prov = http_get(endpoints["pages_provenance"])
            cache["pages_prov"] = pages_prov
        sha = str((pages_prov or {}).get("sourceSha") or "").strip().lower()
        if SHA40_RE.fullmatch(sha):
            live_shas["pages"] = sha
        else:
            unreadable.append("pages")
    except Exception:
        unreadable.append("pages")
    try:
        ctrl_health = cache.get("controller_health")
        if ctrl_health is None:
            ctrl_health = _http_get_controller_health(endpoints, http_get=http_get)
            cache["controller_health"] = ctrl_health
        sha = str(((ctrl_health or {}).get("provenance") or {}).get("sourceSha") or "").strip().lower()
        if SHA40_RE.fullmatch(sha):
            live_shas["cloud_run"] = sha
        else:
            unreadable.append("cloud_run")
    except Exception:
        unreadable.append("cloud_run")
    try:
        modal_prov = cache.get("modal_prov") or _read_modal_provenance(modal_fn=modal_fn)
        cache["modal_prov"] = modal_prov
        sha = str((modal_prov or {}).get("source_sha") or "").strip().lower()
        if SHA40_RE.fullmatch(sha):
            live_shas["modal"] = sha
        else:
            unreadable.append("modal")
    except Exception:
        unreadable.append("modal")
    mon_headers = _monitoring_headers(env)
    if mon_headers.get("Authorization"):
        try:
            cicd_body = cache.get("cicd_status")
            if cicd_body is None:
                _, cicd_body = http_get(endpoints["monitoring_base"].rstrip("/") + "/v1/cicd/status", headers=mon_headers)
                cache["cicd_status"] = cicd_body
            mon_found = False
            for row in (cicd_body or {}).get("units") or []:
                if row.get("unit") == "monitoring":
                    sha = str(row.get("live_sha") or "").strip().lower()
                    if SHA40_RE.fullmatch(sha):
                        live_shas["monitoring"] = sha
                        mon_found = True
                    break
            if not mon_found:
                unreadable.append("monitoring")
        except Exception:
            unreadable.append("monitoring")
    if live_shas:
        cache["unit_live_shas"] = dict(live_shas)
    return live_shas, unreadable


def _inspect_workflow_for_sha(
    *,
    gh: str,
    workflow: str,
    target_sha: str,
    units: Sequence[str],
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[str, str, str]:
    """Return (status, summary, run_url) for a single workflow + live SHA (F9 + N7 + S2 + S-a + check 8a)."""
    try:
        rc_list, out_list, err_list = run_readonly(
            [
                gh, "run", "list",
                "--repo", GITHUB_REPO,
                "--workflow", workflow,
                "--commit", target_sha,
                "--limit", "5",
                "--json", "databaseId,status,conclusion,headSha",
            ],
            tool_kind="gh",
            timeout=30,
            env=env,
            runner=runner,
        )
    except ReadUnavailableError as exc:
        return "unavailable", f"gh run list unavailable: {exc}", ""
    if rc_list != 0:
        return "unavailable", f"gh run list failed ({rc_list}): {err_list or out_list}", ""
    runs = json.loads(out_list or "[]")
    if not runs:
        if workflow == "deploy-controller.yml":
            return (
                "FAIL",
                _format_manual_rollout_reason(
                    repo_root=repo_root, target_sha=target_sha, runner=runner, env=env, cached=cached,
                ),
                "",
            )
        return "FAIL", f"no {workflow} run for {_short(target_sha)}", ""

    completed_runs = [r for r in runs if str(r.get("status") or "").lower() == "completed"]
    if not completed_runs:
        active_status = str(runs[0].get("status") or "in_progress")
        return "unavailable", f"{workflow}@{_short(target_sha)} status={active_status}", ""

    run_id = str(completed_runs[0]["databaseId"])
    try:
        rc_view, out_view, err_view = run_readonly(
            [gh, "run", "view", run_id, "--repo", GITHUB_REPO, "--json", "url,jobs"],
            tool_kind="gh",
            timeout=30,
            env=env,
            runner=runner,
        )
    except ReadUnavailableError as exc:
        return "unavailable", f"gh run view unavailable: {exc}", ""
    if rc_view != 0:
        return "unavailable", f"gh run view failed ({rc_view}): {err_view or out_view}", ""

    view = json.loads(out_view)
    run_url = str(view.get("url") or "")
    jobs = view.get("jobs") or []
    expected_job = "cloudflare" if workflow == "deploy-cloudflare.yml" else "controller"
    target_job = next((j for j in jobs if j.get("name") == expected_job), None)

    if workflow == "deploy-controller.yml":
        plan_job = next((j for j in jobs if j.get("name") == "plan"), None)
        plan_steps = list((plan_job or {}).get("steps") or [])
        refused_new_grant = any(
            str(s.get("name") or "") == "Refuse identity-changing releases"
            and str(s.get("conclusion") or "").lower() in _FAILED_CONCLUSIONS
            for s in plan_steps
        )
        ctl_skipped = target_job is None or str(target_job.get("conclusion") or "").lower() == "skipped"
        if refused_new_grant or ctl_skipped:
            return (
                "FAIL",
                _format_manual_rollout_reason(
                    repo_root=repo_root, target_sha=target_sha, runner=runner, env=env, cached=cached,
                ),
                run_url,
            )
        job_status = str(target_job.get("status") or "").lower()
        if job_status and job_status in _IN_PROGRESS_STATUSES:
            return "unavailable", f"controller job {job_status}@{_short(target_sha)}", run_url
        raw_steps = list(target_job.get("steps") or [])
        all_failed = [
            str(s.get("name"))
            for s in raw_steps
            if str(s.get("conclusion") or "").lower() in _FAILED_CONCLUSIONS
        ]
        if all_failed:
            return "FAIL", f"controller failed={','.join(all_failed)}", run_url
        relevant = [s for s in raw_steps if str(s.get("name") or "").startswith(("Rollout", "Verify"))]
        executed_ok = [str(s.get("name")) for s in relevant if str(s.get("conclusion") or "").lower() == "success"]
        if not executed_ok:
            return (
                "FAIL",
                _format_manual_rollout_reason(
                    repo_root=repo_root, target_sha=target_sha, runner=runner, env=env, cached=cached,
                ),
                run_url,
            )
        return "PASS", f"{','.join(units)}@{_short(target_sha)}({len(executed_ok)} steps ok)", run_url

    # deploy-cloudflare.yml
    if target_job is None:
        return "FAIL", f"no cloudflare job executed (possible no-op, sha={_short(target_sha)})", run_url
    job_status = str(target_job.get("status") or "").lower()
    if job_status and job_status in _IN_PROGRESS_STATUSES:
        return "unavailable", f"cloudflare job {job_status}@{_short(target_sha)}", run_url

    raw_steps = list(target_job.get("steps") or [])
    # S-a: report ANY failed step in the job first (e.g. Require applied D1 migrations) before main_moved/no-op logic.
    all_failed_steps = [
        str(s.get("name"))
        for s in raw_steps
        if str(s.get("conclusion") or "").lower() in _FAILED_CONCLUSIONS
    ]
    if all_failed_steps:
        return "FAIL", f"failed={','.join(all_failed_steps)}", run_url

    verify_pages_step = next((s for s in raw_steps if s.get("name") == "Verify Pages"), None)
    pages_main_moved = _pages_verify_skipped_main_moved(target_job, verify_pages_step)
    relevant = [
        s for s in raw_steps
        if str(s.get("name") or "").startswith(("Deploy ", "Verify "))
    ]
    executed_ok: list[str] = []
    for s in relevant:
        name = str(s.get("name") or "")
        conc = str(s.get("conclusion") or "").lower()
        if conc != "success":
            continue
        # S2: Deploy Pages exits 0 on main moved; only count Pages when Verify Pages succeeded and wasn't skipped/main_moved.
        if name == "Deploy Pages":
            if verify_pages_step is not None and str(verify_pages_step.get("conclusion") or "").lower() == "success" and not pages_main_moved:
                executed_ok.append(name)
            continue
        if name == "Verify Pages" and pages_main_moved:
            continue
        executed_ok.append(name)

    if "pages" in units and pages_main_moved and set(units) == {"pages"}:
        return "FAIL", f"Verify Pages skipped=main_moved (sha={_short(target_sha)})", run_url
    if not executed_ok:
        reason = "Verify Pages skipped=main_moved" if pages_main_moved else "all Deploy/Verify skipped"
        return "FAIL", f"no-op ({reason}; sha={_short(target_sha)})", run_url
    return "PASS", f"{','.join(units)}@{_short(target_sha)}({len(executed_ok)} steps ok)", run_url


def check_cd(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=None,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #8: Verify main tip via git ls-remote and inspect the CD run that deployed each unit's live SHA (F9 + N4 + S2)."""
    gh = shutil.which("gh") or "gh"
    try:
        main_sha = resolve_origin_main_sha(repo_root, runner=runner, env=env)
    except Exception as exc:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="unavailable",
            observed=redact(f"ls-remote error: {exc}", env=env),
            expected=f"Deploy/Verify success ({_short(expected_sha)})",
            evidence="—",
        )

    cache = cached if cached is not None else {}
    live_shas: dict[str, str] = dict(cache.get("unit_live_shas") or {})
    unreadable_units: list[str] = []
    if not live_shas and http_get is not None:
        # N4 + S-2: standalone --checks cd reads live SHAs directly and marks unreadable units unavailable.
        live_shas, unreadable_units = _collect_unit_live_shas(
            endpoints=endpoints, http_get=http_get, modal_fn=modal_fn, env=env, cached=cache,
        )

    targets: list[tuple[str, str, list[str]]] = []
    if live_shas:
        cf_by_sha: dict[str, list[str]] = {}
        for unit in ("worker", "pages", "monitoring"):
            sha = live_shas.get(unit, "")
            if SHA40_RE.fullmatch(sha):
                cf_by_sha.setdefault(sha, []).append(unit)
        for sha, units in cf_by_sha.items():
            targets.append(("deploy-cloudflare.yml", sha, units))
        ctl_by_sha: dict[str, list[str]] = {}
        for unit in ("cloud_run", "modal"):
            sha = live_shas.get(unit, "")
            if SHA40_RE.fullmatch(sha):
                ctl_by_sha.setdefault(sha, []).append(unit)
        for sha, units in ctl_by_sha.items():
            targets.append(("deploy-controller.yml", sha, units))
    elif http_get is not None:
        # S-2: when standalone --checks cd cannot read ANY live SHA, mark unavailable instead of checking expected_sha.
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="unavailable",
            observed=f"live SHA unavailable ({','.join(unreadable_units) or 'all'}) main={_short(main_sha)}",
            expected="Deploy/Verify success",
            evidence="—",
        )
    else:
        targets.append(("deploy-cloudflare.yml", expected_sha.strip().lower(), ["cloudflare"]))

    statuses: list[str] = []
    summaries: list[str] = []
    urls: list[str] = []
    for wf, sha, units in targets:
        st, summary, url = _inspect_workflow_for_sha(
            gh=gh, workflow=wf, target_sha=sha, units=units,
            repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        statuses.append(st)
        summaries.append(summary)
        if url and url not in urls:
            urls.append(url)
    if unreadable_units:
        statuses.append("unavailable")
        summaries.append(f"unavailable({','.join(unreadable_units)})")

    meta: dict[str, Any] = {}
    if urls:
        meta["cd_run_url"] = urls[0]
        if len(urls) > 1:
            meta["cd_run_urls"] = urls
    combined = "; ".join(summaries) + f" main={_short(main_sha)}"
    if "FAIL" in statuses:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=redact(combined, env=env),
            expected="Deploy/Verify success",
            evidence="已證實",
            meta=meta or None,
        )
    if "unavailable" in statuses:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="unavailable",
            observed=redact(combined, env=env),
            expected="Deploy/Verify success",
            evidence="—",
            meta=meta or None,
        )
    return CheckResult(
        index=8,
        key="cd",
        label="CD run",
        status="PASS",
        observed=redact(combined, env=env),
        expected="Deploy/Verify success",
        evidence="已證實",
        meta=meta or None,
    )


def _normalize_tw_time(now_tw: datetime | None) -> datetime:
    if now_tw is None:
        return datetime.now(TW_TZ)
    if now_tw.tzinfo is None:
        return now_tw.replace(tzinfo=TW_TZ)
    return now_tw.astimezone(TW_TZ)


def _render_d1_query_sql(sql: str, target_date: date, name: str) -> str:
    iso = target_date.isoformat()
    if not _ISO_DATE_RE.fullmatch(iso):
        raise ValueError(f"invalid target_date for D1 query ({name}): {iso!r}")
    if "{{target_date}}" not in sql:
        raise ValueError(f"missing {{{{target_date}}}} placeholder in D1 query ({name})")
    rendered = sql.replace("{{target_date}}", iso)
    _assert_readonly_d1_sql(rendered, name)
    return rendered


def _read_twse_holiday_schedule(
    year: int,
    *,
    repo_root: Path,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[frozenset[str] | None, str]:
    """Read & validate market:twse_holiday_schedule:v2:<year> from KV (cached per year)."""
    cache = cached if cached is not None else {}
    schedules: dict[int, tuple[frozenset[str] | None, str]] = cache.setdefault("twse_holiday_schedules", {})
    if year in schedules:
        return schedules[year]
    key = f"market:twse_holiday_schedule:v2:{year}"
    wrangler_cmd = resolve_wrangler_cmd(repo_root)
    try:
        rc, out, err = run_readonly(
            [*wrangler_cmd, "kv", "key", "get", "--binding=KV", "--remote", key],
            tool_kind="wrangler",
            cwd=repo_root / "worker",
            timeout=30,
            env=env,
            runner=runner,
        )
    except ReadUnavailableError as exc:
        reason = "cli_unavailable" if isinstance(exc.__cause__, FileNotFoundError) else "timeout"
        result: tuple[frozenset[str] | None, str] = (None, reason)
        schedules[year] = result
        return result
    if rc != 0:
        combined = f"{err} {out}".lower()
        if "404" in combined or "not found" in combined or "could not find" in combined:
            reason = "missing"
        elif _is_wrangler_auth_error(out, err):
            reason = "auth_unavailable"
        else:
            reason = "unavailable"
        result = (None, reason)
        schedules[year] = result
        return result
    raw = out.strip()
    if not raw:
        result = (None, "missing")
        schedules[year] = result
        return result
    try:
        doc = json.loads(raw)
    except Exception:
        result = (None, "invalid_json")
        schedules[year] = result
        return result
    if (
        not isinstance(doc, dict)
        or doc.get("schemaVersion") != "twse-holiday-schedule-v2"
        or doc.get("source") not in OFFICIAL_HOLIDAY_SCHEDULE_SOURCES
        or not isinstance(doc.get("dates"), list)
        or len(doc["dates"]) == 0
    ):
        result = (None, "invalid_schema")
        schedules[year] = result
        return result
    year_prefix = f"{year}-"
    parsed_dates: set[str] = set()
    for item in doc["dates"]:
        if not isinstance(item, str) or not _ISO_DATE_RE.fullmatch(item) or not item.startswith(year_prefix):
            result = (None, "invalid_dates")
            schedules[year] = result
            return result
        parsed_dates.add(item)
    result = (frozenset(parsed_dates), "ok")
    schedules[year] = result
    return result


def _is_official_trading_day_strict(
    day: date,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[bool | None, str]:
    """Fail-closed official TWSE trading-day check.

    - Sat/Sun (including Taiwan government Saturday makeup workdays) are always closed on TWSE.
    - Weekdays require BOTH the official annual TWSE schedule (`market:twse_holiday_schedule:v2:<year>`)
      and a readable per-date override/ad-hoc closure key (`holiday:<YYYY-MM-DD>`).
    - Returns (None, reason) whenever the calendar cannot be read or validated.
    """
    if day.weekday() >= 5:
        return False, "weekend"
    sched_dates, sched_status = _read_twse_holiday_schedule(
        day.year, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    if sched_dates is None:
        return None, f"twse_schedule_{sched_status}:{day.year}"
    if day.isoformat() in sched_dates:
        return False, "twse_schedule_holiday"
    hol_state, hol_reason = _read_holiday_kv_with_reason(
        day, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    if hol_state == "unavailable":
        if hol_reason in ("auth_unavailable", "cli_unavailable"):
            return None, f"holiday_kv_{hol_reason}:{day.isoformat()}"
        return None, f"holiday_kv_unavailable:{day.isoformat()}"
    if hol_state == "set":
        return False, "holiday_kv"
    return True, "trading_day"


def _resolve_previous_trading_day_strict(
    reference_date: date,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
    max_lookback: int = 21,
) -> tuple[date | None, str]:
    """Return the most recent official trading day strictly before reference_date (fail-closed)."""
    cand = reference_date - timedelta(days=1)
    for _ in range(max_lookback):
        is_td, note = _is_official_trading_day_strict(
            cand, repo_root=repo_root, runner=runner, env=env, cached=cached,
        )
        if is_td is None:
            return None, note
        if is_td:
            return cand, note
        cand -= timedelta(days=1)
    return None, "lookback_exhausted"


def _resolve_next_trading_day_strict(
    reference_date: date,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
    max_lookahead: int = 21,
) -> tuple[date | None, str]:
    """Return the first official trading day strictly after reference_date (fail-closed)."""
    cand = reference_date + timedelta(days=1)
    for _ in range(max_lookahead):
        is_td, note = _is_official_trading_day_strict(
            cand, repo_root=repo_root, runner=runner, env=env, cached=cached,
        )
        if is_td is None:
            return None, note
        if is_td:
            return cand, note
        cand += timedelta(days=1)
    return None, "lookahead_exhausted"


def compute_session_expected_completion_tw(
    session_date: date,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[datetime | None, str]:
    """Compute a trading session's expected pipeline_execution completion time in Asia/Taipei.

    Evening chain seals L3 on `session_date` night and parks `pipeline_execution` in `waiting`
    until next official trading day's premarket L4 publication cutoff (08:45 TW).
    Returns (None, reason) when the official trading calendar cannot be read (fail-closed).
    """
    next_td, note = _resolve_next_trading_day_strict(
        session_date, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    if next_td is None:
        return None, note
    hour, minute = PREMARKET_EXPECTED_COMPLETION_HM
    return datetime(next_td.year, next_td.month, next_td.day, hour, minute, tzinfo=TW_TZ), "ok"


def _resolve_quiet_window_trading_day(
    day: date,
    *,
    repo_root: Path,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """Conservative trading-day check for D1 quiet windows (consults holiday:<date> + TWSE schedule)."""
    is_td, note = resolve_is_trading_day(
        day, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    if not is_td or note == "holiday_read_failed_assumed_trading_day":
        return is_td, note
    sched_dates, _ = _read_twse_holiday_schedule(
        day.year, repo_root=repo_root, runner=runner, env=env, cached=cached,
    )
    if sched_dates is not None and day.isoformat() in sched_dates:
        return False, "twse_schedule_holiday"
    return True, "trading_day"


def _format_base_models_summary(base_counts: Mapping[str, int]) -> str:
    if not base_counts:
        return "0"
    vals = list(base_counts.values())
    lo, hi = min(vals), max(vals)
    if lo == hi:
        return f"{len(base_counts)}({lo})"
    return f"{len(base_counts)}({lo}..{hi})"


def check_ensemble_coverage(
    *,
    repo_root: Path = REPO_ROOT,
    queries_path: Path = D1_QUERIES_PATH,
    now_tw: datetime | None = None,
    is_trading_day: bool | None = None,
    target_date: date | None = None,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #9 (#206): Verify latest completed trading day's pipeline_execution status and ensemble prediction coverage."""
    expected_str = "pipeline=success & ensemble=base_models>0"
    current_tw = _normalize_tw_time(now_tw)
    hm = (current_tw.hour, current_tw.minute)
    today = current_tw.date()
    cache = cached if cached is not None else {}

    # 1a. Never read learning D1 during TW 01:00–07:00 maintenance/retention window (every day).
    if (1, 0) <= hm < (7, 0):
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="skipped",
            observed=f"skipped(window) at {current_tw.strftime('%H:%M')} TW (learning_d1_0100_0700)",
            expected=expected_str,
            evidence="已證實",
        )

    # 1b. Skip trading-day evening chain window (>= 21:45 TW on a trading day).
    if hm >= (21, 45):
        if is_trading_day is None:
            today_is_trading, td_note = _resolve_quiet_window_trading_day(
                today, repo_root=repo_root, runner=runner, env=env, cached=cache,
            )
        else:
            today_is_trading, td_note = is_trading_day, ""
        if today_is_trading:
            suffix = f" ({td_note})" if td_note == "holiday_read_failed_assumed_trading_day" else ""
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status="skipped",
                observed=f"skipped(window) at {current_tw.strftime('%H:%M')} TW{suffix}",
                expected=expected_str,
                evidence="已證實",
            )

    # 1c. Skip overnight/premarket window (< 07:35 TW when yesterday was a trading day).
    if hm < (7, 35):
        yesterday = today - timedelta(days=1)
        yest_is_trading, yest_note = _resolve_quiet_window_trading_day(
            yesterday, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if yest_is_trading:
            suffix = f" ({yest_note})" if yest_note == "holiday_read_failed_assumed_trading_day" else ""
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status="skipped",
                observed=f"skipped(window) at {current_tw.strftime('%H:%M')} TW{suffix}",
                expected=expected_str,
                evidence="已證實",
            )

    # 2. Resolve target date (most recent official trading day; fail-closed if calendar unreadable).
    if target_date is not None:
        resolved_date = target_date
    else:
        resolved_date, resolved_note = _resolve_previous_trading_day_strict(
            today, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if resolved_date is None:
            if _is_calendar_auth_unavailable(resolved_note):
                return CheckResult(
                    index=9,
                    key="ensemble_coverage",
                    label="ensemble coverage",
                    status="unavailable",
                    observed=redact(f"date=unknown unavailable=cloudflare_credentials({resolved_note})", env=env),
                    expected=expected_str,
                    evidence="—",
                    meta={"reason": "cloudflare_auth_unavailable", "calendar_error": resolved_note},
                )
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status="FAIL",
                observed=redact(f"date=unknown error=calendar_unreadable({resolved_note})", env=env),
                expected=expected_str,
                evidence="已證實",
                meta={"reason": "calendar_unreadable", "calendar_error": resolved_note},
            )
    iso = resolved_date.isoformat()

    # 3. Load and render the two pre-approved EXPLAIN-gated D1 queries.
    eq_map = {q.name: q for q in load_d1_queries(queries_path) if q.check == "ensemble_coverage"}
    missing_q = [n for n in (ENSEMBLE_PIPELINE_QUERY_NAME, ENSEMBLE_PREDICTIONS_QUERY_NAME) if n not in eq_map]
    if missing_q:
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="unavailable",
            observed=f"date={iso} missing_queries={','.join(missing_q)}",
            expected=expected_str,
            evidence="—",
        )
    q_ops = eq_map[ENSEMBLE_PIPELINE_QUERY_NAME]
    q_pred = eq_map[ENSEMBLE_PREDICTIONS_QUERY_NAME]
    ops_sql = _render_d1_query_sql(q_ops.sql, resolved_date, q_ops.name)
    pred_sql = _render_d1_query_sql(q_pred.sql, resolved_date, q_pred.name)

    def _exec_explained_d1(q: D1Query, rendered_sql: str) -> tuple[str, list[dict[str, Any]] | None, str]:
        try:
            plan_rows = _run_d1_wrangler_json(
                repo_root, q.db, f"EXPLAIN QUERY PLAN {rendered_sql}", runner=runner, env=env,
            )
            if not plan_rows or _explain_has_scan(plan_rows):
                return "scan", None, q.name
            rows = _run_d1_wrangler_json(repo_root, q.db, rendered_sql, runner=runner, env=env)
            return "ok", rows, ""
        except Exception as exc:
            return "unavailable", None, f"{q.name}:{redact(str(exc), env=env)}"

    ops_state, ops_rows, ops_err = _exec_explained_d1(q_ops, ops_sql)
    pred_state, pred_rows, pred_err = _exec_explained_d1(q_pred, pred_sql)

    scan_hits = [name for st, name in ((ops_state, q_ops.name), (pred_state, q_pred.name)) if st == "scan"]
    if scan_hits:
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL(scan)",
            observed=f"date={iso} SCAN detected (not executed): {','.join(scan_hits)}",
            expected=expected_str,
            evidence="已證實",
            meta={"target_date": iso, "scan_hits": scan_hits},
        )

    ops_ok = ops_state == "ok"
    pred_ok = pred_state == "ok"

    ops_row = ops_rows[0] if (ops_ok and ops_rows) else None
    stage_status = str((ops_row or {}).get("status") or "").strip().lower() if ops_ok else ""
    raw_last_error = str((ops_row or {}).get("last_error") or "") if ops_ok else ""
    matched_error_codes = [code for code in ENSEMBLE_ERROR_CODES if code in raw_last_error]

    model_counts: dict[str, int] = {}
    ensemble_count: int | None = None
    base_counts: dict[str, int] = {}
    if pred_ok:
        for row in pred_rows or ():
            name = str(row.get("model_name") or "").strip()
            if not name:
                continue
            raw_cnt = row.get("row_count")
            if raw_cnt is None:
                raw_cnt = row.get("cnt") if row.get("cnt") is not None else row.get("COUNT(*)")
            cnt = int(raw_cnt or 0)
            model_counts[name] = model_counts.get(name, 0) + cnt
        ensemble_count = model_counts.get("ensemble", 0)
        base_counts = {k: v for k, v in model_counts.items() if k != "ensemble"}
        counts_str = f"ensemble={ensemble_count} base_models={_format_base_models_summary(base_counts)}"
    else:
        counts_str = "predictions=unavailable"

    # 4a. Confirmed ensemble error code in ops last_error (never print stock symbol).
    if ops_ok and matched_error_codes:
        code_str = ",".join(matched_error_codes)
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=redact(f"date={iso} pipeline={stage_status or 'unknown'} {counts_str} error={code_str}", env=env),
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": stage_status,
                "error_codes": matched_error_codes,
                "ensemble_count": ensemble_count,
                "base_model_count": len(base_counts),
            },
        )

    # 4b. pipeline_execution failed for another reason -> FAIL with 「其他原因」, NOT ensemble missing.
    if ops_ok and stage_status == "error":
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=redact(f"date={iso} pipeline=error(其他原因) {counts_str}", env=env),
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": "error",
                "reason": "other_error",
                "ensemble_count": ensemble_count,
                "base_model_count": len(base_counts),
            },
        )

    # 4c. Either D1 database unreadable -> unavailable (never PASS).
    if not ops_ok or not pred_ok:
        unavail_parts = [e for e in (ops_err, pred_err) if e]
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="unavailable",
            observed=redact(f"date={iso} {'; '.join(unavail_parts)}", env=env),
            expected=expected_str,
            evidence="—",
            meta={"target_date": iso, "unavailable": unavail_parts},
        )

    # 4d. Missing or non-success pipeline_execution row.
    if ops_row is None:
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=f"date={iso} pipeline=missing(其他原因) {counts_str}",
            expected=expected_str,
            evidence="已證實",
            meta={"target_date": iso, "pipeline_status": "missing", "reason": "other_error"},
        )

    assert ensemble_count is not None
    if stage_status == "waiting":
        # Missing data / count mismatch ALWAYS fails even if pipeline status is waiting.
        if model_counts:
            if ensemble_count <= 0:
                return CheckResult(
                    index=9,
                    key="ensemble_coverage",
                    label="ensemble coverage",
                    status="FAIL",
                    observed=f"date={iso} pipeline=waiting {counts_str} error=ensemble_missing",
                    expected=expected_str,
                    evidence="已證實",
                    meta={
                        "target_date": iso,
                        "pipeline_status": "waiting",
                        "ensemble_count": ensemble_count,
                        "base_model_count": len(base_counts),
                    },
                )
            if not base_counts:
                return CheckResult(
                    index=9,
                    key="ensemble_coverage",
                    label="ensemble coverage",
                    status="FAIL",
                    observed=f"date={iso} pipeline=waiting {counts_str} error=base_models_missing",
                    expected=expected_str,
                    evidence="已證實",
                    meta={
                        "target_date": iso,
                        "pipeline_status": "waiting",
                        "ensemble_count": ensemble_count,
                        "base_model_count": 0,
                    },
                )
            if any(cnt != ensemble_count for cnt in base_counts.values()):
                return CheckResult(
                    index=9,
                    key="ensemble_coverage",
                    label="ensemble coverage",
                    status="FAIL",
                    observed=f"date={iso} pipeline=waiting {counts_str} error=ensemble_count_mismatch",
                    expected=expected_str,
                    evidence="已證實",
                    meta={
                        "target_date": iso,
                        "pipeline_status": "waiting",
                        "ensemble_count": ensemble_count,
                        "base_model_count": len(base_counts),
                    },
                )

        if raw_last_error.strip() != PREMARKET_WAIT_REASON:
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status="FAIL",
                observed=f"date={iso} pipeline=waiting(晚上流程未封存，不是等盤前) {counts_str}",
                expected=expected_str,
                evidence="已證實",
                meta={
                    "target_date": iso,
                    "pipeline_status": "waiting",
                    "reason": "evening_run_not_sealed",
                    "ensemble_count": ensemble_count,
                    "base_model_count": len(base_counts),
                },
            )

        expected_at, cal_note = compute_session_expected_completion_tw(
            resolved_date, repo_root=repo_root, runner=runner, env=env, cached=cache,
        )
        if expected_at is None:
            if _is_calendar_auth_unavailable(cal_note):
                return CheckResult(
                    index=9,
                    key="ensemble_coverage",
                    label="ensemble coverage",
                    status="unavailable",
                    observed=redact(
                        f"date={iso} pipeline=waiting {counts_str} unavailable=cloudflare_credentials({cal_note})",
                        env=env,
                    ),
                    expected=expected_str,
                    evidence="—",
                    meta={
                        "target_date": iso,
                        "pipeline_status": "waiting",
                        "reason": "cloudflare_auth_unavailable",
                        "calendar_error": cal_note,
                        "ensemble_count": ensemble_count,
                        "base_model_count": len(base_counts),
                    },
                )
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status="FAIL",
                observed=redact(
                    f"date={iso} pipeline=waiting {counts_str} error=calendar_unreadable({cal_note})",
                    env=env,
                ),
                expected=expected_str,
                evidence="已證實",
                meta={
                    "target_date": iso,
                    "pipeline_status": "waiting",
                    "reason": "calendar_unreadable",
                    "calendar_error": cal_note,
                    "ensemble_count": ensemble_count,
                    "base_model_count": len(base_counts),
                },
            )
        expected_display = expected_at.strftime("%Y-%m-%d %H:%M TW")
        if current_tw < expected_at:
            return CheckResult(
                index=9,
                key="ensemble_coverage",
                label="ensemble coverage",
                status=WAITING_STATUS,
                observed=f"date={iso} pipeline=waiting {counts_str}（預計完成：{expected_display}）",
                expected=expected_str,
                evidence="已證實",
                meta={
                    "target_date": iso,
                    "pipeline_status": "waiting",
                    "expected_completion_at": expected_at.isoformat(),
                    "expected_completion_tw": expected_display,
                    "ensemble_count": ensemble_count,
                    "base_model_count": len(base_counts),
                },
            )
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=f"date={iso} pipeline=waiting(已逾時，應完成：{expected_display}) {counts_str}",
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": "waiting",
                "reason": "overdue",
                "expected_completion_at": expected_at.isoformat(),
                "expected_completion_tw": expected_display,
                "ensemble_count": ensemble_count,
                "base_model_count": len(base_counts),
            },
        )

    if stage_status != "success":
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=redact(f"date={iso} pipeline={stage_status or 'unknown'}(其他原因) {counts_str}", env=env),
            expected=expected_str,
            evidence="已證實",
            meta={"target_date": iso, "pipeline_status": stage_status, "reason": "other_error"},
        )

    # 4e. pipeline_execution == success: verify ensemble > 0 and equals every base model count.
    if ensemble_count <= 0:
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=f"date={iso} pipeline=success {counts_str} error=ensemble_missing",
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": "success",
                "ensemble_count": ensemble_count,
                "base_model_count": len(base_counts),
            },
        )

    if not base_counts:
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=f"date={iso} pipeline=success {counts_str} error=base_models_missing",
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": "success",
                "ensemble_count": ensemble_count,
                "base_model_count": 0,
            },
        )

    if any(cnt != ensemble_count for cnt in base_counts.values()):
        return CheckResult(
            index=9,
            key="ensemble_coverage",
            label="ensemble coverage",
            status="FAIL",
            observed=f"date={iso} pipeline=success {counts_str} error=ensemble_count_mismatch",
            expected=expected_str,
            evidence="已證實",
            meta={
                "target_date": iso,
                "pipeline_status": "success",
                "ensemble_count": ensemble_count,
                "base_model_count": len(base_counts),
            },
        )

    return CheckResult(
        index=9,
        key="ensemble_coverage",
        label="ensemble coverage",
        status="PASS",
        observed=f"date={iso} pipeline=success {counts_str}",
        expected=expected_str,
        evidence="已證實",
        meta={
            "target_date": iso,
            "pipeline_status": "success",
            "ensemble_count": ensemble_count,
            "base_model_count": len(base_counts),
        },
    )


def compute_verdict(results: Sequence[CheckResult]) -> str:
    """D4 verdict rule: any FAIL* -> FAIL; else any unavailable/skipped/等待中 -> PARTIAL; else PASS."""
    if any(r.status == "FAIL" or r.status.startswith("FAIL(") for r in results):
        return "FAIL"
    if any(r.status in ("unavailable", "skipped", WAITING_STATUS) for r in results):
        return "PARTIAL"
    return "PASS"


def format_markdown_report(
    results: Sequence[CheckResult],
    *,
    expected_sha: str,
    expected_label: str = "origin/main",
    at_tw: datetime | None = None,
    env: Mapping[str, str] | None = None,
    extra_secrets: Sequence[str] = (),
) -> str:
    now = at_tw or datetime.now(TW_TZ)
    weekday = TW_WEEKDAYS[now.weekday()]
    verdict = compute_verdict(results)
    partial_notes = [f"{r.index} {r.status}" for r in results if r.status in ("unavailable", "skipped", WAITING_STATUS)]
    fail_notes = [f"{r.index} {r.status}" for r in results if r.status == "FAIL" or r.status.startswith("FAIL(")]
    suffix = ""
    if fail_notes:
        suffix = f"（{', '.join(fail_notes)}）"
    elif partial_notes:
        suffix = f"（{', '.join(partial_notes)}）"

    cd_url = next((r.meta.get("cd_run_url") for r in results if r.meta and r.meta.get("cd_run_url")), "")
    lines = [
        f"verify-stockvision  expected={_short(expected_sha)} ({expected_label})  at={now.strftime('%Y-%m-%d %H:%M')} TW（{weekday}）",
        "| # | 檢查 | 結果 | 觀察值 | 預期 | 證據 |",
        "|---|------|------|--------|------|------|",
    ]
    for r in results:
        obs = r.observed.replace("|", "\\|").replace("\n", " ")
        exp = r.expected.replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {r.index} | {r.label} | {r.status} | {obs} | {exp} | {r.evidence} |")
    lines.append(f"結論：{verdict}{suffix}")
    if cd_url:
        lines.append(f"CD run：{cd_url}")
    return redact("\n".join(lines), extra_secrets=extra_secrets, env=env)


def format_json_report(
    results: Sequence[CheckResult],
    *,
    expected_sha: str,
    expected_label: str = "origin/main",
    at_tw: datetime | None = None,
    env: Mapping[str, str] | None = None,
    extra_secrets: Sequence[str] = (),
) -> dict[str, Any]:
    now = at_tw or datetime.now(TW_TZ)
    cd_url = next((r.meta.get("cd_run_url") for r in results if r.meta and r.meta.get("cd_run_url")), None)
    payload = {
        "tool": "verify-stockvision",
        "expected_sha": expected_sha.strip().lower(),
        "expected_label": expected_label,
        "at_tw": now.isoformat(),
        "verdict": compute_verdict(results),
        "cd_run_url": cd_url,
        "rows": [
            {
                "index": r.index,
                "key": r.key,
                "label": r.label,
                "status": r.status,
                "observed": r.observed,
                "expected": r.expected,
                "evidence": r.evidence,
            }
            for r in results
        ],
    }
    return redact_obj(payload, extra_secrets=extra_secrets, env=env)
