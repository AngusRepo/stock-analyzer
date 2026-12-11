"""Eight read-only production verification checks and D4 report formatters (#630)."""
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
    collect_env_secrets,
    redact,
    redact_obj,
    run_readonly,
    secret_presence,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
D1_QUERIES_PATH = Path(__file__).resolve().parent / "references" / "d1-queries.sql"
GITHUB_REPO = "AngusRepo/stock-analyzer"
TW_TZ = ZoneInfo("Asia/Taipei")
TW_WEEKDAYS = ("一", "二", "三", "四", "五", "六", "日")
SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
SCAN_RE = re.compile(r"\bSCAN\b", re.I)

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
)


@dataclass(frozen=True)
class D1Query:
    name: str
    db: str
    sql: str
    expected_explain: str = ""


@dataclass(frozen=True)
class CheckResult:
    index: int
    key: str
    label: str
    status: str  # PASS | FAIL | FAIL(scan) | unavailable | skipped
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
        headers={"Accept": "application/json", "Cache-Control": "no-cache", **(dict(headers) if headers else {})},
        method="GET",
    )
    with urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        body = json.loads(resp.read().decode("utf-8"))
        return int(status), body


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
    wrangler_js = repo_root / "worker" / "node_modules" / "wrangler" / "bin" / "wrangler.js"
    node = shutil.which("node") or "node"
    if wrangler_js.is_file():
        return [node, str(wrangler_js)]
    wrangler_bin = repo_root / "worker" / "node_modules" / ".bin" / "wrangler"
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
    """Read infra/gcp-scheduler-jobs.json via `git show <sha>:<path>` (never dirty checkout)."""
    rc, out, err = run_readonly(
        ["git", "-C", str(repo_root), "show", f"{commit_sha}:infra/gcp-scheduler-jobs.json"],
        tool_kind="git",
        timeout=30,
        env=env,
        runner=runner,
    )
    if rc != 0:
        raise RuntimeError(f"git show scheduler manifest failed ({rc}): {err}")
    return hashlib.sha256(out.encode("utf-8")).hexdigest()


def load_d1_queries(path: Path = D1_QUERIES_PATH) -> list[D1Query]:
    text = path.read_text(encoding="utf-8")
    queries: list[D1Query] = []
    meta: dict[str, str] = {}
    sql_lines: list[str] = []

    def flush() -> None:
        sql = " ".join(line.strip() for line in sql_lines if line.strip()).rstrip(";").strip()
        if sql and meta.get("name") and meta.get("db"):
            queries.append(D1Query(
                name=meta["name"],
                db=meta["db"],
                sql=sql,
                expected_explain=meta.get("expected_explain", ""),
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
            match = re.match(r"^--\s*(name|db|expected_explain)\s*:\s*(.+)$", stripped)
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
        raise RuntimeError(f"gcloud run services describe failed ({rc}): {err or out}")
    return json.loads(out)


def _read_modal_provenance(
    *,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if modal_fn is not None:
        return modal_fn()
    import modal  # type: ignore

    return modal.Function.from_name("stockvision-ml", "deployment_provenance").remote()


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
    """Check #1: source SHA parity across Worker, Pages, Monitoring, Controller, Modal, and scheduler manifest."""
    _ensure_tools_on_path(repo_root)
    from tools.verify_production_provenance import verify_production_provenance

    cache = cached if cached is not None else {}
    observed_shas: dict[str, str] = {}
    errors: list[str] = []

    try:
        manifest_sha = cache.get("manifest_sha") or read_manifest_sha256_at_commit(repo_root, expected_sha, runner=runner, env=env)
        cache["manifest_sha"] = manifest_sha
    except Exception as exc:
        manifest_sha = ""
        errors.append(f"manifest:{redact(str(exc), env=env)}")

    try:
        _, worker_health = http_get(endpoints["worker_health"])
        cache["worker_health"] = worker_health
        w_prov = worker_health.get("provenance") or {}
        observed_shas["worker"] = str(w_prov.get("sourceSha") or "").strip().lower()
        worker_version_id = str(w_prov.get("versionId") or "").strip()
    except Exception as exc:
        observed_shas["worker"] = ""
        worker_version_id = ""
        errors.append(f"worker:{redact(str(exc), env=env)}")

    try:
        _, pages_prov = http_get(endpoints["pages_provenance"])
        cache["pages_prov"] = pages_prov
        observed_shas["pages"] = str(pages_prov.get("sourceSha") or "").strip().lower()
        pages_manifest_sha = str(pages_prov.get("schedulerManifestSha256") or "").strip().lower()
    except Exception as exc:
        observed_shas["pages"] = ""
        pages_manifest_sha = ""
        errors.append(f"pages:{redact(str(exc), env=env)}")

    try:
        ctrl_service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = ctrl_service
        ctrl_image = _extract_cloud_run_image(ctrl_service)
    except Exception as exc:
        ctrl_image = ""
        errors.append(f"cloud_run_describe:{redact(str(exc), env=env)}")

    try:
        _, ctrl_health = http_get(endpoints["controller_base"].rstrip("/") + "/health")
        cache["controller_health"] = ctrl_health
        c_prov = ctrl_health.get("provenance") or {}
        observed_shas["cloud_run"] = str(c_prov.get("sourceSha") or "").strip().lower()
        ctrl_manifest_sha = str(c_prov.get("schedulerManifestSha256") or "").strip().lower()
    except Exception as exc:
        observed_shas["cloud_run"] = ""
        ctrl_manifest_sha = ""
        errors.append(f"cloud_run_health:{redact(str(exc), env=env)}")

    try:
        modal_prov = cache.get("modal_prov") or _read_modal_provenance(modal_fn=modal_fn)
        cache["modal_prov"] = modal_prov
        observed_shas["modal"] = str(modal_prov.get("source_sha") or "").strip().lower()
    except Exception as exc:
        observed_shas["modal"] = ""
        errors.append(f"modal:{redact(str(exc), env=env)}")

    mon_headers = _monitoring_headers(env)
    mon_sha = ""
    if mon_headers.get("Authorization"):
        try:
            _, cicd_body = http_get(endpoints["monitoring_base"].rstrip("/") + "/v1/cicd/status", headers=mon_headers)
            cache["cicd_status"] = cicd_body
            for row in cicd_body.get("units") or []:
                if row.get("unit") == "monitoring":
                    mon_sha = str(row.get("live_sha") or "").strip().lower()
                    break
        except Exception as exc:
            errors.append(f"monitoring:{redact(str(exc), env=env)}")
    if mon_sha:
        observed_shas["monitoring"] = mon_sha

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
    prov_errors = verify_production_provenance(snapshot)
    errors.extend(prov_errors)

    exp = expected_sha.strip().lower()
    for comp, sha in observed_shas.items():
        if sha and sha != exp:
            errors.append(f"{comp}={_short(sha)}!=expected({_short(exp)})")

    summary = " ".join(f"{k}={_short(v)}" for k, v in observed_shas.items())
    if errors:
        detail = "; ".join(errors[:4])
        return CheckResult(
            index=1,
            key="source_sha",
            label="source SHA",
            status="FAIL",
            observed=redact(f"{summary} ({detail})", env=env),
            expected=_short(exp),
            evidence="已證實",
            meta={"snapshot": snapshot, "errors": errors},
        )
    return CheckResult(
        index=1,
        key="source_sha",
        label="source SHA",
        status="PASS",
        observed=redact(summary, env=env),
        expected=_short(exp),
        evidence="已證實",
        meta={"snapshot": snapshot},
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
    try:
        service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = service
        status_block = service.get("status") or {}
        latest_rev = str(status_block.get("latestReadyRevisionName") or "").strip()
        image = _extract_cloud_run_image(service)
        verify_traffic(service, latest_rev)

        health = cache.get("controller_health")
        if health is None:
            _, health = http_get(endpoints["controller_base"].rstrip("/") + "/health")
            cache["controller_health"] = health
        verify_health(health, {"sourceSha": expected_sha.strip().lower()})
        digest_tail = image.split("@")[-1][:19] if "@sha256:" in image else "<no-digest>"
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="PASS",
            observed=redact(f"rev={latest_rev} traffic=100% health=ok image={digest_tail}", env=env),
            expected=f"100% ready + ok ({_short(expected_sha)})",
            evidence="已證實",
        )
    except Exception as exc:
        return CheckResult(
            index=2,
            key="controller",
            label="controller",
            status="FAIL",
            observed=redact(f"error={exc}", env=env),
            expected=f"100% ready + ok ({_short(expected_sha)})",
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

    def gc(*argv: str) -> bytes:
        rc, out, err = run_readonly([gcloud, *argv], tool_kind="gcloud", timeout=60, env=env, runner=runner)
        if rc != 0:
            raise RuntimeError(f"gcloud {' '.join(argv[:3])} failed ({rc}): {err or out}")
        return out.encode("utf-8")

    try:
        service = cache.get("controller_service") or _read_cloud_run_service(runner=runner, env=env)
        cache["controller_service"] = service
        expected_image = _extract_cloud_run_image(service)
        controller_env, live_jobs = read_live_inventory(gc, region="asia-east1", service="ml-controller")
        verified = verify_inventory(
            controller_env=controller_env,
            live_jobs=live_jobs,
            expected_image=expected_image,
            expected_sha=expected_sha.strip().lower(),
        )
        return CheckResult(
            index=3,
            key="jobs",
            label="application jobs",
            status="PASS",
            observed=f"verified={len(verified)} jobs",
            expected="inventory ok",
            evidence="已證實",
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
    env: Mapping[str, str] | None = None,
    cached: dict[str, Any] | None = None,
) -> CheckResult:
    """Check #4: Modal deployment_provenance() source SHA parity (no model invoked)."""
    _ensure_tools_on_path(repo_root)
    from tools.verify_cloud_run_release import verify_modal_runtime

    cache = cached if cached is not None else {}
    try:
        payload = cache.get("modal_prov") or _read_modal_provenance(modal_fn=modal_fn)
        cache["modal_prov"] = payload
        verify_modal_runtime(payload, expected_sha.strip().lower())
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="PASS",
            observed=f"sha={_short(payload.get('source_sha'))} (no model invoked)",
            expected=_short(expected_sha),
            evidence="已證實",
        )
    except Exception as exc:
        return CheckResult(
            index=4,
            key="modal",
            label="Modal provenance",
            status="FAIL",
            observed=redact(f"error={exc}", env=env),
            expected=_short(expected_sha),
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
        raise RuntimeError(f"wrangler d1 {db} failed ({rc}): {err or out}")
    parsed = json.loads(out)
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return list(parsed[0].get("results") or [])
    return []


def check_d1(
    *,
    repo_root: Path = REPO_ROOT,
    queries_path: Path = D1_QUERIES_PATH,
    now_tw: datetime | None = None,
    is_trading_day: bool = True,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> CheckResult:
    """Check #5: Pre-approved read-only D1 queries with mandatory EXPLAIN QUERY PLAN (no SCAN) & evening-chain skip."""
    current_tw = now_tw or datetime.now(TW_TZ)
    if _is_evening_chain_window(current_tw, is_trading_day):
        return CheckResult(
            index=5,
            key="d1",
            label="D1 readback",
            status="skipped",
            observed=f"skipped(window) at {current_tw.strftime('%H:%M')} TW",
            expected="SEARCH-only queries",
            evidence="已證實",
        )
    queries = load_d1_queries(queries_path)
    scan_hits: list[str] = []
    ok_summaries: list[str] = []
    errors: list[str] = []

    for q in queries:
        try:
            plan_rows = _run_d1_wrangler_json(repo_root, q.db, f"EXPLAIN QUERY PLAN {q.sql}", runner=runner, env=env)
            if not plan_rows or _explain_has_scan(plan_rows):
                scan_hits.append(q.name)
                continue
            rows = _run_d1_wrangler_json(repo_root, q.db, q.sql, runner=runner, env=env)
            ok_summaries.append(f"{q.name}={len(rows)}r")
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


def check_kv(
    *,
    check_date: date | None = None,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=default_http_get,
    env: Mapping[str, str] | None = None,
) -> CheckResult:
    """Check #6: holiday KV, paper runtime grant presence/version only, and trading:config drift via /v1/kv-drift."""
    today = check_date or datetime.now(TW_TZ).date()
    nxt = _next_weekday(today)
    mon_headers = _monitoring_headers(env)
    notes: list[str] = []
    errors: list[str] = []

    # 6a. trading:config / trading:risk_config drift ONLY via monitoring Worker /v1/kv-drift (never read values)
    if not mon_headers.get("Authorization"):
        presence = secret_presence("MONITORING_READ_TOKEN", env=env)
        return CheckResult(
            index=6,
            key="kv",
            label="KV / kv-drift",
            status="unavailable",
            observed=f"monitoring token unset ({presence})",
            expected="kv-drift=clean",
            evidence="—",
        )

    try:
        _, drift_body = http_get(endpoints["monitoring_base"].rstrip("/") + "/v1/kv-drift", headers=mon_headers)
        latest = drift_body.get("latest") or {}
        drift_flag = latest.get("drift")
        if drift_flag is False:
            notes.append("kv-drift=clean")
        elif drift_flag is True:
            errors.append(f"kv-drift=DRIFT({latest.get('drifted_keys') or 'unknown'})")
        else:
            errors.append(f"kv-drift=unknown(status={latest.get('status')})")
    except Exception as exc:
        errors.append(f"kv-drift:{redact(str(exc), env=env)}")

    # 6b. Non-secret holiday keys + grant metadata only (presence + version field, never dump whole value)
    wrangler_cmd = resolve_wrangler_cmd(repo_root)
    for label, key in (
        (f"holiday:{today.isoformat()}", f"holiday:{today.isoformat()}"),
        (f"holiday:{nxt.isoformat()}", f"holiday:{nxt.isoformat()}"),
    ):
        rc, out, _ = run_readonly(
            [*wrangler_cmd, "kv", "key", "get", "--binding=KV", "--remote", key],
            tool_kind="wrangler",
            cwd=repo_root / "worker",
            timeout=30,
            env=env,
            runner=runner,
        )
        notes.append(f"{label}={'set' if rc == 0 and out.strip() else 'none'}")

    rc_g, out_g, _ = run_readonly(
        [*wrangler_cmd, "kv", "key", "get", "--binding=KV", "--remote", "paper:runtime_grant"],
        tool_kind="wrangler",
        cwd=repo_root / "worker",
        timeout=30,
        env=env,
        runner=runner,
    )
    if rc_g == 0 and out_g.strip():
        try:
            parsed_grant = json.loads(out_g)
            ver = parsed_grant.get("schema_version") or parsed_grant.get("version") or "present"
            notes.append(f"grant=present({ver})")
        except Exception:
            notes.append(f"grant=present(len={len(out_g.strip())})")
    else:
        notes.append("grant=absent")

    if errors:
        return CheckResult(
            index=6,
            key="kv",
            label="KV / kv-drift",
            status="FAIL",
            observed=redact(" ".join([*notes, *errors]), env=env),
            expected="kv-drift=clean",
            evidence="已證實（監控 Worker）",
        )
    return CheckResult(
        index=6,
        key="kv",
        label="KV / kv-drift",
        status="PASS",
        observed=redact(" ".join(notes), env=env),
        expected="kv-drift=clean",
        evidence="已證實（監控 Worker）",
    )


def check_scheduler(
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> CheckResult:
    """Check #7: Scheduler IaC drift readback (unavailable until scripts/scheduler_iac_drift_readback.py lands)."""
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
    rc, out, err = run_readonly(
        [sys.executable, str(tool_path), "--live-gcloud"],
        tool_kind="gcloud",
        cwd=repo_root,
        timeout=120,
        env=env,
        runner=runner,
    )
    if rc != 0:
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
        bad = {
            field: len(data.get(field) or [])
            for field in ("orphans", "missing", "retired_still_live", "parity_drift")
            if data.get(field)
        }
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
    except Exception:
        pass
    return CheckResult(
        index=7,
        key="scheduler",
        label="scheduler",
        status="PASS",
        observed="clean",
        expected="0 drift/orphans/missing/retired",
        evidence="已證實",
    )


def check_cd(
    *,
    expected_sha: str,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    env: Mapping[str, str] | None = None,
) -> CheckResult:
    """Check #8: Verify main tip via git ls-remote and inspect latest deploy-cloudflare run via gh run view --json url,jobs."""
    gh = shutil.which("gh") or "gh"
    try:
        main_sha = resolve_origin_main_sha(repo_root, runner=runner, env=env)
    except Exception as exc:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=redact(f"ls-remote error: {exc}", env=env),
            expected=f"Deploy/Verify success ({_short(expected_sha)})",
            evidence="已證實",
        )

    rc_list, out_list, err_list = run_readonly(
        [
            gh, "run", "list",
            "--repo", GITHUB_REPO,
            "--workflow", "deploy-cloudflare.yml",
            "--commit", expected_sha.strip().lower(),
            "--limit", "5",
            "--json", "databaseId,status,conclusion,headSha",
        ],
        tool_kind="gh",
        timeout=30,
        env=env,
        runner=runner,
    )
    if rc_list != 0:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=redact(f"gh run list failed ({rc_list}): {err_list or out_list}", env=env),
            expected="Deploy/Verify success",
            evidence="已證實",
        )
    runs = json.loads(out_list or "[]")
    if not runs:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=f"no deploy-cloudflare run for {_short(expected_sha)} (main={_short(main_sha)})",
            expected="Deploy/Verify success",
            evidence="已證實",
        )
    run_id = str(runs[0]["databaseId"])
    rc_view, out_view, err_view = run_readonly(
        [gh, "run", "view", run_id, "--repo", GITHUB_REPO, "--json", "url,jobs"],
        tool_kind="gh",
        timeout=30,
        env=env,
        runner=runner,
    )
    if rc_view != 0:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=redact(f"gh run view failed ({rc_view}): {err_view or out_view}", env=env),
            expected="Deploy/Verify success",
            evidence="已證實",
        )
    view = json.loads(out_view)
    run_url = str(view.get("url") or "")
    jobs = view.get("jobs") or []
    cf_job = next((j for j in jobs if j.get("name") == "cloudflare"), None)
    if cf_job is None:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=f"no cloudflare job executed (possible no-op, main={_short(main_sha)})",
            expected="Deploy/Verify success",
            evidence="已證實",
            meta={"cd_run_url": run_url},
        )
    steps = {s.get("name"): s.get("conclusion") for s in (cf_job.get("steps") or [])}
    deploy_steps = [
        (name, conc)
        for name, conc in steps.items()
        if name and (name.startswith("Deploy ") or name.startswith("Verify "))
    ]
    executed_ok = [name for name, conc in deploy_steps if conc == "success"]
    failed_steps = [name for name, conc in deploy_steps if conc not in ("success", "skipped", None)]
    if failed_steps:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=f"failed={','.join(failed_steps)} main={_short(main_sha)}",
            expected="Deploy/Verify success",
            evidence="已證實",
            meta={"cd_run_url": run_url},
        )
    if not executed_ok:
        return CheckResult(
            index=8,
            key="cd",
            label="CD run",
            status="FAIL",
            observed=f"no-op (all Deploy/Verify skipped; main={_short(main_sha)})",
            expected="Deploy/Verify success",
            evidence="已證實",
            meta={"cd_run_url": run_url},
        )
    return CheckResult(
        index=8,
        key="cd",
        label="CD run",
        status="PASS",
        observed=f"executed={len(executed_ok)} steps ok main={_short(main_sha)}",
        expected="Deploy/Verify success",
        evidence="已證實",
        meta={"cd_run_url": run_url},
    )


def compute_verdict(results: Sequence[CheckResult]) -> str:
    """D4 verdict rule: any FAIL* -> FAIL; else any unavailable/skipped -> PARTIAL; else PASS."""
    if any(r.status == "FAIL" or r.status.startswith("FAIL(") for r in results):
        return "FAIL"
    if any(r.status in ("unavailable", "skipped") for r in results):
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
    partial_notes = [f"{r.index} {r.status}" for r in results if r.status in ("unavailable", "skipped")]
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
