from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import time
from typing import Any
from urllib.request import Request, urlopen


def release_tag_url(service: dict[str, Any], tag: str, revision: str) -> str:
    matches = [row for row in service.get("status", {}).get("traffic", [])
               if row.get("tag") == tag and row.get("revisionName") == revision]
    if len(matches) != 1 or not str(matches[0].get("url") or "").startswith("https://"):
        raise ValueError("release_tag_revision_missing_or_mismatched")
    return matches[0]["url"]


def verify_traffic(service: dict[str, Any], revision: str) -> None:
    routed = [row for row in service.get("status", {}).get("traffic", [])
              if int(row.get("percent") or 0) > 0]
    if (sum(int(row["percent"]) for row in routed) != 100
            or any(row.get("revisionName") != revision for row in routed)):
        raise ValueError("production_traffic_not_on_exact_release_revision")


def verify_health(payload: dict[str, Any], expected: dict[str, str]) -> None:
    actual = payload.get("provenance") or {}
    if payload.get("status") != "ok" or any(actual.get(key) != value for key, value in expected.items()):
        raise ValueError("http_provenance_mismatch:" + ",".join(
            key for key, value in expected.items() if actual.get(key) != value))


def verify_paper_runtime(payload: dict[str, Any]) -> None:
    if (payload.get('schema_version') != 'canonical-serving-bundle-view-v1'
            or payload.get('status') != 'PASS'
            or payload.get('adoption_basis') != 'paper_experiment_unproven'
            or payload.get('drift_fields') != []
            or payload.get('missing_components') != []
            or payload.get('promotion_authority') is not False
            or payload.get('real_order_writes') != 0):
        raise ValueError('candidate_paper_runtime_unverified')


def verify_risk_config(payload: dict[str, Any]) -> None:
    """board#736 ③a: the Worker's GET /api/admin/risk-config view must be built from KV and need no repair.
    A KV-owned field missing or invalid there fails market risk closed (no new buys), so a release that
    verifies over it would serve a blocked runtime. Only field names (repairReasons) go into the error."""
    if (not isinstance(payload, dict) or payload.get('source') != 'kv' or payload.get('exists') is not True
            or payload.get('needsRepair') is not False or payload.get('repairReasons') != []):
        reasons = payload.get('repairReasons') if isinstance(payload, dict) else None
        raise ValueError('risk_config_needs_repair:' + json.dumps(reasons if isinstance(reasons, list) else None))


# CD-PAPER-TRANSIENT-1130 (11/29 46282694257): the live view answered 200 + FAIL
# canonical_serving_authority_unverified once at before-traffic and PASSed when re-read. That reason is the
# router's exception fallback: it can be a transient read failure, or a persistent state change raised as an
# exception (active8_nav_*_changed and the like) rather than reported as drift. Either way it is re-read with
# backoff, as are a 429/5xx and a transport error; a persistent one fails every read and still stops. A drift,
# INSUFFICIENT or any other answer is returned at once, and the caller's checks run on the last answer unchanged.
PAPER_READ_ATTEMPTS = 3
PAPER_READ_BACKOFF_S = (10.0, 30.0)
PAPER_UNREAD_REASON = 'canonical_serving_authority_unverified'
PAPER_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


def paper_read_transient(result: dict[str, Any], *, retry_unread: bool = True) -> bool:
    body = result.get('body')
    if result.get('http_status') in PAPER_RETRY_STATUS:
        return True
    return (retry_unread and result.get('http_status') == 200 and isinstance(body, dict)
            and body.get('status') == 'FAIL' and body.get('reason') == PAPER_UNREAD_REASON
            and not body.get('drift_fields'))


def paper_attempt_record(attempt: int, result: dict[str, Any] | None = None, error: BaseException | None = None) -> dict:
    """What a receipt keeps of one read: status, verdict, reason and the router's error class/code."""
    if error is not None:
        return {'attempt': attempt, 'error_type': type(error).__name__}
    body = result.get('body')
    if not isinstance(body, dict):
        return {'attempt': attempt, 'http_status': result.get('http_status'), 'body_type': type(body).__name__}
    return {'attempt': attempt, 'http_status': result.get('http_status'),
            **{key: body.get(key) for key in ('status', 'reason', 'error_type', 'error_code', 'missing_components')},
            'drift_fields': [row.get('field') if isinstance(row, dict) else row for row in body.get('drift_fields') or []]}


PAPER_VERDICT_KEYS = ('schema_version', 'adoption_basis', 'promotion_authority', 'real_order_writes')


def paper_final_summary(result: dict[str, Any], attempts: list) -> dict:
    """The answer the checks actually ran on (not an earlier retried read), compact for a receipt error.
    attempt = how many reads it took: the non-PASS reads recorded, plus the final one when it was a PASS."""
    body = result.get('body')
    passed = result.get('http_status') == 200 and isinstance(body, dict) and body.get('status') == 'PASS'
    summary = paper_attempt_record(len(attempts) + passed, result)
    if isinstance(body, dict):
        summary.update({key: body.get(key) for key in PAPER_VERDICT_KEYS})
    return {key: value for key, value in summary.items() if value not in (None, [])}


def read_paper_runtime(fetch, *, retry_unread: bool = True, sleep=time.sleep, attempts: list | None = None) -> dict:
    """fetch() -> {'http_status', 'body'}. Returns the PASS or the last answer; re-raises the last transport
    error. Every non-PASS answer is appended to attempts so a stop can be traced to its cause."""
    import httpx
    for attempt in range(PAPER_READ_ATTEMPTS):
        last = attempt == PAPER_READ_ATTEMPTS - 1
        try:
            result = fetch()
        except httpx.TransportError as error:
            if attempts is not None:
                attempts.append(paper_attempt_record(attempt + 1, error=error))
            if last:
                raise
        else:
            body = result.get('body')
            if result.get('http_status') == 200 and isinstance(body, dict) and body.get('status') == 'PASS':
                return result
            if attempts is not None:
                attempts.append(paper_attempt_record(attempt + 1, result))
            if last or not paper_read_transient(result, retry_unread=retry_unread):
                return result
        sleep(PAPER_READ_BACKOFF_S[attempt])
    raise AssertionError('unreachable')


def verify_modal_runtime(payload: dict[str, Any], source_sha: str) -> dict:
    import sys
    from pathlib import Path
    controller = str(Path(__file__).resolve().parents[1] / 'ml-controller')
    if controller not in sys.path:
        sys.path.insert(0, controller)
    from services.pipeline_runtime_preflight import validate_modal_provenance
    return validate_modal_provenance(payload, source_sha)


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify actual Cloud Run release traffic and HTTP provenance")
    parser.add_argument("mode", choices=["tag-url", "traffic", "health", "paper", "modal", "inventory"])
    parser.add_argument('--image')
    parser.add_argument("--service")
    parser.add_argument("--region", default="asia-east1")
    parser.add_argument("--revision")
    parser.add_argument("--tag")
    parser.add_argument("--url")
    parser.add_argument("--source-sha")
    parser.add_argument("--tree-sha")
    parser.add_argument("--branch")
    parser.add_argument("--scheduler-sha")
    parser.add_argument("--token-secret")
    args = parser.parse_args()
    if args.mode == 'inventory':
        if not args.image or not args.source_sha or not args.service:
            parser.error('inventory requires --image, --source-sha and --service')
        from application_job_inventory import read_live_inventory, verify_inventory
        gcloud=shutil.which('gcloud.cmd') or shutil.which('gcloud')
        def gc(*argv):
            return subprocess.check_output([gcloud,*argv],timeout=60)
        env,jobs=read_live_inventory(gc,region=args.region,service=args.service)
        verified=verify_inventory(controller_env=env,live_jobs=jobs,expected_image=args.image,expected_sha=args.source_sha)
        print(json.dumps({'status':'verified','jobs':verified}))
        return
    if args.mode == 'modal':
        if not args.source_sha:
            parser.error('modal verification requires the exact target --source-sha')
        import modal
        value = modal.Function.from_name('stockvision-ml', 'deployment_provenance').remote()
        verify_modal_runtime(value, args.source_sha)
        print('Modal runtime: exact pipeline source verified; no model invoked')
        return
    if args.mode == 'paper':
        if not args.url or not args.token_secret or ':' not in args.token_secret:
            parser.error('paper URL and controller token secret name:version are required')
        name, version = args.token_secret.rsplit(':', 1)
        gcloud = shutil.which('gcloud.cmd') or shutil.which('gcloud')
        token = subprocess.check_output([gcloud, 'secrets', 'versions', 'access', version,
                                        '--secret=' + name], text=True, encoding='utf-8').strip()
        request = Request(args.url.rstrip('/') + '/research_validation/production_bundle',
                          headers={'X-Controller-Token': token})
        for attempt in range(6):
            try:
                with urlopen(request, timeout=120) as response:
                    verify_paper_runtime(json.load(response))
                print('Cloud Run Paper runtime: exact configuration, no drift, no live authority')
                return
            except Exception:
                if attempt == 5:
                    raise
                time.sleep(5)
        return
    if args.mode in {"tag-url", "traffic"}:
        if not args.service or not args.revision:
            parser.error("service and revision are required")
        gcloud = shutil.which("gcloud.cmd") or shutil.which("gcloud")
        service = json.loads(subprocess.check_output(
            [gcloud, "run", "services", "describe", args.service,
             "--region=" + args.region, "--format=json"], text=True, encoding="utf-8"))
        if args.mode == "tag-url":
            print(release_tag_url(service, args.tag, args.revision))
        else:
            verify_traffic(service, args.revision)
            print("Cloud Run traffic: exact release revision verified")
        return
    expected = {"sourceSha": args.source_sha, "sourceTreeSha": args.tree_sha,
                "sourceBranch": args.branch, "schedulerManifestSha256": args.scheduler_sha}
    if not args.url or any(not value for value in expected.values()):
        parser.error("health URL and all provenance fields are required")
    for attempt in range(6):
        try:
            with urlopen(args.url.rstrip("/") + "/health", timeout=30) as response:
                verify_health(json.load(response), expected)
            print("Cloud Run HTTP provenance: exact source/tree/branch/scheduler verified")
            return
        except Exception:
            if attempt == 5:
                raise
            time.sleep(5)


if __name__ == "__main__":
    main()
