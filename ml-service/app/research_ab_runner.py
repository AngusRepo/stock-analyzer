"""Research A/B arm runner (app.research_arms): the Modal-side orchestration and pairwise report.

Spawned by walk_forward_orchestrator after the formal OOF manifest is published. It

1. waits until the formal monthly full-fit is settled (the cohort's candidate bundle is sealed, or the
   sealed roster selection / OOF checks say no full-fit will run), so a research L4 never competes with
   a formal full-fit for the workspace's GPUs; a formal run still unsettled at the deadline (or at the
   optional max_wait_s) trains nothing and every job is recorded skipped_formal_not_settled;
2. trains every (arm, fold) in registry order (whole arms first) on the arm's own Modal function, at most
   gpu_parallel / cpu_parallel / timexer_parallel at a time (TimeXer arms stay in registry order; inside an arm its
   folds start longest first, by the same cohort's formal TimeXer fold elapsed_s; registry order when the formal
   manifest does not give all of them), each under the run's hard deadline (cancelled at the
   deadline). A market arm (app.research_market_arms) gets the conditioner built once from the cohort's sealed
   capture after the gate; an arm whose block cannot be built is recorded failed and never trained;
3. writes one receipt per (arm, fold) and a pairwise report (arm vs its formal family's fold OOF), all
   under research_ab/<cohort_id>/. A failure, timeout or cancellation is a receipt, never an exception.

Nothing here reads or writes the OOF manifest, the roster selection, full-fit, the bundle or any pointer.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import math
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

import numpy as np

from . import research_arms

RECEIPT_SCHEMA = "research-arm-fold-receipt-v1"
REPORT_SCHEMA = "research-ab-modal-report-v1"
RUN_SCHEMA = "research-ab-run-v1"
DEFAULT_GPU_PARALLEL = 2
DEFAULT_CPU_PARALLEL = 4
# TimeXer market arms: 14 folds of ~1-1.7 h each. Four L4s finish them in ~4 rounds (the formal full-fit has
# settled before any research input starts, so its L4s are free); modal_app.train_research_arm_timexer caps it.
DEFAULT_TIMEXER_PARALLEL = 4
# How long the runner waits for the formal full-fit to settle (the 11/9 core4 cohort: OOF checks sealed
# 04:23Z, bundle 12:21Z): up to the deadline. Unsettled, nothing trains.
DEFAULT_MAX_WAIT_S = float("inf")
# Rollout window: Monday-Friday 12:00-23:00 TW (04:00-15:00 UTC), the span in which a post-close Modal
# rollout may run (release_idle refuses one while any Modal function has a running input). No research input
# (this orchestrator included) is ever running inside it: the run's hard stop is the next window start after
# spawn, capped at spawn + DEFAULT_RUNTIME_S (Modal caps a function at 24 h); a run spawned inside a window
# stops at once. A fold starts only when its function's timeout (research_arms.function_timeout_s) still fits
# before the stop, so even an input the runner lost ends by then. Holidays are not looked up: a holiday only makes the stop earlier than needed.
DEFAULT_RUNTIME_S = 22 * 3600
ROLLOUT_WINDOW_UTC = (4, 15)  # [start hour, end hour) UTC, Monday-Friday
LAUNCH_MARGIN_S = 300         # spawn + queue + cold start, on top of the function timeout
SPAWN_TIMEOUT_S = 120
POLL_S = 120
CANCEL_TIMEOUT_S = 60
BUNDLE_PREFIX = "r33/monthly_candidates"
SEALED_CHECKS = ("leakage", "inversion", "tail_guard")
TIE_ATOL = 1e-7
TIE_FLAG_SHARE = 0.01
TIE_FLAG_ROWS = 20
TOP_FRACTION = 0.10
HAC_LAGS = 4
Z90 = 1.6448536269514722


def in_rollout_window(t: float) -> bool:
    at = datetime.fromtimestamp(t, tz=timezone.utc)
    return at.weekday() < 5 and ROLLOUT_WINDOW_UTC[0] <= at.hour < ROLLOUT_WINDOW_UTC[1]


def default_deadline(start: float) -> float:
    """The next rollout-window start after `start` (start itself when inside one), capped at
    start + DEFAULT_RUNTIME_S."""
    from datetime import timedelta
    if in_rollout_window(start):
        return start
    at = datetime.fromtimestamp(start, tz=timezone.utc)
    nxt = at.replace(hour=ROLLOUT_WINDOW_UTC[0], minute=0, second=0, microsecond=0)
    while nxt <= at or nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return min(nxt.timestamp(), start + DEFAULT_RUNTIME_S)


def _now_iso(clock: Callable[[], float]) -> str:
    return datetime.fromtimestamp(clock(), tz=timezone.utc).isoformat()


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False).encode("utf-8")


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (np.floating, float)):
        v = float(value)
        return v if math.isfinite(v) else None
    if isinstance(value, np.integer):
        return int(value)
    return value


def _existing_ready(bucket, path: str) -> tuple[bool, int | None]:
    """(the object is a ready receipt, its generation); (False, None) when there is no object."""
    blob = bucket.get_blob(path)
    if blob is None:
        return False, None
    generation = int(blob.generation)
    try:
        status = json.loads(blob.download_as_bytes(if_generation_match=generation)).get("status")
    except ValueError:  # an unreadable receipt is not ready
        status = None
    return status == "ready", generation


def _put(bucket, path: str, payload: dict, *, once: bool = False) -> None:
    """once=True (a ready receipt): an existing ready receipt wins and is never overwritten; any other existing
    object (an earlier run's cancelled/failed receipt) is replaced on its generation, so a concurrent writer
    loses cleanly. If that generation moved, the object is re-read once: ready now, it is kept; else this raises."""
    body = _canonical(_jsonable(payload))
    blob = bucket.blob(path)
    if once:
        try:
            blob.upload_from_string(body, content_type="application/json", if_generation_match=0)
            return
        except Exception as exc:  # noqa: BLE001 - an object exists (or the write failed): decide on it
            ready, generation = _existing_ready(bucket, path)
            if ready:
                return
            if generation is None:
                raise exc
        try:
            blob.upload_from_string(body, content_type="application/json", if_generation_match=generation)
        except Exception:  # noqa: BLE001 - the generation moved (or the write failed): re-read once
            if not _existing_ready(bucket, path)[0]:
                raise
        return
    blob.upload_from_string(body, content_type="application/json")


def _get(bucket, path: str) -> dict | None:
    blob = bucket.blob(path)
    if not blob.exists():
        return None
    return json.loads(blob.download_as_bytes())


def receipt_path(cohort_id: str, alias: str, fold_id: str) -> str:
    return f"{research_arms.cohort_prefix(cohort_id)}/receipts/{alias.lower()}/{fold_id}.json"


def report_path(cohort_id: str) -> str:
    return f"{research_arms.cohort_prefix(cohort_id)}/report_modal.json"


def run_path(cohort_id: str) -> str:
    return f"{research_arms.cohort_prefix(cohort_id)}/run.json"


# ------------------------------------------------------------------------------------------------ gate
def full_fit_settled(bucket, cohort_id: str) -> str | None:
    """Why the formal full-fit of this cohort can no longer need a GPU, or None while it may."""
    prefix = f"{BUNDLE_PREFIX}/{cohort_id}"
    if bucket.blob(prefix + "/bundle.json").exists():
        return "bundle_sealed"
    selection = _get(bucket, prefix + "/roster_selection.json")
    if selection is not None and selection.get("status") != "selected":
        return "roster_selection_fail_closed"
    checks = _get(bucket, prefix + "/oof_checks.json")
    sealed = ((checks or {}).get("result") or {}).get("checks") or {}
    if checks is not None and not all((sealed.get(k) or {}).get("passed") is True for k in SEALED_CHECKS):
        return "oof_checks_failed"
    return None


async def wait_for_formal(bucket, cohort_id: str, *, max_wait_s: float, deadline: float,
                          clock: Callable[[], float], sleep: Callable[[float], Awaitable[Any]]) -> dict:
    started = clock()
    while True:
        reason = full_fit_settled(bucket, cohort_id)
        if reason:
            return {"status": "settled", "reason": reason, "waited_s": round(clock() - started, 1)}
        if clock() - started >= max_wait_s or clock() >= deadline:
            return {"status": "max_wait_elapsed", "reason": None, "waited_s": round(clock() - started, 1)}
        await sleep(min(POLL_S, max(1.0, deadline - clock())))


# ------------------------------------------------------------------------------------------------ jobs
def timexer_launch_order(jobs: list[dict], manifest: dict | None) -> tuple[list[int], dict]:
    """Start order (indices into jobs): every non-TimeXer job in registry order, then the TimeXer jobs arm by arm in
    registry order (whole arms first, so a deadline still leaves the earlier arms complete), each arm's folds longest
    first (LPT) by the formal manifest's TimeXer elapsed_s for the same fold (a tie keeps registry order). A fold
    length is set by early stopping, so the same cohort's formal fold is the only estimate; without one for every
    TimeXer fold the TimeXer jobs keep registry order. Only the start order changes: payloads, receipts and the
    report order are the jobs' own."""
    timexer = [i for i, job in enumerate(jobs) if job["function"] == research_arms.TIMEXER_FUNCTION]
    rest = [i for i, job in enumerate(jobs) if job["function"] != research_arms.TIMEXER_FUNCTION]
    if not timexer:
        return rest, {"source": "no_timexer_jobs"}
    elapsed: dict[str, float] = {}
    for window in (manifest or {}).get("windows") or []:
        value = ((window or {}).get("TimeXer_result") or {}).get("elapsed_s") if isinstance(window, dict) else None
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0:
            elapsed[f"w{window.get('window_id')}"] = float(value)
    missing = sorted({jobs[i]["fold_id"] for i in timexer if jobs[i]["fold_id"] not in elapsed})
    if missing:
        return rest + timexer, {"source": "registry_order", "reason": "formal_timexer_elapsed_missing",
                                "missing_folds": missing}
    arm_rank: dict[str, int] = {}
    for i in timexer:
        arm_rank.setdefault(jobs[i]["alias"], len(arm_rank))
    ordered = sorted(timexer, key=lambda i: (arm_rank[jobs[i]["alias"]], -elapsed[jobs[i]["fold_id"]], i))
    return rest + ordered, {"source": "formal_manifest_timexer_elapsed_s",
                            "fold_elapsed_s": {fold: elapsed[fold] for fold in sorted({jobs[i]["fold_id"] for i in timexer})},
                            "order": [f"{jobs[i]['alias']}/{jobs[i]['fold_id']}" for i in ordered]}


def plan(request: dict) -> list[dict]:
    """(arm, fold) jobs in registry order, whole arms first."""
    arms = research_arms.validate_registry()
    names = [name for name in research_arms.RESEARCH_ARMS if name in set(request.get("arms") or [])]
    families = request.get("family_payloads") or {}
    jobs = []
    for alias in names:
        arm = arms[alias]
        for fold_payload in request.get("fold_payloads") or []:
            payload = research_arms.arm_payload(fold_payload, alias, family_payload=families.get(arm.base_model) or {})
            jobs.append({"alias": alias, "fold_id": str(fold_payload["fold_id"]), "function": arm.modal_function,
                         "payload": payload})
    return jobs


def _receipt(job: dict, *, cohort_id: str, status: str, started: float, clock, **fields) -> dict:
    arm = research_arms.RESEARCH_ARMS[job["alias"]]
    return {"schema_version": RECEIPT_SCHEMA, "cohort_id": cohort_id, "alias": job["alias"], "fold_id": job["fold_id"],
            "base_model": arm.base_model, "compare_to": arm.paired_with,
            **({"market_arm": arm.market_arm} if arm.market_arm else {}),
            "modal_function": job["function"], "status": status, "elapsed_s": round(clock() - started, 1),
            "finished_at": _now_iso(clock), **fields}


def market_conditioners(jobs: list[dict], blocks) -> dict[str, tuple[dict | None, str | None]]:
    """alias -> (conditioner, refusal) for every market arm among the jobs."""
    from .research_market_arms import conditioner_for
    out = {}
    for job in jobs:
        arm = research_arms.RESEARCH_ARMS[job["alias"]]
        if arm.market_arm and arm.alias not in out:
            out[arm.alias] = conditioner_for(arm.base_model, arm.market_arm, blocks)
    return out


def _blocks_summary(blocks) -> dict:
    if not isinstance(blocks, dict) or blocks.get("error"):
        return {"error": (blocks or {}).get("error") if isinstance(blocks, dict) else "invalid"}
    return {name: ({"error": block.get("error")} if block.get("error") else
                   {"block_sha256": block.get("block_sha256"), "days": len(block.get("values") or {})})
            for name, block in blocks.items() if isinstance(block, dict)}


def result_receipt_fields(result: Any) -> dict:
    """status ready only with an OOF artifact under the research prefix named for the arm."""
    if isinstance(result, BaseException):
        return {"status": "failed", "error": f"{type(result).__name__}:{str(result)[:500]}"}
    result = result if isinstance(result, dict) else {}
    artifact = result.get("oof_artifact") if isinstance(result.get("oof_artifact"), dict) else {}
    if result.get("error") or not artifact.get("path"):
        return {"status": "failed", "error": str(result.get("error") or "oof_artifact_missing")[:2000]}
    if not str(artifact["path"]).startswith(research_arms.RESEARCH_PREFIX + "/"):
        return {"status": "failed", "error": f"oof_artifact_outside_research_prefix:{artifact['path']}"}
    metadata = result.get("metadata") if isinstance(result.get("metadata"), dict) else {}
    return {"status": "ready", "oof_artifact": artifact["path"], "artifact_checksum": artifact.get("payload_checksum"),
            "oos_ic": result.get("oos_ic") if result.get("oos_ic") is not None else (result.get("metrics") or {}).get("oos_ic"),
            "trainer_elapsed_s": result.get("elapsed_s"), "container_elapsed_s": result.get("container_elapsed_s"),
            "dead_zone_share": (metadata.get("metrics") or {}).get("dead_zone_share"),
            "scale_fallback": (metadata.get("feature_standardization") or {}).get("scale_fallback"),
            "runtime_packages": metadata.get("runtime_packages"),
            **({"research_market": result["research_market"]} if result.get("research_market") else {})}


async def _run_job(job: dict, *, launch, cohort_id: str, bucket, deadline: float, clock,
                   blocked: str | None = None, refused: str | None = None) -> dict:
    """One (arm, fold): spawn, wait until the deadline, cancel past it. Writes and returns its receipt.
    `blocked` (the formal full-fit never settled) and `refused` (a market arm whose block is unavailable) record
    the job without starting it."""
    started = clock()
    call = None
    try:
        if blocked:
            fields = {"status": "skipped_formal_not_settled", "error": blocked}
        elif refused:
            fields = {"status": "failed", "error": refused}
        elif deadline - clock() < research_arms.function_timeout_s(job["function"]) + LAUNCH_MARGIN_S:
            fields = {"status": "skipped_deadline", "error": "function_timeout_does_not_fit_before_deadline"}
        else:
            call = await asyncio.wait_for(launch(job["function"], job["payload"]), SPAWN_TIMEOUT_S)
            result = await asyncio.wait_for(call.get.aio(), max(1.0, deadline - CANCEL_TIMEOUT_S - clock()))
            fields = result_receipt_fields(result)
    except asyncio.TimeoutError:
        fields = {"status": "timeout_deadline", "error": "hard_deadline_reached"}
    except asyncio.CancelledError:
        fields = {"status": "cancelled", "error": "runner_cancelled"}
    except Exception as exc:  # noqa: BLE001 - a lost input (preemption, OOM) is this job's failure only
        fields = result_receipt_fields(exc)
    if fields["status"] in {"timeout_deadline", "cancelled"} and call is not None:
        try:
            await asyncio.wait_for(call.cancel.aio(terminate_containers=True), CANCEL_TIMEOUT_S)
        except Exception as exc:  # noqa: BLE001
            fields["cancel_error"] = f"{type(exc).__name__}:{str(exc)[:200]}"
    receipt = _receipt(job, cohort_id=cohort_id, started=started, clock=clock, **fields)
    try:
        _put(bucket, receipt_path(cohort_id, job["alias"], job["fold_id"]), receipt, once=receipt["status"] == "ready")
    except Exception as exc:  # noqa: BLE001 - the report still carries it
        receipt["receipt_write_error"] = f"{type(exc).__name__}:{str(exc)[:200]}"
    return receipt


async def run(request: dict, *, bucket, launch, clock: Callable[[], float] = time.time,
              sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep, load_family_oof=None,
              market_blocks: Callable[[list[str]], Awaitable[dict]] | None = None) -> dict:
    """The whole research run. `launch(function_name, payload)` awaits a spawned call handle
    (.get.aio(), .cancel.aio(terminate_containers=True)); `market_blocks(base_models)` awaits the cohort's
    market blocks (app.research_market_arms.build_blocks), called once, after the gate, only when a market arm
    is planned."""
    cohort_id = str(request["cohort_id"])
    t0 = clock()
    # From the spawn, not this start: an input that queued behind another cohort gets no fresh window.
    deadline = default_deadline(min(t0, float(request.get("spawned_at") or t0)))
    if request.get("research_arms_deadline_utc"):  # can only bring the stop earlier
        deadline = min(deadline, datetime.fromisoformat(
            str(request["research_arms_deadline_utc"]).replace("Z", "+00:00")).timestamp())
    run_record = {"schema_version": RUN_SCHEMA, "cohort_id": cohort_id, "manifest_path": request.get("manifest_path"),
                  "manifest_checksum": request.get("manifest_checksum"), "arms": list(request.get("arms") or []),
                  "started_at": _now_iso(clock), "deadline_utc": datetime.fromtimestamp(deadline, tz=timezone.utc).isoformat(),
                  "runtime_packages": research_arms.runtime_packages()}
    try:  # what a manual rerun spawns again (ready receipts are reused, never retrained)
        _put(bucket, f"{research_arms.cohort_prefix(cohort_id)}/request.json",  # a rerun gets its own window
             {k: v for k, v in request.items() if k != "spawned_at"})
    except Exception:  # noqa: BLE001
        pass
    _put(bucket, run_path(cohort_id), {**run_record, "status": "waiting_for_formal_full_fit"})
    gate = await wait_for_formal(bucket, cohort_id, max_wait_s=float(request.get("research_arms_max_wait_s") or DEFAULT_MAX_WAIT_S),
                                 deadline=deadline - research_arms.FUNCTION_TIMEOUT_S - LAUNCH_MARGIN_S,
                                 clock=clock, sleep=sleep)
    run_record["formal_gate"] = gate
    # A research GPU never competes with a formal full-fit that may still need one: no settled
    # formal run, no training (every job is recorded skipped and the report is partial).
    blocked = None if gate["status"] == "settled" else "formal_full_fit_not_settled"
    jobs = plan(request)
    conditioners: dict[str, tuple[dict | None, str | None]] = {}
    market_bases = sorted({research_arms.RESEARCH_ARMS[job["alias"]].base_model for job in jobs
                           if research_arms.RESEARCH_ARMS[job["alias"]].market_arm})
    if market_bases and not blocked:
        try:
            if market_blocks is None:
                raise RuntimeError("market_blocks_builder_missing")
            blocks = await market_blocks(market_bases)
        except Exception as exc:  # noqa: BLE001 - only the market arms depend on it
            blocks = {"error": f"{type(exc).__name__}:{str(exc)[:300]}"}
        conditioners = market_conditioners(jobs, blocks)
        run_record["market_blocks"] = _blocks_summary(blocks)
    _put(bucket, run_path(cohort_id), {**run_record, "status": "training", "jobs": len(jobs)})
    limits = {research_arms.GPU_FUNCTION: asyncio.Semaphore(int(request.get("research_arms_gpu_parallel") or DEFAULT_GPU_PARALLEL)),
              research_arms.CPU_FUNCTION: asyncio.Semaphore(DEFAULT_CPU_PARALLEL),
              research_arms.TIMEXER_FUNCTION: asyncio.Semaphore(
                  int(request.get("research_arms_timexer_parallel") or DEFAULT_TIMEXER_PARALLEL))}

    async def one(job: dict) -> dict:
        try:
            existing = _get(bucket, receipt_path(cohort_id, job["alias"], job["fold_id"]))
        except Exception:  # noqa: BLE001
            existing = None
        if existing and existing.get("status") == "ready":
            return {**existing, "reused": True}
        conditioner, refused = conditioners.get(job["alias"], (None, None))
        if conditioner is not None:  # what a market arm's trainer reads; never in the stored request
            job = {**job, "payload": {**job["payload"], research_arms.MARKET_PAYLOAD_KEY: conditioner}}
        async with limits[job["function"]]:
            return await _run_job(job, launch=launch, cohort_id=cohort_id, bucket=bucket, deadline=deadline, clock=clock,
                                  blocked=blocked, refused=refused)
    try:  # ordering only; an unreadable manifest keeps registry order
        formal_manifest = _get(bucket, str(request["manifest_path"])) if request.get("manifest_path") else None
    except Exception as exc:  # noqa: BLE001
        formal_manifest, run_record["timexer_order_error"] = None, f"{type(exc).__name__}:{str(exc)[:200]}"
    launch_order, run_record["timexer_order"] = timexer_launch_order(jobs, formal_manifest)
    # Tasks start (and queue on their function's semaphore) in launch order; outcomes stay in jobs order.
    started = {i: asyncio.ensure_future(one(jobs[i])) for i in launch_order}
    outcomes = await asyncio.gather(*[started[i] for i in range(len(jobs))], return_exceptions=True)
    receipts = [o if isinstance(o, dict) else _receipt(job, cohort_id=cohort_id, status="failed", started=t0, clock=clock,
                                                        error=f"runner:{type(o).__name__}:{str(o)[:300]}")
                for job, o in zip(jobs, outcomes)]
    try:
        report = build_report(request, receipts, bucket=bucket, load_family_oof=load_family_oof)
    except Exception as exc:  # noqa: BLE001 - the receipts stand; the report says why it is missing
        report = {"schema_version": REPORT_SCHEMA, "cohort_id": cohort_id,
                  "error": f"report:{type(exc).__name__}:{str(exc)[:500]}", "receipts": receipts}
    report.update(run={**run_record, "finished_at": _now_iso(clock), "elapsed_s": round(clock() - t0, 1),
                       # A ready receipt whose OOF cannot be read (missing object, checksum) is partial too.
                       "partial": (any(r.get("status") != "ready" for r in receipts) or "error" in report
                                   or any(arm.get("errors") for arm in (report.get("arms") or {}).values()))})
    _put(bucket, report_path(cohort_id), report)
    _put(bucket, run_path(cohort_id), {**run_record, "status": "reported", "report": report_path(cohort_id),
                                       "receipt_status": _count(receipts)})
    return {"status": "reported", "report": report_path(cohort_id), "receipt_status": _count(receipts)}


def _count(receipts: list[dict]) -> dict:
    out: dict[str, int] = {}
    for receipt in receipts:
        out[receipt.get("status", "unknown")] = out.get(receipt.get("status", "unknown"), 0) + 1
    return out


# ------------------------------------------------------------------------------------------------ report
def load_oof(bucket, path: str, checksum: str | None) -> dict:
    from .oof_npz_safe import load_oof_npz

    raw = bucket.blob(path).download_as_bytes()
    if checksum and hashlib.sha256(raw).hexdigest() != str(checksum).removeprefix("sha256:"):
        raise ValueError(f"research_oof_checksum_mismatch:{path}")
    data = load_oof_npz(raw, legacy=True)
    return {"dates": [str(d)[:10] for d in np.asarray(data["dates"]).reshape(-1)],
            "symbols": [str(s) for s in np.asarray(data["symbols"]).reshape(-1)],
            "scores": np.asarray(data["raw_scores"], dtype=float).reshape(-1),
            "targets": np.asarray(data["targets"], dtype=float).reshape(-1),
            "metadata": json.loads(str(data["metadata"].item()))}


def _manifest_family_oof(bucket, manifest_path: str):
    manifest = json.loads(bucket.blob(manifest_path).download_as_bytes())

    def load(model: str, fold_id: str) -> dict | None:
        for window in manifest.get("windows") or []:
            if f"w{window['window_id']}" == fold_id:
                metric = (window.get("model_metrics") or {}).get(model) or {}
                if metric.get("status") != "ready" or not metric.get("oof_artifact"):
                    return None
                return load_oof(bucket, str(metric["oof_artifact"]), metric.get("artifact_checksum"))
        return None
    return load


def _rank(values: np.ndarray) -> np.ndarray:
    from scipy.stats import rankdata
    return rankdata(values, method="average")


def _spearman(x: np.ndarray, y: np.ndarray) -> float | None:
    if len(x) < 3:
        return None
    rx, ry = _rank(x), _rank(y)
    if np.std(rx) == 0 or np.std(ry) == 0:
        return None
    return float(np.corrcoef(rx, ry)[0, 1])


def _max_same_share(scores: np.ndarray) -> tuple[float, int]:
    if not len(scores):
        return 0.0, 0
    ordered = np.sort(scores)
    starts = np.flatnonzero(np.diff(ordered) > TIE_ATOL) + 1
    block = int(np.diff(np.concatenate(([0], starts, [len(ordered)]))).max())
    return block / len(scores), block


def hac(values) -> dict:
    """Mean, Newey-West se (HAC_LAGS) and the 90% bounds of a daily series."""
    x = np.asarray([v for v in values if v is not None and math.isfinite(v)], dtype=float)
    n = len(x)
    if n < 3:
        return {"n": n, "mean": float(x.mean()) if n else None, "se": None, "hac90_lower": None, "hac90_upper": None}
    d = x - x.mean()
    var = float(d @ d) / n
    for lag in range(1, min(HAC_LAGS, n - 1) + 1):
        var += 2 * (1 - lag / (HAC_LAGS + 1)) * float(d[lag:] @ d[:-lag]) / n
    se = math.sqrt(max(var, 0.0) / n)
    return {"n": n, "mean": float(x.mean()), "se": se, "hac90_lower": float(x.mean()) - Z90 * se,
            "hac90_upper": float(x.mean()) + Z90 * se}


def daily_metrics(oof: dict, keep: set | None = None) -> dict[str, dict]:
    """Per signal date: IC, top-decile net target, its excess over the day mean, the largest tie block."""
    by_day: dict[str, list[int]] = {}
    for i, (d, s) in enumerate(zip(oof["dates"], oof["symbols"])):
        if keep is None or (d, s) in keep:
            by_day.setdefault(d, []).append(i)
    out = {}
    for day, idx in sorted(by_day.items()):
        idx = np.asarray(idx)
        score, target = oof["scores"][idx], oof["targets"][idx]
        ok = np.isfinite(score) & np.isfinite(target)
        score, target = score[ok], target[ok]
        if len(score) < 3:
            continue
        k = max(1, int(round(len(score) * TOP_FRACTION)))
        top = np.argsort(-score, kind="mergesort")[:k]
        share, rows = _max_same_share(score)
        out[day] = {"ic": _spearman(score, target), "rows": int(len(score)),
                    "top_net_mean": float(target[top].mean()), "top_excess": float(target[top].mean() - target.mean()),
                    "max_same_share": share, "max_same_rows": rows}
    return out


def summarize(days: dict[str, dict]) -> dict:
    ics = [d["ic"] for d in days.values() if d["ic"] is not None]
    shares = [d["max_same_share"] for d in days.values()]
    return {"days": len(days), "rows": int(sum(d["rows"] for d in days.values())),
            "daily_ic": hac(ics), "ic_hit_rate": (sum(ic > 0 for ic in ics) / len(ics)) if ics else None,
            "top_decile_net": hac([d["top_net_mean"] for d in days.values()]),
            "top_decile_excess": hac([d["top_excess"] for d in days.values()]),
            "tie_max_share_mean": float(np.mean(shares)) if shares else None,
            "tie_max_share_max": float(np.max(shares)) if shares else None,
            "tie_flagged_days": sum(d["max_same_share"] > TIE_FLAG_SHARE and d["max_same_rows"] >= TIE_FLAG_ROWS
                                    for d in days.values())}


def paired(arm_days: dict, base_days: dict) -> dict:
    common = sorted(set(arm_days) & set(base_days))
    diff = [arm_days[d]["ic"] - base_days[d]["ic"] for d in common
            if arm_days[d]["ic"] is not None and base_days[d]["ic"] is not None]
    excess = [arm_days[d]["top_excess"] - base_days[d]["top_excess"] for d in common]
    return {"common_days": len(common), "ic_diff": hac(diff),
            "ic_diff_arm_wins_share": (sum(x > 0 for x in diff) / len(diff)) if diff else None,
            "top_decile_excess_diff": hac(excess)}


def build_report(request: dict, receipts: list[dict], *, bucket, load_family_oof=None) -> dict:
    """Pairwise arm vs formal family on the fold OOF: own rows, and the rows both scored (an arm whose data
    transform drops rows, e.g. ETFs, is compared on the intersection too). A fold missing either side is
    listed, never fatal."""
    load_family_oof = load_family_oof or _manifest_family_oof(bucket, str(request["manifest_path"]))
    arms = research_arms.validate_registry()
    out: dict[str, Any] = {"schema_version": REPORT_SCHEMA, "cohort_id": request["cohort_id"],
                           "manifest_path": request.get("manifest_path"),
                           "manifest_checksum": request.get("manifest_checksum"),
                           "metric_notes": {"target": "fold OOF target_return (manifest target semantic, net of the "
                                                      "canonical round trip)", "top_fraction": TOP_FRACTION,
                                            "hac_lags": HAC_LAGS, "tie_atol": TIE_ATOL,
                                            "tie_flag": {"share_gt": TIE_FLAG_SHARE, "rows_ge": TIE_FLAG_ROWS}},
                           "arms": {}}
    by_arm: dict[str, list[dict]] = {}
    for receipt in receipts:
        by_arm.setdefault(receipt["alias"], []).append(receipt)
    family_cache: dict[tuple[str, str], dict | None] = {}
    for alias, rows in by_arm.items():
        arm = arms[alias]
        entry: dict[str, Any] = {"item": arm.item, "description": arm.description, "base_model": arm.base_model,
                                 "compare_to": arm.paired_with, "payload_config": arm.payload_config,
                                 "data_transform": arm.data_transform, "market_arm": arm.market_arm,
                                 "folds": {r["fold_id"]: {k: r.get(k) for k in (
                                     "status", "error", "elapsed_s", "oos_ic", "dead_zone_share", "oof_artifact",
                                     "artifact_checksum")} for r in rows}}
        arm_all: dict[str, dict] = {}
        base_all: dict[str, dict] = {}
        arm_common: dict[str, dict] = {}
        base_common: dict[str, dict] = {}
        errors = []
        for receipt in sorted(rows, key=lambda r: r["fold_id"]):
            if receipt.get("status") != "ready":
                continue
            try:
                arm_oof = load_oof(bucket, receipt["oof_artifact"], receipt.get("artifact_checksum"))
                key = (arm.paired_with, receipt["fold_id"])
                if key not in family_cache:
                    family_cache[key] = load_family_oof(*key)
                base_oof = family_cache[key]
                if base_oof is None:
                    errors.append(f"{receipt['fold_id']}:formal_oof_missing")
                    continue
                common = set(zip(arm_oof["dates"], arm_oof["symbols"])) & set(zip(base_oof["dates"], base_oof["symbols"]))
                arm_all.update(daily_metrics(arm_oof))
                base_all.update(daily_metrics(base_oof))
                arm_common.update(daily_metrics(arm_oof, common))
                base_common.update(daily_metrics(base_oof, common))
                entry["folds"][receipt["fold_id"]].update(
                    arm_rows=len(arm_oof["scores"]), base_rows=len(base_oof["scores"]), common_rows=len(common))
            except Exception as exc:  # noqa: BLE001 - one fold's evidence only
                errors.append(f"{receipt['fold_id']}:{type(exc).__name__}:{str(exc)[:200]}")
        entry.update(errors=errors, ready_folds=sum(r.get("status") == "ready" for r in rows), folds_planned=len(rows),
                     own_rows={"arm": summarize(arm_all), "base": summarize(base_all)},
                     common_rows={"arm": summarize(arm_common), "base": summarize(base_common),
                                  "paired": paired(arm_common, base_common)})
        out["arms"][alias] = entry
    return _jsonable(out)
