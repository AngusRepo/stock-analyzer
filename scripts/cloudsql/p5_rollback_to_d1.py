#!/usr/bin/env python3
"""Card #958 (P5, Tool 6): <= 30-Minute PG -> D1 Rollback Orchestrator.

SPEC & Claude SA Decisions enforced:
  - SA #1: Trigger-changelog-driven backfill (`sv_compat.p5_cutover_changelog_v1`),
    handling business deletes + `#798` §6 retention rules + unrecorded diff abort.
  - SA #2: Fixed 6-domain write-back order `execution -> paper -> core -> research -> market -> ops`
    via real parameterized D1 REST API batches (`<= 100` stmts/batch, checkpointed for idempotent
    resume); flips KV back to `d1_only` ONLY after all 6 domains finish & verify!
  - SA #3 / CR #11: Step 1 freezes ALL writers FIRST (schedulers, queues, Cloud Run Jobs,
    Modal callbacks, admin APIs; fail-closed on unknown status!) before any backfill or KV flip.
  - SA #4: Measures real throughput & extrapolated full-day rollback duration `< 1800s` (30 min).
  - SA #5 / CR #24: Uses consolidated `pg_native_routing_switch.py` enforcing PR #919 `paper`
    rollback guard (snapshot invalidation + Worker privilege revocation) before flipping `paper` KV.
  - SA #9 / CR #5 / CR #17: Real readback verification of `pg_retention_disabled` & `hold_paused_verified`
    (NEVER fake-true!); restores ONLY originally-enabled jobs post-reconcile.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import p5_freeze_writes as freeze_mod  # noqa: E402
import p5_pg_to_d1_backfill as backfill_mod  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402

SCHEMA_VERSION = "stockvision-p5-rollback-receipt-v1"


class RollbackSlaExceededError(RuntimeError):
    """Raised fail-closed if rollback wall-clock exceeds 30 minutes (1800s)."""


def _canonicalize_rollback_domains(domains: Sequence[str], *, allow_custom_order: bool = False) -> list[str]:
    norm = [d.strip().lower() for d in domains if d.strip()]
    if not allow_custom_order:
        # Sort cutover domains into fixed SA #2 order `execution -> paper -> core -> research -> market -> ops`.
        order_idx = {d: i for i, d in enumerate(common.ROLLBACK_DOMAIN_ORDER)}
        return sorted(norm, key=lambda d: order_idx.get(d, 999))
    return norm


def run_rollback_to_d1(
    *,
    domains: Sequence[str] = common.ROLLBACK_DOMAIN_ORDER,
    t0_utc: str,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    sqlite_dir: Path | None = None,
    pg_dsn: str,
    d1_backend: backfill_mod.D1BatchBackend | None = None,
    kv_get: Callable[[str], str | None],
    kv_put: Callable[[str, str], None],
    scheduler_state_file: Path | None = None,
    scheduler_json: Path | None = None,
    r2_archive_dir: Path | None = None,
    freeze_receipt: Mapping[str, Any] | None = None,
    checkpoint_file: Path | None = None,
    resume_d1_retention: bool = False,
    max_rollback_sec: float = common.ROLLBACK_SLA_MAX_SECONDS,
    drain_timeout_sec: float = freeze_mod.EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC,
    inflight_probe_fn: Callable[[], int] | None = None,
    writer_probes: Mapping[str, Callable[[], Any]] | None = None,
    write_activity_probe_fn: Callable[[], Any] | None = None,
    queue_delivery_controller: Any = None,
    quiet_write_window_sec: float | None = None,
    list_scheduler_states_fn: Callable[[], Mapping[str, str]] | None = None,
    pause_fn: Callable[[str], None] | None = None,
    resume_fn: Callable[[str], None] | None = None,
    pg_retention_disable_fn: Callable[[], bool] | None = None,
    pg_retention_readback_fn: Callable[[], bool] | None = None,
    paper_rollback_readback_payload: Any = None,
    paper_rollback_trade_date: str | None = None,
    require_paper_rollback_guard: bool | None = None,
    post_switch_ttl_wait_sec: float | None = None,
    readback_retry_timeout_sec: float | None = None,
    readback_retry_interval_sec: float | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    alert_fn: Callable[[Mapping[str, Any]], Any] | None = None,
    kv_fallback_check_fn: Callable[[], None] | None = None,
    location: str = "asia-east1",
    allow_custom_order: bool = False,
    extrapolate_full_day_rows: int | None = None,
    assumed_d1_batch_latency_sec: float | None = None,
    pre_flip_compare_requests: int | None = None,
    rev: str = "HEAD",
    out_path: Path | None = None,
) -> dict[str, Any]:
    common.require_explicit_go(target, apply, go, "p5_rollback_to_d1")

    ordered_domains = _canonicalize_rollback_domains(domains, allow_custom_order=allow_custom_order)
    if target == "prod" and apply:
        if d1_backend is None:
            # Build real D1RestBatchWriter (fails closed if CLOUDFLARE_ACCOUNT_ID / TOKEN missing!).
            d1_backend = backfill_mod.D1RestBatchWriter()
        if pg_retention_readback_fn is None:
            raise freeze_mod.WriteFreezeProbeUnknownError(
                "REFUSED (CR #5): prod rollback requires live pg_retention_readback_fn (never fake pg_retention_disabled=true)"
            )

        if out_path is None:
            raise ValueError("REFUSED: prod rollback needs --out for its freeze and rollback receipts")
        # SPEC 8.4: before anything is frozen or moved, the fallback that points at PG must be gone from Cloud Run.
        if kv_fallback_check_fn is None:
            raise freeze_mod.WriteFreezeProbeUnknownError("REFUSED: prod rollback needs the DB_ROUTING_KV_FALLBACK check")
        kv_fallback_check_fn()

    t_rollback_start = time.monotonic()
    started_at_utc = common.utc_now_iso()
    step_timings: dict[str, dict[str, Any]] = {}

    # ── Step 1 (SA #3 + CR #11): Freeze ALL writers FIRST + disable PG retention & drain ──
    s1_t0 = time.monotonic()
    s1_start = common.utc_now_iso()
    rollback_freeze_receipt: dict[str, Any] | None = None
    if apply:
        rollback_freeze_receipt = freeze_mod.run_freeze_writes(
            domains=ordered_domains,
            target=target,
            apply=True,
            go=go,
            scheduler_json=scheduler_json,
            scheduler_state_file=scheduler_state_file,
            sqlite_dir=None,  # Do NOT overwrite T0 baseline counts; freeze only.
            location=location,
            drain_timeout_sec=drain_timeout_sec,
            allow_nonempty_queue_before_flag=True,
            queue_drain_timeout_sec=drain_timeout_sec,
            quiet_write_window_sec=quiet_write_window_sec,
            inflight_probe_fn=inflight_probe_fn,
            writer_probes=writer_probes,
            write_activity_probe_fn=write_activity_probe_fn,
            queue_delivery_controller=queue_delivery_controller,
            list_scheduler_states_fn=list_scheduler_states_fn,
            pause_fn=pause_fn,
            kv_put=kv_put,
            kv_get=kv_get,
            ops_tickets_pg_dsn=(pg_dsn if target == "prod" else None),
            active_freeze_receipt=freeze_receipt,
            sleeper=sleeper,
            clock=clock,
            alert_fn=alert_fn,
            out_path=out_path.with_suffix(".freeze.json") if out_path is not None else None,
        )
        if target == "local" and scheduler_state_file is not None:
            state = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
            state["pg_retention_enabled"] = False
            state["updated_at"] = common.utc_now_iso()
            common.atomic_write_json(scheduler_state_file, state)
        elif target == "prod" and pg_retention_disable_fn is not None:
            pg_retention_disable_fn()

    step_timings["step1_freeze_all_writers_and_stop_pg_retention"] = {
        "start_utc": s1_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s1_t0, 4),
        "drain_polls": int((rollback_freeze_receipt or {}).get("drain_polls", 0)),
        "drain_elapsed_sec": float((rollback_freeze_receipt or {}).get("drain_elapsed_sec", 0.0)),
        "paused_retention_jobs_count": len((rollback_freeze_receipt or {}).get("paused_retention_jobs", ())) if apply else len(common.ACTIVE_RETENTION_JOBS_10),
        "paused_write_schedulers_count": len((rollback_freeze_receipt or {}).get("paused_write_schedulers", ())),
        "writer_probe_counts": (rollback_freeze_receipt or {}).get("writer_probe_counts", {}),
    }

    # ── Step 2 (SA #1 + SA #2): PG -> D1 backfill + #798 §6 reconciliation (diff == 0 hard gate) ──
    s2_t0 = time.monotonic()
    s2_start = common.utc_now_iso()
    backfill_receipt = backfill_mod.run_pg_to_d1_backfill(
        domains=ordered_domains,
        t0_utc=t0_utc,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        d1_backend=d1_backend,
        allow_formal_pg=(target == "prod"),
        allow_custom_order=allow_custom_order,
        r2_archive_dir=r2_archive_dir,
        freeze_receipt=freeze_receipt,
        freeze_active=bool(apply),
        checkpoint_file=checkpoint_file,
        rev=rev,
        apply=apply,
    )
    reconcile_diff = int(backfill_receipt.get("reconciliation_diff_count", -1))
    if reconcile_diff != 0:
        raise backfill_mod.ReconciliationMismatchError(
            f"rollback_aborted_reconciliation_diff:{reconcile_diff}"
        )
    s2_elapsed = round(time.monotonic() - s2_t0, 4)
    step_timings["step2_pg_to_d1_backfill_and_reconcile"] = {
        "start_utc": s2_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": s2_elapsed,
        "rollback_domain_order": ordered_domains,
        "reconciliation_diff_count": reconcile_diff,
        "changelog_mode": backfill_receipt.get("changelog_mode"),
        "totals": backfill_receipt["totals"],
    }

    # ── Step 3 (SA #2 + SA #5 + CR #24): Flip routing back to d1_only ONLY after all 6 domains verified ──
    s3_t0 = time.monotonic()
    s3_start = common.utc_now_iso()
    # In prod, paper rollback guard is ALWAYS mandatory; in local tests, enforce if paper is currently on PG
    # AND caller supplied a guard payload/live DSN or explicitly enabled require_paper_rollback_guard=True.
    enforce_paper_guard = (
        True
        if target == "prod"
        else (
            require_paper_rollback_guard
            if require_paper_rollback_guard is not None
            else (paper_rollback_readback_payload is not None or paper_rollback_trade_date is not None)
        )
    )
    freeze_check_fn = (writer_probes or {}).get("admin_apis") if apply else None
    if apply and target == "prod" and freeze_check_fn is None:
        freeze_check_fn = freeze_mod.build_prod_writer_probes(
            expected_freeze_version=(rollback_freeze_receipt or {}).get("write_freeze_version")
        )["admin_apis"]
    switch_receipt = switch_mod.run_switch_routing(
        domains=ordered_domains,
        mode="d1_only",
        target=target,
        apply=apply,
        go=go,
        kv_get=kv_get,
        kv_put=kv_put,
        freeze_check_fn=freeze_check_fn,
        require_verify_go=False,
        paper_rollback_readback_payload=paper_rollback_readback_payload,
        paper_rollback_pg_dsn=(pg_dsn if (paper_rollback_trade_date and paper_rollback_readback_payload is None) else None),
        paper_rollback_trade_date=paper_rollback_trade_date,
        writes_stopped_confirmed=bool(apply),
        require_paper_rollback_guard=enforce_paper_guard,
        post_switch_ttl_wait_sec=post_switch_ttl_wait_sec,
        readback_retry_timeout_sec=readback_retry_timeout_sec,
        readback_retry_interval_sec=readback_retry_interval_sec,
        sleeper=sleeper,
    )
    step_timings["step3_flip_routing_to_d1_and_readback"] = {
        "start_utc": s3_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s3_t0, 4),
        "switched_count": len(switch_receipt["switched_domains"]),
        "post_switch_ttl_waited_sec": switch_receipt.get("post_switch_ttl_waited_sec", 0.0),
        "paper_rollback_guard_ok": (switch_receipt.get("paper_rollback_guard") or {}).get("ok"),
        "status": switch_receipt["status"],
    }

    # ── Step 4 (CR #5): REAL readback of post-rollback guards + 30-min SLA ──
    s4_t0 = time.monotonic()
    s4_start = common.utc_now_iso()
    pg_retention_disabled = False
    hold_paused_verified = False
    dormant_paused_verified = False

    if not apply:
        # Plan mode: never claim verified true!
        pg_retention_disabled = False
        hold_paused_verified = False
        dormant_paused_verified = False
    elif target == "local" and scheduler_state_file is not None:
        st_rb = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
        pg_retention_disabled = st_rb.get("pg_retention_enabled") is False
        rb_jobs = st_rb.get("jobs", {})
        hold_paused_verified = all(
            rb_jobs.get(j) == "PAUSED" for j in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS
        )
        dormant_paused_verified = all(
            rb_jobs.get(j) == "PAUSED" for j in common.DORMANT_RETENTION_JOBS_8
        )
        if not (pg_retention_disabled and hold_paused_verified and dormant_paused_verified):
            raise RuntimeError(
                f"post_rollback_guard_failed:pg_ret_off={pg_retention_disabled}:hold_paused={hold_paused_verified}:dormant_paused={dormant_paused_verified}"
            )
    elif target == "prod":
        assert pg_retention_readback_fn is not None
        pg_retention_disabled = bool(pg_retention_readback_fn())
        list_fn = list_scheduler_states_fn or (lambda: freeze_mod.list_scheduler_states_gcloud(location=location))
        live_rb = dict(list_fn())
        hold_paused_verified = all(
            str(live_rb.get(j) or "").upper() == "PAUSED" for j in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS
        )
        dormant_paused_verified = all(
            str(live_rb.get(j) or "").upper() == "PAUSED" for j in common.DORMANT_RETENTION_JOBS_8
        )
        if not (pg_retention_disabled and hold_paused_verified and dormant_paused_verified):
            raise RuntimeError(
                f"prod_post_rollback_guard_failed:pg_ret_off={pg_retention_disabled}:hold_paused={hold_paused_verified}:dormant_paused={dormant_paused_verified}"
            )

    rollback_wall_clock_sec = round(time.monotonic() - t_rollback_start, 4)

    # SA #4 + CR r4 #15: Throughput & extrapolated full-day timing proof (including pre-flip comparison)!
    tot = backfill_receipt["totals"]
    mutated_rows = (
        int(tot.get("inserted_rows", 0))
        + int(tot.get("updated_rows", 0))
        + int(tot.get("d1_business_deleted_rows", 0))
        + int(tot.get("restored_from_r2_rows", 0))
    )
    rows_per_sec = round(mutated_rows / max(s2_elapsed, 0.001), 2) if mutated_rows > 0 else 0.0
    extrapolated_full_day_sec: float | None = None
    effective_d1_batch_latency_sec = max(
        float(assumed_d1_batch_latency_sec or 0.0), backfill_mod.D1_REST_MIN_REQUEST_INTERVAL_SEC
    )
    measured_pre_flip_requests = int(backfill_receipt.get("pre_flip_compare_d1_requests", 0) or 0)
    effective_pre_flip_requests = max(measured_pre_flip_requests, int(pre_flip_compare_requests or 0))
    pre_flip_compare_sec = round(effective_pre_flip_requests * effective_d1_batch_latency_sec, 2)
    if extrapolate_full_day_rows is not None and extrapolate_full_day_rows > 0:
        est_batches = (extrapolate_full_day_rows + common.D1_MAX_BATCH_STATEMENTS - 1) // common.D1_MAX_BATCH_STATEMENTS
        # Each batch of keys costs three requests: read before, write, read after.
        # Cloudflare allows 1,200 API requests per 5 minutes, so one request never costs less than 0.25s.
        est_batches *= 3
        pg_plan_sec = (extrapolate_full_day_rows / max(rows_per_sec, 100.0)) if rows_per_sec > 0 else 60.0
        d1_rest_sec = est_batches * effective_d1_batch_latency_sec
        # CR r4 #15: Include pre-flip comparison (execution & paper full-table + other 4 domains recent 5 days)
        # = actual/equivalent D1 REST requests * measured latency!
        extrapolated_full_day_sec = round(
            180.0 + 65.0 + common.PROD_KV_CACHE_TTL_WAIT_SEC + pg_plan_sec + d1_rest_sec + pre_flip_compare_sec,
            2,
        )
    extrapolated_sla_met = (
        extrapolated_full_day_sec < max_rollback_sec if extrapolated_full_day_sec is not None else None
    )

    step_timings["step4_post_rollback_guards_and_sla"] = {
        "start_utc": s4_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s4_t0, 4),
        "pg_retention_disabled": pg_retention_disabled,
        "hold_paused_verified": hold_paused_verified,
        "dormant_paused_verified": dormant_paused_verified,
        "rollback_wall_clock_sec": rollback_wall_clock_sec,
        "mutated_rows": mutated_rows,
        "rows_per_sec": rows_per_sec,
        "pre_flip_compare_requests": effective_pre_flip_requests,
        "pre_flip_compare_sec": pre_flip_compare_sec,
        "extrapolated_full_day_sec": extrapolated_full_day_sec,
        "sla_max_sec": max_rollback_sec,
        "sla_met": rollback_wall_clock_sec < max_rollback_sec,
    }
    # ── Step 4B (CR r3 SA #3): Full-table exact 0-diff compare AFTER write-back finishes,
    #    BEFORE unfreezing / re-enabling schedulers! Must be 0-diff before Step 5 unfreeze! ──
    pre_unfreeze_compare: dict[str, Any] | None = None
    if apply:
        s4b_t0 = time.monotonic()
        s4b_start = common.utc_now_iso()
        pre_unfreeze_compare = backfill_mod.run_pre_unfreeze_full_table_compare(
            domains=ordered_domains,
            t0_utc=t0_utc,
            pg_dsn=pg_dsn,
            sqlite_dir=sqlite_dir,
            d1_backend=d1_backend,
            allow_formal_pg=(target == "prod"),
            r2_archive_dir=r2_archive_dir,
            rev=rev,
            abort_on_diff=False,
        )
        step_timings["step4b_pre_unfreeze_full_table_compare"] = {
            "start_utc": s4b_start,
            "end_utc": common.utc_now_iso(),
            "elapsed_sec": round(time.monotonic() - s4b_t0, 4),
            "tables_checked": pre_unfreeze_compare["tables_checked"],
            "d1_requests": pre_unfreeze_compare.get("d1_requests"),
            "diff_count": pre_unfreeze_compare["diff_count"],
            "exact_match": pre_unfreeze_compare["exact_match"],
            "status": pre_unfreeze_compare["status"],
        }
        if int(pre_unfreeze_compare["diff_count"]) != 0:
            if out_path is not None:
                common.atomic_write_json(
                    out_path,
                    {
                        "schema_version": SCHEMA_VERSION,
                        "action": "apply",
                        "target": target,
                        "domains": ordered_domains,
                        "reconciliation_diff_count": int(pre_unfreeze_compare["diff_count"]),
                        "pre_unfreeze_full_table_compare": pre_unfreeze_compare,
                        "unfreeze_blocked": True,
                        "step_timings": step_timings,
                        "status": "PRE_UNFREEZE_VERIFY_FAILED",
                    },
                )
            raise backfill_mod.ReconciliationMismatchError(
                f"pre_unfreeze_full_table_diff_found:{pre_unfreeze_compare['diff_count']}:"
                f"{json.dumps(pre_unfreeze_compare['diffs'][:10], ensure_ascii=False)}"
            )

    # Too slow is reported only after the compare: routing already points at D1, and M1-c needs the answer to unfreeze.
    if rollback_wall_clock_sec >= max_rollback_sec:
        if out_path is not None:
            common.atomic_write_json(
                out_path,
                {
                    "schema_version": SCHEMA_VERSION,
                    "action": "apply" if apply else "plan",
                    "target": target,
                    "domains": ordered_domains,
                    "routing_flipped_to_d1": bool(apply),
                    "reconciliation_diff_count": reconcile_diff,
                    "rollback_wall_clock_sec": rollback_wall_clock_sec,
                    "sla_max_sec": max_rollback_sec,
                    "sla_met": False,
                    "pre_unfreeze_full_table_compare": step_timings.get("step4b_pre_unfreeze_full_table_compare"),
                    "step_timings": step_timings,
                    "status": "ROLLED_BACK_SLA_MISSED",
                },
            )
        raise RollbackSlaExceededError(
            f"REFUSED: rollback wall-clock {rollback_wall_clock_sec}s exceeded SLA {max_rollback_sec}s"
        )

    # ── Step 5 (outside 30-min SLA per #798 §6 #7 & SA #9): Restore ONLY originally-enabled jobs ──
    resumed_d1_retention_jobs: list[str] = []
    resumed_write_schedulers: list[str] = []
    pre_unfreeze_ok = (pre_unfreeze_compare is not None and int(pre_unfreeze_compare["diff_count"]) == 0)
    if apply and resume_d1_retention and reconcile_diff == 0 and pre_unfreeze_ok:
        s5_t0 = time.monotonic()
        s5_start = common.utc_now_iso()
        # Prod: this run's own freeze already carries the cutover states when that freeze was never released.
        src_freeze = rollback_freeze_receipt if target == "prod" else (freeze_receipt or rollback_freeze_receipt)
        if src_freeze is not None and src_freeze.get("original_job_states"):
            unfreeze_res = freeze_mod.run_unfreeze_writes(
                freeze_receipt=src_freeze,
                target=target,
                apply=True,
                go=go,
                include_resumable_retention_8=True,
                scheduler_state_file=scheduler_state_file,
                location=location,
                list_scheduler_states_fn=list_scheduler_states_fn,
                resume_fn=resume_fn,
                queue_delivery_controller=queue_delivery_controller,
                alert_fn=alert_fn,
                kv_put=kv_put,
                kv_get=kv_get,
                sleeper=sleeper,
                clock=clock,
                out_path=out_path.with_suffix(".unfreeze.json") if out_path is not None else None,
            )
            ret8_set = set(common.RESUMABLE_RETENTION_JOBS_8)
            for jid in unfreeze_res["restored_verified_jobs"]:
                if jid in ret8_set:
                    resumed_d1_retention_jobs.append(jid)
                else:
                    resumed_write_schedulers.append(jid)
        step_timings["step5_resume_d1_retention_and_writers_post_reconcile"] = {
            "start_utc": s5_start,
            "end_utc": common.utc_now_iso(),
            "elapsed_sec": round(time.monotonic() - s5_t0, 4),
            "resumed_d1_retention_jobs": resumed_d1_retention_jobs,
            "resumed_write_schedulers": resumed_write_schedulers,
            "kept_paused_until_no_rollback": list(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS),
        }

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "target": target,
        "git_sha": common.git_head_sha(),
        "started_at_utc": started_at_utc,
        "completed_at_utc": common.utc_now_iso(),
        "t0_utc": t0_utc,
        "domains": ordered_domains,
        "reconciliation_diff_count": reconcile_diff,
        "rollback_wall_clock_sec": rollback_wall_clock_sec,
        "extrapolated_full_day_sec": extrapolated_full_day_sec,
        "mutated_rows": mutated_rows,
        "rows_per_sec": rows_per_sec,
        "total_with_post_reconcile_sec": round(time.monotonic() - t_rollback_start, 4),
        "sla_max_sec": max_rollback_sec,
        "sla_met": rollback_wall_clock_sec < max_rollback_sec,
        "pg_retention_disabled": pg_retention_disabled,
        "hold_paused_jobs": list(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS),
        "hold_paused_verified": hold_paused_verified,
        "dormant_paused_verified": dormant_paused_verified,
        "resumed_d1_retention_jobs": resumed_d1_retention_jobs,
        "resumed_write_schedulers": resumed_write_schedulers,
        "backfill_totals": backfill_receipt["totals"],
        "extrapolated_from_rows": extrapolate_full_day_rows,
        "pre_flip_compare_requests": effective_pre_flip_requests,
        "measured_pre_flip_compare_requests": measured_pre_flip_requests,
        "pre_flip_compare_requests_by_domain": backfill_receipt.get("pre_flip_compare_requests_by_domain", {}),
        "pre_flip_compare_sec": pre_flip_compare_sec,
        "d1_batch_latency_sec": effective_d1_batch_latency_sec,
        "d1_batch_latency_source": "assumed" if assumed_d1_batch_latency_sec is None else "measured",
        "extrapolated_sla_met": extrapolated_sla_met,
        "checkpoint_role": backfill_receipt.get("checkpoint_role", "log_only"),
        "unrecorded_diff_check": backfill_receipt["unrecorded_diff_check"],
        "unrecorded_diff_verification_modes": backfill_receipt.get("unrecorded_diff_verification_modes", {}),
        "pre_unfreeze_full_table_compare": (
            {
                "tables_checked": pre_unfreeze_compare["tables_checked"],
                "elapsed_sec": step_timings["step4b_pre_unfreeze_full_table_compare"]["elapsed_sec"],
                "d1_requests": pre_unfreeze_compare.get("d1_requests"),
                "estimated_sec": round(int(pre_unfreeze_compare.get("d1_requests") or 0) * effective_d1_batch_latency_sec, 2),
                "diff_count": pre_unfreeze_compare["diff_count"],
                "exact_match": pre_unfreeze_compare["exact_match"],
                "status": pre_unfreeze_compare["status"],
            }
            if pre_unfreeze_compare is not None
            else None
        ),
        "post_flip_full_audit_required_within_24h": False,
        "post_flip_full_audit_advisory_within_24h": bool(
            any(d not in backfill_mod.FULL_PRE_FLIP_DOMAINS for d in ordered_domains)
        ),
        "step_timings": step_timings,
        "status": "PASS" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 6: Orchestrate <= 30-minute PG->D1 rollback with SA #1-#5, #9 & #798 §6 guards."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run rollback plan (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute rollback")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --target prod --apply")
    p.add_argument("--domains", default=",".join(common.ROLLBACK_DOMAIN_ORDER))
    p.add_argument("--t0-utc", required=True)
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--pg-dsn", default=None)
    p.add_argument("--formal-proxy-port", type=int, default=None)
    p.add_argument("--kv-store-file", type=Path, default=None)
    p.add_argument("--scheduler-state-file", type=Path, default=None)
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--r2-archive-dir", type=Path, default=None)
    p.add_argument("--freeze-receipt", type=Path, default=None)
    p.add_argument("--checkpoint-file", type=Path, default=None)
    p.add_argument("--paper-rollback-readback-json", type=Path, default=None)
    p.add_argument("--trade-date", default=None)
    p.add_argument("--resume-d1-retention", action="store_true")
    p.add_argument("--extrapolate-full-day-rows", type=int, default=None, help="Real one-trading-day changed-row count (SA #4)")
    p.add_argument(
        "--measured-d1-batch-latency-sec",
        type=float,
        default=None,
        help="Measured non-prod D1 REST batch latency in seconds (SPEC §8.2 #6; clamped >= 0.25s)",
    )
    p.add_argument(
        "--pre-flip-compare-requests",
        type=int,
        default=None,
        help="Optional floor for pre-flip comparison D1 REST request count in 30-min extrapolation (CR r4 #15)",
    )
    p.add_argument("--max-rollback-sec", type=float, default=common.ROLLBACK_SLA_MAX_SECONDS)
    p.add_argument("--worker-health-url", default=None, help="Main Worker /api/health URL reporting pg_routing.kv_fallback (SA #5)")
    p.add_argument("--monitoring-status-url", default=None, help="Monitoring Worker /v1/cicd/status URL reporting pg_routing.kv_fallback (SA #5)")
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        freeze_receipt = (
            json.loads(args.freeze_receipt.read_text(encoding="utf-8"))
            if args.freeze_receipt is not None
            else None
        )
        paper_rb = (
            json.loads(args.paper_rollback_readback_json.read_text(encoding="utf-8"))
            if args.paper_rollback_readback_json is not None
            else None
        )
        if args.target == "local":
            pg_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN")
            if not pg_dsn:
                raise ValueError("--pg-dsn or CLOUDSQL_TEST_PG_DSN is required")
            if args.kv_store_file is None:
                raise ValueError("--kv-store-file is required for --target local")
            store = switch_mod.LocalFileKvStore(args.kv_store_file)
            kv_get, kv_put = store.get, store.put
        else:
            if args.formal_proxy_port is None:
                raise ValueError("--formal-proxy-port is required for --target prod")
            import p5_export_import as exp_imp

            pg_dsn = exp_imp._build_formal_proxy_dsn(args.formal_proxy_port, common.PROD_FORMAL_DB_NAME)
            kv_get, kv_put = switch_mod._build_kv_get_put("prod", None)

        receipt = run_rollback_to_d1(
            domains=domains,
            t0_utc=args.t0_utc,
            target=args.target,
            apply=bool(args.apply),
            go=bool(args.go),
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            kv_get=kv_get,
            kv_put=kv_put,
            scheduler_state_file=args.scheduler_state_file,
            scheduler_json=args.scheduler_json,
            r2_archive_dir=args.r2_archive_dir,
            freeze_receipt=freeze_receipt,
            checkpoint_file=args.checkpoint_file,
            paper_rollback_readback_payload=paper_rb,
            paper_rollback_trade_date=args.trade_date,
            resume_d1_retention=bool(args.resume_d1_retention),
            max_rollback_sec=args.max_rollback_sec,
            extrapolate_full_day_rows=args.extrapolate_full_day_rows,
            assumed_d1_batch_latency_sec=args.measured_d1_batch_latency_sec,
            pre_flip_compare_requests=args.pre_flip_compare_requests,
            pg_retention_readback_fn=(freeze_mod.all_retention_jobs_paused if args.target == "prod" else None),
            kv_fallback_check_fn=(
                freeze_mod.build_prod_kv_fallback_removed_check(
                    worker_health_url=args.worker_health_url,
                    monitoring_status_url=args.monitoring_status_url,
                )
                if args.target == "prod"
                else None
            ),
            alert_fn=(freeze_mod.send_wei_alert_discord if args.target == "prod" else None),
            rev=args.rev,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
