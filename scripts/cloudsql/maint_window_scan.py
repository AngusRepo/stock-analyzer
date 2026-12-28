#!/usr/bin/env python3
"""Card #685 (S0-6): C3b Cloud SQL Maintenance Window Collision Scanner.

Guardrail: C3b (GUARDRAIL-NEW-4) — Programmatically scan `infra/gcp-scheduler-jobs.json`
plus Modal / Cloud Run long-job maximum durations against the formal Cloud SQL maintenance
window (default: Saturday 12:00 TW ± 60 min = Saturday 11:00–13:00 TW, i.e., SAT 04:00 UTC).

Rules enforced:
  1. Converts every 5-field cron job (`UTC` or `Asia/Taipei`) and App Engine monthly schedule
     (`first saturday of month HH:MM`, `first sunday of month HH:MM`, etc.) into Asia/Taipei
     (UTC+8) weekday (0=Sun..6=Sat) and minute-of-day intervals `[start_min, end_min)`.
  2. Applies job execution duration = max(attemptDeadline, known Modal/Cloud Run max timeout)
     so jobs starting before 11:00 TW whose max runtime overlaps 11:00–13:00 TW are caught!
  3. Monthly first-weekend jobs (e.g. `monthly-strategy-mining` first Saturday 10:00 TW with
     Modal `timeout=14400` = 4h -> 10:00–14:00 TW, `ml-service/modal_strategy_mining_app.py:101`)
     are classified as `covered_by_deny_period` when `--deny-first-weekend` (default) is active,
     matching `cloudsql_formal_runbook.sh` deny maintenance period; passing `--no-deny-first-weekend`
     surfaces them as active collisions.
  4. Exits 0 when uncovered_collisions == 0; exits 1 when >= 1 uncovered collision is found.

Usage:
  python3 scripts/cloudsql/maint_window_scan.py
  python3 scripts/cloudsql/maint_window_scan.py --scheduler-json infra/gcp-scheduler-jobs.json --format json
  python3 scripts/cloudsql/maint_window_scan.py --out <scratch_dir>/maint_scan.json
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SCHEDULER_JSON = REPO_ROOT / "infra" / "gcp-scheduler-jobs.json"

# Standard cron day-of-week indices: 0=Sun, 1=Mon, 2=Tue, 3=Wed, 4=Thu, 5=Fri, 6=Sat
DAY_NAME_TO_IDX: dict[str, int] = {
    "SUN": 0,
    "SUNDAY": 0,
    "MON": 1,
    "MONDAY": 1,
    "TUE": 2,
    "TUESDAY": 2,
    "WED": 3,
    "WEDNESDAY": 3,
    "THU": 4,
    "THURSDAY": 4,
    "FRI": 5,
    "FRIDAY": 5,
    "SAT": 6,
    "SATURDAY": 6,
}
IDX_TO_DAY_NAME: dict[int, str] = {0: "SUN", 1: "MON", 2: "TUE", 3: "WED", 4: "THU", 5: "FRI", 6: "SAT"}

# Verified Modal / Cloud Run long-running job max durations (seconds) at origin/main c655b4b6.
# Source citations:
#   - monthly-strategy-mining: ml-service/modal_strategy_mining_app.py:101 (timeout=14400 = 4h)
#   - active8-oof-monthly:     ml-service/modal_app.py:821 (18000s) & :3894 (28800s = 8h)
#   - active8-oof-weekly:      ml-service/modal_app.py:1778 / :6021 (7200s = 2h)
#   - active8-oof-daily:       ml-service/modal_app.py:1778 / :518 (1800s = 30m)
#   - weekly-optuna / monthly-optuna / optuna-queue: ml-service/modal_app.py:5956 (1800s = 30m)
#   - weekly-backtest / weekly-s12-smcvwap-calibration: ml-service/modal_app.py:518 (1800s = 30m)
#   - hmm-maintenance:         ml-service/modal_app.py:3372 (300s = 5m)
#   - evening-chain:           worker/src/lib/premarketEventChain.ts / Cloud Run job (3600s = 1h conservative)
LONG_JOB_MAX_DURATION_SEC: dict[str, tuple[int, str]] = {
    "monthly-strategy-mining": (14400, "ml-service/modal_strategy_mining_app.py:101 (timeout=14400)"),
    "active8-oof-monthly": (28800, "ml-service/modal_app.py:3894 (walk_forward_orchestrator timeout=28800)"),
    "active8-oof-weekly": (7200, "ml-service/modal_app.py:6021 (timeout=7200)"),
    "active8-oof-daily": (1800, "ml-service/modal_app.py:518 (timeout=1800)"),
    "monthly-optuna": (1800, "ml-service/modal_app.py:5956 (timeout=1800)"),
    "weekly-optuna": (1800, "ml-service/modal_app.py:5956 (timeout=1800)"),
    "optuna-queue": (1800, "ml-service/modal_app.py:5956 (timeout=1800)"),
    "weekly-backtest": (1800, "ml-service/modal_app.py:518 (timeout=1800)"),
    "weekly-s12-smcvwap-calibration": (1800, "ml-service/modal_app.py:518 (timeout=1800)"),
    "hmm-maintenance": (300, "ml-service/modal_app.py:3372 (timeout=300)"),
    "evening-chain": (3600, "evening pipeline Cloud Run / Queue chain conservative 60m ceiling"),
}

# Explicit SPEC §5 C3b fail-safe maintenance-tolerant jobs:
# pg-mirror-catchup runs every 15m and intentionally remains enabled through Sat 11:00-13:00 TW;
# any Cloud SQL maintenance error keeps pending items safely in ops D1 outbox for the next tick.
FAILSAFE_MAINT_TOLERANT_JOBS: dict[str, str] = {
    "pg-mirror-catchup": (
        "SPEC §5 C3b: catch-up runs every 15m; Saturday 11:00–13:00 TW maintenance failures "
        "safely remain in ops outbox and replay after maintenance"
    ),
}

MONTHLY_RE = re.compile(
    r"^\s*(first|second|third|fourth|last)\s+"
    r"(sunday|monday|tuesday|wednesday|thursday|friday|saturday)\s+"
    r"of\s+month\s+(\d{1,2}):(\d{2})\s*$",
    re.IGNORECASE,
)


@dataclass
class CollisionFinding:
    job_id: str
    schedule: str
    time_zone: str
    desired_state: str
    occurrence_day_tw: str
    start_tw: str
    end_tw: str
    duration_sec: int
    duration_source: str
    monthly_ordinal: str | None
    covered_by_deny_period: bool
    reason: str
    dom_month_restricted: bool = False


def _parse_duration_sec(raw: str | int | None, default_sec: int = 300) -> int:
    if raw is None:
        return default_sec
    if isinstance(raw, int):
        return max(1, raw)
    s = str(raw).strip().lower()
    if s.endswith("s") and s[:-1].isdigit():
        return max(1, int(s[:-1]))
    if s.endswith("m") and s[:-1].isdigit():
        return max(1, int(s[:-1]) * 60)
    if s.isdigit():
        return max(1, int(s))
    return default_sec


def _expand_cron_field(field: str, min_val: int, max_val: int, *, wrap_dow_7: bool = False) -> list[int]:
    values: set[int] = set()
    for part in field.split(","):
        part = part.strip()
        if not part:
            continue
        step = 1
        if "/" in part:
            base, step_str = part.split("/", 1)
            step = int(step_str)
            if step <= 0:
                raise ValueError(f"Invalid cron step in {field!r}")
        else:
            base = part

        if base == "*":
            lo, hi = min_val, max_val
        elif "-" in base:
            lo_s, hi_s = base.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
        else:
            lo = hi = int(base)

        if lo > hi:
            raise ValueError(f"Invalid cron range {base!r} in {field!r}")
        for v in range(lo, hi + 1, step):
            if wrap_dow_7 and v == 7:
                values.add(0)
            else:
                if v < min_val or v > max_val:
                    raise ValueError(f"Cron value {v} out of range [{min_val}, {max_val}] in {field!r}")
                values.add(v)
    return sorted(values)


def _tz_offset_to_tw_minutes(tz_name: str) -> int:
    tz = (tz_name or "UTC").strip()
    if tz.upper() in ("UTC", "ETC/UTC", "GMT"):
        return 8 * 60
    if tz in ("Asia/Taipei", "Asia/Shanghai", "UTC+8"):
        return 0
    raise ValueError(f"Unsupported scheduler timeZone {tz_name!r}; expected UTC or Asia/Taipei")


def _fmt_hhmm(minute_of_day: int) -> str:
    m = minute_of_day % 1440
    return f"{m // 60:02d}:{m % 60:02d}"


def _job_occurrences_tw(
    schedule: str,
    tz_name: str,
) -> tuple[list[tuple[int, int, str | None]], bool]:
    """Return (list of (tw_dow_idx, start_minute_of_day_tw, monthly_ordinal_or_None), dom_month_restricted)."""
    shift_min = _tz_offset_to_tw_minutes(tz_name)
    m_monthly = MONTHLY_RE.match(schedule)
    if m_monthly:
        ordinal = m_monthly.group(1).lower()
        dow_idx = DAY_NAME_TO_IDX[m_monthly.group(2).upper()]
        hour = int(m_monthly.group(3))
        minute = int(m_monthly.group(4))
        total_min = hour * 60 + minute + shift_min
        day_delta, tw_min = divmod(total_min, 1440)
        tw_dow = (dow_idx + day_delta) % 7
        return [(tw_dow, tw_min, ordinal)], False

    parts = schedule.strip().split()
    if len(parts) != 5:
        raise ValueError(f"Unsupported schedule syntax: {schedule!r}")
    min_f, hour_f, dom_f, mon_f, dow_f = parts
    dom_month_restricted = (dom_f.strip() != "*") or (mon_f.strip() != "*")
    minutes = _expand_cron_field(min_f, 0, 59)
    hours = _expand_cron_field(hour_f, 0, 23)
    dows = _expand_cron_field(dow_f, 0, 7, wrap_dow_7=True)

    occurrences: set[tuple[int, int, str | None]] = set()
    for d in dows:
        for h in hours:
            for mi in minutes:
                total_min = h * 60 + mi + shift_min
                day_delta, tw_min = divmod(total_min, 1440)
                tw_dow = (d + day_delta) % 7
                occurrences.add((tw_dow, tw_min, None))
    return sorted(occurrences), dom_month_restricted


def _intervals_overlap_weekly(
    start_week_min: int,
    end_week_min: int,
    win_start_week_min: int,
    win_end_week_min: int,
) -> bool:
    """Check overlap on the circular 7-day (10080-minute) week."""
    week = 7 * 1440
    for shift in (-week, 0, week):
        s = start_week_min + shift
        e = end_week_min + shift
        if s < win_end_week_min and e > win_start_week_min:
            return True
    return False


def scan_scheduler_jobs(
    scheduler_data: dict[str, Any],
    *,
    maint_day_tw: str = "SAT",
    maint_hour_tw: int = 12,
    buffer_minutes: int = 60,
    deny_first_weekend: bool = True,
    long_job_durations: dict[str, tuple[int, str]] | None = None,
    include_paused: bool = False,
) -> dict[str, Any]:
    """Scan all jobs against `[maint_day_tw maint_hour_tw - buffer, + buffer]` in Asia/Taipei."""
    day_key = maint_day_tw.strip().upper()
    if day_key not in DAY_NAME_TO_IDX:
        raise ValueError(f"Invalid maintenance day: {maint_day_tw!r}")
    maint_dow = DAY_NAME_TO_IDX[day_key]
    win_center = maint_dow * 1440 + int(maint_hour_tw) * 60
    win_start = win_center - int(buffer_minutes)
    win_end = win_center + int(buffer_minutes)

    default_tz = str(scheduler_data.get("timeZone") or "UTC")
    defaults = (scheduler_data.get("governance") or {}).get("defaults") or {}
    default_deadline_sec = _parse_duration_sec(defaults.get("attemptDeadline"), 300)
    default_state = str(defaults.get("desiredState") or "ENABLED").upper()
    dur_map = dict(LONG_JOB_MAX_DURATION_SEC)
    if long_job_durations:
        dur_map.update(long_job_durations)

    jobs = scheduler_data.get("jobs") or []
    uncovered: list[CollisionFinding] = []
    covered_by_deny: list[CollisionFinding] = []
    tolerated_failsafe: list[CollisionFinding] = []
    paused_skipped: list[str] = []
    paused_collision_warnings: list[CollisionFinding] = []

    for job in jobs:
        job_id = str(job["id"])
        schedule = str(job["schedule"])
        tz = str(job.get("timeZone") or default_tz)
        state = str(job.get("desiredState") or default_state).upper()
        is_paused_only = state == "PAUSED" and not include_paused
        if is_paused_only:
            paused_skipped.append(job_id)

        deadline_sec = _parse_duration_sec(job.get("attemptDeadline"), default_deadline_sec)
        if job_id in dur_map and dur_map[job_id][0] >= deadline_sec:
            dur_sec, dur_src = dur_map[job_id]
        else:
            dur_sec = deadline_sec
            dur_src = f"attemptDeadline={dur_sec}s"
        dur_min = max(1, (dur_sec + 59) // 60)

        occs, dom_restricted = _job_occurrences_tw(schedule, tz)
        seen_for_job = False
        for tw_dow, start_min, ordinal in occs:
            occ_start = tw_dow * 1440 + start_min
            occ_end = occ_start + dur_min
            if _intervals_overlap_weekly(occ_start, occ_end, win_start, win_end):
                # Monthly first Saturday/Sunday jobs are protected when deny_first_weekend is enabled
                is_first_wknd = (ordinal == "first") and (tw_dow in (6, 0))
                is_covered = bool(deny_first_weekend and is_first_wknd)
                failsafe_reason = FAILSAFE_MAINT_TOLERANT_JOBS.get(job_id)
                end_day_offset, end_min_day = divmod(start_min + dur_min, 1440)
                end_day_label = IDX_TO_DAY_NAME[(tw_dow + end_day_offset) % 7]
                finding = CollisionFinding(
                    job_id=job_id,
                    schedule=schedule,
                    time_zone=tz,
                    desired_state=state,
                    occurrence_day_tw=IDX_TO_DAY_NAME[tw_dow],
                    start_tw=_fmt_hhmm(start_min),
                    end_tw=f"{end_day_label} {_fmt_hhmm(end_min_day)}" if end_day_offset else _fmt_hhmm(end_min_day),
                    duration_sec=dur_sec,
                    duration_source=dur_src,
                    monthly_ordinal=ordinal,
                    covered_by_deny_period=is_covered,
                    dom_month_restricted=dom_restricted,
                    reason=(
                        "PAUSED job would overlap maintenance window if re-enabled"
                        if is_paused_only
                        else (
                            failsafe_reason
                            if failsafe_reason
                            else (
                                "Covered by monthly first Sat–Sun Cloud SQL deny maintenance period"
                                if is_covered
                                else (
                                    f"Overlaps maintenance window {IDX_TO_DAY_NAME[maint_dow]} "
                                    f"{_fmt_hhmm(win_start % 1440)}–{_fmt_hhmm(win_end % 1440)} TW"
                                )
                            )
                        )
                    ),
                )
                if not seen_for_job:
                    seen_for_job = True
                    if is_paused_only:
                        if not is_covered and not failsafe_reason:
                            paused_collision_warnings.append(finding)
                    elif failsafe_reason:
                        tolerated_failsafe.append(finding)
                    elif is_covered:
                        covered_by_deny.append(finding)
                    else:
                        uncovered.append(finding)

    return {
        "schema": "stockvision-cloudsql-c3b-maint-scan-v1",
        "maintenance_window": {
            "day_tw": IDX_TO_DAY_NAME[maint_dow],
            "hour_tw": int(maint_hour_tw),
            "buffer_minutes": int(buffer_minutes),
            "protected_window_tw": f"{IDX_TO_DAY_NAME[maint_dow]} {_fmt_hhmm(win_start % 1440)}–{_fmt_hhmm(win_end % 1440)} TW",
            "gcloud_day": IDX_TO_DAY_NAME[maint_dow],
            "gcloud_hour_utc": (int(maint_hour_tw) - 8) % 24,
            "deny_first_weekend_enabled": bool(deny_first_weekend),
        },
        "total_jobs_scanned": len(jobs) - len(paused_skipped),
        "paused_jobs_skipped": paused_skipped,
        "paused_collision_warning_count": len(paused_collision_warnings),
        "paused_collision_warnings": [asdict(f) for f in paused_collision_warnings],
        "tolerated_failsafe_overlap_count": len(tolerated_failsafe),
        "tolerated_failsafe_overlaps": [asdict(f) for f in tolerated_failsafe],
        "uncovered_collision_count": len(uncovered),
        "covered_by_deny_period_count": len(covered_by_deny),
        "uncovered_collisions": [asdict(f) for f in uncovered],
        "covered_by_deny_period": [asdict(f) for f in covered_by_deny],
        "passed": len(uncovered) == 0,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #685 (S0-6) C3b Cloud SQL maintenance window collision scanner.")
    parser.add_argument("--scheduler-json", type=Path, default=DEFAULT_SCHEDULER_JSON)
    parser.add_argument("--maint-day-tw", default="SAT")
    parser.add_argument("--maint-hour-tw", type=int, default=12)
    parser.add_argument("--buffer-minutes", type=int, default=60)
    parser.add_argument("--no-deny-first-weekend", action="store_true", help="Disable first Sat–Sun deny period coverage.")
    parser.add_argument("--include-paused", action="store_true")
    parser.add_argument("--format", choices=("text", "json"), default="text")
    parser.add_argument("--out", type=Path, default=None, help="Optional JSON report path (use FireCuda scratch).")
    args = parser.parse_args(argv)

    data = json.loads(args.scheduler_json.read_text(encoding="utf-8"))
    report = scan_scheduler_jobs(
        data,
        maint_day_tw=args.maint_day_tw,
        maint_hour_tw=args.maint_hour_tw,
        buffer_minutes=args.buffer_minutes,
        deny_first_weekend=not args.no_deny_first_weekend,
        include_paused=args.include_paused,
    )

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    if args.format == "json":
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        mw = report["maintenance_window"]
        print(
            f"C3b Maint Window Scan: {mw['protected_window_tw']} "
            f"(gcloud SAT {mw['gcloud_hour_utc']:02d}:00 UTC) | "
            f"scanned={report['total_jobs_scanned']} paused_skipped={len(report['paused_jobs_skipped'])} "
            f"covered_by_deny={report['covered_by_deny_period_count']} "
            f"tolerated_failsafe={report['tolerated_failsafe_overlap_count']} "
            f"uncovered_collisions={report['uncovered_collision_count']}"
        )
        for item in report["covered_by_deny_period"]:
            print(
                f"  [DENY-COVERED] {item['job_id']}: {item['occurrence_day_tw']} {item['start_tw']}–{item['end_tw']} TW "
                f"({item['duration_source']})"
            )
        for item in report["tolerated_failsafe_overlaps"]:
            print(
                f"  [FAILSAFE-TOLERATED] {item['job_id']}: {item['occurrence_day_tw']} {item['start_tw']}–{item['end_tw']} TW "
                f"({item['duration_source']}) — {item['reason']}"
            )
        for item in report["paused_collision_warnings"]:
            print(
                f"  [PAUSED-WARNING] {item['job_id']}: {item['occurrence_day_tw']} {item['start_tw']}–{item['end_tw']} TW "
                f"({item['duration_source']}) — {item['reason']}"
            )
        for item in report["uncovered_collisions"]:
            print(
                f"  [COLLISION] {item['job_id']}: {item['occurrence_day_tw']} {item['start_tw']}–{item['end_tw']} TW "
                f"({item['duration_source']}) — {item['reason']}"
            )
        print("C3B_MAINT_SCAN_PASS" if report["passed"] else "C3B_MAINT_SCAN_FAIL")

    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
