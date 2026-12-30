"""M12 R4-gate check: evaluate G1-G7 from a read-only evidence bundle (policy v2).

Reads two local JSON files (the frozen v2 policy and the evidence bundle) and
writes a live_gate_receipt. No network, no D1/KV/GCS access, no writes other
than the receipt file. Any missing or malformed input fails closed, and the
policy must be the frozen v2 one whose canonical sha Wei approved.

Usage:
    python tools/live/r4_gate_check.py --evidence evidence.json \
        --expected-policy-sha256 <sha recorded in DECISIONS> \
        [--policy docs/live/r4_gate_policy_v2.json] [--out receipt.json]
The approved policy sha is read from the repo file next to the policy
(r4_gate_policy_v2.approved_sha256), committed when Wei freezes v2. The
command-line sha must equal that file; no option points at another file.
Exit code 0 only when every gate passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import NormalDist
from typing import Any, Callable
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_POLICY = ROOT / "docs/live/r4_gate_policy_v2.json"
DEFAULT_APPROVED_SHA = ROOT / "docs/live/r4_gate_policy_v2.approved_sha256"
TW = ZoneInfo("Asia/Taipei")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_GIT_SHA = re.compile(r"[0-9a-f]{40}")

_L3_CHECKS = ("composition", "recipe")
_L3_METRICS = ("net_excess", "residual_ic")
_REQUIRED_THRESHOLD_KEYS: dict[str, set[str]] = {
    "allocator_archive": {
        "min_days_compared",
        "max_reproduction_error",
        "max_weight_linf",
        "max_name_set_changes",
        "max_plan_refusal_mismatches",
        "name_support_weight",
    },
    "native_execution_attest": {
        "max_new_worker_failures",
        "max_worker_skipped",
        "max_new_controller_failures",
    },
    "l3_monthly_nonregression": {
        "min_paired_days",
        "min_upper_bound",
        "hac_level",
    },
}


class EvidenceError(ValueError):
    """Evidence or policy is missing or malformed; the gate fails closed."""


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def sha256_of(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def _need(mapping: Any, key: str) -> Any:
    if not isinstance(mapping, dict) or key not in mapping or mapping[key] is None:
        raise EvidenceError(f"missing:{key}")
    return mapping[key]


def _dict(value: Any, name: str) -> dict:
    if not isinstance(value, dict):
        raise EvidenceError(f"not_an_object:{name}")
    return value


def _number(value: Any, name: str, *, minimum: float | None = None) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        raise EvidenceError(f"not_a_number:{name}")
    if minimum is not None and float(value) < minimum:
        raise EvidenceError(f"below_minimum:{name}")
    return float(value)


def _int(value: Any, name: str, *, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise EvidenceError(f"not_an_int:{name}")
    return value


def _is_sha(value: Any) -> bool:
    """A lowercase hex sha256 string; a JSON number of 64 digits is malformed, not a sha."""
    return isinstance(value, str) and bool(_SHA256.fullmatch(value))


def _is_git_sha(value: Any) -> bool:
    return isinstance(value, str) and bool(_GIT_SHA.fullmatch(value))


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EvidenceError(f"empty:{name}")
    return value


def _day(value: Any, name: str) -> str:
    if not isinstance(value, str):
        raise EvidenceError(f"bad_date:{name}")
    try:
        if date.fromisoformat(value).isoformat() == value:
            return value
    except ValueError:
        pass
    raise EvidenceError(f"bad_date:{name}")


def _tz_datetime(value: Any, name: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise EvidenceError(f"bad_timestamp:{name}")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise EvidenceError(f"bad_timestamp:{name}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EvidenceError(f"naive_timestamp:{name}")
    return parsed


def _by_day(rows: Any, name: str) -> dict[str, dict]:
    if not isinstance(rows, list):
        raise EvidenceError(f"not_a_list:{name}")
    out: dict[str, dict] = {}
    for row in rows:
        day = _day(_need(_dict(row, name), "date"), name)
        if day in out:
            raise EvidenceError(f"duplicate_date:{name}:{day}")
        out[day] = row
    return out


def trading_days(start: str, end: str, holidays: set[str]) -> list[str]:
    """TWSE trading days in [start, end]: weekdays that are not holiday-KV closures."""
    day, last, out = date.fromisoformat(start), date.fromisoformat(end), []
    while day <= last:
        if day.weekday() < 5 and day.isoformat() not in holidays:
            out.append(day.isoformat())
        day += timedelta(days=1)
    return out


def hac_mean_ci(values: list[float], lag: int, level: float) -> dict[str, Any]:
    """Mean with a Newey-West (Bartlett) standard error and a normal CI."""
    n = len(values)
    if n < 2:
        raise EvidenceError("too_few_observations")
    mean = sum(values) / n
    resid = [v - mean for v in values]
    gamma = lambda k: sum(resid[t] * resid[t - k] for t in range(k, n)) / n  # noqa: E731
    long_run = gamma(0) + 2 * sum((1 - k / (lag + 1)) * gamma(k) for k in range(1, min(lag, n - 1) + 1))
    se = math.sqrt(max(long_run, 0.0) / n)
    z = NormalDist().inv_cdf(0.5 + level / 2)
    low, high = mean - z * se, mean + z * se
    return {"n": n, "mean": mean, "se": se, "lag": lag, "ci_low": low, "ci_high": high,
            "ci_crosses_zero": low <= 0.0 <= high}


def hac_upper(values: list[float], level: float = 0.90) -> float:
    """One-sided Newey-West (Bartlett) HAC upper bound matching r33_oof_checks._hac_bounds."""
    n = len(values)
    if n < 2:
        raise EvidenceError("too_few_observations")
    if isinstance(level, bool) or not isinstance(level, (int, float)) or not 0.0 < float(level) < 1.0:
        raise EvidenceError("bad_hac_level")
    mean = sum(values) / n
    c = [v - mean for v in values]
    lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
    lrv = sum(x * x for x in c) / n + sum(
        2 * (1 - k / (lags + 1)) * (sum(c[i] * c[i - k] for i in range(k, n)) / n)
        for k in range(1, lags + 1)
    )
    half = NormalDist().inv_cdf(float(level)) * math.sqrt(max(lrv, 0.0) / n)
    return mean + half


def _sign(value: float) -> int:
    return (value > 0) - (value < 0)


def _exact_equal(a: Any, b: Any) -> bool:
    """Exact recursive equality that treats bool as distinct from int."""
    if type(a) is bool or type(b) is bool:
        return type(a) is type(b) and a == b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_exact_equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_exact_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if type(a) is int and type(b) is int:
            return a == b
        return float(a) == float(b)
    return type(a) is type(b) and a == b


def _validate_threshold_block(kind: str, cfg: dict) -> None:
    int_min1 = {"min_days_compared", "min_paired_days"}
    int_min0 = {
        "max_name_set_changes",
        "max_plan_refusal_mismatches",
        "max_new_worker_failures",
        "max_worker_skipped",
        "max_new_controller_failures",
    }
    if not cfg:
        raise EvidenceError(f"policy_thresholds_empty:{kind}")
    if kind in _REQUIRED_THRESHOLD_KEYS and set(cfg.keys()) != _REQUIRED_THRESHOLD_KEYS[kind]:
        raise EvidenceError(f"policy_threshold_keys_mismatch:{kind}")
    for key, val in cfg.items():
        if key in int_min1:
            if type(val) is not int or val < 1:
                raise EvidenceError(f"policy_threshold_invalid:{kind}.{key}")
        elif key in int_min0:
            if type(val) is not int or val < 0:
                raise EvidenceError(f"policy_threshold_invalid:{kind}.{key}")
        elif key == "hac_level":
            lv = _number(val, f"policy.thresholds.{kind}.{key}")
            if not 0.0 < lv < 1.0:
                raise EvidenceError(f"policy_threshold_invalid:{kind}.{key}")
        else:
            _number(val, f"policy.thresholds.{kind}.{key}", minimum=0.0)


def validate_policy(policy: Any) -> dict:
    policy = _dict(policy, "policy")
    if policy.get("schema_version") != "r4-gate-policy-v2":
        raise EvidenceError("policy_schema_invalid")
    paper, signal = _dict(_need(policy, "paper"), "paper"), _dict(_need(policy, "signal"), "signal")
    minimum = int(_number(_need(paper, "min_trading_days_under_slice_a_identity"), "min_days", minimum=1))
    horizon = int(_number(_need(signal, "target_horizon_trading_days"), "horizon", minimum=1))
    if minimum <= horizon + 1:
        raise EvidenceError("policy_window_shorter_than_horizon")
    for key, container in (
        ("identity_fields", paper),
        ("decision_identity_fields", paper),
        ("record_only_identity_fields", paper),
        ("z_tails", signal),
    ):
        if not isinstance(container.get(key), list) or not container[key]:
            raise EvidenceError(f"policy_list_empty:{key}")
    id_fields = [_text(f, "identity_fields") for f in paper["identity_fields"]]
    dec_fields = [_text(f, "decision_identity_fields") for f in paper["decision_identity_fields"]]
    rec_fields = [_text(f, "record_only_identity_fields") for f in paper["record_only_identity_fields"]]
    if len(set(id_fields)) != len(id_fields) or len(set(dec_fields)) != len(dec_fields) \
            or len(set(rec_fields)) != len(rec_fields):
        raise EvidenceError("policy_identity_fields_duplicate")
    if set(dec_fields) & set(rec_fields):
        raise EvidenceError("policy_identity_fields_overlap")
    if (set(dec_fields) | set(rec_fields)) != set(id_fields):
        raise EvidenceError("policy_identity_fields_partition_mismatch")
    d12 = _dict(_need(policy, "d12_replay"), "d12_replay")
    _text(_need(d12, "receipt_schema"), "d12_replay.receipt_schema")
    req_kind = _dict(_need(d12, "required_kind"), "d12_replay.required_kind")
    if set(req_kind.keys()) != set(dec_fields):
        raise EvidenceError("policy_required_kind_keys_mismatch")
    for field, kind in req_kind.items():
        _text(kind, f"d12_replay.required_kind.{field}")
    thresholds = _dict(_need(d12, "thresholds"), "d12_replay.thresholds")
    for kind, cfg in thresholds.items():
        _dict(cfg, f"d12_replay.thresholds.{kind}")
    count_floor = paper.get("count_floor")
    if policy.get("status") == "frozen":
        _day(count_floor, "policy.paper.count_floor")
        for kind, cfg in thresholds.items():
            _validate_threshold_block(kind, cfg)
    elif count_floor is not None:
        _day(count_floor, "policy.paper.count_floor")
    tail_min = _dict(_need(signal, "tail_min_days_with_names"), "tail_min_days_with_names")
    if sorted(tail_min) != sorted(str(tail) for tail in signal["z_tails"]):
        raise EvidenceError("policy_tail_min_days_keys_mismatch")
    for tail, days in tail_min.items():
        # Each tail needs its own floor (Wei 11/18: z>=1.5 every realized day, z>=2 at least 10).
        if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= minimum - horizon:
            raise EvidenceError(f"policy_tail_min_days_invalid:{tail}")
    level = _number(_need(signal, "ci_level"), "ci_level")
    if not 0 < level < 1:
        raise EvidenceError("policy_ci_level_invalid")
    for key in ("allocator_decisions_required", "live_tests_required", "live_receipts_required"):
        if not isinstance(policy.get(key), list) or not policy[key]:
            raise EvidenceError(f"policy_list_empty:{key}")
    if not isinstance(_dict(_need(policy, "calendar"), "calendar").get("official_closures"), list):
        raise EvidenceError("policy_official_closures_missing")
    if not isinstance(_dict(_need(policy, "health"), "health").get("zero_count_fields"), list):
        raise EvidenceError("policy_list_empty:zero_count_fields")
    return policy


# ---- D-12 receipt metrics & verification -------------------------------------

def d12_metrics(
    days: list[dict[str, Any]],
    support: float = 1e-7,
    *,
    from_allocator_id: str | None = None,
) -> dict[str, Any]:
    """Recompute allocator_archive metrics from per-day replay records."""
    _ = _number(support, "name_support_weight", minimum=0.0)
    if not isinstance(days, list):
        raise EvidenceError("not_a_list:days")
    compared: list[dict[str, Any]] = []
    repro_errors: list[float] = []
    linfs: list[float] = []
    name_changes = 0
    refusal_mismatches = 0
    prev_day: str | None = None
    for row in days:
        row = _dict(row, "days[]")
        sig_day = _day(row.get("signal_date"), "days[].signal_date")
        if prev_day is not None and sig_day <= prev_day:
            raise EvidenceError("non_increasing_signal_date")
        prev_day = sig_day
        status = row.get("status")
        if isinstance(status, str) and status.startswith("not_applicable:"):
            continue
        if status != "compared":
            raise EvidenceError(f"bad_day_status:{status}")
        if type(row.get("from_has_plan")) is not bool or type(row.get("to_has_plan")) is not bool:
            raise EvidenceError("bad_has_plan")
        linf = _number(row.get("weight_linf"), "days[].weight_linf", minimum=0.0)
        linfs.append(linf)
        repro = row.get("reproduction_error")
        if from_allocator_id is not None:
            stored_pid = row.get("stored_policy_identity")
            if stored_pid == from_allocator_id:
                if repro is None:
                    raise EvidenceError("reproduction_missing")
            else:
                if repro is not None:
                    raise EvidenceError("reproduction_unexpected")
        if repro is not None:
            repro_errors.append(_number(repro, "days[].reproduction_error", minimum=0.0))
        added = row.get("names_added")
        removed = row.get("names_removed")
        if not isinstance(added, list) or not isinstance(removed, list):
            raise EvidenceError("bad_names_list")
        if any(not isinstance(s, str) or not s.strip() for s in (*added, *removed)):
            raise EvidenceError("bad_name_entry")
        name_changes += len(added) + len(removed)
        if row["from_has_plan"] != row["to_has_plan"]:
            refusal_mismatches += 1
        compared.append(row)
    return {
        "days_compared": len(compared),
        "max_reproduction_error": max(repro_errors) if repro_errors else None,
        "max_weight_linf": max(linfs) if linfs else 0.0,
        "name_set_changes": name_changes,
        "plan_refusal_mismatches": refusal_mismatches,
    }


def attest_metrics(suites: dict[str, Any]) -> dict[str, int]:
    """Recompute native_execution_attest metrics from Worker and controller suite results."""
    suites = _dict(suites, "suites")
    worker = _dict(_need(suites, "worker"), "suites.worker")
    controller = _dict(_need(suites, "controller"), "suites.controller")
    w_nf = worker.get("new_failures")
    c_nf = controller.get("new_failures")
    if not isinstance(w_nf, list) or not isinstance(c_nf, list):
        raise EvidenceError("bad_new_failures")
    w_skipped = _int(worker.get("skipped"), "suites.worker.skipped", minimum=0)
    return {
        "new_worker_failures": len(w_nf),
        "worker_skipped": w_skipped,
        "new_controller_failures": len(c_nf),
    }


def l3_nonregression_metrics(series: list[dict[str, Any]], level: float = 0.90) -> list[dict[str, Any]]:
    """Recompute l3_monthly_nonregression per-series n/mean/hac90_upper."""
    if not isinstance(series, list) or not series:
        raise EvidenceError("bad_series")
    out: list[dict[str, Any]] = []
    for item in series:
        item = _dict(item, "series[]")
        check = item.get("check")
        metric = item.get("metric")
        member = item.get("member")
        days = item.get("days")
        if not isinstance(days, list) or len(days) < 2:
            raise EvidenceError("bad_series_days")
        vals = [_number(_dict(d, "series[].days[]").get("diff"), "diff") for d in days]
        out.append({
            "check": check,
            "member": member,
            "metric": metric,
            "n": len(vals),
            "mean": sum(vals) / len(vals),
            "hac90_upper": hac_upper(vals, level=level),
        })
    return out


def _is_legacy_d12_receipt(entry: dict[str, Any]) -> bool:
    return (
        "receipt" not in entry
        and "from_identity_sha256" in entry
        and "to_identity_sha256" in entry
        and "wei_confirmed" in entry
    )


def _required_replay_kinds(changed_fields: list[str], req_kind: dict[str, str]) -> list[str]:
    """Determine required replay kinds for a set of changed decision identity fields."""
    kinds: list[str] = []
    changed = set(changed_fields)
    if "l3_identity" in changed:
        kinds.append(req_kind["l3_identity"])
    elif "allocator_identity" in changed:
        kinds.append(req_kind["allocator_identity"])
    if "execution_owner_version" in changed:
        kinds.append(req_kind["execution_owner_version"])
    for field in changed_fields:
        if field not in ("l3_identity", "allocator_identity", "execution_owner_version"):
            kinds.append(req_kind[field])
    # Deduplicate preserving order
    return list(dict.fromkeys(kinds))


def _verify_allocator_replay(
    replay: dict[str, Any],
    thresh: dict[str, Any],
    from_allocator_id: str,
) -> str | None:
    try:
        support = _number(thresh["name_support_weight"], "name_support_weight", minimum=0.0)
        computed = d12_metrics(replay.get("days"), support, from_allocator_id=from_allocator_id)
    except EvidenceError as exc:
        msg = str(exc)
        if msg == "non_increasing_signal_date":
            return "receipt_invalid:days"
        if msg in ("reproduction_missing", "reproduction_unexpected"):
            return "receipt_invalid:reproduction"
        return "receipt_invalid:metrics_mismatch"
    if computed["max_reproduction_error"] is None:
        return "receipt_invalid:reproduction"
    if not isinstance(replay.get("metrics"), dict) or not _exact_equal(replay["metrics"], computed):
        return "receipt_invalid:metrics_mismatch"
    if computed["days_compared"] < thresh["min_days_compared"]:
        return "over_threshold:min_days_compared"
    if computed["max_reproduction_error"] > thresh["max_reproduction_error"]:
        return "over_threshold:max_reproduction_error"
    if computed["max_weight_linf"] > thresh["max_weight_linf"]:
        return "over_threshold:max_weight_linf"
    if computed["name_set_changes"] > thresh["max_name_set_changes"]:
        return "over_threshold:name_set_changes"
    if computed["plan_refusal_mismatches"] > thresh["max_plan_refusal_mismatches"]:
        return "over_threshold:plan_refusal_mismatches"
    return None


def _verify_attest_replay(replay: dict[str, Any], thresh: dict[str, Any], main_sha: str) -> str | None:
    changes = replay.get("native_identity_changes")
    if (
        not isinstance(changes, list)
        or not changes
        or any(not isinstance(p, str) or not p.strip() for p in changes)
        or changes != sorted(changes)
        or len(set(changes)) != len(changes)
    ):
        return "receipt_invalid:attest_changes"
    suites = replay.get("suites")
    if not isinstance(suites, dict):
        return "receipt_invalid:attest_sha"
    worker = suites.get("worker")
    controller = suites.get("controller")
    if not isinstance(worker, dict) or not isinstance(controller, dict):
        return "receipt_invalid:attest_sha"
    to_sha = replay.get("to_release_sha")
    from_sha = replay.get("from_release_sha")
    if (
        not _is_git_sha(from_sha)
        or not _is_git_sha(to_sha)
        or not _is_git_sha(main_sha)
        or from_sha == to_sha
        or worker.get("base_sha") != from_sha
        or controller.get("base_sha") != from_sha
        or to_sha != worker.get("sha")
        or to_sha != controller.get("sha")
        or to_sha != main_sha
    ):
        return "receipt_invalid:attest_sha"
    try:
        computed = attest_metrics(suites)
    except EvidenceError:
        return "receipt_invalid:metrics_mismatch"
    if not isinstance(replay.get("metrics"), dict) or not _exact_equal(replay["metrics"], computed):
        return "receipt_invalid:metrics_mismatch"
    if computed["new_worker_failures"] > thresh["max_new_worker_failures"]:
        return "over_threshold:new_worker_failures"
    if computed["worker_skipped"] > thresh["max_worker_skipped"]:
        return "over_threshold:worker_skipped"
    if computed["new_controller_failures"] > thresh["max_new_controller_failures"]:
        return "over_threshold:new_controller_failures"
    return None


def _verify_l3_nonregression_replay(
    replay: dict[str, Any],
    thresh: dict[str, Any],
    effective_day: str,
) -> str | None:
    if not isinstance(replay.get("cohort_id"), str) or not replay["cohort_id"].strip():
        return "receipt_invalid:series"
    if not _is_sha(replay.get("lifecycle_receipt_sha256")):
        return "receipt_invalid:series"
    series = replay.get("series")
    if not isinstance(series, list) or not series:
        return "receipt_invalid:series"
    min_days = int(thresh["min_paired_days"])
    hac_level = float(thresh["hac_level"])
    min_ub = float(thresh["min_upper_bound"])

    seen_keys: set[tuple[str, str | None, str]] = set()
    comp_metrics: set[str] = set()
    recipe_by_member: dict[str, set[str]] = {}
    for item in series:
        if not isinstance(item, dict):
            return "receipt_invalid:series"
        check = item.get("check")
        member = item.get("member")
        metric = item.get("metric")
        days = item.get("days")
        if check not in _L3_CHECKS or metric not in _L3_METRICS:
            return "receipt_invalid:series"
        if check == "composition":
            if member is not None:
                return "receipt_invalid:series"
        else:
            if not isinstance(member, str) or not member.strip():
                return "receipt_invalid:series"
        key = (check, member, metric)
        if key in seen_keys:
            return "receipt_invalid:series"
        seen_keys.add(key)
        if not isinstance(days, list) or len(days) < min_days:
            return "receipt_invalid:series"
        prev_day: str | None = None
        for drow in days:
            if not isinstance(drow, dict):
                return "receipt_invalid:series"
            try:
                day_str = _day(drow.get("date"), "series.date")
                _number(drow.get("diff"), "series.diff")
            except EvidenceError:
                return "receipt_invalid:series"
            if prev_day is not None and day_str <= prev_day:
                return "receipt_invalid:series"
            prev_day = day_str
        if prev_day is None or prev_day >= effective_day:
            return "receipt_invalid:series"
        if check == "composition":
            comp_metrics.add(metric)
        else:
            recipe_by_member.setdefault(member, set()).add(metric)

    if comp_metrics != set(_L3_METRICS):
        return "receipt_invalid:kind_missing:composition"
    if not recipe_by_member or any(ms != set(_L3_METRICS) for ms in recipe_by_member.values()):
        return "receipt_invalid:kind_missing:recipe"

    try:
        computed = l3_nonregression_metrics(series, level=hac_level)
    except EvidenceError:
        return "receipt_invalid:series"
    reported = replay.get("metrics")
    if not isinstance(reported, list) or not _exact_equal(reported, computed):
        return "receipt_invalid:metrics_mismatch"
    for row in computed:
        if row["hac90_upper"] < min_ub:
            mem_label = row["member"] if row["member"] is not None else "null"
            return f"over_threshold:hac90_upper:{row['check']}:{mem_label}:{row['metric']}"
    return None


def verify_d12_receipt(
    entry: Any,
    policy: dict[str, Any],
    release_rows: list[dict[str, Any]],
) -> tuple[tuple[str, str, str] | None, str]:
    """Validate one D-12 receipt entry in the exact 9-step order of design.md §2 & ADDENDUM.

    Returns ((from_sha, to_sha, effective_paper_day), "ok") on success, or (None, reason) on failure.
    """
    if not isinstance(entry, dict) or not isinstance(entry.get("receipt"), dict):
        return None, "receipt_invalid:schema"
    receipt = entry["receipt"]
    d12_cfg = policy["d12_replay"]
    dec_fields: list[str] = policy["paper"]["decision_identity_fields"]
    req_kind_map: dict[str, str] = d12_cfg["required_kind"]
    thresholds: dict[str, dict[str, Any]] = d12_cfg["thresholds"]

    # 1. schema_version
    if receipt.get("schema_version") != d12_cfg["receipt_schema"]:
        return None, "receipt_invalid:schema"

    # 2. receipt_sha256
    receipt_sha = entry.get("receipt_sha256")
    try:
        computed_sha = sha256_of(receipt)
    except (TypeError, ValueError):
        return None, "receipt_invalid:sha_mismatch"
    if not _is_sha(receipt_sha) or computed_sha != receipt_sha:
        return None, "receipt_invalid:sha_mismatch"

    # 3. from_identity / to_identity and their sha256s
    from_id = receipt.get("from_identity")
    to_id = receipt.get("to_identity")
    if not isinstance(from_id, dict) or not isinstance(to_id, dict):
        return None, "receipt_invalid:identity_sha"
    if set(from_id.keys()) != set(dec_fields) or set(to_id.keys()) != set(dec_fields):
        return None, "receipt_invalid:identity_sha"
    if any(not isinstance(from_id[f], str) or not from_id[f].strip() for f in dec_fields) or any(
        not isinstance(to_id[f], str) or not to_id[f].strip() for f in dec_fields
    ):
        return None, "receipt_invalid:identity_sha"
    from_sha = sha256_of(from_id)
    to_sha = sha256_of(to_id)
    if receipt.get("from_identity_sha256") != from_sha or receipt.get("to_identity_sha256") != to_sha:
        return None, "receipt_invalid:identity_sha"

    # 4. changed_fields
    actual_changed = sorted(f for f in dec_fields if from_id[f] != to_id[f])
    if not actual_changed or receipt.get("changed_fields") != actual_changed:
        return None, "receipt_invalid:changed_fields"

    # 5. required replay kinds & threshold support
    replays = receipt.get("replays")
    if not isinstance(replays, list) or not replays:
        req = _required_replay_kinds(actual_changed, req_kind_map)
        first_kind = req[0]
        if first_kind not in thresholds:
            return None, f"receipt_invalid:kind_unsupported:{first_kind}"
        return None, f"receipt_invalid:kind_missing:{first_kind}"
    by_kind: dict[str, dict[str, Any]] = {}
    for rep in replays:
        if not isinstance(rep, dict) or not isinstance(rep.get("kind"), str) or not rep["kind"].strip():
            return None, "receipt_invalid:schema"
        kind = rep["kind"]
        if kind in by_kind:
            return None, f"receipt_invalid:duplicate_kind:{kind}"
        by_kind[kind] = rep

    required_kinds = _required_replay_kinds(actual_changed, req_kind_map)
    for kind in required_kinds:
        if kind not in thresholds:
            return None, f"receipt_invalid:kind_unsupported:{kind}"
        if kind not in by_kind:
            return None, f"receipt_invalid:kind_missing:{kind}"
    for kind in by_kind:
        if kind not in thresholds:
            return None, f"receipt_invalid:kind_unsupported:{kind}"

    # Validate basic envelope fields needed for attest/confirmation/release checks
    release_obj = receipt.get("release")
    if not isinstance(release_obj, dict) or not isinstance(release_obj.get("grant_key"), str) \
            or not release_obj["grant_key"].strip() or not _is_git_sha(release_obj.get("main_sha")):
        return None, "receipt_invalid:release_mismatch"
    try:
        effective_day = _day(receipt.get("effective_paper_day"), "effective_paper_day")
        generated_at = _tz_datetime(receipt.get("generated_at"), "generated_at")
    except EvidenceError:
        return None, "receipt_invalid:schema"

    # 6 & 7. Per-kind metric recomputation and threshold comparisons
    for kind, rep in by_kind.items():
        thresh = thresholds[kind]
        if kind == "allocator_archive":
            err = _verify_allocator_replay(rep, thresh, from_id["allocator_identity"])
        elif kind == "native_execution_attest":
            err = _verify_attest_replay(rep, thresh, release_obj["main_sha"])
        elif kind == "l3_monthly_nonregression":
            err = _verify_l3_nonregression_replay(rep, thresh, effective_day)
        else:
            err = f"receipt_invalid:kind_unsupported:{kind}"
        if err is not None:
            return None, err

    # 8. wei_confirmation (approval_option + aq_options + exact answer + timestamp order + aq_ref)
    approval_option = receipt.get("approval_option")
    if not isinstance(approval_option, str) or not approval_option.strip():
        return None, "receipt_invalid:confirmation:approval_option_missing"
    approval_norm = approval_option.strip()

    conf = entry.get("wei_confirmation")
    if not isinstance(conf, dict):
        return None, "receipt_invalid:confirmation:question_lacks_sha"
    aq_question = conf.get("aq_question")
    if not isinstance(aq_question, str) or receipt_sha not in aq_question:
        return None, "receipt_invalid:confirmation:question_lacks_sha"
    aq_options = conf.get("aq_options")
    if (
        not isinstance(aq_options, list)
        or not (2 <= len(aq_options) <= 4)
        or any(not isinstance(opt, str) or not opt.strip() for opt in aq_options)
    ):
        return None, "receipt_invalid:confirmation:options_invalid"
    norm_options = [opt.strip() for opt in aq_options]
    if len(set(norm_options)) != len(norm_options):
        return None, "receipt_invalid:confirmation:options_invalid"
    if approval_norm not in norm_options:
        return None, "receipt_invalid:confirmation:options_invalid"

    aq_answer = conf.get("aq_answer")
    if not isinstance(aq_answer, str) or aq_answer.strip() != approval_norm:
        return None, "receipt_invalid:confirmation:answer_not_approval"
    try:
        answered_at = _tz_datetime(conf.get("answered_at"), "answered_at")
    except EvidenceError:
        return None, "receipt_invalid:confirmation:order"
    cutoff = datetime.fromisoformat(f"{effective_day}T09:00:00").replace(tzinfo=TW)
    if answered_at < generated_at or answered_at >= cutoff:
        return None, "receipt_invalid:confirmation:order"
    aq_ref = conf.get("aq_ref")
    if not isinstance(aq_ref, str) or not aq_ref.strip():
        return None, "receipt_invalid:confirmation:ref"

    # 9. release_timeline lookup + non-empty authorization + pre-merge confirmation ordering
    matching_rows = [
        r for r in (release_rows or [])
        if isinstance(r, dict) and r.get("effective_from") == effective_day
    ]
    if len(matching_rows) != 1:
        return None, "receipt_invalid:release_mismatch"
    rel_row = matching_rows[0]
    if (
        rel_row.get("grant_key") != release_obj["grant_key"]
        or rel_row.get("execution_owner_version") != to_id["execution_owner_version"]
    ):
        return None, "receipt_invalid:release_mismatch"
    auth = rel_row.get("authorization")
    if not isinstance(auth, str) or not auth.strip():
        return None, "receipt_invalid:release_mismatch"
    try:
        merged_at = _tz_datetime(rel_row.get("merged_at"), "merged_at")
    except EvidenceError:
        return None, "receipt_invalid:confirmation:not_before_merge"
    if answered_at >= merged_at:
        return None, "receipt_invalid:confirmation:not_before_merge"

    return (from_sha, to_sha, effective_day), "ok"


def _transition_keys_for_failed_entry(entry: dict[str, Any], dec_fields: list[str]) -> list[tuple[str, str, str]]:
    """Extract candidate (from_sha, to_sha, effective_paper_day) keys from an invalid receipt for diagnostics."""
    receipt = entry.get("receipt")
    if not isinstance(receipt, dict):
        return []
    eff = receipt.get("effective_paper_day")
    if not isinstance(eff, str):
        return []
    keys: list[tuple[str, str, str]] = []
    f_sha = receipt.get("from_identity_sha256")
    t_sha = receipt.get("to_identity_sha256")
    if isinstance(f_sha, str) and isinstance(t_sha, str):
        keys.append((f_sha, t_sha, eff))
    f_id = receipt.get("from_identity")
    t_id = receipt.get("to_identity")
    if isinstance(f_id, dict) and isinstance(t_id, dict) \
            and set(f_id.keys()) == set(dec_fields) and set(t_id.keys()) == set(dec_fields):
        try:
            cf, ct = sha256_of(f_id), sha256_of(t_id)
            if (cf, ct, eff) not in keys:
                keys.append((cf, ct, eff))
        except (TypeError, ValueError):
            pass
    return keys


# ---- gates -------------------------------------------------------------------

def gate_identity(policy: dict, ev: dict, now: datetime) -> tuple[bool, dict, list[str]]:
    """G1 v2: consecutive trading days under decision_identity_fields (D-12 receipts bridge changes)."""
    all_fields: list[str] = policy["paper"]["identity_fields"]
    dec_fields: list[str] = policy["paper"]["decision_identity_fields"]
    minimum = int(policy["paper"]["min_trading_days_under_slice_a_identity"])
    count_floor_raw = policy["paper"].get("count_floor")
    count_floor = _day(count_floor_raw, "policy.paper.count_floor") if count_floor_raw is not None else None

    slice_a_obj = _dict(_need(ev, "slice_a_identity"), "slice_a_identity")
    slice_a_first_day = _day(_need(slice_a_obj, "first_paper_day"), "slice_a_identity.first_paper_day")
    slice_a_id_raw = _dict(_need(slice_a_obj, "identity"), "slice_a_identity.identity")
    slice_a_id = {f: _text(_need(slice_a_id_raw, f), f) for f in all_fields}
    _text(_need(slice_a_obj, "evidence_ref"), "slice_a_identity.evidence_ref")
    slice_a_decision = {f: slice_a_id[f] for f in dec_fields}

    as_of = _day(_need(ev, "as_of"), "as_of")
    start = _day(_need(ev, "calendar_start"), "calendar_start")
    official = {_day(d, "official_closures") for d in policy["calendar"]["official_closures"]}
    ad_hoc = set()
    for row in _need(ev, "ad_hoc_closures"):
        row = _dict(row, "ad_hoc_closures")
        day = _day(_need(row, "date"), "ad_hoc_closures")
        if row.get("wei_confirmed") is not True:
            raise EvidenceError(f"ad_hoc_closure_unconfirmed:{day}")
        _text(row.get("reason"), f"ad_hoc_closure_reason:{day}")
        ad_hoc.add(day)
    holidays = official | ad_hoc
    calendar = trading_days(start, as_of, holidays)
    # Freshness: as_of must be the latest trading day on or before today (Taiwan time).
    today = now.astimezone(TW).date().isoformat()
    if as_of > today:
        raise EvidenceError("evidence_newer_than_receipt")
    if not calendar or calendar[-1] != as_of or trading_days(as_of, today, holidays)[1:]:
        raise EvidenceError("as_of_not_latest_trading_day")

    if start != slice_a_first_day:
        raise EvidenceError("slice_a_first_paper_day_mismatch")

    days = _by_day(_need(ev, "paper_days"), "paper_days")
    first_row = days.get(slice_a_first_day)
    if first_row is None:
        raise EvidenceError("slice_a_identity_mismatch")
    first_id_raw = _dict(_need(first_row, "identity"), "identity")
    first_id = {f: _text(_need(first_id_raw, f), f) for f in all_fields}
    if {f: first_id[f] for f in dec_fields} != slice_a_decision:
        raise EvidenceError("slice_a_identity_mismatch")

    release_rows_raw = ev.get("release_timeline", [])
    if not isinstance(release_rows_raw, list):
        raise EvidenceError("not_a_list:release_timeline")
    release_rows = [_dict(r, "release_timeline") for r in release_rows_raw]

    receipts_raw = _need(ev, "d12_replay_receipts")
    if not isinstance(receipts_raw, list):
        raise EvidenceError("not_a_list:d12_replay_receipts")
    bridges: dict[tuple[str, str, str], dict[str, Any]] = {}
    failed_by_transition: dict[tuple[str, str, str], list[str]] = {}
    invalid_receipts: list[dict[str, Any]] = []
    legacy_receipts_ignored = 0

    for entry in receipts_raw:
        entry = _dict(entry, "d12_replay_receipts")
        if _is_legacy_d12_receipt(entry):
            legacy_receipts_ignored += 1
            continue
        bridge_key, reason = verify_d12_receipt(entry, policy, release_rows)
        if bridge_key is not None:
            rec = entry["receipt"]
            bridges[bridge_key] = {
                "date": rec["effective_paper_day"],
                "receipt_sha256": entry["receipt_sha256"],
                "changed_fields": rec["changed_fields"],
                "metrics": {rep["kind"]: rep["metrics"] for rep in rec["replays"]},
            }
        else:
            invalid_receipts.append({"receipt_sha256": entry.get("receipt_sha256"), "reason": reason})
            for tkey in _transition_keys_for_failed_entry(entry, dec_fields):
                failed_by_transition.setdefault(tkey, []).append(reason)

    floor = max(slice_a_first_day, count_floor) if count_floor else slice_a_first_day
    window: list[str] = []
    grant_key_changes: list[dict[str, str]] = []
    bridges_used: list[dict[str, Any]] = []
    unbridged_change: dict[str, Any] | None = None
    later_day: str | None = None
    later_d_id: dict[str, str] | None = None
    later_dsha: str | None = None
    later_grant_key: str | None = None
    stopped_on_gap = False

    for day in reversed(calendar):
        if day < floor:
            break
        row = days.get(day)
        if row is None:
            stopped_on_gap = True
            break  # A trading day with no Paper record ends the streak.
        id_all = {f: _text(_need(_dict(_need(row, "identity"), "identity"), f), f) for f in all_fields}
        d_id = {f: id_all[f] for f in dec_fields}
        dsha = sha256_of(d_id)
        gkey = id_all["grant_key"]
        if later_day is not None:
            if gkey != later_grant_key:
                grant_key_changes.append({"date": later_day, "from": gkey, "to": later_grant_key})
            if dsha != later_dsha:
                tkey = (dsha, later_dsha, later_day)
                if tkey in bridges:
                    bridges_used.append(bridges[tkey])
                else:
                    changed = sorted(f for f in dec_fields if d_id[f] != later_d_id[f])
                    reasons = failed_by_transition.get(tkey)
                    unbridged_change = {
                        "date": later_day,
                        "from_sha": dsha,
                        "to_sha": later_dsha,
                        "changed_fields": changed,
                        "reason": reasons[0] if reasons else "no_receipt",
                    }
                    break
        window.append(day)
        later_day = day
        later_d_id = d_id
        later_dsha = dsha
        later_grant_key = gkey

    window.reverse()
    grant_key_changes.reverse()
    bridges_used.reverse()

    if unbridged_change is not None:
        start_reason = "unbridged_change"
    elif stopped_on_gap:
        start_reason = "paper_day_gap"
    elif count_floor is not None and count_floor > slice_a_first_day:
        start_reason = "count_floor"
    else:
        start_reason = "slice_a_first_day"

    passed = len(window) >= minimum
    details = {
        "trading_days": len(window),
        "required": minimum,
        "first_day": window[0] if window else None,
        "last_day": window[-1] if window else None,
        "start_reason": start_reason,
        "slice_a_first_paper_day": slice_a_first_day,
        "count_floor": count_floor,
        "grant_key_changes": grant_key_changes,
        "bridges_used": bridges_used,
        "unbridged_change": unbridged_change,
        "invalid_receipts": invalid_receipts,
        "legacy_receipts_ignored": legacy_receipts_ignored,
        "official_closures_in_window": sorted(h for h in official if window and window[0] <= h <= as_of),
        "ad_hoc_closures_in_window": sorted(h for h in ad_hoc if window and window[0] <= h <= as_of),
    }
    return passed, details, window


def gate_health(policy: dict, ev: dict, window: list[str]) -> tuple[bool, dict]:
    """G2: every engineering-health counter is zero on every day of the window."""
    fields = policy["health"]["zero_count_fields"]
    rows = _by_day(_need(ev, "paper_days"), "paper_days")
    breaches = []
    for day in window:
        health = _dict(_need(rows[day], "health"), "health")
        for field in fields:
            count = _number(_need(health, field), f"health.{field}")
            if count != 0:
                breaches.append({"date": day, "field": field, "count": count})
    return bool(window) and not breaches, {"days_checked": len(window), "breaches": breaches}


def _round_trip_cost(ev: dict) -> float:
    fees = _dict(_need(ev, "trading_config_fees"), "trading_config_fees")
    return 2 * _number(_need(fees, "commission"), "fees.commission", minimum=0) \
        + _number(_need(fees, "tax"), "fees.tax", minimum=0)


def gate_signal(policy: dict, ev: dict, window: list[str]) -> tuple[bool, dict]:
    """G3: per z tail, OOS sign agrees with OOF and the CIs overlap.

    The mean and HAC CI net of one round-trip cost are reported only (Wei 10/29); the
    after-cost gate is G4 at the portfolio level.

    A signal day counts only when the calendar shows its horizon realized by as_of;
    the evidence's own flag is not trusted. Regime split is descriptive only.
    """
    cfg = policy["signal"]
    horizon = int(cfg["target_horizon_trading_days"])
    level = float(cfg["ci_level"])
    required = int(policy["paper"]["min_trading_days_under_slice_a_identity"]) - horizon
    cost = _round_trip_cost(ev)
    signal = _dict(_need(ev, "signal"), "signal")
    realized_days = window[:-horizon] if len(window) > horizon else []
    rows = _by_day(_need(signal, "oos_days"), "oos_days")
    missing = [d for d in realized_days if d not in rows]
    if missing:
        raise EvidenceError(f"oos_days_missing:{len(missing)}")
    realized = [rows[d] for d in realized_days]
    details: dict[str, Any] = {"realized_signal_days": len(realized), "required": required,
                               "round_trip_cost": cost, "tails": {}}
    passed = len(realized) >= required
    oof_all = _dict(_need(signal, "oof"), "oof")
    for tail in cfg["z_tails"]:
        values = []
        for row in realized:
            value = _dict(_need(row, "tails"), "tails").get(tail)
            if value is not None:
                values.append(_number(value, f"tail.{tail}"))
        oof = _dict(_need(oof_all, tail), f"oof.{tail}")
        oof_point = _number(_need(oof, "point"), "oof.point")
        oof_low, oof_high = _number(_need(oof, "ci_low"), "oof.ci_low"), _number(_need(oof, "ci_high"), "oof.ci_high")
        tail_required = int(cfg["tail_min_days_with_names"][str(tail)])
        if len(values) < tail_required:
            details["tails"][tail] = {"n": len(values), "required": tail_required, "status": "too_few_days_with_names"}
            passed = False
            continue
        stats = hac_mean_ci(values, horizon - 1, level)
        same_sign = _sign(stats["mean"]) == _sign(oof_point) != 0
        overlap = stats["ci_low"] <= oof_high and oof_low <= stats["ci_high"]
        details["tails"][tail] = {**stats, "required": tail_required, "days_without_names": len(realized) - len(values),
                                  "oof": {"point": oof_point, "ci_low": oof_low, "ci_high": oof_high},
                                  "same_sign_as_oof": same_sign, "ci_overlaps_oof": overlap,
                                  "net_of_round_trip_cost_report_only": {
                                      "mean": stats["mean"] - cost, "ci_low": stats["ci_low"] - cost,
                                      "ci_high": stats["ci_high"] - cost, "clears_cost": stats["mean"] - cost > 0}}
        passed = passed and same_sign and overlap
    rhos = [_number(r["spearman"], "spearman") for r in realized if r.get("spearman") is not None]
    details["spearman_mean"] = sum(rhos) / len(rhos) if rhos else None
    by_state: dict[str, list[float]] = {}
    top = str(cfg["z_tails"][-1])
    for r in realized:
        if r.get("hmm_state") is not None and (r.get("tails") or {}).get(top) is not None:
            by_state.setdefault(str(r["hmm_state"]), []).append(float(r["tails"][top]))
    details["hmm_state_descriptive"] = {k: {"n": len(v), "mean": sum(v) / len(v)} for k, v in sorted(by_state.items())}
    return passed, details


def gate_net_excess(policy: dict, ev: dict, window: list[str]) -> tuple[bool, dict]:
    """G4: Paper net excess after cost from trading:config.fees; Paper account return reported alongside."""
    cost = _round_trip_cost(ev)
    lag = int(policy["signal"]["target_horizon_trading_days"]) - 1
    level = float(policy["signal"]["ci_level"])
    rows = _by_day(_need(ev, "net_excess_days"), "net_excess_days")
    missing = [d for d in window if d not in rows]
    if missing or not window:
        raise EvidenceError(f"net_excess_days_missing:{len(missing)}")
    net = [_number(_need(rows[d], "gross_excess"), "gross_excess")
           - _number(_need(rows[d], "one_way_turnover"), "one_way_turnover", minimum=0) * cost for d in window]
    primary = hac_mean_ci(net, lag, level)
    account = [rows[d].get("paper_account_return") for d in window]
    account_stats = (hac_mean_ci([_number(v, "paper_account_return") for v in account], lag, level)
                     if all(v is not None for v in account) else "unavailable")
    return primary["mean"] > 0, {"cost_per_one_way_turnover": cost, "net_excess": primary,
                                 "paper_account_return": account_stats}


def gate_allocator(policy: dict, ev: dict) -> tuple[bool, dict]:
    """G5: R13 replay and NEW-L08 conclusions carry Wei's decision record."""
    as_of = _day(_need(ev, "as_of"), "as_of")
    decisions = _dict(_need(ev, "allocator_decisions"), "allocator_decisions")
    out = {}
    for key in policy["allocator_decisions_required"]:
        row = decisions.get(key)
        out[key] = (isinstance(row, dict) and row.get("decided_by") == "wei"
                    and isinstance(row.get("receipt_ref"), str) and bool(row["receipt_ref"].strip())
                    and _day(row.get("decided_at"), key) <= as_of)
    return all(out.values()), out


_RECEIPT_CHECKS: dict[str, Callable[[dict], bool]] = {
    # T8: Wei's own Shioaji simulation run.
    "T8": lambda r: _is_sha(r.get("wei_receipt_sha256")),
    # T9: prod R17 pause/resume drill with the gateway submit flag at 0 and no order.
    "T9": lambda r: (_is_sha(r.get("receipt_sha256"))
                     and type(r.get("orders_submitted")) is int and r["orders_submitted"] == 0
                     and r.get("gateway_submit_flag") == "0"),
}


def gate_live_tests(policy: dict, ev: dict) -> tuple[bool, dict]:
    """G6: T1-T7 pass on the release SHA plus the T8/T9 receipts."""
    tests = _dict(_need(ev, "live_tests"), "live_tests")
    release = str(_need(tests, "release_sha"))
    results = _dict(_need(tests, "results"), "results")
    out: dict[str, Any] = {"release_sha_valid": bool(_GIT_SHA.fullmatch(release))}
    for key in policy["live_tests_required"]:
        row = results.get(key)
        out[key] = isinstance(row, dict) and row.get("status") == "pass" and row.get("release_sha") == release
    for key in policy["live_receipts_required"]:
        row, check = tests.get(key), _RECEIPT_CHECKS.get(key)
        out[key] = isinstance(row, dict) and check is not None and check(row)
    return all(out.values()), {"release_sha": release, **out}


def gate_config(policy: dict, ev: dict) -> tuple[bool, dict]:
    """G7: trading:live_config still reads paper, pause lines disabled, broker-NAV capital,
    a verified Live account observation and the frozen slippage band artifact."""
    config = _dict(_need(ev, "live_config"), "live_config")
    pause = config.get("pause")
    observation = _dict(_need(ev, "account_observation"), "account_observation")
    band = ev.get("slippage_band")
    out = {
        "mode_is_paper": config.get("mode") == "paper",
        "pause_lines_present_and_disabled": isinstance(pause, dict) and pause.get("enabled") is False,
        "capital_source_is_broker_nav": config.get("capital_source") == "broker_nav_authoritative_marks",
        "account_observation_verified": (
            observation.get("schema_version") == "live-account-observation-v1"
            and str(observation.get("account_scope") or "").startswith("live:sinopac:")
            and _is_sha(observation.get("sha256"))),
        "slippage_band_frozen": isinstance(band, dict) and _is_sha(band.get("artifact_sha256")),
    }
    refs = {"slippage_band_artifact_sha256": band["artifact_sha256"] if out["slippage_band_frozen"] else None,
            "account_observation_sha256": observation.get("sha256") if out["account_observation_verified"] else None}
    return all(out.values()), {**out, **refs}


GATES: list[tuple[str, Callable[..., tuple[bool, dict]], bool]] = [
    ("G2_health", gate_health, True), ("G3_signal", gate_signal, True), ("G4_net_excess", gate_net_excess, True),
    ("G5_allocator", gate_allocator, False), ("G6_live_tests", gate_live_tests, False), ("G7_config", gate_config, False),
]


def evaluate(policy: Any, evidence: Any, generated_at: datetime, expected_policy_sha256: str) -> dict[str, Any]:
    gates: dict[str, Any] = {}
    window: list[str] = []
    try:
        policy_sha = sha256_of(policy)
    except (TypeError, ValueError):
        policy_sha = None
    try:
        evidence_sha = sha256_of(evidence)
    except (TypeError, ValueError):  # NaN/Infinity anywhere in the bundle
        evidence_sha = None
        gates["evidence_canonical"] = {"status": "FAIL", "error": "evidence_not_canonical_json"}
    try:
        validate_policy(policy)
        if policy_sha is None or policy_sha != expected_policy_sha256:
            raise EvidenceError("policy_sha256_not_the_approved_one")
        if policy.get("status") != "frozen":
            raise EvidenceError("policy_not_frozen")
        gates["policy"] = {"status": "PASS"}
    except Exception as exc:  # noqa: BLE001 - every failure is a FAIL receipt
        gates["policy"] = {"status": "FAIL", "error": f"{type(exc).__name__}:{exc}"}
        policy = None
    if policy is not None:
        try:
            if not isinstance(evidence, dict) or evidence.get("schema_version") != "r4-gate-evidence-v1":
                raise EvidenceError("evidence_schema_invalid")
            # A day that was not received drops out of paper_days, which only shortens the G1 streak and
            # would hide that day from G2/G4. An incomplete collection never passes: collect again.
            not_received = evidence.get("not_received_days", [])
            if evidence.get("collection_status", "ok") != "ok" or not_received != []:
                listed = [r.get("date") for r in not_received if isinstance(r, dict)] \
                    if isinstance(not_received, list) else []
                gates["collection"] = {"status": "FAIL", "error": "evidence_not_received", "days": listed}
            passed, details, window = gate_identity(policy, evidence, generated_at)
            gates["G1_identity"] = {"status": "PASS" if passed else "FAIL", **details}
        except Exception as exc:  # noqa: BLE001
            gates["G1_identity"] = {"status": "FAIL", "error": f"{type(exc).__name__}:{exc}"}
            window = []
        for name, fn, needs_window in GATES:
            try:
                passed, details = fn(policy, evidence, window) if needs_window else fn(policy, evidence)
                gates[name] = {"status": "PASS" if passed else "FAIL", "details": details}
            except Exception as exc:  # noqa: BLE001
                gates[name] = {"status": "FAIL", "error": f"{type(exc).__name__}:{exc}"}
    as_of = evidence.get("as_of") if isinstance(evidence, dict) else None
    try:
        as_of = _day(as_of, "as_of")
    except EvidenceError:
        as_of = None
    receipt = {
        "schema_version": "live-gate-receipt-v1",
        "generated_at": generated_at.astimezone(timezone.utc).isoformat(),
        "as_of": as_of,
        "policy_sha256": policy_sha,
        "evidence_sha256": evidence_sha,
        "gates": gates,
        "overall": "PASS" if policy is not None and all(g["status"] == "PASS" for g in gates.values()) else "FAIL",
    }
    try:
        return {**receipt, "receipt_sha256": sha256_of(receipt)}
    except (TypeError, ValueError):  # a non-finite value leaked into details: minimal FAIL receipt
        minimal = {key: receipt[key] for key in ("schema_version", "generated_at", "as_of", "policy_sha256",
                                                  "evidence_sha256")}
        minimal.update(gates={"receipt": {"status": "FAIL", "error": "receipt_not_canonical_json"}}, overall="FAIL")
        return {**minimal, "receipt_sha256": sha256_of(minimal)}


def _strict_json(text: str) -> Any:
    def reject_constant(token: str) -> Any:
        raise EvidenceError(f"non_finite_json_constant:{token}")

    def unique(pairs: list[tuple[str, Any]]) -> dict:
        out: dict[str, Any] = {}
        for key, value in pairs:
            if key in out:
                raise EvidenceError(f"duplicate_json_key:{key}")
            out[key] = value
        return out

    def finite_float(token: str) -> float:
        value = float(token)
        if not math.isfinite(value):
            raise EvidenceError(f"non_finite_json_number:{token}")
        return value

    return json.loads(text, parse_constant=reject_constant, parse_float=finite_float, object_pairs_hook=unique)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--policy", default=DEFAULT_POLICY, type=Path)
    parser.add_argument("--expected-policy-sha256", required=True,
                        help="the v2 policy sha recorded in DECISIONS; must equal r4_gate_policy_v2.approved_sha256")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    try:
        policy = _strict_json(args.policy.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        policy = {"load_error": str(exc)}
    try:
        approved = DEFAULT_APPROVED_SHA.read_text(encoding="utf-8").strip()
    except OSError:
        approved = ""  # v2 not frozen yet: every run fails the policy check
    try:
        evidence = _strict_json(args.evidence.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:  # still emit a FAIL receipt
        evidence = {"load_error": str(exc)}
    # Both the committed v2 approval file and the operator's DECISIONS value must agree.
    expected = approved if approved and args.expected_policy_sha256.strip() == approved else ""
    receipt = evaluate(policy, evidence, datetime.now(timezone.utc), expected)
    text = json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if receipt["overall"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
