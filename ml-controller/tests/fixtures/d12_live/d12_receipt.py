"""Offline D-12 replay receipt builder and confirmation verifier (d12-replay-receipt-v1).

No network access, no D1/KV/GCS reads or writes. Shares canonical hashing, metrics
calculation (d12_metrics, attest_metrics, l3_nonregression_metrics, hac_upper), and
full verify_d12_receipt with tools/live/r4_gate_check.py.

Subcommands:
    build         Build (or append) an allocator_archive replay from d12-allocator-day-pairs-v1.
    build-attest  Build (or append) a native_execution_attest replay from suite results.
    build-l3      Build (or append) an l3_monthly_nonregression replay from paired OOF series.
    confirm       Attach wei_confirmation, verify via verify_d12_receipt, and write with open('x').
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("r4_gate_check", Path(__file__).with_name("r4_gate_check.py"))
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)


def _load_json(path: Path) -> Any:
    return gate._strict_json(path.read_text(encoding="utf-8"))


def _write_json(path: Path, payload: Any, *, exclusive: bool = False) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n"
    mode = "x" if exclusive else "w"
    with path.open(mode, encoding="utf-8") as fh:
        fh.write(text)


def _weights_map(raw: Any, label: str) -> dict[str, float]:
    obj = gate._dict(raw, label)
    return {str(k): gate._number(v, f"{label}.{k}") for k, v in obj.items()}


def _check_na_from_reproduction(
    row: dict[str, Any],
    *,
    status: str,
    from_allocator_id: str,
    max_reproduction_error: float,
) -> None:
    """Enforce NA-day from_reproduction checks (Card #894 SPEC §7 + Card #901 SPEC §2.6)."""
    from_repro = row.get("from_reproduction")
    if from_repro is None:
        if status == "not_applicable:arm_absent_in_new_set":
            raise gate.EvidenceError("na_reproduction_missing")
        return
    from_repro = gate._dict(from_repro, "from_reproduction")
    if from_repro.get("status") != "plan":
        raise gate.EvidenceError("na_reproduction_refused")
    err = from_repro.get("reproduction_error")
    stored_pid = row.get("stored_policy_identity")
    is_earlier_policy = (
        isinstance(stored_pid, str)
        and bool(stored_pid.strip())
        and stored_pid != from_allocator_id
    )
    if is_earlier_policy and err is None:
        return
    if (
        isinstance(err, bool)
        or not isinstance(err, (int, float))
        or not math.isfinite(float(err))
        or float(err) < 0.0
        or float(err) > max_reproduction_error
    ):
        raise gate.EvidenceError("na_reproduction_over_threshold")


def _check_run_from_reproduction(day_pairs: dict[str, Any]) -> None:
    """Enforce SPEC §7 run.from_reproduction.within_threshold check (check 4)."""
    run_blk = day_pairs.get("run")
    if run_blk is None:
        return
    run_blk = gate._dict(run_blk, "run")
    if "from_reproduction" not in run_blk or run_blk["from_reproduction"] is None:
        return
    run_repro = run_blk["from_reproduction"]
    if not isinstance(run_repro, dict) or run_repro.get("within_threshold") is not True:
        raise gate.EvidenceError("run_reproduction_not_within_threshold")


def _build_allocator_replay(day_pairs: dict[str, Any], *, tool: str, tool_git_sha: str,
                            from_allocator_id: str, support: float,
                            max_reproduction_error: float) -> dict[str, Any]:
    if day_pairs.get("schema_version") != "d12-allocator-day-pairs-v1":
        raise gate.EvidenceError("bad_day_pairs_schema")
    if not gate._is_git_sha(tool_git_sha):
        raise gate.EvidenceError("bad_tool_git_sha")
    gate._text(tool, "tool")
    max_repro = gate._number(max_reproduction_error, "max_reproduction_error", minimum=0.0)
    raw_days = day_pairs.get("days")
    if not isinstance(raw_days, list) or not raw_days:
        raise gate.EvidenceError("empty_day_pairs")

    out_days: list[dict[str, Any]] = []
    for row in raw_days:
        row = gate._dict(row, "day_pairs.days[]")
        sig_date = gate._day(row.get("signal_date"), "signal_date")
        na = row.get("not_applicable")
        if na is not None:
            na_str = gate._text(na, "not_applicable")
            status = na_str if na_str.startswith("not_applicable:") else f"not_applicable:{na_str}"
            _check_na_from_reproduction(
                row,
                status=status,
                from_allocator_id=from_allocator_id,
                max_reproduction_error=max_repro,
            )
            out_days.append({"signal_date": sig_date, "status": status})
            continue
        stored_pid = row.get("stored_policy_identity")
        from_blk = gate._dict(row.get("from"), "from")
        to_blk = gate._dict(row.get("to"), "to")
        from_status = from_blk.get("status")
        to_status = to_blk.get("status")
        if from_status not in ("plan", "refused") or to_status not in ("plan", "refused"):
            raise gate.EvidenceError("bad_arm_status")
        from_has = from_status == "plan"
        to_has = to_status == "plan"
        from_w = _weights_map(from_blk.get("weights") or {}, "from.weights") if from_has else {}
        to_w = _weights_map(to_blk.get("weights") or {}, "to.weights") if to_has else {}

        repro_err: float | None = None
        if stored_pid == from_allocator_id:
            stored_w = _weights_map(row.get("stored_weights") or {}, "stored_weights")
            all_stored_names = set(stored_w) | set(from_w)
            repro_err = max((abs(from_w.get(k, 0.0) - stored_w.get(k, 0.0)) for k in all_stored_names), default=0.0)

        all_names = set(from_w) | set(to_w)
        weight_linf = max((abs(to_w.get(k, 0.0) - from_w.get(k, 0.0)) for k in all_names), default=0.0)
        from_held = {k for k, v in from_w.items() if abs(v) >= support}
        to_held = {k for k, v in to_w.items() if abs(v) >= support}
        out_days.append({
            "signal_date": sig_date,
            "status": "compared",
            "stored_policy_identity": stored_pid,
            "reproduction_error": repro_err,
            "from_has_plan": from_has,
            "to_has_plan": to_has,
            "weight_linf": weight_linf,
            "names_added": sorted(to_held - from_held),
            "names_removed": sorted(from_held - to_held),
        })

    _check_run_from_reproduction(day_pairs)
    metrics = gate.d12_metrics(out_days, support, from_allocator_id=from_allocator_id)
    return {
        "kind": "allocator_archive",
        "tool": tool,
        "tool_git_sha": tool_git_sha,
        "day_pairs_sha256": gate.sha256_of(day_pairs),
        "days": out_days,
        "metrics": metrics,
    }


def _build_attest_replay(attest_input: dict[str, Any]) -> dict[str, Any]:
    attest_input = gate._dict(attest_input, "attest_input")
    from_sha = attest_input.get("from_release_sha")
    to_sha = attest_input.get("to_release_sha")
    if not gate._is_git_sha(from_sha) or not gate._is_git_sha(to_sha):
        raise gate.EvidenceError("bad_attest_release_sha")
    raw_changes = attest_input.get("native_identity_changes")
    if not isinstance(raw_changes, list) or not raw_changes:
        raise gate.EvidenceError("empty_native_identity_changes")
    changes = sorted({gate._text(p, "native_identity_changes[]") for p in raw_changes})
    suites = gate._dict(attest_input.get("suites"), "suites")
    metrics = gate.attest_metrics(suites)
    return {
        "kind": "native_execution_attest",
        "from_release_sha": from_sha,
        "to_release_sha": to_sha,
        "native_identity_changes": changes,
        "suites": suites,
        "metrics": metrics,
    }


def _build_l3_replay(series_input: dict[str, Any], *, hac_level: float) -> dict[str, Any]:
    series_input = gate._dict(series_input, "series_input")
    cohort_id = gate._text(series_input.get("cohort_id"), "cohort_id")
    lifecycle_sha = series_input.get("lifecycle_receipt_sha256")
    if not gate._is_sha(lifecycle_sha):
        raise gate.EvidenceError("bad_lifecycle_receipt_sha256")
    series = series_input.get("series")
    metrics = gate.l3_nonregression_metrics(series, level=hac_level)
    return {
        "kind": "l3_monthly_nonregression",
        "cohort_id": cohort_id,
        "lifecycle_receipt_sha256": lifecycle_sha,
        "series": series,
        "metrics": metrics,
    }


def _load_or_init_body(args: argparse.Namespace, policy: dict[str, Any]) -> dict[str, Any]:
    dec_fields: list[str] = policy["paper"]["decision_identity_fields"]
    if args.append_to is not None:
        existing = _load_json(args.append_to)
        body = existing["receipt"] if isinstance(existing, dict) and "receipt" in existing else existing
        body = gate._dict(body, "append_to")
        if body.get("schema_version") != policy["d12_replay"]["receipt_schema"]:
            raise gate.EvidenceError("append_to_schema_mismatch")
        existing_opt = gate._text(body.get("approval_option"), "approval_option")
        if args.approval_option is not None:
            passed_opt = gate._text(args.approval_option, "approval_option")
            if passed_opt != existing_opt:
                raise gate.EvidenceError("append_to_approval_option_mismatch")
        return body

    for req_attr in ("from_identity", "to_identity", "grant_key", "main_sha", "effective_paper_day", "approval_option"):
        if getattr(args, req_attr, None) is None:
            raise gate.EvidenceError(f"missing_arg:{req_attr}")
    from_raw = _load_json(args.from_identity)
    to_raw = _load_json(args.to_identity)
    from_id = {f: gate._text(gate._need(from_raw, f), f"from_identity.{f}") for f in dec_fields}
    to_id = {f: gate._text(gate._need(to_raw, f), f"to_identity.{f}") for f in dec_fields}
    changed = sorted(f for f in dec_fields if from_id[f] != to_id[f])
    if not changed:
        raise gate.EvidenceError("no_decision_identity_change")
    if not gate._is_git_sha(args.main_sha):
        raise gate.EvidenceError("bad_main_sha")
    eff_day = gate._day(args.effective_paper_day, "effective_paper_day")
    approval_option = gate._text(args.approval_option, "approval_option")
    gen_at = args.generated_at or datetime.now(gate.TW).isoformat(timespec="seconds")
    gate._tz_datetime(gen_at, "generated_at")
    return {
        "schema_version": policy["d12_replay"]["receipt_schema"],
        "generated_at": gen_at,
        "effective_paper_day": eff_day,
        "approval_option": approval_option,
        "release": {"grant_key": gate._text(args.grant_key, "grant_key"), "main_sha": args.main_sha},
        "from_identity": from_id,
        "to_identity": to_id,
        "from_identity_sha256": gate.sha256_of(from_id),
        "to_identity_sha256": gate.sha256_of(to_id),
        "changed_fields": changed,
        "replays": [],
    }


def _append_replay(body: dict[str, Any], replay: dict[str, Any]) -> dict[str, Any]:
    replays = list(body.get("replays") or [])
    if any(isinstance(r, dict) and r.get("kind") == replay["kind"] for r in replays):
        raise gate.EvidenceError(f"duplicate_replay_kind:{replay['kind']}")
    replays.append(replay)
    body["replays"] = replays
    return body


def _format_aq_summary(body: dict[str, Any], receipt_sha: str, policy: dict[str, Any]) -> str:
    thresholds = policy["d12_replay"]["thresholds"]
    lines = [
        f"D-12 Replay Receipt ({body['schema_version']})",
        f"receipt_sha256: {receipt_sha}",
        f"effective_paper_day: {body['effective_paper_day']}",
        f"approval_option: {body['approval_option']}",
        f"changed_fields: {', '.join(body['changed_fields'])}",
    ]
    for rep in body["replays"]:
        kind = rep["kind"]
        thresh = thresholds.get(kind, {})
        lines.append(f"[{kind}]")
        if kind == "allocator_archive":
            m = rep["metrics"]
            lines.append(f"  days_compared: {m['days_compared']} (min {thresh.get('min_days_compared')})")
            lines.append(f"  max_reproduction_error: {m['max_reproduction_error']} (max {thresh.get('max_reproduction_error')})")
            lines.append(f"  max_weight_linf: {m['max_weight_linf']} (max {thresh.get('max_weight_linf')})")
            lines.append(f"  name_set_changes: {m['name_set_changes']} (max {thresh.get('max_name_set_changes')})")
            lines.append(f"  plan_refusal_mismatches: {m['plan_refusal_mismatches']} (max {thresh.get('max_plan_refusal_mismatches')})")
        elif kind == "native_execution_attest":
            m = rep["metrics"]
            lines.append(f"  native_identity_changes ({len(rep['native_identity_changes'])}): {', '.join(rep['native_identity_changes'])}")
            lines.append(f"  new_worker_failures: {m['new_worker_failures']} (max {thresh.get('max_new_worker_failures')})")
            lines.append(f"  worker_skipped: {m['worker_skipped']} (max {thresh.get('max_worker_skipped')})")
            lines.append(f"  new_controller_failures: {m['new_controller_failures']} (max {thresh.get('max_new_controller_failures')})")
        elif kind == "l3_monthly_nonregression":
            lines.append(f"  cohort_id: {rep['cohort_id']} (min_paired_days {thresh.get('min_paired_days')}, min_upper_bound {thresh.get('min_upper_bound')})")
            for row in rep["metrics"]:
                mem = row["member"] if row["member"] is not None else "all"
                lines.append(f"  {row['check']}:{mem}:{row['metric']} n={row['n']} mean={row['mean']:.6g} hac90_upper={row['hac90_upper']:.6g}")
    return "\n".join(lines)


def _add_common_build_args(sub: argparse.ArgumentParser) -> None:
    sub.add_argument("--append-to", type=Path, default=None, help="Existing receipt JSON to append this replay to.")
    sub.add_argument("--from-identity", type=Path, default=None)
    sub.add_argument("--to-identity", type=Path, default=None)
    sub.add_argument("--grant-key", default=None)
    sub.add_argument("--main-sha", default=None)
    sub.add_argument("--effective-paper-day", default=None)
    sub.add_argument("--approval-option", default=None, help="Exact AQ approval option string (required unless --append-to).")
    sub.add_argument("--generated-at", default=None)
    sub.add_argument("--policy", type=Path, default=gate.DEFAULT_POLICY)
    sub.add_argument("--out", required=True, type=Path)


def cmd_build(args: argparse.Namespace) -> int:
    policy = gate.validate_policy(_load_json(args.policy))
    body = _load_or_init_body(args, policy)
    day_pairs = _load_json(args.day_pairs)
    alloc_thresh = policy["d12_replay"]["thresholds"]["allocator_archive"]
    support = float(alloc_thresh["name_support_weight"])
    max_repro_err = gate._number(
        alloc_thresh["max_reproduction_error"],
        "policy.d12_replay.thresholds.allocator_archive.max_reproduction_error",
        minimum=0.0,
    )
    replay = _build_allocator_replay(
        day_pairs,
        tool=args.tool,
        tool_git_sha=args.tool_git_sha,
        from_allocator_id=body["from_identity"]["allocator_identity"],
        support=support,
        max_reproduction_error=max_repro_err,
    )
    body = _append_replay(body, replay)
    receipt_sha = gate.sha256_of(body)
    _write_json(args.out, {"receipt": body, "receipt_sha256": receipt_sha})
    print(_format_aq_summary(body, receipt_sha, policy))
    return 0


def cmd_build_attest(args: argparse.Namespace) -> int:
    policy = gate.validate_policy(_load_json(args.policy))
    body = _load_or_init_body(args, policy)
    attest_input = _load_json(args.attest_input)
    replay = _build_attest_replay(attest_input)
    body = _append_replay(body, replay)
    receipt_sha = gate.sha256_of(body)
    _write_json(args.out, {"receipt": body, "receipt_sha256": receipt_sha})
    print(_format_aq_summary(body, receipt_sha, policy))
    return 0


def cmd_build_l3(args: argparse.Namespace) -> int:
    policy = gate.validate_policy(_load_json(args.policy))
    body = _load_or_init_body(args, policy)
    series_input = _load_json(args.series_input)
    hac_level = float(policy["d12_replay"]["thresholds"]["l3_monthly_nonregression"]["hac_level"])
    replay = _build_l3_replay(series_input, hac_level=hac_level)
    body = _append_replay(body, replay)
    receipt_sha = gate.sha256_of(body)
    _write_json(args.out, {"receipt": body, "receipt_sha256": receipt_sha})
    print(_format_aq_summary(body, receipt_sha, policy))
    return 0


def cmd_confirm(args: argparse.Namespace) -> int:
    policy = gate.validate_policy(_load_json(args.policy))
    raw = _load_json(args.receipt)
    if isinstance(raw, dict) and "receipt" in raw:
        body = raw["receipt"]
        receipt_sha = raw.get("receipt_sha256")
    else:
        body = raw
        receipt_sha = gate.sha256_of(body)
    aq_question = args.aq_question_file.read_text(encoding="utf-8")
    aq_options = _load_json(args.aq_options_file)
    release_row = _load_json(args.release_row)
    release_rows = release_row if isinstance(release_row, list) else [release_row]
    entry = {
        "receipt": body,
        "receipt_sha256": receipt_sha,
        "wei_confirmation": {
            "aq_question": aq_question,
            "aq_options": aq_options,
            "aq_answer": args.aq_answer,
            "answered_at": args.answered_at,
            "aq_ref": args.aq_ref,
        },
    }
    bridge_key, reason = gate.verify_d12_receipt(entry, policy, release_rows)
    if bridge_key is None:
        print(f"d12_receipt confirm failed: {reason}", file=sys.stderr)
        return 1
    _write_json(args.out, entry, exclusive=True)
    print(json.dumps({"out": str(args.out), "receipt_sha256": receipt_sha, "bridge_key": list(bridge_key)},
                     ensure_ascii=False, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser("build", help="Build allocator_archive replay from d12-allocator-day-pairs-v1.")
    p_build.add_argument("--day-pairs", required=True, type=Path)
    p_build.add_argument("--tool", required=True)
    p_build.add_argument("--tool-git-sha", required=True)
    _add_common_build_args(p_build)
    p_build.set_defaults(func=cmd_build)

    p_att = sub.add_parser("build-attest", help="Build native_execution_attest replay from suite results.")
    p_att.add_argument("--attest-input", required=True, type=Path)
    _add_common_build_args(p_att)
    p_att.set_defaults(func=cmd_build_attest)

    p_l3 = sub.add_parser("build-l3", help="Build l3_monthly_nonregression replay from paired OOF series.")
    p_l3.add_argument("--series-input", required=True, type=Path)
    _add_common_build_args(p_l3)
    p_l3.set_defaults(func=cmd_build_l3)

    p_conf = sub.add_parser("confirm", help="Attach wei_confirmation, verify, and write entry with exclusive open.")
    p_conf.add_argument("--receipt", required=True, type=Path)
    p_conf.add_argument("--aq-question-file", required=True, type=Path)
    p_conf.add_argument("--aq-options-file", required=True, type=Path)
    p_conf.add_argument("--aq-answer", required=True)
    p_conf.add_argument("--answered-at", required=True)
    p_conf.add_argument("--aq-ref", required=True)
    p_conf.add_argument("--release-row", required=True, type=Path)
    p_conf.add_argument("--policy", type=Path, default=gate.DEFAULT_POLICY)
    p_conf.add_argument("--out", required=True, type=Path)
    p_conf.set_defaults(func=cmd_confirm)

    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
