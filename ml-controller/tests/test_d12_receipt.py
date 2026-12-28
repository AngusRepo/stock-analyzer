"""Offline tests for tools/live/d12_receipt.py (build, build-attest, build-l3, confirm, --append-to)."""

from __future__ import annotations

import copy
import importlib.util
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"tools/live/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


d12 = _load("d12_receipt")
gate = d12.gate

REPO_POLICY = json.loads((ROOT / "docs/live/r4_gate_policy_v2.json").read_text())
OFFICIAL = "2026-11-26"
HOLIDAY = "2026-11-20"
START = "2026-11-09"
DAYS = gate.trading_days(START, "2026-12-08", {OFFICIAL, HOLIDAY})
POLICY = {
    **copy.deepcopy(REPO_POLICY),
    "status": "frozen",
    "paper": {**REPO_POLICY["paper"], "count_floor": START},
    "calendar": {**REPO_POLICY["calendar"], "official_closures": [OFFICIAL]},
}
NOW = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)
MAIN_SHA = "a" * 40
FROM_SHA = "b" * 40
TOOL_SHA = "c" * 40
APPROVAL_OPTION = "核准上車 (Recommended)"
AQ_OPTIONS = [APPROVAL_OPTION, "暫緩，不上車"]


def _contains_key(obj, target: str) -> bool:
    if isinstance(obj, dict):
        if target in obj:
            return True
        return any(_contains_key(v, target) for v in obj.values())
    if isinstance(obj, list):
        return any(_contains_key(v, target) for v in obj)
    return False


def _day_pairs() -> dict:
    return {
        "schema_version": "d12-allocator-day-pairs-v1",
        "code_sha": MAIN_SHA,
        "l3_identity": "l3-v1",
        "from_policy_identity": "alloc-v1",
        "to_policy_identity": "alloc-v2",
        "days": [
            {
                "signal_date": "2026-11-16",
                "stored_plan_id": "p1",
                "stored_policy_identity": "alloc-v1",
                "stored_weights": {"2330": 0.10, "2317": 0.08},
                "from": {"status": "plan", "weights": {"2330": 0.10, "2317": 0.08}},
                "to": {"status": "plan", "weights": {"2330": 0.102, "2317": 0.078}, "error": None},
                "not_applicable": None,
            },
            {
                "signal_date": "2026-11-17",
                "stored_plan_id": "p2",
                "stored_policy_identity": "alloc-v0",  # different stored policy -> reproduction_error must be null
                "stored_weights": {"2330": 0.50},
                "from": {"status": "plan", "weights": {"2330": 0.12, "2317": 0.06}},
                "to": {"status": "plan", "weights": {"2330": 0.123, "2317": 0.059}, "error": None},
                "not_applicable": None,
            },
            {
                "signal_date": "2026-11-18",
                "stored_plan_id": "p3",
                "stored_policy_identity": "alloc-v1",
                "stored_weights": {"2330": 0.09, "2454": 0.07},
                "from": {"status": "plan", "weights": {"2330": 0.09, "2454": 0.07}},
                "to": {"status": "plan", "weights": {"2330": 0.091, "2454": 0.069}, "error": None},
                "not_applicable": None,
            },
            {
                "signal_date": "2026-11-19",
                "stored_plan_id": "p4",
                "stored_policy_identity": "alloc-v1",
                "stored_weights": {},
                "from": {"status": "plan", "weights": {}},
                "to": {"status": "plan", "weights": {}, "error": None},
                "not_applicable": "l3_mismatch",
            },
        ],
    }


def _attest_input() -> dict:
    return {
        "from_release_sha": FROM_SHA,
        "to_release_sha": MAIN_SHA,
        "native_identity_changes": [
            "worker/src/lib/tradingConfig.ts",
            "worker/src/lib/riskChecks/p7Streak.ts",
        ],
        "suites": {
            "worker": {
                "sha": MAIN_SHA, "tests": 3356, "pass": 3356, "fail": 0, "skipped": 0,
                "base_sha": FROM_SHA, "new_failures": [],
            },
            "controller": {
                "sha": MAIN_SHA, "passed": 6823, "failed": 0, "errors": 0, "skipped": 0,
                "base_sha": FROM_SHA, "new_failures": [],
            },
        },
    }


def _l3_series_input(n: int = 20) -> dict:
    def _days():
        start = date(2026, 10, 1)
        return [{"date": (start + timedelta(days=i)).isoformat(), "diff": 0.002 + (0.0003 if i % 2 else -0.0001)}
                for i in range(n)]
    return {
        "cohort_id": "cohort-202612",
        "lifecycle_receipt_sha256": "d" * 64,
        "series": [
            {"check": "composition", "member": None, "metric": "net_excess", "days": _days()},
            {"check": "composition", "member": None, "metric": "residual_ic", "days": _days()},
            {"check": "recipe", "member": "lightgbm", "metric": "net_excess", "days": _days()},
            {"check": "recipe", "member": "lightgbm", "metric": "residual_ic", "days": _days()},
        ],
    }


def _full_evidence(from_full: dict, to_full: dict, change_day: str, rel_rows: list[dict], entry: dict) -> dict:
    health = {f: 0 for f in POLICY["health"]["zero_count_fields"]}
    idx = DAYS.index(change_day)
    return {
        "schema_version": "r4-gate-evidence-v1",
        "as_of": DAYS[-1],
        "calendar_start": START,
        "ad_hoc_closures": [{"date": HOLIDAY, "wei_confirmed": True, "reason": "typhoon"}],
        "slice_a_identity": {"first_paper_day": START, "identity": dict(from_full), "evidence_ref": "receipt#slice-a"},
        "release_timeline": rel_rows,
        "d12_replay_receipts": [entry],
        "paper_days": [
            {"date": d, "identity": dict(from_full if i < idx else to_full), "health": dict(health)}
            for i, d in enumerate(DAYS)
        ],
        "signal": {
            "oos_days": [{"date": d, "tails": {"1.5": 0.008 + (0.001 if i % 2 else -0.001),
                                               "2.0": 0.010 + (0.001 if i % 2 else -0.001)}}
                         for i, d in enumerate(DAYS)],
            "oof": {"1.5": {"point": 0.007, "ci_low": 0.005, "ci_high": 0.009},
                    "2.0": {"point": 0.009, "ci_low": 0.006, "ci_high": 0.012}},
        },
        "trading_config_fees": {"commission": 0.001425, "tax": 0.003},
        "net_excess_days": [{"date": d, "gross_excess": 0.003, "one_way_turnover": 0.2} for d in DAYS],
        "allocator_decisions": {k: {"decided_by": "wei", "receipt_ref": f"DECISIONS#{k}", "decided_at": DAYS[0]}
                                for k in POLICY["allocator_decisions_required"]},
        "live_tests": {
            "release_sha": MAIN_SHA,
            "results": {k: {"status": "pass", "release_sha": MAIN_SHA} for k in POLICY["live_tests_required"]},
            "T8": {"wei_receipt_sha256": "b" * 64},
            "T9": {"receipt_sha256": "c" * 64, "orders_submitted": 0, "gateway_submit_flag": "0"},
        },
        "live_config": {"mode": "paper", "pause": {"enabled": False}, "capital_source": "broker_nav_authoritative_marks"},
        "account_observation": {"schema_version": "live-account-observation-v1",
                                "account_scope": "live:sinopac:" + "f" * 64, "sha256": "d" * 64},
        "slippage_band": {"artifact_sha256": "9" * 64},
    }


def test_build_then_confirm_allocator_receipt_bridges_g1_and_omits_weights(tmp_path, capsys):
    change_day = DAYS[10]
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v1"}
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(POLICY))
    dp_path = tmp_path / "day_pairs.json"
    dp_path.write_text(json.dumps(_day_pairs()))
    from_p, to_p = tmp_path / "from.json", tmp_path / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    receipt_p = tmp_path / "receipt.json"
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()

    rc = d12.main([
        "build", "--day-pairs", str(dp_path), "--from-identity", str(from_p), "--to-identity", str(to_p),
        "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
        "--approval-option", APPROVAL_OPTION,
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(receipt_p),
    ])
    assert rc == 0
    built = json.loads(receipt_p.read_text())
    assert not _contains_key(built, "weights")
    assert not _contains_key(built, "stored_weights")
    assert built["receipt"]["approval_option"] == APPROVAL_OPTION
    days_out = built["receipt"]["replays"][0]["days"]
    assert days_out[0]["reproduction_error"] == 0.0
    assert days_out[1]["reproduction_error"] is None
    assert days_out[3]["status"] == "not_applicable:l3_mismatch"
    assert built["receipt"]["replays"][0]["metrics"]["days_compared"] == 3
    stdout = capsys.readouterr().out
    assert built["receipt_sha256"] in stdout

    q_path = tmp_path / "aq_q.txt"
    q_path.write_text(f"Approve train? receipt_sha256={built['receipt_sha256']}\n")
    opts_path = tmp_path / "aq_opts.json"
    opts_path.write_text(json.dumps(AQ_OPTIONS))
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "pending Wei AQ on train",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }
    rel_path = tmp_path / "rel.json"
    rel_path.write_text(json.dumps(rel_row))
    entry_p = tmp_path / "entry.json"

    rc2 = d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_path),
        "--aq-options-file", str(opts_path),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_path),
        "--policy", str(policy_path), "--out", str(entry_p),
    ])
    assert rc2 == 0
    entry = json.loads(entry_p.read_text())

    # Exclusive open prevents silent overwrite
    with pytest.raises(FileExistsError):
        d12.main([
            "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_path),
            "--aq-options-file", str(opts_path),
            "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
            "--aq-ref", "output/aq.md", "--release-row", str(rel_path),
            "--policy", str(policy_path), "--out", str(entry_p),
        ])

    # Putting entry into evidence bridges G1 end-to-end
    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
        "merged_at": "2026-11-08T17:00:00+08:00",
    }
    ev = _full_evidence(from_full, to_full, change_day, [rel_start, rel_row], entry)
    res = gate.evaluate(POLICY, ev, NOW, gate.sha256_of(POLICY))
    assert res["overall"] == "PASS"
    assert res["gates"]["G1_identity"]["trading_days"] == 20
    assert len(res["gates"]["G1_identity"]["bridges_used"]) == 1


def test_confirm_exits_1_without_writing_file_when_verification_fails(tmp_path):
    change_day = DAYS[10]
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v1"}
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(POLICY))
    dp_path = tmp_path / "dp.json"
    dp_path.write_text(json.dumps(_day_pairs()))
    from_p, to_p = tmp_path / "from.json", tmp_path / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    receipt_p = tmp_path / "receipt.json"
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()

    assert d12.main([
        "build", "--day-pairs", str(dp_path), "--from-identity", str(from_p), "--to-identity", str(to_p),
        "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
        "--approval-option", APPROVAL_OPTION,
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(receipt_p),
    ]) == 0

    bad_q = tmp_path / "bad_q.txt"
    bad_q.write_text("Approve release? (forgot sha)\n")
    opts_p = tmp_path / "opts.json"
    opts_p.write_text(json.dumps(AQ_OPTIONS))
    rel_p = tmp_path / "rel.json"
    rel_p.write_text(json.dumps({
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/10 AQ: go on train",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }))
    out_p = tmp_path / "should_not_exist.json"
    rc = d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(bad_q),
        "--aq-options-file", str(opts_p),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_p),
        "--policy", str(policy_path), "--out", str(out_p),
    ])
    assert rc == 1
    assert not out_p.exists()


def test_append_to_combines_all_three_kinds_and_bridges_g1(tmp_path):
    change_day = DAYS[10]
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v2", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v2"}
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(POLICY))
    from_p, to_p = tmp_path / "from.json", tmp_path / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    dp_p = tmp_path / "dp.json"
    dp_p.write_text(json.dumps(_day_pairs()))
    att_p = tmp_path / "att.json"
    att_p.write_text(json.dumps(_attest_input()))
    l3_p = tmp_path / "l3.json"
    l3_p.write_text(json.dumps(_l3_series_input()))
    body_p = tmp_path / "combined.json"
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()

    # 1. build (allocator)
    assert d12.main([
        "build", "--day-pairs", str(dp_p), "--from-identity", str(from_p), "--to-identity", str(to_p),
        "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
        "--approval-option", APPROVAL_OPTION,
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(body_p),
    ]) == 0
    # 2. build-attest --append-to
    assert d12.main([
        "build-attest", "--attest-input", str(att_p), "--append-to", str(body_p),
        "--policy", str(policy_path), "--out", str(body_p),
    ]) == 0
    # 3. build-l3 --append-to
    assert d12.main([
        "build-l3", "--series-input", str(l3_p), "--append-to", str(body_p),
        "--policy", str(policy_path), "--out", str(body_p),
    ]) == 0

    built = json.loads(body_p.read_text())
    assert [r["kind"] for r in built["receipt"]["replays"]] == [
        "allocator_archive", "native_execution_attest", "l3_monthly_nonregression",
    ]
    assert not _contains_key(built, "weights")

    # 4. confirm & verify G1 bridge
    q_p = tmp_path / "q.txt"
    q_p.write_text(f"Go on combined release? receipt_sha256={built['receipt_sha256']}\n")
    opts_p = tmp_path / "opts.json"
    opts_p.write_text(json.dumps(AQ_OPTIONS))
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v2",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/10 AQ: go combined",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }
    rel_p = tmp_path / "rel.json"
    rel_p.write_text(json.dumps(rel_row))
    entry_p = tmp_path / "entry.json"
    assert d12.main([
        "confirm", "--receipt", str(body_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_p),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:25:00+08:00",
        "--aq-ref", "output/aq-combined.md", "--release-row", str(rel_p),
        "--policy", str(policy_path), "--out", str(entry_p),
    ]) == 0

    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
        "merged_at": "2026-11-08T17:00:00+08:00",
    }
    ev = _full_evidence(from_full, to_full, change_day, [rel_start, rel_row], json.loads(entry_p.read_text()))
    res = gate.evaluate(POLICY, ev, NOW, gate.sha256_of(POLICY))
    assert res["overall"] == "PASS"
    assert res["gates"]["G1_identity"]["trading_days"] == 20
    assert len(res["gates"]["G1_identity"]["bridges_used"]) == 1


def test_build_rejects_duplicate_signal_date(tmp_path):
    change_day = DAYS[10]
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v1"}
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(POLICY))
    dp = _day_pairs()
    dp["days"][1]["signal_date"] = dp["days"][0]["signal_date"]
    dp_path = tmp_path / "dup_pairs.json"
    dp_path.write_text(json.dumps(dp))
    from_p, to_p = tmp_path / "from.json", tmp_path / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    out_p = tmp_path / "out.json"
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()
    with pytest.raises(gate.EvidenceError, match="non_increasing_signal_date"):
        d12.main([
            "build", "--day-pairs", str(dp_path), "--from-identity", str(from_p), "--to-identity", str(to_p),
            "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
            "--approval-option", APPROVAL_OPTION,
            "--generated-at", f"{prev_day}T16:00:00+08:00",
            "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
            "--policy", str(policy_path), "--out", str(out_p),
        ])
    assert not out_p.exists()


# ---- Card #894 SPEC §7: NA-day from_reproduction checks ---------------------


def _run_build(tmp_path: Path, day_pairs: dict, *, policy: dict | None = None, tag: str = "case"):
    change_day = DAYS[10]
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v1"}
    pol = POLICY if policy is None else policy
    sub = tmp_path / tag
    sub.mkdir(parents=True, exist_ok=True)
    policy_path = sub / "policy.json"
    policy_path.write_text(json.dumps(pol))
    dp_path = sub / "day_pairs.json"
    dp_path.write_text(json.dumps(day_pairs))
    from_p, to_p = sub / "from.json", sub / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    out_p = sub / "receipt.json"
    argv = [
        "build", "--day-pairs", str(dp_path), "--from-identity", str(from_p), "--to-identity", str(to_p),
        "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
        "--approval-option", APPROVAL_OPTION,
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(out_p),
    ]
    return argv, out_p, policy_path, from_dec, to_dec, change_day, prev_day


def _day_pairs_with_na(
    na_reason: str,
    *,
    from_reproduction: object = ...,
    run_from_reproduction: object = ...,
) -> dict:
    """3 valid compared days + 1 NA day on 2026-11-19."""
    dp = _day_pairs()
    na_row: dict = {
        "signal_date": "2026-11-19",
        "stored_plan_id": "p4",
        "stored_policy_identity": "alloc-v1",
        "not_applicable": na_reason,
    }
    if from_reproduction is not ...:
        na_row["from_reproduction"] = from_reproduction
    dp["days"][3] = na_row
    if run_from_reproduction is not ...:
        dp["run"] = {"from_reproduction": run_from_reproduction}
    return dp


@pytest.mark.parametrize("na_reason", ["arm_absent_in_new_set", "not_applicable:arm_absent_in_new_set"])
@pytest.mark.parametrize("missing_mode", ["absent", "none"])
def test_spec_s7_check1_arm_absent_missing_from_reproduction_fails(tmp_path, na_reason, missing_mode):
    fr = ... if missing_mode == "absent" else None
    dp = _day_pairs_with_na(na_reason, from_reproduction=fr)
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"c1_{missing_mode}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_missing"):
        d12.main(argv)
    assert not out_p.exists()


@pytest.mark.parametrize("bad_status", ["refused", "error", None, ""])
def test_spec_s7_check2_na_from_reproduction_not_plan_fails(tmp_path, bad_status):
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": bad_status, "reproduction_error": 0.0},
    )
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"c2_{bad_status}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_refused"):
        d12.main(argv)
    assert not out_p.exists()


@pytest.mark.parametrize("bad_err", [0.0526, 1.1e-5, None, "0.0", True, -1e-7])
def test_spec_s7_check3_na_reproduction_error_over_threshold_or_invalid_fails(tmp_path, bad_err):
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": bad_err},
    )
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"c3_{type(bad_err).__name__}_{bad_err}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv)
    assert not out_p.exists()


@pytest.mark.parametrize("non_finite", [float("nan"), float("inf"), float("-inf")])
def test_spec_s7_check3_na_reproduction_error_non_finite_direct_fails(non_finite):
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": non_finite},
    )
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12._build_allocator_replay(
            dp,
            tool="tools/d12_allocator_replay.py",
            tool_git_sha=TOOL_SHA,
            from_allocator_id="alloc-v1",
            support=1e-7,
            max_reproduction_error=1e-5,
        )


def test_spec_s7_check3_three_normal_days_plus_0_0526_na_day_cannot_build_or_pass_gate(tmp_path):
    """Exact CR r1 repro: 3 normal days + 1 arm_absent_in_new_set NA day with error 0.0526."""
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "error": None, "seconds": 0.1, "reproduction_error": 0.0526},
        run_from_reproduction={
            "days": 3, "compared_days": 2, "na_diagnostic_days": 1,
            "max_error": 0.0526, "threshold": 1e-5, "within_threshold": False,
        },
    )
    argv, out_p, _, from_dec, to_dec, change_day, _ = _run_build(tmp_path, dp, tag="cr_r1_repro")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv)
    assert not out_p.exists()

    # Without a built receipt, the allocator identity change cannot bridge G1.
    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
    }
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/22 AQ: go",
    }
    ev = _full_evidence(from_full, to_full, change_day, [rel_start, rel_row], entry={})
    ev["d12_replay_receipts"] = []
    res = gate.evaluate(POLICY, ev, NOW, gate.sha256_of(POLICY))
    assert res["overall"] == "FAIL"
    assert res["gates"]["G1_identity"]["status"] == "FAIL"


def test_spec_s7_check3_threshold_is_read_from_policy_not_hardcoded(tmp_path):
    """Threshold comes strictly from --policy: 5.9e-7 passes 1e-5 policy, fails 1e-9 policy; 5e-5 passes 1e-4 policy."""
    dp_59e7 = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": 5.9e-7},
        run_from_reproduction={"within_threshold": True, "max_error": 5.9e-7, "threshold": 1e-5},
    )
    argv_ok, out_ok, policy_ok_p, from_dec, to_dec, change_day, prev_day = _run_build(
        tmp_path, dp_59e7, policy=POLICY, tag="pol_1e5_ok"
    )
    assert d12.main(argv_ok) == 0
    built = json.loads(out_ok.read_text())
    assert built["receipt"]["replays"][0]["days"][3] == {
        "signal_date": "2026-11-19",
        "status": "not_applicable:arm_absent_in_new_set",
    }
    assert not _contains_key(built, "weights")

    # End-to-end confirm + gate PASS for NA day with 5.9e-7 under 1e-5 policy.
    q_p = tmp_path / "pol_1e5_ok" / "q.txt"
    q_p.write_text(f"Approve? receipt_sha256={built['receipt_sha256']}\n")
    opts_p = tmp_path / "pol_1e5_ok" / "opts.json"
    opts_p.write_text(json.dumps(AQ_OPTIONS))
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/22 AQ: go",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }
    rel_p = tmp_path / "pol_1e5_ok" / "rel.json"
    rel_p.write_text(json.dumps(rel_row))
    entry_p = tmp_path / "pol_1e5_ok" / "entry.json"
    assert d12.main([
        "confirm", "--receipt", str(out_ok), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_p),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_p),
        "--policy", str(policy_ok_p), "--out", str(entry_p),
    ]) == 0
    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
        "merged_at": "2026-11-08T17:00:00+08:00",
    }
    ev = _full_evidence(from_full, to_full, change_day, [rel_start, rel_row], json.loads(entry_p.read_text()))
    assert gate.evaluate(POLICY, ev, NOW, gate.sha256_of(POLICY))["overall"] == "PASS"

    # Tighter policy (1e-9) must reject 5.9e-7.
    tight_policy = copy.deepcopy(POLICY)
    tight_policy["d12_replay"]["thresholds"]["allocator_archive"]["max_reproduction_error"] = 1e-9
    argv_tight, out_tight, *_ = _run_build(tmp_path, dp_59e7, policy=tight_policy, tag="pol_1e9_fail")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv_tight)
    assert not out_tight.exists()

    # Looser policy (1e-4) must accept 5e-5, while 1e-5 policy rejects it.
    dp_5e5 = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": 5e-5},
    )
    argv_def_fail, out_def_fail, *_ = _run_build(tmp_path, dp_5e5, policy=POLICY, tag="pol_1e5_fail_5e5")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv_def_fail)
    assert not out_def_fail.exists()

    loose_policy = copy.deepcopy(POLICY)
    loose_policy["d12_replay"]["thresholds"]["allocator_archive"]["max_reproduction_error"] = 1e-4
    argv_loose, out_loose, *_ = _run_build(tmp_path, dp_5e5, policy=loose_policy, tag="pol_1e4_ok_5e5")
    assert d12.main(argv_loose) == 0
    assert out_loose.exists()


@pytest.mark.parametrize(
    "bad_run_repro",
    [
        {"within_threshold": False, "max_error": 0.0, "threshold": 1e-5},
        {"within_threshold": None},
        {"within_threshold": 1},
        {"within_threshold": "true"},
        {"max_error": 0.0},
        "not_an_object",
    ],
)
def test_spec_s7_check4_run_from_reproduction_not_within_threshold_fails(tmp_path, bad_run_repro):
    # All per-day checks pass cleanly so ONLY check 4 can fail this case.
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": 5.9e-7},
        run_from_reproduction=bad_run_repro,
    )
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"c4_{abs(hash(str(bad_run_repro)))}")
    with pytest.raises(gate.EvidenceError, match="run_reproduction_not_within_threshold"):
        d12.main(argv)
    assert not out_p.exists()


def test_spec_s7_check5_other_na_reason_without_from_reproduction_unchanged_and_with_it_checked(tmp_path):
    # 5a: l3_mismatch without from_reproduction -> passes unchanged.
    dp_no_repro = _day_pairs_with_na("l3_mismatch")
    argv_ok, out_ok, *_ = _run_build(tmp_path, dp_no_repro, tag="c5_l3_none")
    assert d12.main(argv_ok) == 0
    assert json.loads(out_ok.read_text())["receipt"]["replays"][0]["days"][3]["status"] == "not_applicable:l3_mismatch"

    # 5b: l3_mismatch with valid from_reproduction -> passes.
    dp_good_repro = _day_pairs_with_na(
        "not_applicable:l3_mismatch",
        from_reproduction={"status": "plan", "reproduction_error": 5.9e-7},
    )
    argv_good, out_good, *_ = _run_build(tmp_path, dp_good_repro, tag="c5_l3_good")
    assert d12.main(argv_good) == 0
    assert out_good.exists()

    # 5c: l3_mismatch with refused from_reproduction -> fails check 2.
    dp_refused = _day_pairs_with_na(
        "l3_mismatch",
        from_reproduction={"status": "refused", "reproduction_error": 0.0},
    )
    argv_ref, out_ref, *_ = _run_build(tmp_path, dp_refused, tag="c5_l3_refused")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_refused"):
        d12.main(argv_ref)
    assert not out_ref.exists()

    # 5d: l3_mismatch with over-threshold from_reproduction -> fails check 3.
    dp_over = _day_pairs_with_na(
        "l3_mismatch",
        from_reproduction={"status": "plan", "reproduction_error": 0.0526},
    )
    argv_over, out_over, *_ = _run_build(tmp_path, dp_over, tag="c5_l3_over")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv_over)
    assert not out_over.exists()


# ---- Card #901: --approval-option, --aq-options-file, SPEC §2 item 6 ---------


@pytest.mark.parametrize("subcmd", ["build", "build-attest", "build-l3"])
def test_card_901_all_three_build_commands_require_approval_option(tmp_path, subcmd):
    change_day = DAYS[10]
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()
    from_dec = {"l3_identity": "l3-v1", "allocator_identity": "alloc-v1", "execution_owner_version": "owner-v1"}
    to_dec = {"l3_identity": "l3-v2", "allocator_identity": "alloc-v2", "execution_owner_version": "owner-v2"}
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(POLICY))
    from_p, to_p = tmp_path / "from.json", tmp_path / "to.json"
    from_p.write_text(json.dumps(from_dec))
    to_p.write_text(json.dumps(to_dec))
    dp_p = tmp_path / "dp.json"
    dp_p.write_text(json.dumps(_day_pairs()))
    att_p = tmp_path / "att.json"
    att_p.write_text(json.dumps(_attest_input()))
    l3_p = tmp_path / "l3.json"
    l3_p.write_text(json.dumps(_l3_series_input()))
    out_p = tmp_path / f"{subcmd}.json"

    base = [
        "--from-identity", str(from_p), "--to-identity", str(to_p),
        "--grant-key", "g2", "--main-sha", MAIN_SHA, "--effective-paper-day", change_day,
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--policy", str(policy_path), "--out", str(out_p),
    ]
    if subcmd == "build":
        head = ["build", "--day-pairs", str(dp_p), "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA]
    elif subcmd == "build-attest":
        head = ["build-attest", "--attest-input", str(att_p)]
    else:
        head = ["build-l3", "--series-input", str(l3_p)]

    # Missing --approval-option must fail closed without writing file.
    with pytest.raises(gate.EvidenceError, match="missing_arg:approval_option"):
        d12.main(head + base)
    assert not out_p.exists()

    # Blank --approval-option must also fail closed.
    with pytest.raises(gate.EvidenceError, match="empty:approval_option"):
        d12.main(head + base + ["--approval-option", "   "])
    assert not out_p.exists()

    # Valid --approval-option writes receipt containing approval_option inside receipt_sha256.
    assert d12.main(head + base + ["--approval-option", APPROVAL_OPTION]) == 0
    built = json.loads(out_p.read_text())
    assert built["receipt"]["approval_option"] == APPROVAL_OPTION
    assert built["receipt_sha256"] == gate.sha256_of(built["receipt"])


def test_card_901_append_to_rejects_mismatched_approval_option(tmp_path):
    dp_p = tmp_path / "dp.json"
    dp_p.write_text(json.dumps(_day_pairs()))
    att_p = tmp_path / "att.json"
    att_p.write_text(json.dumps(_attest_input()))
    argv, receipt_p, policy_p, *_ = _run_build(tmp_path, _day_pairs(), tag="append_opt")
    assert d12.main(argv) == 0

    with pytest.raises(gate.EvidenceError, match="append_to_approval_option_mismatch"):
        d12.main([
            "build-attest", "--attest-input", str(att_p), "--append-to", str(receipt_p),
            "--approval-option", "不同的選項 (Recommended)",
            "--policy", str(policy_p), "--out", str(receipt_p),
        ])


def test_card_901_confirm_enforces_options_answer_and_pre_merge(tmp_path, capsys):
    argv, receipt_p, policy_p, _, _, change_day, prev_day = _run_build(tmp_path, _day_pairs(), tag="conf_checks")
    assert d12.main(argv) == 0
    built = json.loads(receipt_p.read_text())
    q_p = tmp_path / "q.txt"
    q_p.write_text(f"Approve? receipt_sha256={built['receipt_sha256']}\n")
    opts_ok = tmp_path / "opts_ok.json"
    opts_ok.write_text(json.dumps(AQ_OPTIONS))
    rel_ok = tmp_path / "rel_ok.json"
    rel_ok.write_text(json.dumps({
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "manifest note unrelated to aq_answer",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }))

    # Missing --aq-options-file -> argparse SystemExit.
    with pytest.raises(SystemExit):
        d12.main([
            "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_p),
            "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
            "--aq-ref", "output/aq.md", "--release-row", str(rel_ok),
            "--policy", str(policy_p), "--out", str(tmp_path / "no_opts.json"),
        ])

    # Wrong answer (other option) -> exit 1, no output written.
    out_wrong = tmp_path / "wrong.json"
    assert d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_ok),
        "--aq-answer", "暫緩，不上車", "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_ok),
        "--policy", str(policy_p), "--out", str(out_wrong),
    ]) == 1
    assert "answer_not_approval" in capsys.readouterr().err
    assert not out_wrong.exists()

    # Invalid options (only 1 option) -> exit 1, no output written.
    opts_one = tmp_path / "opts_one.json"
    opts_one.write_text(json.dumps([APPROVAL_OPTION]))
    out_one = tmp_path / "one.json"
    assert d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_one),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_ok),
        "--policy", str(policy_p), "--out", str(out_one),
    ]) == 1
    assert "options_invalid" in capsys.readouterr().err
    assert not out_one.exists()

    # Post-merge answer -> exit 1, no output written.
    out_late = tmp_path / "late.json"
    assert d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_ok),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T17:00:01+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_ok),
        "--policy", str(policy_p), "--out", str(out_late),
    ]) == 1
    assert "not_before_merge" in capsys.readouterr().err
    assert not out_late.exists()

    # Missing merged_at in release row -> exit 1, no output written.
    rel_no_merge = tmp_path / "rel_no_merge.json"
    rel_no_merge.write_text(json.dumps({
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "manifest note",
    }))
    out_no_merge = tmp_path / "no_merge.json"
    assert d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_ok),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_no_merge),
        "--policy", str(policy_p), "--out", str(out_no_merge),
    ]) == 1
    assert "not_before_merge" in capsys.readouterr().err
    assert not out_no_merge.exists()


@pytest.mark.parametrize("na_reason", ["not_applicable:arm_absent_in_new_set", "l3_mismatch"])
def test_card_901_s2_6_earlier_policy_na_day_null_repro_with_plan_passes(tmp_path, na_reason):
    """SPEC §2 item 6: earlier-policy NA day with reproduction_error=null and status=plan passes."""
    dp = _day_pairs_with_na(
        na_reason,
        from_reproduction={"status": "plan", "error": None, "reproduction_error": None},
        run_from_reproduction={"within_threshold": True, "max_error": 0.0, "threshold": 1e-5},
    )
    dp["days"][3]["stored_policy_identity"] = "alloc-v0"
    argv, out_p, policy_p, from_dec, to_dec, change_day, prev_day = _run_build(
        tmp_path, dp, tag=f"s2_6_ok_{na_reason.replace(':', '_')}"
    )
    assert d12.main(argv) == 0
    built = json.loads(out_p.read_text())
    expected_status = na_reason if na_reason.startswith("not_applicable:") else f"not_applicable:{na_reason}"
    assert built["receipt"]["replays"][0]["days"][3] == {"signal_date": "2026-11-19", "status": expected_status}

    # Confirm and verify end-to-end G1 bridge passes.
    sub = out_p.parent
    q_p = sub / "q.txt"
    q_p.write_text(f"Approve? receipt_sha256={built['receipt_sha256']}\n")
    opts_p = sub / "opts.json"
    opts_p.write_text(json.dumps(AQ_OPTIONS))
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "manifest note",
        "merged_at": f"{prev_day}T17:00:00+08:00",
    }
    rel_p = sub / "rel.json"
    rel_p.write_text(json.dumps(rel_row))
    entry_p = sub / "entry.json"
    assert d12.main([
        "confirm", "--receipt", str(out_p), "--aq-question-file", str(q_p),
        "--aq-options-file", str(opts_p),
        "--aq-answer", APPROVAL_OPTION, "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_p),
        "--policy", str(policy_p), "--out", str(entry_p),
    ]) == 0
    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
        "merged_at": "2026-11-08T17:00:00+08:00",
    }
    ev = _full_evidence(from_full, to_full, change_day, [rel_start, rel_row], json.loads(entry_p.read_text()))
    assert gate.evaluate(POLICY, ev, NOW, gate.sha256_of(POLICY))["overall"] == "PASS"


@pytest.mark.parametrize("bad_status", ["refused", "error", None, ""])
def test_card_901_s2_6_earlier_policy_na_day_null_repro_non_plan_fails(tmp_path, bad_status):
    """SPEC §2 item 6: earlier-policy NA day with null reproduction_error still requires status=plan."""
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": bad_status, "reproduction_error": None},
    )
    dp["days"][3]["stored_policy_identity"] = "alloc-v0"
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"s2_6_non_plan_{bad_status}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_refused"):
        d12.main(argv)
    assert not out_p.exists()


@pytest.mark.parametrize("bad_pid", ["alloc-v1", None, "", "   ", KeyError])
def test_card_901_s2_6_from_or_missing_policy_na_day_null_repro_fails(tmp_path, bad_pid):
    """SPEC §2 item 6: from-policy (or missing/blank stored_policy_identity) NA day with null error fails."""
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": None},
    )
    if bad_pid is KeyError:
        dp["days"][3].pop("stored_policy_identity")
    else:
        dp["days"][3]["stored_policy_identity"] = bad_pid
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"s2_6_pid_{type(bad_pid).__name__}_{bad_pid}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv)
    assert not out_p.exists()


@pytest.mark.parametrize("bad_err", [0.0526, 1.1e-5, -1e-7, "0.0", True])
def test_card_901_s2_6_earlier_policy_na_day_invalid_or_over_threshold_err_still_fails(tmp_path, bad_err):
    dp = _day_pairs_with_na(
        "not_applicable:arm_absent_in_new_set",
        from_reproduction={"status": "plan", "reproduction_error": bad_err},
    )
    dp["days"][3]["stored_policy_identity"] = "alloc-v0"
    argv, out_p, *_ = _run_build(tmp_path, dp, tag=f"s2_6_baderr_{type(bad_err).__name__}_{bad_err}")
    with pytest.raises(gate.EvidenceError, match="na_reproduction_over_threshold"):
        d12.main(argv)
    assert not out_p.exists()
