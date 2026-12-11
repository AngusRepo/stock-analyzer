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
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(receipt_p),
    ])
    assert rc == 0
    built = json.loads(receipt_p.read_text())
    assert not _contains_key(built, "weights")
    assert not _contains_key(built, "stored_weights")
    days_out = built["receipt"]["replays"][0]["days"]
    assert days_out[0]["reproduction_error"] == 0.0
    assert days_out[1]["reproduction_error"] is None
    assert days_out[3]["status"] == "not_applicable:l3_mismatch"
    assert built["receipt"]["replays"][0]["metrics"]["days_compared"] == 3
    stdout = capsys.readouterr().out
    assert built["receipt_sha256"] in stdout

    q_path = tmp_path / "aq_q.txt"
    q_path.write_text(f"Approve train? receipt_sha256={built['receipt_sha256']}\n")
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/10 AQ: go on train",
    }
    rel_path = tmp_path / "rel.json"
    rel_path.write_text(json.dumps(rel_row))
    entry_p = tmp_path / "entry.json"

    rc2 = d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_path),
        "--aq-answer", "go on train", "--answered-at", f"{prev_day}T16:20:00+08:00",
        "--aq-ref", "output/aq.md", "--release-row", str(rel_path),
        "--policy", str(policy_path), "--out", str(entry_p),
    ])
    assert rc2 == 0
    entry = json.loads(entry_p.read_text())

    # Exclusive open prevents silent overwrite
    with pytest.raises(FileExistsError):
        d12.main([
            "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(q_path),
            "--aq-answer", "go on train", "--answered-at", f"{prev_day}T16:20:00+08:00",
            "--aq-ref", "output/aq.md", "--release-row", str(rel_path),
            "--policy", str(policy_path), "--out", str(entry_p),
        ])

    # Putting entry into evidence bridges G1 end-to-end
    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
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
        "--generated-at", f"{prev_day}T16:00:00+08:00",
        "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
        "--policy", str(policy_path), "--out", str(receipt_p),
    ]) == 0

    bad_q = tmp_path / "bad_q.txt"
    bad_q.write_text("Approve release? (forgot sha)\n")
    rel_p = tmp_path / "rel.json"
    rel_p.write_text(json.dumps({
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v1",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/10 AQ: go on train",
    }))
    out_p = tmp_path / "should_not_exist.json"
    rc = d12.main([
        "confirm", "--receipt", str(receipt_p), "--aq-question-file", str(bad_q),
        "--aq-answer", "go on train", "--answered-at", f"{prev_day}T16:20:00+08:00",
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
    rel_row = {
        "effective_from": change_day, "grant_key": "g2", "execution_owner_version": "owner-v2",
        "manifest_commit": MAIN_SHA, "authorization": "Wei 12/10 AQ: go combined",
    }
    rel_p = tmp_path / "rel.json"
    rel_p.write_text(json.dumps(rel_row))
    entry_p = tmp_path / "entry.json"
    assert d12.main([
        "confirm", "--receipt", str(body_p), "--aq-question-file", str(q_p),
        "--aq-answer", "go combined", "--answered-at", f"{prev_day}T16:25:00+08:00",
        "--aq-ref", "output/aq-combined.md", "--release-row", str(rel_p),
        "--policy", str(policy_path), "--out", str(entry_p),
    ]) == 0

    from_full = {"grant_key": "g1", **from_dec}
    to_full = {"grant_key": "g2", **to_dec}
    rel_start = {
        "effective_from": START, "grant_key": "g1", "execution_owner_version": "owner-v1",
        "manifest_commit": FROM_SHA, "authorization": "Wei start",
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
            "--generated-at", f"{prev_day}T16:00:00+08:00",
            "--tool", "tools/d12_allocator_replay.py", "--tool-git-sha", TOOL_SHA,
            "--policy", str(policy_path), "--out", str(out_p),
        ])
    assert not out_p.exists()
