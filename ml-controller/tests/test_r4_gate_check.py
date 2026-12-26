"""M12: the R4-gate check (policy v2) fails closed on every missing or contrary input."""

from __future__ import annotations

import copy
import importlib.util
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import NormalDist

import pytest

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("r4_gate_check", ROOT / "tools/live/r4_gate_check.py")
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)

REPO_POLICY = json.loads((ROOT / "docs/live/r4_gate_policy_v2.json").read_text())
REPO_POLICY_V1 = json.loads((ROOT / "docs/live/r4_gate_policy_v1.json").read_text())
OFFICIAL = "2026-11-26"  # a TWSE-announced closure frozen in the policy
HOLIDAY = "2026-11-20"  # an ad hoc closure confirmed by Wei
CLOSED = {HOLIDAY, OFFICIAL}
START = "2026-11-09"
DAYS = gate.trading_days(START, "2026-12-08", CLOSED)
AS_OF = DAYS[-1]
NOW = datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc)  # 21:00 Taiwan time on as_of

# Test fixture policy (v2 frozen with count_floor=START; repo copy stays draft_pending_freeze).
DRAFT = {**copy.deepcopy(REPO_POLICY), "status": "draft_pending_freeze"}
POLICY = {
    **copy.deepcopy(REPO_POLICY),
    "status": "frozen",
    "paper": {**REPO_POLICY["paper"], "count_floor": START},
    "calendar": {**REPO_POLICY["calendar"], "official_closures": [OFFICIAL]},
}
POLICY_SHA = gate.sha256_of(POLICY)

IDENTITY = {"grant_key": "g1", "execution_owner_version": "v1", "l3_identity": "l3", "allocator_identity": "a1"}
DECISION_FIELDS = POLICY["paper"]["decision_identity_fields"]
HEALTH = {field: 0 for field in POLICY["health"]["zero_count_fields"]}
MAIN_SHA = "1" * 40
FROM_SHA = "2" * 40
COMMIT_1 = "a" * 40
COMMIT_2 = "b" * 40


def _decision(identity: dict) -> dict:
    return {f: identity[f] for f in DECISION_FIELDS}


def _wiggle(i, base, size=0.002):
    return base + (size if i % 2 else -size)


def _release_row(effective_from: str, grant_key: str, owner: str, auth: str = "Wei AQ: go on train",
                 commit: str = COMMIT_1, merged_at: str | None = None) -> dict:
    prev_day = (date.fromisoformat(effective_from) - timedelta(days=1)).isoformat()
    return {
        "effective_from": effective_from,
        "grant_key": grant_key,
        "execution_owner_version": owner,
        "manifest_commit": commit,
        "authorization": auth,
        "merged_at": f"{prev_day}T17:00:00+08:00" if merged_at is None else merged_at,
        "source_ref": f"git:{commit[:8]}",
    }


def _evidence():
    return {
        "schema_version": "r4-gate-evidence-v1",
        "as_of": AS_OF,
        "calendar_start": START,
        "ad_hoc_closures": [{"date": HOLIDAY, "wei_confirmed": True, "reason": "typhoon closure"}],
        "slice_a_identity": {
            "first_paper_day": START,
            "identity": dict(IDENTITY),
            "evidence_ref": "receipt#slice-a",
        },
        "release_timeline": [_release_row(START, IDENTITY["grant_key"], IDENTITY["execution_owner_version"])],
        "d12_replay_receipts": [],
        "paper_days": [{"date": d, "identity": dict(IDENTITY), "health": dict(HEALTH)} for d in DAYS],
        "signal": {
            "oos_days": [{"date": d, "tails": {"1.5": _wiggle(i, 0.008), "2.0": _wiggle(i, 0.010)},
                          "hmm_state": "bull" if i % 3 else "bear", "spearman": 0.03}
                         for i, d in enumerate(DAYS)],
            "oof": {"1.5": {"point": 0.007, "ci_low": 0.005, "ci_high": 0.009},
                    "2.0": {"point": 0.009, "ci_low": 0.006, "ci_high": 0.012}},
        },
        "trading_config_fees": {"commission": 0.001425, "tax": 0.003},
        "net_excess_days": [{"date": d, "gross_excess": _wiggle(i, 0.003), "one_way_turnover": 0.2,
                             "paper_account_return": _wiggle(i, 0.001)} for i, d in enumerate(DAYS)],
        "allocator_decisions": {k: {"decided_by": "wei", "receipt_ref": f"DECISIONS#{k}", "decided_at": DAYS[0]}
                                for k in POLICY["allocator_decisions_required"]},
        "live_tests": {
            "release_sha": "a" * 40,
            "results": {k: {"status": "pass", "release_sha": "a" * 40} for k in POLICY["live_tests_required"]},
            "T8": {"wei_receipt_sha256": "b" * 64},
            "T9": {"receipt_sha256": "c" * 64, "orders_submitted": 0, "gateway_submit_flag": "0"},
        },
        "live_config": {"mode": "paper", "pause": {"enabled": False}, "capital_source": "broker_nav_authoritative_marks"},
        "account_observation": {"schema_version": "live-account-observation-v1",
                                "account_scope": "live:sinopac:" + "f" * 64, "sha256": "d" * 64},
        "slippage_band": {"artifact_sha256": "9" * 64},
    }


def _allocator_replay(max_linf: float = 0.0031, days_n: int = 3, repro: float = 0.0,
                      names_added=None, refusal_mismatch: bool = False) -> dict:
    days = []
    for i in range(days_n):
        d = (date(2026, 11, 16) + timedelta(days=i)).isoformat()
        days.append({
            "signal_date": d,
            "status": "compared",
            "stored_policy_identity": "a1",
            "reproduction_error": repro,
            "from_has_plan": True,
            "to_has_plan": not (refusal_mismatch and i == 0),
            "weight_linf": max_linf if i == 0 else 0.001,
            "names_added": list(names_added) if (names_added and i == 0) else [],
            "names_removed": [],
        })
    return {
        "kind": "allocator_archive",
        "tool": "tools/d12_allocator_replay.py",
        "tool_git_sha": "3" * 40,
        "day_pairs_sha256": "4" * 64,
        "days": days,
        "metrics": gate.d12_metrics(days, 1e-7),
    }


def _attest_replay(main_sha: str = MAIN_SHA, worker_sha: str | None = None,
                   worker_skipped: int = 0, new_worker_failures=None, new_ctrl_failures=None) -> dict:
    suites = {
        "worker": {
            "sha": worker_sha or main_sha,
            "tests": 3356, "pass": 3356 - len(new_worker_failures or []),
            "fail": len(new_worker_failures or []), "skipped": worker_skipped,
            "base_sha": FROM_SHA, "new_failures": list(new_worker_failures or []),
        },
        "controller": {
            "sha": main_sha,
            "passed": 6823, "failed": len(new_ctrl_failures or []), "errors": 0, "skipped": 0,
            "base_sha": FROM_SHA, "new_failures": list(new_ctrl_failures or []),
        },
    }
    return {
        "kind": "native_execution_attest",
        "from_release_sha": FROM_SHA,
        "to_release_sha": main_sha,
        "native_identity_changes": ["worker/src/lib/riskChecks/p7Streak.ts"],
        "suites": suites,
        "metrics": gate.attest_metrics(suites),
    }


def _l3_series_days(n: int = 20, vals: list[float] | None = None) -> list[dict]:
    start = date(2026, 10, 1)
    out = []
    for i in range(n):
        d = (start + timedelta(days=i)).isoformat()
        v = vals[i] if vals is not None else (0.002 + (0.0005 if i % 2 else -0.0002))
        out.append({"date": d, "diff": v})
    return out


def _l3_replay(n: int = 20, comp_net_vals: list[float] | None = None,
               members: tuple[str, ...] = ("lightgbm",), omit_recipe: bool = False) -> dict:
    series = [
        {"check": "composition", "member": None, "metric": "net_excess", "days": _l3_series_days(n, comp_net_vals)},
        {"check": "composition", "member": None, "metric": "residual_ic", "days": _l3_series_days(n)},
    ]
    if not omit_recipe:
        for m in members:
            series.append({"check": "recipe", "member": m, "metric": "net_excess", "days": _l3_series_days(n)})
            series.append({"check": "recipe", "member": m, "metric": "residual_ic", "days": _l3_series_days(n)})
    return {
        "kind": "l3_monthly_nonregression",
        "cohort_id": "cohort-202612",
        "lifecycle_receipt_sha256": "5" * 64,
        "series": series,
        "metrics": gate.l3_nonregression_metrics(series, level=0.90),
    }


DEFAULT_APPROVAL_OPTION = "核准上車 (Recommended)"
DEFAULT_AQ_OPTIONS = [DEFAULT_APPROVAL_OPTION, "暫緩，不上車"]


def _make_receipt_entry(
    from_id_full: dict,
    to_id_full: dict,
    effective_day: str,
    replays: list[dict],
    *,
    main_sha: str = MAIN_SHA,
    approval_option: str = DEFAULT_APPROVAL_OPTION,
    aq_options: list[str] | None = None,
    aq_answer: str | None = None,
    generated_at: str | None = None,
    answered_at: str | None = None,
    aq_question_fn=None,
) -> dict:
    from_dec = _decision(from_id_full)
    to_dec = _decision(to_id_full)
    changed = sorted(f for f in DECISION_FIELDS if from_dec[f] != to_dec[f])
    prev_day = (date.fromisoformat(effective_day) - timedelta(days=1)).isoformat()
    gen = generated_at or f"{prev_day}T16:00:00+08:00"
    ans = answered_at or f"{prev_day}T16:30:00+08:00"
    opts = list(aq_options) if aq_options is not None else [approval_option, "暫緩，不上車"]
    answer = approval_option if aq_answer is None else aq_answer
    body = {
        "schema_version": "d12-replay-receipt-v1",
        "generated_at": gen,
        "effective_paper_day": effective_day,
        "approval_option": approval_option,
        "release": {"grant_key": to_id_full["grant_key"], "main_sha": main_sha},
        "from_identity": from_dec,
        "to_identity": to_dec,
        "from_identity_sha256": gate.sha256_of(from_dec),
        "to_identity_sha256": gate.sha256_of(to_dec),
        "changed_fields": changed,
        "replays": replays,
    }
    sha = gate.sha256_of(body)
    q_text = aq_question_fn(sha) if aq_question_fn else f"Approve release? receipt_sha256={sha}"
    return {
        "receipt": body,
        "receipt_sha256": sha,
        "wei_confirmation": {
            "aq_question": q_text,
            "aq_options": opts,
            "aq_answer": answer,
            "answered_at": ans,
            "aq_ref": "output/aq-20261210.md",
        },
    }


def _run(evidence, policy=POLICY, now=NOW, expected=POLICY_SHA):
    return gate.evaluate(policy, evidence, now, expected)


def test_complete_evidence_passes_and_the_receipt_hash_covers_everything():
    receipt = _run(_evidence())
    assert receipt["overall"] == "PASS", json.dumps(receipt["gates"], indent=1)
    assert len(DAYS) == 20 and not CLOSED & set(DAYS)
    body = {k: v for k, v in receipt.items() if k != "receipt_sha256"}
    assert receipt["receipt_sha256"] == gate.sha256_of(body)
    assert receipt["policy_sha256"] == POLICY_SHA
    g1 = receipt["gates"]["G1_identity"]
    assert g1["start_reason"] == "slice_a_first_day"
    assert g1["slice_a_first_paper_day"] == START
    assert g1["count_floor"] == START
    assert g1["grant_key_changes"] == [] and g1["bridges_used"] == []
    assert g1["unbridged_change"] is None and g1["invalid_receipts"] == [] and g1["legacy_receipts_ignored"] == 0
    g3 = receipt["gates"]["G3_signal"]["details"]
    assert g3["realized_signal_days"] == 20 - POLICY["signal"]["target_horizon_trading_days"]
    assert g3["tails"]["2.0"]["lag"] == POLICY["signal"]["target_horizon_trading_days"] - 1
    assert set(g3["hmm_state_descriptive"]) == {"bull", "bear"}
    assert receipt["gates"]["G4_net_excess"]["details"]["cost_per_one_way_turnover"] == pytest.approx(0.00585)


def test_the_draft_policy_or_any_other_policy_never_passes():
    draft = _run(_evidence(), policy=DRAFT, expected=gate.sha256_of(DRAFT))
    assert draft["overall"] == "FAIL" and "policy_not_frozen" in draft["gates"]["policy"]["error"]
    loose = copy.deepcopy(POLICY)
    loose["paper"]["min_trading_days_under_slice_a_identity"] = 8
    assert _run(_evidence(), policy=loose)["gates"]["policy"]["status"] == "FAIL"
    empty = copy.deepcopy(POLICY)
    empty["signal"]["z_tails"] = []
    assert _run(_evidence(), policy=empty, expected=gate.sha256_of(empty))["gates"]["policy"]["status"] == "FAIL"


def _mutate(path, value):
    ev = _evidence()
    target = ev
    for key in path[:-1]:
        target = target[key]
    if value is KeyError:
        del target[path[-1]]
    else:
        target[path[-1]] = value
    return ev


@pytest.mark.parametrize("gate_name,path,value", [
    ("G1_identity", ("schema_version",), "x"),
    ("G1_identity", ("slice_a_identity", "identity", "l3_identity"), "other"),
    ("G1_identity", ("paper_days", 0, "identity", "grant_key"), ""),
    ("G1_identity", ("paper_days", 19), KeyError),  # the latest trading day has no Paper record
    ("G1_identity", ("paper_days", 9), KeyError),  # a mid-window gap
    ("G1_identity", ("ad_hoc_closures",), [{"date": HOLIDAY, "wei_confirmed": True, "reason": "typhoon"},
                                           {"date": "2026-11-25", "wei_confirmed": True, "reason": "x"}]),
    ("G1_identity", ("ad_hoc_closures", 0, "wei_confirmed"), False),  # a missing Paper day relabelled as a closure
    ("G1_identity", ("ad_hoc_closures", 0, "wei_confirmed"), "true"),  # only the JSON literal true counts
    ("G1_identity", ("ad_hoc_closures", 0, "reason"), ""),
    ("G1_identity", ("ad_hoc_closures", 0, "reason"), 5),
    ("G1_identity", ("ad_hoc_closures", 0, "reason"), "   "),
    ("G1_identity", ("ad_hoc_closures", 0, "wei_confirmed"), 1),
    ("G1_identity", ("as_of",), "2026-12-05"),  # a Saturday as_of run on a later day
    ("G1_identity", ("as_of",), "2026-12-09"),  # evidence newer than the receipt
    ("G1_identity", ("as_of",), "2026-12-04"),  # stale: later trading days exist
    ("G1_identity", ("as_of",), "2026-12-06"),  # a Sunday is never a trading day
    ("G1_identity", ("d12_replay_receipts",), ["x"]),
    ("G2_health", ("paper_days", 3, "health", "evening_chain_incomplete"), 1),
    ("G2_health", ("paper_days", 3, "health", "evening_chain_incomplete"), -1),
    ("G2_health", ("paper_days", 3, "health", "evening_chain_incomplete"), True),
    ("G2_health", ("paper_days", 3, "health", "ledger_cross_write"), KeyError),
    ("G3_signal", ("signal", "oof", "2.0", "point"), -0.005),
    ("G3_signal", ("signal", "oof", "1.5"), {"point": 0.007, "ci_low": 0.02, "ci_high": 0.03}),
    ("G3_signal", ("signal", "oof", "2.0"), KeyError),
    ("G3_signal", ("signal", "oos_days", 4), KeyError),
    ("G4_net_excess", ("trading_config_fees", "tax"), 0.02),
    ("G4_net_excess", ("trading_config_fees", "commission"), KeyError),
    ("G4_net_excess", ("trading_config_fees", "commission"), -0.01),
    ("G4_net_excess", ("trading_config_fees", "tax"), -0.003),
    ("G4_net_excess", ("net_excess_days", 2, "one_way_turnover"), -0.2),
    ("G4_net_excess", ("net_excess_days", 2, "gross_excess"), float("nan")),
    ("G5_allocator", ("allocator_decisions", "NEW-L08", "decided_by"), "agent"),
    ("G5_allocator", ("allocator_decisions", "NEW-L08", "receipt_ref"), ""),
    ("G5_allocator", ("allocator_decisions", "NEW-L08", "decided_at"), "2026-12-09"),
    ("G5_allocator", ("allocator_decisions", "R13"), KeyError),
    ("G5_allocator", ("allocator_decisions", "R13"), "decided"),
    ("G6_live_tests", ("live_tests", "results", "T3", "status"), "fail"),
    ("G6_live_tests", ("live_tests", "results", "T7", "release_sha"), "b" * 40),
    ("G6_live_tests", ("live_tests", "T8"), KeyError),
    ("G6_live_tests", ("live_tests", "T8", "wei_receipt_sha256"), "x"),
    ("G6_live_tests", ("live_tests", "T8", "wei_receipt_sha256"), int("1" * 64)),  # a number is not a sha
    ("G6_live_tests", ("live_tests", "T9", "receipt_sha256"), int("1" * 64)),
    ("G6_live_tests", ("live_tests", "T9"), "x"),
    ("G6_live_tests", ("live_tests", "T9", "orders_submitted"), 1),
    ("G6_live_tests", ("live_tests", "T9", "orders_submitted"), False),
    ("G6_live_tests", ("live_tests", "T9", "gateway_submit_flag"), "1"),
    ("G7_config", ("live_config", "mode"), "live"),
    ("G7_config", ("live_config", "pause", "enabled"), True),
    ("G7_config", ("live_config", "capital_source"), "broker_available_cash"),
    ("G7_config", ("live_config",), ["paper"]),
    ("G7_config", ("account_observation", "sha256"), "x"),
    ("G7_config", ("account_observation", "sha256"), int("1" * 64)),
    ("G7_config", ("account_observation", "schema_version"), "v0"),
    ("G7_config", ("account_observation", "account_scope"), "paper:1"),
    ("G7_config", ("slippage_band",), KeyError),
])
def test_each_missing_or_contrary_input_fails_its_gate(gate_name, path, value):
    receipt = _run(_mutate(path, value))
    assert receipt["gates"][gate_name]["status"] == "FAIL"
    assert receipt["overall"] == "FAIL"


# ---- Wei 12/10 three mandatory scenarios (tasks.md 6.2) ----------------------

def test_a_grant_key_only_repin_never_breaks_the_count():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", IDENTITY["execution_owner_version"], commit=COMMIT_2))
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS"
    assert g1["trading_days"] == 20
    assert g1["grant_key_changes"] == [{"date": change_day, "from": "g1", "to": "g2"}]
    assert g1["bridges_used"] == []


def test_a_decision_change_with_a_valid_receipt_keeps_the_count():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    entry = _make_receipt_entry(IDENTITY, new_id, change_day, [_allocator_replay()])
    ev["d12_replay_receipts"] = [entry]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS"
    assert g1["trading_days"] == 20
    assert len(g1["bridges_used"]) == 1
    assert g1["bridges_used"][0]["receipt_sha256"] == entry["receipt_sha256"]
    assert g1["bridges_used"][0]["date"] == change_day
    assert g1["unbridged_change"] is None


def test_a_decision_change_without_a_receipt_restarts_the_count():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", commit=COMMIT_2))
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL"
    assert g1["trading_days"] == 10
    assert g1["first_day"] == change_day
    assert g1["start_reason"] == "unbridged_change"
    assert g1["unbridged_change"]["reason"] == "no_receipt"
    assert g1["unbridged_change"]["changed_fields"] == ["allocator_identity"]


# ---- Policy v2 & D-12 receipt scenarios (tasks.md 6.3 + ADDENDUM §E) ---------

def _allocator_change_ev(replays, *, entry_mut=None, eff_day_override=None, auth="Wei 12/10 AQ: go on train"):
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", auth, commit=COMMIT_2))
    entry = _make_receipt_entry(IDENTITY, new_id, eff_day_override or change_day, replays)
    if entry_mut is not None:
        entry_mut(entry)
    ev["d12_replay_receipts"] = [entry]
    return ev


def test_allocator_receipt_over_threshold_restarts_count():
    ev = _allocator_change_ev([_allocator_replay(max_linf=0.008)])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "over_threshold:max_weight_linf"


def test_tampered_receipt_sha_mismatch_restarts_count():
    def tamper(entry):
        entry["receipt"]["replays"][0]["tool"] = "tools/other.py"
    ev = _allocator_change_ev([_allocator_replay()], entry_mut=tamper)
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:sha_mismatch"


def test_allocator_self_reported_metrics_mismatch_fails():
    rep = _allocator_replay(max_linf=0.008)
    rep["metrics"]["max_weight_linf"] = 0.001  # forged lower metric
    ev = _allocator_change_ev([rep])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:metrics_mismatch"


def test_effective_paper_day_mismatch_does_not_bridge():
    wrong_day = DAYS[11]
    ev = _allocator_change_ev([_allocator_replay()], eff_day_override=wrong_day)
    ev["release_timeline"].append(_release_row(wrong_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "no_receipt"


def test_l3_change_with_only_allocator_replay_fails_kind_missing():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_allocator_replay()])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:kind_missing:l3_monthly_nonregression"


def test_execution_owner_change_without_attest_fails_kind_missing():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_allocator_replay()])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:kind_missing:native_execution_attest"


def test_attest_sha_mismatch_fails():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_attest_replay(worker_sha="9" * 40)])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:attest_sha"


@pytest.mark.parametrize("kwargs,expected_reason", [
    ({"worker_skipped": 1}, "over_threshold:worker_skipped"),
    ({"new_worker_failures": ["src/lib/p7Streak.test.ts"]}, "over_threshold:new_worker_failures"),
    ({"new_ctrl_failures": ["tests/test_x.py::test_y"]}, "over_threshold:new_controller_failures"),
])
def test_attest_over_threshold_fails(kwargs, expected_reason):
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_attest_replay(**kwargs)])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == expected_reason


def test_l3_series_too_short_fails():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_l3_replay(n=19)])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:series"


def test_l3_hac90_upper_below_zero_fails_and_catches_95_level_mutation():
    # Craft a 20-day series whose 90% HAC upper bound is < 0 while 95% HAC upper bound is > 0
    # so changing level 0.90 -> 0.95 (M11) flips this test from FAIL to PASS.
    vals = [-0.0018 + (0.004 if (i // 3) % 2 == 0 else -0.004) for i in range(20)]
    assert gate.hac_upper(vals, 0.90) < 0.0
    assert gate.hac_upper(vals, 0.95) > 0.0
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [_l3_replay(comp_net_vals=vals)])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "over_threshold:hac90_upper:composition:null:net_excess"


def test_l3_self_reported_metrics_mismatch_fails():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    rep = _l3_replay()
    rep["metrics"][0]["hac90_upper"] += 0.0001
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:metrics_mismatch"


def test_hac_upper_matches_main_r33_oof_checks_reference_formula():
    # Reference formula copied verbatim from origin/main:ml-controller/services/r33_oof_checks.py:50-57
    def _ref_hac_upper(values, level=0.90):
        a = [float(x) for x in values]
        n = len(a)
        mean = sum(a) / n
        c = [x - mean for x in a]
        lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
        lrv = sum(x * x for x in c) / n + sum(
            2 * (1 - k / (lags + 1)) * (sum(c[i] * c[i - k] for i in range(k, n)) / n)
            for k in range(1, lags + 1)
        )
        half = NormalDist().inv_cdf(level) * math.sqrt(max(lrv, 0.0) / n)
        return mean + half

    series_cases = [
        [0.001 * ((i % 5) - 2) + 0.0003 * i for i in range(20)],
        [(-1) ** i * 0.005 + 0.0002 * (i % 7) for i in range(60)],
        [0.002 * math.sin(i * 0.4) - 0.0005 for i in range(120)],
    ]
    for vals in series_cases:
        assert abs(gate.hac_upper(vals) - _ref_hac_upper(vals, 0.90)) <= 1e-12
        assert abs(gate.hac_upper(vals, 0.90) - _ref_hac_upper(vals, 0.90)) <= 1e-12


def test_l3_missing_recipe_or_composition_fails():
    for drop_check, expected_missing in (("recipe", "recipe"), ("composition", "composition")):
        ev = _evidence()
        change_day = DAYS[10]
        new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
        for row in ev["paper_days"][10:]:
            row["identity"] = dict(new_id)
        ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
        rep = _l3_replay()
        rep["series"] = [s for s in rep["series"] if s["check"] != drop_check]
        rep["metrics"] = gate.l3_nonregression_metrics(rep["series"])
        ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
        g1 = _run(ev)["gates"]["G1_identity"]
        assert g1["status"] == "FAIL" and g1["trading_days"] == 10
        assert g1["unbridged_change"]["reason"] == f"receipt_invalid:kind_missing:{expected_missing}"


def test_kind_unsupported_when_policy_omits_thresholds_block():
    pol = copy.deepcopy(POLICY)
    pol["d12_replay"]["required_kind"]["execution_owner_version"] = "native_execution_archive"
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [{"kind": "native_execution_archive"}])]
    g1 = _run(ev, policy=pol, expected=gate.sha256_of(pol))["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:kind_unsupported:native_execution_archive"


def test_r4_gate_check_does_not_import_numpy():
    import ast
    src = Path(gate.__file__).read_text(encoding="utf-8")
    tree = ast.parse(src)
    imports = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(a.name.split(".")[0] for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module.split(".")[0])
    assert "numpy" not in imports


def test_single_receipt_with_all_three_replay_kinds_bridges_simultaneous_change():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {
        "grant_key": "g2",
        "execution_owner_version": "v2",
        "l3_identity": "l3-v2",
        "allocator_identity": "a2",
    }
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    entry = _make_receipt_entry(
        IDENTITY, new_id, change_day,
        [_allocator_replay(), _attest_replay(), _l3_replay()],
    )
    ev["d12_replay_receipts"] = [entry]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS" and g1["trading_days"] == 20
    assert len(g1["bridges_used"]) == 1
    assert set(g1["bridges_used"][0]["metrics"]) == {
        "allocator_archive", "native_execution_attest", "l3_monthly_nonregression",
    }


def test_confirmation_question_lacks_full_sha_fails():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    entry = _make_receipt_entry(
        IDENTITY, new_id, change_day, [_allocator_replay()],
        aq_question_fn=lambda sha: f"Approve release? short sha={sha[:12]}",
    )
    ev["d12_replay_receipts"] = [entry]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:question_lacks_sha"


def test_confirmation_manifest_authorization_mismatch_still_passes_when_option_and_order_valid():
    # Card #901 (12/22 scenario): manifest authorization no longer compared to aq_answer,
    # only required to be a non-empty string.
    ev = _allocator_change_ev([_allocator_replay()], auth="pending Wei AQ on train 12/22")
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS" and g1["trading_days"] == 20


def test_confirmation_answered_at_order_enforced():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()
    # Answered before generated_at
    ev["d12_replay_receipts"] = [_make_receipt_entry(
        IDENTITY, new_id, change_day, [_allocator_replay()],
        generated_at=f"{prev_day}T16:30:00+08:00", answered_at=f"{prev_day}T16:00:00+08:00",
    )]
    assert _run(ev)["gates"]["G1_identity"]["unbridged_change"]["reason"] == "receipt_invalid:confirmation:order"
    # Answered at/after 09:00 TW on effective_paper_day
    ev["d12_replay_receipts"] = [_make_receipt_entry(
        IDENTITY, new_id, change_day, [_allocator_replay()],
        generated_at=f"{prev_day}T16:30:00+08:00", answered_at=f"{change_day}T09:00:00+08:00",
    )]
    assert _run(ev)["gates"]["G1_identity"]["unbridged_change"]["reason"] == "receipt_invalid:confirmation:order"


def test_legacy_d12_receipt_format_is_ignored_and_never_bridges():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", commit=COMMIT_2))
    ev["d12_replay_receipts"] = [{
        "from_identity_sha256": gate.sha256_of(_decision(IDENTITY)),
        "to_identity_sha256": gate.sha256_of(_decision(new_id)),
        "wei_confirmed": True,
        "receipt_sha256": "e" * 64,
    }]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["legacy_receipts_ignored"] == 1
    assert g1["unbridged_change"]["reason"] == "no_receipt"


def test_count_floor_truncates_earlier_days():
    pol = copy.deepcopy(POLICY)
    pol["paper"]["count_floor"] = DAYS[5]
    g1 = _run(_evidence(), policy=pol, expected=gate.sha256_of(pol))["gates"]["G1_identity"]
    assert g1["status"] == "FAIL"
    assert g1["first_day"] == DAYS[5]
    assert g1["trading_days"] == 15
    assert g1["start_reason"] == "count_floor"


def test_unbridged_change_restarts_and_passes_after_accumulating_20_new_days():
    long_days = gate.trading_days("2026-11-04", "2026-12-08", CLOSED)
    assert len(long_days) >= 23
    ev = _evidence()
    ev["calendar_start"] = long_days[0]
    ev["slice_a_identity"]["first_paper_day"] = long_days[0]
    new_id = {**IDENTITY, "allocator_identity": "a2"}
    ev["paper_days"] = [
        {"date": d, "identity": dict(IDENTITY if i < len(long_days) - 20 else new_id), "health": dict(HEALTH)}
        for i, d in enumerate(long_days)
    ]
    ev["signal"]["oos_days"] = [
        {"date": d, "tails": {"1.5": _wiggle(i, 0.008), "2.0": _wiggle(i, 0.010)}}
        for i, d in enumerate(long_days)
    ]
    ev["net_excess_days"] = [
        {"date": d, "gross_excess": _wiggle(i, 0.003), "one_way_turnover": 0.2}
        for i, d in enumerate(long_days)
    ]
    pol = copy.deepcopy(POLICY)
    pol["paper"]["count_floor"] = long_days[0]
    receipt = _run(ev, policy=pol, expected=gate.sha256_of(pol))
    g1 = receipt["gates"]["G1_identity"]
    assert g1["status"] == "PASS" and g1["trading_days"] == 20
    assert g1["start_reason"] == "unbridged_change"
    assert g1["first_day"] == long_days[-20]


def test_v1_policy_is_rejected_even_with_valid_sha():
    receipt = _run(_evidence(), policy=REPO_POLICY_V1, expected=gate.sha256_of(REPO_POLICY_V1))
    assert receipt["overall"] == "FAIL"
    assert "policy_schema_invalid" in receipt["gates"]["policy"]["error"]


def test_frozen_v2_policy_with_null_threshold_or_null_count_floor_fails():
    pol_null_thresh = copy.deepcopy(POLICY)
    pol_null_thresh["d12_replay"]["thresholds"]["allocator_archive"]["max_weight_linf"] = None
    assert _run(_evidence(), policy=pol_null_thresh, expected=gate.sha256_of(pol_null_thresh))["gates"]["policy"]["status"] == "FAIL"
    pol_null_floor = copy.deepcopy(POLICY)
    pol_null_floor["paper"]["count_floor"] = None
    assert _run(_evidence(), policy=pol_null_floor, expected=gate.sha256_of(pol_null_floor))["gates"]["policy"]["status"] == "FAIL"


def test_release_sha_must_be_a_git_sha_even_when_every_test_names_it():
    ev = _evidence()
    ev["live_tests"]["release_sha"] = "x"
    for row in ev["live_tests"]["results"].values():
        row["release_sha"] = "x"
    assert _run(ev)["gates"]["G6_live_tests"]["status"] == "FAIL"


def test_net_excess_of_exactly_zero_fails():
    ev = _evidence()
    for row in ev["net_excess_days"]:
        row["gross_excess"] = row["one_way_turnover"] * 0.00585
    assert _run(ev)["gates"]["G4_net_excess"]["status"] == "FAIL"


def test_a_sparse_tail_cannot_pass_on_a_wide_interval():
    ev = _evidence()
    for row in ev["signal"]["oos_days"][2:]:
        row["tails"]["2.0"] = None
    tail = _run(ev)["gates"]["G3_signal"]["details"]["tails"]["2.0"]
    assert tail["status"] == "too_few_days_with_names"


def test_unrealized_days_are_derived_from_the_calendar_not_the_evidence_flag():
    ev = _evidence()
    for row in ev["signal"]["oos_days"][-5:]:
        row["realized"] = True
        row["tails"] = {"1.5": -1.0, "2.0": -1.0}  # partial-horizon values must not enter the mean
    assert _run(ev)["gates"]["G3_signal"]["status"] == "PASS"


def test_duplicate_dates_and_malformed_bundles_fail_without_raising():
    ev = _evidence()
    ev["paper_days"].append(copy.deepcopy(ev["paper_days"][0]))
    assert _run(ev)["gates"]["G1_identity"]["status"] == "FAIL"
    for bad in ([], "x", {"schema_version": "r4-gate-evidence-v1"}):
        receipt = _run(bad)
        assert receipt["overall"] == "FAIL" and all(g["status"] == "FAIL" for k, g in receipt["gates"].items()
                                                    if k.startswith("G"))


def test_hac_matches_a_hand_computed_newey_west_value():
    values = [1.0, -1.0, 2.0, 0.0]
    # mean 0.5; resid 0.5,-1.5,1.5,-0.5; g0=1.25, g1=(-0.75-2.25-0.75)/4=-0.9375; LR=1.25+2*0.5*-0.9375=0.3125
    out = gate.hac_mean_ci(values, 1, 0.95)
    assert out["mean"] == pytest.approx(0.5) and out["se"] == pytest.approx((0.3125 / 4) ** 0.5)
    series = [0.01, 0.011, 0.012, 0.011, 0.01, -0.01, -0.011, -0.012, -0.011, -0.01] * 2
    assert gate.hac_mean_ci(series, 4, 0.95)["se"] > gate.hac_mean_ci(series, 0, 0.95)["se"]


class _EvidenceDayClock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz) if tz else NOW


def test_cli_rejects_duplicate_keys_and_non_finite_values_with_a_fail_receipt(tmp_path, monkeypatch):
    monkeypatch.setattr(gate, "datetime", _EvidenceDayClock)
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps(POLICY))
    approved = tmp_path / "approved"
    approved.write_text(POLICY_SHA + "\n")
    monkeypatch.setattr(gate, "DEFAULT_APPROVED_SHA", approved)
    evidence = tmp_path / "evidence.json"
    out = tmp_path / "receipt.json"
    args = ["--evidence", str(evidence), "--policy", str(policy), "--out", str(out),
            "--expected-policy-sha256", POLICY_SHA]
    evidence.write_text(json.dumps(_evidence()))
    assert gate.main(args) == 0  # the complete bundle passes on its evidence day
    assert json.loads(out.read_text())["overall"] == "PASS"
    for text in ('{"a": 1, "a": 2}', '{"a": NaN}'):
        evidence.write_text(text)
        assert gate.main(args) == 1 and json.loads(out.read_text())["overall"] == "FAIL"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["approved", "evidence.json", "policy.json", "receipt.json"]
    # 1e400 parses to infinity; it is rejected like NaN.
    evidence.write_text('{"as_of": 1e400}')
    assert gate.main(args) == 1
    # Without the committed approval file nothing passes, even a complete bundle.
    evidence.write_text(json.dumps(_evidence()))
    monkeypatch.setattr(gate, "DEFAULT_APPROVED_SHA", tmp_path / "missing")
    assert gate.main(args) == 1
    assert "policy_sha256_not_the_approved_one" in json.loads(out.read_text())["gates"]["policy"]["error"]
    # A broken policy file still yields a FAIL receipt.
    monkeypatch.setattr(gate, "DEFAULT_APPROVED_SHA", approved)
    policy.write_text("{")
    assert gate.main(args) == 1
    assert json.loads(out.read_text())["gates"]["policy"]["error"] == "EvidenceError:policy_schema_invalid"


def test_the_cli_has_no_way_to_point_at_another_approval_file(tmp_path):
    with pytest.raises(SystemExit):
        gate.main(["--evidence", str(tmp_path / "e"), "--expected-policy-sha256", POLICY_SHA,
                   "--approved-sha-file", str(tmp_path / "a")])


def test_the_cli_refuses_to_run_without_the_expected_policy_sha(tmp_path):
    with pytest.raises(SystemExit):
        gate.main(["--evidence", str(tmp_path / "e")])


@pytest.mark.parametrize("operator_sha", ["0" * 64, POLICY_SHA.upper(), ""])
def test_an_expected_sha_that_differs_from_the_committed_file_fails(tmp_path, monkeypatch, operator_sha):
    monkeypatch.setattr(gate, "datetime", _EvidenceDayClock)
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps(POLICY))
    approved = tmp_path / "approved"
    approved.write_text(POLICY_SHA + "\n")
    monkeypatch.setattr(gate, "DEFAULT_APPROVED_SHA", approved)
    evidence = tmp_path / "evidence.json"
    evidence.write_text(json.dumps(_evidence()))
    out = tmp_path / "receipt.json"
    assert gate.main(["--evidence", str(evidence), "--policy", str(policy), "--out", str(out),
                      "--expected-policy-sha256", operator_sha]) == 1
    assert json.loads(out.read_text())["gates"]["policy"]["status"] == "FAIL"
    assert gate.main(["--evidence", str(evidence), "--policy", str(policy), "--out", str(out),
                      "--expected-policy-sha256", POLICY_SHA]) == 0


@pytest.mark.parametrize("status", ["approved", "Frozen", "frozen ", "FROZEN", ""])
def test_only_the_exact_frozen_status_passes_the_policy_gate(status):
    policy = {**POLICY, "status": status}
    receipt = gate.evaluate(policy, _evidence(), NOW, gate.sha256_of(policy))
    assert receipt["gates"]["policy"]["status"] == "FAIL"


def test_an_ad_hoc_closure_outside_the_window_is_not_listed():
    ev = _evidence()
    ev["calendar_start"] = "2026-11-02"
    ev["slice_a_identity"]["first_paper_day"] = "2026-11-02"
    ev["paper_days"].insert(0, {"date": "2026-11-02", "identity": dict(IDENTITY), "health": dict(HEALTH)})
    ev["ad_hoc_closures"].append({"date": "2026-11-04", "wei_confirmed": True, "reason": "typhoon"})
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["first_day"] == DAYS[0] and g1["ad_hoc_closures_in_window"] == [HOLIDAY]


def test_the_draft_policy_fails_even_with_its_own_sha():
    receipt = gate.evaluate(DRAFT, _evidence(), NOW, gate.sha256_of(DRAFT))
    assert receipt["overall"] == "FAIL" and receipt["gates"]["policy"]["status"] == "FAIL"


def test_the_tail_cost_condition_is_reported_but_never_fails_g3():
    ev = _evidence()
    ev["trading_config_fees"]["tax"] = 0.02  # round trip 0.02285 > every tail mean
    receipt = _run(ev)
    g3 = receipt["gates"]["G3_signal"]
    assert g3["status"] == "PASS"
    for tail in ("1.5", "2.0"):
        report = g3["details"]["tails"][tail]["net_of_round_trip_cost_report_only"]
        assert report["clears_cost"] is False and report["mean"] < 0 and report["ci_high"] < 0
    assert receipt["gates"]["G4_net_excess"]["status"] == "FAIL"  # the after-cost gate is G4


def test_receipt_time_binds_the_evidence_date():
    assert _run(_evidence(), now=datetime(2026, 12, 7, 13, 0, tzinfo=timezone.utc))["overall"] == "FAIL"
    stale = _run(_evidence(), now=datetime(2026, 12, 10, 13, 0, tzinfo=timezone.utc))
    assert "as_of_not_latest_trading_day" in stale["gates"]["G1_identity"]["error"]
    assert _run(_evidence(), now=datetime(2026, 12, 8, 15, 59, tzinfo=timezone.utc))["overall"] == "PASS"
    assert _run(_evidence(), now=datetime(2026, 12, 8, 23, 0, tzinfo=timezone.utc))["overall"] == "FAIL"


def test_blank_identities_and_boolean_counts_are_not_evidence():
    ev = _evidence()
    blank = {k: "" for k in IDENTITY}
    ev["slice_a_identity"]["identity"] = dict(blank)
    for row in ev["paper_days"]:
        row["identity"] = dict(blank)
    assert _run(ev)["gates"]["G1_identity"]["status"] == "FAIL"
    ev = _mutate(("paper_days", 3, "health", "evening_chain_incomplete"), False)
    assert _run(ev)["gates"]["G2_health"]["status"] == "FAIL"


def test_duplicate_json_keys_are_rejected_before_hashing():
    with pytest.raises(gate.EvidenceError, match="duplicate_json_key"):
        gate._strict_json('{"as_of": "2026-12-08", "as_of": "2026-12-01"}')


def test_the_approved_sha_ships_only_with_a_frozen_policy():
    approved = ROOT / "docs/live/r4_gate_policy_v2.approved_sha256"
    if REPO_POLICY.get("status") == "frozen":
        assert approved.read_text().strip() == gate.sha256_of(REPO_POLICY)
    else:
        assert not approved.exists()


def test_non_finite_values_copied_into_the_receipt_never_raise():
    ev = _evidence()
    ev["as_of"] = float("inf")
    ev["signal"]["oof"]["2.0"]["extra"] = float("inf")
    receipt = _run(ev)
    assert receipt["overall"] == "FAIL" and receipt["as_of"] is None
    ev = _evidence()
    ev["signal"]["oof"]["2.0"]["extra"] = float("nan")
    receipt = _run(ev)
    assert receipt["overall"] == "FAIL" and "extra" not in json.dumps(receipt)


def test_tail_mean_exactly_at_cost_is_reported_as_not_clearing_without_failing_g3():
    ev = _evidence()
    for row in ev["signal"]["oos_days"]:
        row["tails"]["1.5"] = 0.00585
    ev["signal"]["oof"]["1.5"] = {"point": 0.006, "ci_low": 0.005, "ci_high": 0.007}
    g3 = _run(ev)["gates"]["G3_signal"]
    report = g3["details"]["tails"]["1.5"]["net_of_round_trip_cost_report_only"]
    assert report["clears_cost"] is False and report["mean"] == pytest.approx(0)
    assert g3["status"] == "PASS"


def test_a_mid_window_gap_breaks_the_streak_even_with_spare_days():
    days = gate.trading_days("2026-11-02", "2026-12-08", CLOSED)
    ev = _evidence()
    ev["calendar_start"] = days[0]
    ev["slice_a_identity"]["first_paper_day"] = days[0]
    ev["paper_days"] = [{"date": d, "identity": dict(IDENTITY), "health": dict(HEALTH)} for d in days]
    ev["signal"]["oos_days"] = [{"date": d, "tails": {"1.5": _wiggle(i, 0.008), "2.0": _wiggle(i, 0.010)}}
                                for i, d in enumerate(days)]
    ev["net_excess_days"] = [{"date": d, "gross_excess": _wiggle(i, 0.003), "one_way_turnover": 0.2}
                             for i, d in enumerate(days)]
    pol = copy.deepcopy(POLICY)
    pol["paper"]["count_floor"] = days[0]
    assert _run(ev, policy=pol, expected=gate.sha256_of(pol))["overall"] == "PASS"
    del ev["paper_days"][len(days) - 12]
    g1 = _run(ev, policy=pol, expected=gate.sha256_of(pol))["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 11


def test_g7_writes_the_band_and_observation_shas_into_the_receipt():
    details = _run(_evidence())["gates"]["G7_config"]["details"]
    assert details["slippage_band_artifact_sha256"] == "9" * 64
    assert details["account_observation_sha256"] == "d" * 64


@pytest.mark.parametrize("band", [{"artifact_sha256": "x"}, {"artifact_sha256": "9" * 63}, {}, "9" * 64, None,
                                  {"artifact_sha256": int("1" * 64)}, {"artifact_sha256": "9" * 64 + "\n"}])
def test_g7_fails_on_a_malformed_slippage_band(band):
    ev = _evidence()
    ev["slippage_band"] = band
    g7 = _run(ev)["gates"]["G7_config"]
    assert g7["status"] == "FAIL" and g7["details"]["slippage_band_frozen"] is False
    assert g7["details"]["slippage_band_artifact_sha256"] is None


def test_the_receipt_lists_both_closure_kinds_for_wei_to_check():
    g1 = _run(_evidence())["gates"]["G1_identity"]
    assert g1["status"] == "PASS"
    assert g1["official_closures_in_window"] == [OFFICIAL]
    assert g1["ad_hoc_closures_in_window"] == [HOLIDAY]


def test_an_official_closure_with_a_paper_record_missing_is_not_a_gap():
    policy = {**POLICY, "calendar": {**POLICY["calendar"], "official_closures": []}}
    receipt = gate.evaluate(policy, _evidence(), NOW, gate.sha256_of(policy))
    assert receipt["gates"]["G1_identity"]["status"] == "FAIL"


def _long_evidence(end):
    days = gate.trading_days("2026-11-02", end, CLOSED)
    ev = _evidence()
    ev["calendar_start"] = days[0]
    ev["slice_a_identity"]["first_paper_day"] = days[0]
    ev["paper_days"] = [{"date": d, "identity": dict(IDENTITY), "health": dict(HEALTH)} for d in days]
    ev["signal"]["oos_days"] = [{"date": d, "tails": {"1.5": _wiggle(i, 0.008), "2.0": _wiggle(i, 0.010)}}
                                for i, d in enumerate(days)]
    ev["net_excess_days"] = [{"date": d, "gross_excess": _wiggle(i, 0.003), "one_way_turnover": 0.2}
                             for i, d in enumerate(days)]
    return ev


def test_a_weekend_as_of_is_refused_even_when_no_trading_day_followed():
    ev = _long_evidence("2026-12-04")
    pol = copy.deepcopy(POLICY)
    pol["paper"]["count_floor"] = ev["calendar_start"]
    monday = datetime(2026, 12, 7, 1, 0, tzinfo=timezone.utc)
    ev["as_of"] = "2026-12-04"
    assert _run(ev, policy=pol, expected=gate.sha256_of(pol),
                now=datetime(2026, 12, 4, 13, 0, tzinfo=timezone.utc))["overall"] == "PASS"
    ev["as_of"] = "2026-12-05"
    assert "as_of_not_latest_trading_day" in _run(ev, policy=pol, expected=gate.sha256_of(pol),
                                                  now=monday)["gates"]["G1_identity"]["error"]


def test_a_non_finite_value_in_gate_details_still_yields_a_fail_receipt(monkeypatch):
    monkeypatch.setattr(gate, "GATES", [("G2_health", lambda p, e, w: (True, {"x": float("inf")}), True)])
    receipt = _run(_evidence())
    assert receipt["overall"] == "FAIL" and receipt["gates"] == {
        "receipt": {"status": "FAIL", "error": "receipt_not_canonical_json"}}
    assert receipt["receipt_sha256"] == gate.sha256_of({k: v for k, v in receipt.items() if k != "receipt_sha256"})


def _blank_tail(ev, tail, n):
    realized = set(DAYS[-20:-POLICY["signal"]["target_horizon_trading_days"]][:n])
    for row in ev["signal"]["oos_days"]:
        if row["date"] in realized:
            row["tails"][tail] = None


def test_the_z2_tail_passes_with_ten_days_of_names_and_fails_with_nine():
    ev = _evidence()
    _blank_tail(ev, "2.0", 5)
    g3 = _run(ev)["gates"]["G3_signal"]
    assert g3["status"] == "PASS"
    assert g3["details"]["tails"]["2.0"]["required"] == 10
    assert g3["details"]["tails"]["2.0"]["days_without_names"] == 5
    ev = _evidence()
    _blank_tail(ev, "2.0", 6)
    tail = _run(ev)["gates"]["G3_signal"]["details"]["tails"]["2.0"]
    assert tail == {"n": 9, "required": 10, "status": "too_few_days_with_names"}


def test_the_z15_tail_still_needs_every_realized_day():
    ev = _evidence()
    _blank_tail(ev, "1.5", 1)
    g3 = _run(ev)["gates"]["G3_signal"]
    assert g3["status"] == "FAIL"
    assert g3["details"]["tails"]["1.5"] == {"n": 14, "required": 15, "status": "too_few_days_with_names"}


@pytest.mark.parametrize("tail_min, reason", [
    (None, "missing"),
    ({"1.5": 15}, "policy_tail_min_days_keys_mismatch"),
    ({"1.5": 15, "2.0": 10, "2.5": 5}, "policy_tail_min_days_keys_mismatch"),
    ({"1.5": 15, "2.0": 0}, "policy_tail_min_days_invalid:2.0"),
    ({"1.5": 16, "2.0": 10}, "policy_tail_min_days_invalid:1.5"),
    ({"1.5": 15, "2.0": True}, "policy_tail_min_days_invalid:2.0"),
    ({"1.5": 15, "2.0": 10.0}, "policy_tail_min_days_invalid:2.0"),
])
def test_a_tail_floor_must_be_set_for_every_tail_within_the_realized_window(tail_min, reason):
    policy = copy.deepcopy(POLICY)
    if tail_min is None:
        del policy["signal"]["tail_min_days_with_names"]
    else:
        policy["signal"]["tail_min_days_with_names"] = tail_min
    with pytest.raises((gate.EvidenceError, KeyError)) as exc:
        gate.validate_policy(policy)
    if reason != "missing":
        assert str(exc.value) == reason


# ---- CR r2: B1, B2, M1 (X1-X19), m1, m2, m3, m4 -----------------------------


def test_b1_duplicate_and_non_increasing_allocator_signal_dates_fail():
    # Probe P2: repeating 1 compared day 3 times must NOT satisfy min_days_compared=3.
    rep = _allocator_replay(days_n=1)
    rep["days"] = [copy.deepcopy(rep["days"][0]) for _ in range(3)]
    rep["metrics"] = {
        "days_compared": 3, "max_reproduction_error": 0.0, "max_weight_linf": 0.002,
        "name_set_changes": 0, "plan_refusal_mismatches": 0,
    }
    ev = _allocator_change_ev([rep])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:days"

    # Out-of-order across compared + not_applicable rows also fails closed.
    rep2 = _allocator_replay(days_n=3)
    rep2["days"].append({"signal_date": rep2["days"][0]["signal_date"], "status": "not_applicable:l3_mismatch"})
    ev2 = _allocator_change_ev([rep2])
    g1_2 = _run(ev2)["gates"]["G1_identity"]
    assert g1_2["status"] == "FAIL" and g1_2["unbridged_change"]["reason"] == "receipt_invalid:days"


def test_b2_reproduction_error_bound_to_stored_policy_identity_and_nonempty():
    # Probe P1b: stored_policy_identity == from_alloc ("a1") with null reproduction_error -> FAIL.
    rep_null = _allocator_replay(days_n=3)
    rep_null["days"][0]["reproduction_error"] = None
    rep_null["metrics"]["max_reproduction_error"] = 0.0
    g1_null = _run(_allocator_change_ev([rep_null]))["gates"]["G1_identity"]
    assert g1_null["status"] == "FAIL" and g1_null["unbridged_change"]["reason"] == "receipt_invalid:reproduction"

    # Probe P1: all compared days have stored_policy_identity != from_alloc -> 0 repro days -> FAIL.
    rep_zero = _allocator_replay(days_n=3)
    for d in rep_zero["days"]:
        d["stored_policy_identity"] = "other-policy"
        d["reproduction_error"] = None
    assert gate.d12_metrics(rep_zero["days"], 1e-7, from_allocator_id="a1")["max_reproduction_error"] is None
    rep_zero["metrics"]["max_reproduction_error"] = 0.0
    g1_zero = _run(_allocator_change_ev([rep_zero]))["gates"]["G1_identity"]
    assert g1_zero["status"] == "FAIL" and g1_zero["unbridged_change"]["reason"] == "receipt_invalid:reproduction"

    # Probe P1c: stored_policy_identity != from_alloc with numeric reproduction_error -> FAIL.
    rep_unexpected = _allocator_replay(days_n=3)
    rep_unexpected["days"][1]["stored_policy_identity"] = "other-policy"
    rep_unexpected["days"][1]["reproduction_error"] = 0.0
    g1_unexp = _run(_allocator_change_ev([rep_unexpected]))["gates"]["G1_identity"]
    assert g1_unexp["status"] == "FAIL" and g1_unexp["unbridged_change"]["reason"] == "receipt_invalid:reproduction"


@pytest.mark.parametrize("kwargs, expected_reason", [
    ({"days_n": 2}, "over_threshold:min_days_compared"),
    ({"repro": 1.1e-5}, "over_threshold:max_reproduction_error"),
    ({"max_linf": 0.006}, "over_threshold:max_weight_linf"),
    ({"names_added": ["2330"]}, "over_threshold:name_set_changes"),
    ({"refusal_mismatch": True}, "over_threshold:plan_refusal_mismatches"),
])
def test_m1_all_five_wei_q1_allocator_thresholds_enforced(kwargs, expected_reason):
    ev = _allocator_change_ev([_allocator_replay(**kwargs)])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == expected_reason


def test_m1_x3_attest_to_sha_must_equal_release_main_sha():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    other_sha = "7" * 40
    # worker.sha == controller.sha == to_release_sha == other_sha, but receipt.release.main_sha == MAIN_SHA
    rep = _attest_replay(main_sha=other_sha, worker_sha=other_sha)
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep], main_sha=MAIN_SHA)]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:attest_sha"


@pytest.mark.parametrize("changes", [
    ["worker/src/b.ts", "worker/src/a.ts"],
    ["worker/src/a.ts", "worker/src/a.ts"],
])
def test_m1_x11_attest_changes_must_be_sorted_and_unique(changes):
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    rep = _attest_replay()
    rep["native_identity_changes"] = changes
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:attest_changes"


def test_m1_x4_l3_series_dates_must_be_strictly_increasing():
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    rep = _l3_replay()
    rep["series"][0]["days"][1]["date"] = rep["series"][0]["days"][0]["date"]
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:series"


def test_m1_x1_and_x2_step9_release_row_grant_key_and_uniqueness():
    # X1: release row grant_key mismatch
    ev = _allocator_change_ev([_allocator_replay()])
    ev["release_timeline"][-1]["grant_key"] = "g-wrong"
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:release_mismatch"

    # X2: duplicate release_timeline rows for the same effective_from
    ev2 = _allocator_change_ev([_allocator_replay()])
    ev2["release_timeline"].append(copy.deepcopy(ev2["release_timeline"][-1]))
    g1_2 = _run(ev2)["gates"]["G1_identity"]
    assert g1_2["status"] == "FAIL" and g1_2["unbridged_change"]["reason"] == "receipt_invalid:release_mismatch"


def test_m1_x8_and_x9_step3_identity_sha_and_step4_changed_fields():
    ev = _allocator_change_ev([_allocator_replay()])
    entry = ev["d12_replay_receipts"][0]

    # X8: tamper from_identity_sha256 AND re-sign outer receipt_sha256 + aq_question
    e8 = copy.deepcopy(entry)
    e8["receipt"]["from_identity_sha256"] = "0" * 64
    e8["receipt_sha256"] = gate.sha256_of(e8["receipt"])
    e8["wei_confirmation"]["aq_question"] = f"Approve? receipt_sha256={e8['receipt_sha256']}"
    ev8 = copy.deepcopy(ev)
    ev8["d12_replay_receipts"] = [e8]
    g1_8 = _run(ev8)["gates"]["G1_identity"]
    assert g1_8["status"] == "FAIL" and g1_8["unbridged_change"]["reason"] == "receipt_invalid:identity_sha"

    # X9: tamper changed_fields AND re-sign outer receipt_sha256 + aq_question
    e9 = copy.deepcopy(entry)
    e9["receipt"]["changed_fields"] = ["l3_identity"]
    e9["receipt_sha256"] = gate.sha256_of(e9["receipt"])
    e9["wei_confirmation"]["aq_question"] = f"Approve? receipt_sha256={e9['receipt_sha256']}"
    ev9 = copy.deepcopy(ev)
    ev9["d12_replay_receipts"] = [e9]
    g1_9 = _run(ev9)["gates"]["G1_identity"]
    assert g1_9["status"] == "FAIL" and g1_9["unbridged_change"]["reason"] == "receipt_invalid:changed_fields"


def test_m1_x10_aq_ref_must_be_non_empty():
    ev = _allocator_change_ev([_allocator_replay()])
    ev["d12_replay_receipts"][0]["wei_confirmation"]["aq_ref"] = "   "
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:ref"


def test_m1_x5_calendar_start_must_match_slice_a_first_paper_day():
    ev = _evidence()
    ev["calendar_start"] = DAYS[1]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL"
    assert g1["error"] == "EvidenceError:slice_a_first_paper_day_mismatch"


def test_confirmation_answer_must_match_approval_option_verbatim_trimmed():
    # Card #901: replaces _authorization_matches substring test; aq_answer must equal approval_option (trimmed).
    for bad_ans in ("暫緩，不上車", "核准上車", "核准上車 (Recommended", "o", "同意上車", "", "   "):
        ev_bad = _allocator_change_ev([_allocator_replay()], auth="train manifest note")
        ev_bad["d12_replay_receipts"][0]["wei_confirmation"]["aq_answer"] = bad_ans
        g1_bad = _run(ev_bad)["gates"]["G1_identity"]
        assert g1_bad["status"] == "FAIL"
        assert g1_bad["unbridged_change"]["reason"] == "receipt_invalid:confirmation:answer_not_approval"

    for good_ans in (DEFAULT_APPROVAL_OPTION, f"  {DEFAULT_APPROVAL_OPTION}\n"):
        ev_ok = _allocator_change_ev([_allocator_replay()], auth="completely unrelated non-empty manifest note")
        ev_ok["d12_replay_receipts"][0]["wei_confirmation"]["aq_answer"] = good_ans
        g1_ok = _run(ev_ok)["gates"]["G1_identity"]
        assert g1_ok["status"] == "PASS" and g1_ok["trading_days"] == 20


@pytest.mark.parametrize("kind, drop_key", [
    ("allocator_archive", "max_weight_linf"),
    ("native_execution_attest", "max_worker_skipped"),
    ("l3_monthly_nonregression", "hac_level"),
])
def test_m2_frozen_policy_rejects_missing_or_extra_threshold_keys(kind, drop_key):
    pol_missing = copy.deepcopy(POLICY)
    del pol_missing["d12_replay"]["thresholds"][kind][drop_key]
    with pytest.raises(gate.EvidenceError, match=f"policy_threshold_keys_mismatch:{kind}"):
        gate.validate_policy(pol_missing)

    pol_extra = copy.deepcopy(POLICY)
    pol_extra["d12_replay"]["thresholds"][kind]["unexpected_key"] = 1
    with pytest.raises(gate.EvidenceError, match=f"policy_threshold_keys_mismatch:{kind}"):
        gate.validate_policy(pol_extra)


@pytest.mark.parametrize("mutator", ["worker_base", "controller_base", "from_eq_to"])
def test_m3_attest_binds_base_sha_and_rejects_from_eq_to(mutator):
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "execution_owner_version": "v2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v2", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    rep = _attest_replay()
    if mutator == "worker_base":
        rep["suites"]["worker"]["base_sha"] = "8" * 40
    elif mutator == "controller_base":
        rep["suites"]["controller"]["base_sha"] = "8" * 40
    else:
        rep["from_release_sha"] = rep["to_release_sha"]
        rep["suites"]["worker"]["base_sha"] = rep["to_release_sha"]
        rep["suites"]["controller"]["base_sha"] = rep["to_release_sha"]
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:attest_sha"


@pytest.mark.parametrize("offset_days", [0, 1])
def test_m4_l3_series_last_day_must_precede_effective_paper_day(offset_days):
    ev = _evidence()
    change_day = DAYS[10]
    new_id = {**IDENTITY, "grant_key": "g2", "l3_identity": "l3-v2", "allocator_identity": "a2"}
    for row in ev["paper_days"][10:]:
        row["identity"] = dict(new_id)
    ev["release_timeline"].append(_release_row(change_day, "g2", "v1", "Wei 12/10 AQ: go on train", commit=COMMIT_2))
    rep = _l3_replay()
    bad_last = (date.fromisoformat(change_day) + timedelta(days=offset_days)).isoformat()
    rep["series"][0]["days"][-1]["date"] = bad_last
    ev["d12_replay_receipts"] = [_make_receipt_entry(IDENTITY, new_id, change_day, [rep])]
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["unbridged_change"]["reason"] == "receipt_invalid:series"


# ---- Card #894 (Wei 2026-12-22 AQ: max_reproduction_error 1e-9 -> 1e-5) ------


_PREV_V2_APPROVED_SHA = "c9dcf1bb05e883b6fa0458935f77d62308639e4fbce70ff41f1caed9d27b319e"


@pytest.mark.parametrize("repro_err", [5.9e-7, 9.9e-6])
def test_card_894_reproduction_error_within_1e5_passes_g1(repro_err):
    ev = _allocator_change_ev([_allocator_replay(repro=repro_err)])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS" and g1["trading_days"] == 20


@pytest.mark.parametrize("repro_err", [1.1e-5, 0.0526])
def test_card_894_reproduction_error_above_1e5_fails_g1(repro_err):
    ev = _allocator_change_ev([_allocator_replay(repro=repro_err)])
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "over_threshold:max_reproduction_error"


def test_card_894_old_approved_sha_rejected_with_new_policy(tmp_path, monkeypatch):
    # Direct evaluate() with previous approved sha must fail the policy gate.
    receipt = gate.evaluate(REPO_POLICY, _evidence(), NOW, _PREV_V2_APPROVED_SHA)
    assert receipt["overall"] == "FAIL"
    assert receipt["gates"]["policy"]["status"] == "FAIL"
    assert receipt["gates"]["policy"]["error"] == "EvidenceError:policy_sha256_not_the_approved_one"

    # CLI with old approved sha file + old expected sha paired with new policy must also fail.
    monkeypatch.setattr(gate, "datetime", _EvidenceDayClock)
    old_approved = tmp_path / "old_approved_sha256"
    old_approved.write_text(_PREV_V2_APPROVED_SHA + "\n", encoding="utf-8")
    monkeypatch.setattr(gate, "DEFAULT_APPROVED_SHA", old_approved)
    evidence = tmp_path / "evidence.json"
    evidence.write_text(json.dumps(_evidence()))
    out = tmp_path / "receipt.json"
    rc = gate.main([
        "--evidence", str(evidence),
        "--policy", str(ROOT / "docs/live/r4_gate_policy_v2.json"),
        "--out", str(out),
        "--expected-policy-sha256", _PREV_V2_APPROVED_SHA,
    ])
    assert rc == 1
    cli_receipt = json.loads(out.read_text())
    assert cli_receipt["overall"] == "FAIL"
    assert cli_receipt["gates"]["policy"]["status"] == "FAIL"
    assert cli_receipt["gates"]["policy"]["error"] == "EvidenceError:policy_sha256_not_the_approved_one"


def test_card_894_policy_v2_only_max_reproduction_error_changed():
    assert REPO_POLICY["d12_replay"]["thresholds"]["allocator_archive"]["max_reproduction_error"] == 1e-5
    assert REPO_POLICY["paper"]["count_floor"] == "2026-12-21"
    assert REPO_POLICY["calendar"]["official_closures"] == ["2026-12-25", "2027-01-01"]

    reverted = copy.deepcopy(REPO_POLICY)
    reverted["d12_replay"]["thresholds"]["allocator_archive"]["max_reproduction_error"] = 1e-9
    assert gate.sha256_of(reverted) == _PREV_V2_APPROVED_SHA

    approved = (ROOT / "docs/live/r4_gate_policy_v2.approved_sha256").read_text().strip()
    assert approved == gate.sha256_of(REPO_POLICY)
    assert approved != _PREV_V2_APPROVED_SHA


# ---- Card #901: R4 receipt approval_option, aq_options, pre-merge ordering ---


def _resign_entry(entry: dict) -> None:
    sha = gate.sha256_of(entry["receipt"])
    entry["receipt_sha256"] = sha
    entry["wei_confirmation"]["aq_question"] = f"Approve release? receipt_sha256={sha}"


def test_card_901_authorization_matches_helper_removed():
    assert not hasattr(gate, "_authorization_matches")
    assert not hasattr(gate, "_AUTH_PREFIX_RE")


@pytest.mark.parametrize("bad_opt", [KeyError, None, "", "   ", 123, ["核准上車 (Recommended)"]])
def test_card_901_approval_option_missing_or_invalid_fails(bad_opt):
    def mutate(entry):
        if bad_opt is KeyError:
            entry["receipt"].pop("approval_option")
        else:
            entry["receipt"]["approval_option"] = bad_opt
        _resign_entry(entry)

    ev = _allocator_change_ev([_allocator_replay()], entry_mut=mutate)
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:approval_option_missing"


def test_card_901_modifying_approval_option_after_generation_fails_sha_and_question_binding():
    # Tampering approval_option without updating receipt_sha256 -> sha_mismatch.
    def tamper_body_only(entry):
        entry["receipt"]["approval_option"] = "暫緩，不上車"
        entry["wei_confirmation"]["aq_answer"] = "暫緩，不上車"

    ev1 = _allocator_change_ev([_allocator_replay()], entry_mut=tamper_body_only)
    g1_1 = _run(ev1)["gates"]["G1_identity"]
    assert g1_1["status"] == "FAIL" and g1_1["trading_days"] == 10
    assert g1_1["unbridged_change"]["reason"] == "receipt_invalid:sha_mismatch"

    # Re-hashing receipt_sha256 after tampering without re-asking Wei -> question_lacks_sha.
    def tamper_and_rehash(entry):
        entry["receipt"]["approval_option"] = "暫緩，不上車"
        entry["receipt_sha256"] = gate.sha256_of(entry["receipt"])
        entry["wei_confirmation"]["aq_answer"] = "暫緩，不上車"

    ev2 = _allocator_change_ev([_allocator_replay()], entry_mut=tamper_and_rehash)
    g1_2 = _run(ev2)["gates"]["G1_identity"]
    assert g1_2["status"] == "FAIL" and g1_2["trading_days"] == 10
    assert g1_2["unbridged_change"]["reason"] == "receipt_invalid:confirmation:question_lacks_sha"


@pytest.mark.parametrize("bad_options", [
    KeyError,
    None,
    "核准上車 (Recommended)",
    {"a": 1},
    [],
    [DEFAULT_APPROVAL_OPTION],
    [DEFAULT_APPROVAL_OPTION, "選項 2", "選項 3", "選項 4", "選項 5"],
    [DEFAULT_APPROVAL_OPTION, DEFAULT_APPROVAL_OPTION],
    [DEFAULT_APPROVAL_OPTION, f"  {DEFAULT_APPROVAL_OPTION}  "],
    [DEFAULT_APPROVAL_OPTION, "暫緩", "暫緩"],
    [DEFAULT_APPROVAL_OPTION, "   "],
    [DEFAULT_APPROVAL_OPTION, 123],
    [DEFAULT_APPROVAL_OPTION, None],
    ["另一個選項 A", "另一個選項 B"],
])
def test_card_901_invalid_aq_options_rejected(bad_options):
    def mutate(entry):
        if bad_options is KeyError:
            entry["wei_confirmation"].pop("aq_options")
        else:
            entry["wei_confirmation"]["aq_options"] = bad_options

    ev = _allocator_change_ev([_allocator_replay()], entry_mut=mutate)
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:options_invalid"


@pytest.mark.parametrize("options", [
    [DEFAULT_APPROVAL_OPTION, "暫緩"],
    [DEFAULT_APPROVAL_OPTION, "暫緩", "改期明天"],
    [DEFAULT_APPROVAL_OPTION, "暫緩", "改期明天", "先查原因"],
])
def test_card_901_valid_aq_options_sizes_two_to_four_pass(options):
    def mutate(entry):
        entry["wei_confirmation"]["aq_options"] = list(options)

    ev = _allocator_change_ev([_allocator_replay()], entry_mut=mutate)
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "PASS" and g1["trading_days"] == 20


@pytest.mark.parametrize("bad_answer", [
    "暫緩，不上車",
    "核准上車",
    "核准上車 (Recommended",
    f"{DEFAULT_APPROVAL_OPTION}，但先等一下",
    f"先確認：{DEFAULT_APPROVAL_OPTION}",
    "自由輸入：先上車再說",
    "",
    "   ",
    None,
    123,
])
def test_card_901_wrong_or_modified_aq_answer_rejected(bad_answer):
    def mutate(entry):
        entry["wei_confirmation"]["aq_answer"] = bad_answer

    ev = _allocator_change_ev([_allocator_replay()], entry_mut=mutate)
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:answer_not_approval"


@pytest.mark.parametrize("bad_auth", [KeyError, None, "", "   ", 42])
def test_card_901_empty_or_missing_manifest_authorization_still_rejected(bad_auth):
    ev = _allocator_change_ev([_allocator_replay()])
    if bad_auth is KeyError:
        ev["release_timeline"][-1].pop("authorization")
    else:
        ev["release_timeline"][-1]["authorization"] = bad_auth
    g1 = _run(ev)["gates"]["G1_identity"]
    assert g1["status"] == "FAIL" and g1["trading_days"] == 10
    assert g1["unbridged_change"]["reason"] == "receipt_invalid:release_mismatch"


def test_card_901_answered_at_must_be_strictly_before_merged_at():
    change_day = DAYS[10]
    prev_day = (date.fromisoformat(change_day) - timedelta(days=1)).isoformat()

    # Cross-timezone valid: answered 16:30+08:00 (08:30Z) < merged 08:30:01Z -> PASS.
    ev_ok = _allocator_change_ev([_allocator_replay()])
    ev_ok["release_timeline"][-1]["merged_at"] = f"{prev_day}T08:30:01Z"
    assert _run(ev_ok)["gates"]["G1_identity"]["status"] == "PASS"

    # Equal timestamp (same tz and cross-tz) -> FAIL not_before_merge.
    for eq_merged in (f"{prev_day}T16:30:00+08:00", f"{prev_day}T08:30:00Z"):
        ev_eq = _allocator_change_ev([_allocator_replay()])
        ev_eq["release_timeline"][-1]["merged_at"] = eq_merged
        g1 = _run(ev_eq)["gates"]["G1_identity"]
        assert g1["status"] == "FAIL" and g1["trading_days"] == 10
        assert g1["unbridged_change"]["reason"] == "receipt_invalid:confirmation:not_before_merge"

    # Answered after merge -> FAIL not_before_merge.
    ev_late = _allocator_change_ev([_allocator_replay()])
    ev_late["release_timeline"][-1]["merged_at"] = f"{prev_day}T16:29:59+08:00"
    g1_late = _run(ev_late)["gates"]["G1_identity"]
    assert g1_late["status"] == "FAIL" and g1_late["trading_days"] == 10
    assert g1_late["unbridged_change"]["reason"] == "receipt_invalid:confirmation:not_before_merge"

    # Missing, blank, unparseable, or naive merged_at -> FAIL not_before_merge.
    for bad_merged in (KeyError, None, "", "   ", "not-a-timestamp", f"{prev_day}T17:00:00", 12345):
        ev_bad = _allocator_change_ev([_allocator_replay()])
        if bad_merged is KeyError:
            ev_bad["release_timeline"][-1].pop("merged_at")
        else:
            ev_bad["release_timeline"][-1]["merged_at"] = bad_merged
        g1_bad = _run(ev_bad)["gates"]["G1_identity"]
        assert g1_bad["status"] == "FAIL" and g1_bad["trading_days"] == 10
        assert g1_bad["unbridged_change"]["reason"] == "receipt_invalid:confirmation:not_before_merge"
