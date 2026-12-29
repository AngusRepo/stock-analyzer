"""Comprehensive v2 unit, integration, and boundary tests for Card #907 (SPEC Part A).

Covers every requirement of output/nonregression-rule-v2-619-20261222/SPEC.md Part A:
- A1: Shared evaluation function across producer diagnostics & r33_switch verifier; BH q=0.10
  for recipe family; composition unaffected by BH; recipe net_excess < 20d -> undetermined;
  recipe residual_ic / composition < 20d -> insufficient_days reject; zero-recipe exemption.
- A2: Single-owner policy file ml-controller/services/r33_auto_promotion_policy.json;
  fail-closed when recipe_bh_q or recipe_net_excess_insufficient is missing.
- A3: Real 60-day market beta (beta_mkt_60d) from cohort sealed adj_close.parquet; exact
  recovery of synthetic betas 0.5/1.0/1.5 (< 1e-9); populated on day 1 of OOF; <40 obs -> null;
  ex-dividend/split divergence vs unadjusted close; sha256 fail-closed; BETA_60 retired.
- A4: Provenance write-once upload before series; idempotent retry on identical provenance
  (ignoring generated_at) vs fail-closed on differing provenance; prepare + validate_packet
  verify outputs.series_sha256, prev_cohort_id, serving_models; sanitization (no bucket/project/account).
- A5: CLI exit codes 0 / 3 / 4; files written regardless; no upload when exit != 0;
  summary prints blocking/undetermined/insufficient_days; diagnostics.hac_parity <= 1e-12.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
import sys
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path
from statistics import NormalDist
from typing import Any

import numpy as np
import polars as pl
import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ML_CONTROLLER = _REPO_ROOT / "ml-controller"
if str(_ML_CONTROLLER) not in sys.path:
    sys.path.insert(0, str(_ML_CONTROLLER))

from scripts import build_l3_nonregression_series as cli_mod
from services import r33_degradation_check as dc
from services import r33_paired_stats as ps
from services import r33_switch
from test_r33_degradation_check import (
    _FakeBucket,
    _make_cohort_store_fixture,
    _put_adj_close_fixture,
    _trading_days,
)
from test_r33_switch import (
    LIVE_SERVING_MODELS,
    NOW,
    TEST_NR_THRESHOLDS,
    _inputs as _switch_inputs,
    _nonregression as _switch_nonregression,
    _nonregression_provenance,
)


def _series_with_exact_p(target_p: float, n: int = 25, *, seed_offset: int = 0) -> list[float]:
    """Build a deterministic n-day series whose hac_t_one_sided_p(alternative='less') == target_p."""
    base = np.asarray(
        [0.002 * math.sin(0.7 * (i + 1) + seed_offset) + 0.001 * math.cos(1.3 * i) for i in range(n)],
        dtype=float,
    )
    base = base - base.mean()
    _, se, _ = ps.hac_mean_se(base)
    assert se > 0.0
    target_z = NormalDist().inv_cdf(target_p)
    shifted = base + target_z * se
    got_p = ps.hac_t_one_sided_p(shifted, alternative="less")["p_value"]
    assert abs(got_p - target_p) < 1e-12
    return [float(x) for x in shifted]


def _make_series_doc(
    series_spec: list[tuple[str, str | None, str, list[float]]],
    *,
    cohort_id: str = "c-dec",
    bundle_sha: str = "a" * 64,
) -> tuple[dict[str, Any], bytes, str]:
    series_items: list[dict[str, Any]] = []
    for check, member, metric, vals in series_spec:
        days = _trading_days(date(2026, 10, 1), len(vals))
        series_items.append(
            {
                "check": check,
                "member": member,
                "metric": metric,
                "days": [{"date": d, "diff": float(v)} for d, v in zip(days, vals)],
            }
        )
    doc = {
        "kind": dc.KIND,
        "cohort_id": cohort_id,
        "lifecycle_receipt_sha256": bundle_sha,
        "series": series_items,
    }
    raw = (json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    return doc, raw, hashlib.sha256(raw).hexdigest()


# --- A2: Policy file & fail-closed validation ---

def test_a2_repo_policy_file_schema_and_exact_v2_values():
    policy_path = dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH
    assert policy_path.is_file(), f"missing policy file: {policy_path}"
    doc = json.loads(policy_path.read_text(encoding="utf-8"))
    assert set(doc.keys()) == {
        "schema_version",
        "approved_by",
        "approved_at",
        "source_reference",
        "thresholds",
    }
    assert doc["schema_version"] == "r33-auto-promotion-policy-v1"
    assert doc["approved_by"] == "Wei"
    assert set(doc["thresholds"].keys()) == {"l3_monthly_nonregression"}
    loaded, sha = dc.load_l3_policy_thresholds(policy_path)
    assert len(sha) == 64
    assert loaded == {
        "hac_level": 0.9,
        "min_upper_bound": 0.0,
        "min_paired_days": 20,
        "recipe_bh_q": 0.10,
        "recipe_net_excess_insufficient": "undetermined",
    }


def test_a2_missing_v2_policy_fields_fail_closed():
    base = {
        "hac_level": 0.9,
        "min_upper_bound": 0.0,
        "min_paired_days": 20,
        "recipe_bh_q": 0.10,
        "recipe_net_excess_insufficient": "undetermined",
    }
    for drop_key in ("recipe_bh_q", "recipe_net_excess_insufficient"):
        incomplete = {k: v for k, v in base.items() if k != drop_key}
        with pytest.raises(ValueError, match="policy_missing_l3_monthly_nonregression_thresholds"):
            dc.extract_nonregression_thresholds({"thresholds": {"l3_monthly_nonregression": incomplete}})


# --- A1 / A6 #1 & #2: Shared evaluator + December 11-series BH case ---

def test_a6_1_and_2_december_11_pvalues_bh_and_shared_producer_verifier_parity(monkeypatch):
    """SPEC A6 #1 & #2: December 11 p-values pass BH q=0.10 with 3 raw_upper_below_zero;
    flipping 1 series to p=0.001 blocks ONLY that series; producer & verifier call the exact same function.
    """
    dec_pvals = [
        ("LightGBM", "net_excess", 0.7734),
        ("LightGBM", "residual_ic", 0.7015),
        ("ExtraTrees", "net_excess", 0.5487),
        ("ExtraTrees", "residual_ic", 0.3798),
        ("XGBoost", "net_excess", 0.8029),
        ("XGBoost", "residual_ic", 0.2484),
        ("ExtraTrees_MKT9", "net_excess", 0.0354),
        ("ExtraTrees_MKT9", "residual_ic", 0.0792),
        ("ExtraTrees_MKT16", "net_excess", 0.3499),
        ("ExtraTrees_MKT16", "residual_ic", 0.0838),
        ("TabM_MKT9", "residual_ic", 0.9924),
    ]
    roster = ("LightGBM", "ExtraTrees", "XGBoost", "ExtraTrees_MKT9", "ExtraTrees_MKT16", "TabM_MKT9")

    spec: list[tuple[str, str | None, str, list[float]]] = [
        ("composition", None, "net_excess", _series_with_exact_p(0.95, n=25, seed_offset=1)),
        ("composition", None, "residual_ic", _series_with_exact_p(0.92, n=25, seed_offset=2)),
        # TabM_MKT9 net_excess has only 13 days -> undetermined, excluded from BH (m stays 11).
        ("recipe", "TabM_MKT9", "net_excess", [-0.05] * 13),
    ]
    for idx, (member, metric, pval) in enumerate(dec_pvals):
        spec.append(("recipe", member, metric, _series_with_exact_p(pval, n=25, seed_offset=10 + idx)))

    doc, raw, sha = _make_series_doc(spec)
    policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)

    # Spy on evaluate_nonregression_series to prove BOTH producer and verifier invoke the exact same function.
    calls: list[str] = []
    orig_eval = dc.evaluate_nonregression_series

    def _spy_eval(*args, **kwargs):
        calls.append("called")
        return orig_eval(*args, **kwargs)

    monkeypatch.setattr(dc, "evaluate_nonregression_series", _spy_eval)

    diag = dc.diagnostics(doc, **policy)
    verified = r33_switch.check_nonregression_receipt(
        raw,
        expected_sha256=sha,
        cohort_id="c-dec",
        bundle_sha256="a" * 64,
        roster=roster,
        hac_level=policy["hac_level"],
        min_upper=policy["min_upper_bound"],
        min_paired_days=policy["min_paired_days"],
        recipe_bh_q=policy["recipe_bh_q"],
        recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
    )
    assert len(calls) == 2

    # Producer and verifier outputs match 1:1.
    assert diag["would_block_cutover"] is False
    assert verified["would_block_cutover"] is False
    assert diag["blocking"] == verified["blocking"] == []
    assert diag["undetermined"] == verified["undetermined"] == ["recipe:TabM_MKT9:net_excess"]
    assert diag["raw_upper_below_zero"] == verified["raw_upper_below_zero"] == [
        "recipe:ExtraTrees_MKT9:net_excess",
        "recipe:ExtraTrees_MKT9:residual_ic",
        "recipe:ExtraTrees_MKT16:residual_ic",
    ]
    assert len(diag["raw_upper_below_zero"]) == 3
    assert diag["bh"]["m"] == 11
    assert verified["bh"]["m"] == 11
    assert diag["hac_parity"]["status"] == "computed"
    assert diag["hac_parity"]["within_tolerance"] is True
    assert diag["hac_parity"]["max_abs_diff"] <= 1e-12

    # Verify required per-series v2 fields.
    for entry in verified["metrics"]:
        assert {"p_value", "p_adj", "bh_rejected", "status"} <= set(entry.keys())
        if entry["check"] == "recipe" and entry["member"] == "TabM_MKT9" and entry["metric"] == "net_excess":
            assert entry["status"] == "undetermined"
            assert entry["p_value"] is None and entry["p_adj"] is None and entry["bh_rejected"] is False
        else:
            assert entry["status"] == "tested"
            assert entry["bh_rejected"] is False

    # Now flip ONE of the 11 series to p=0.001 -> blocks ONLY that single series.
    spec_bad = list(spec)
    # Replace ExtraTrees_MKT9:net_excess (index 3 + 6 = 9) with p=0.001.
    target_idx = next(
        i for i, row in enumerate(spec_bad)
        if row[0] == "recipe" and row[1] == "ExtraTrees_MKT9" and row[2] == "net_excess"
    )
    spec_bad[target_idx] = ("recipe", "ExtraTrees_MKT9", "net_excess", _series_with_exact_p(0.001, n=25, seed_offset=99))
    doc_bad, raw_bad, sha_bad = _make_series_doc(spec_bad)

    diag_bad = dc.diagnostics(doc_bad, **policy)
    ver_bad = r33_switch.check_nonregression_receipt(
        raw_bad,
        expected_sha256=sha_bad,
        cohort_id="c-dec",
        bundle_sha256="a" * 64,
        roster=roster,
        hac_level=policy["hac_level"],
        min_upper=policy["min_upper_bound"],
        min_paired_days=policy["min_paired_days"],
        recipe_bh_q=policy["recipe_bh_q"],
        recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
    )
    assert diag_bad["would_block_cutover"] is True
    assert ver_bad["would_block_cutover"] is True
    assert diag_bad["blocking"] == ver_bad["blocking"] == ["recipe:ExtraTrees_MKT9:net_excess"]
    assert diag_bad["undetermined"] == ver_bad["undetermined"] == ["recipe:TabM_MKT9:net_excess"]
    # The other two raw-negative series remain unrejected and listed in raw_upper_below_zero.
    assert diag_bad["raw_upper_below_zero"] == ver_bad["raw_upper_below_zero"] == [
        "recipe:ExtraTrees_MKT9:residual_ic",
        "recipe:ExtraTrees_MKT16:residual_ic",
    ]


# --- A6 #3: Paired days boundary (0, 1, 13, 19 vs 20 days) ---

@pytest.mark.parametrize("n_ne", [0, 1, 13, 19])
def test_a6_3_recipe_net_excess_below_20_days_is_undetermined_and_excluded_from_bh(n_ne: int):
    policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)
    spec = [
        ("composition", None, "net_excess", _series_with_exact_p(0.80, n=22, seed_offset=1)),
        ("composition", None, "residual_ic", _series_with_exact_p(0.80, n=22, seed_offset=2)),
        ("recipe", "TabM_MKT9", "net_excess", [-0.10] * n_ne),
        ("recipe", "TabM_MKT9", "residual_ic", _series_with_exact_p(0.80, n=22, seed_offset=3)),
    ]
    doc, raw, sha = _make_series_doc(spec)
    diag = dc.diagnostics(doc, **policy)
    ver = r33_switch.check_nonregression_receipt(
        raw,
        expected_sha256=sha,
        cohort_id="c-dec",
        bundle_sha256="a" * 64,
        roster=("TabM_MKT9",),
        hac_level=policy["hac_level"],
        min_upper=policy["min_upper_bound"],
        min_paired_days=policy["min_paired_days"],
        recipe_bh_q=policy["recipe_bh_q"],
        recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
    )
    assert diag["would_block_cutover"] is False
    assert ver["would_block_cutover"] is False
    assert diag["undetermined"] == ver["undetermined"] == ["recipe:TabM_MKT9:net_excess"]
    assert diag["insufficient_days"] == []
    # BH family m=1 (only residual_ic; net_excess is excluded).
    assert diag["bh"]["m"] == ver["bh"]["m"] == 1


def test_a6_3_recipe_net_excess_at_20_days_is_tested_and_enters_bh():
    policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)
    spec = [
        ("composition", None, "net_excess", _series_with_exact_p(0.80, n=20, seed_offset=1)),
        ("composition", None, "residual_ic", _series_with_exact_p(0.80, n=20, seed_offset=2)),
        ("recipe", "TabM_MKT9", "net_excess", _series_with_exact_p(0.001, n=20, seed_offset=3)),
        ("recipe", "TabM_MKT9", "residual_ic", _series_with_exact_p(0.80, n=20, seed_offset=4)),
    ]
    doc, raw, sha = _make_series_doc(spec)
    diag = dc.diagnostics(doc, **policy)
    ver = r33_switch.check_nonregression_receipt(
        raw,
        expected_sha256=sha,
        cohort_id="c-dec",
        bundle_sha256="a" * 64,
        roster=("TabM_MKT9",),
        hac_level=policy["hac_level"],
        min_upper=policy["min_upper_bound"],
        min_paired_days=policy["min_paired_days"],
        recipe_bh_q=policy["recipe_bh_q"],
        recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
    )
    assert diag["undetermined"] == ver["undetermined"] == []
    assert diag["bh"]["m"] == ver["bh"]["m"] == 2
    assert diag["would_block_cutover"] is True
    assert ver["would_block_cutover"] is True
    assert diag["blocking"] == ver["blocking"] == ["recipe:TabM_MKT9:net_excess"]


def test_a6_3_recipe_residual_ic_19_days_and_composition_19_days_rejected():
    policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)

    # Case A: recipe residual_ic has 19 days -> rejected (existing error code).
    spec_rec_ric = [
        ("composition", None, "net_excess", [0.002] * 22),
        ("composition", None, "residual_ic", [0.002] * 22),
        ("recipe", "TabM_MKT9", "net_excess", [0.002] * 13),  # undetermined
        ("recipe", "TabM_MKT9", "residual_ic", [0.002] * 19),  # insufficient!
    ]
    doc_a, raw_a, sha_a = _make_series_doc(spec_rec_ric)
    diag_a = dc.diagnostics(doc_a, **policy)
    assert [x["label"] for x in diag_a["insufficient_days"]] == ["recipe:TabM_MKT9:residual_ic"]
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_insufficient_days:recipe:TabM_MKT9:residual_ic:n=19<20"):
        r33_switch.check_nonregression_receipt(
            raw_a, expected_sha256=sha_a, cohort_id="c-dec", bundle_sha256="a" * 64, roster=("TabM_MKT9",),
            hac_level=policy["hac_level"], min_upper=policy["min_upper_bound"],
            min_paired_days=policy["min_paired_days"], recipe_bh_q=policy["recipe_bh_q"],
            recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
        )

    # Case B: composition net_excess has 19 days -> rejected (existing error code).
    spec_comp = [
        ("composition", None, "net_excess", [0.002] * 19),
        ("composition", None, "residual_ic", [0.002] * 22),
        ("recipe", "TabM_MKT9", "net_excess", [0.002] * 22),
        ("recipe", "TabM_MKT9", "residual_ic", [0.002] * 22),
    ]
    doc_b, raw_b, sha_b = _make_series_doc(spec_comp)
    diag_b = dc.diagnostics(doc_b, **policy)
    assert [x["label"] for x in diag_b["insufficient_days"]] == ["composition:-:net_excess"]
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_insufficient_days:composition:-:net_excess:n=19<20"):
        r33_switch.check_nonregression_receipt(
            raw_b, expected_sha256=sha_b, cohort_id="c-dec", bundle_sha256="a" * 64, roster=("TabM_MKT9",),
            hac_level=policy["hac_level"], min_upper=policy["min_upper_bound"],
            min_paired_days=policy["min_paired_days"], recipe_bh_q=policy["recipe_bh_q"],
            recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
        )


# --- A6 #4: Composition is NEVER diluted by BH ---

def test_a6_4_composition_p_008_upper_below_zero_still_blocks_despite_many_healthy_recipes():
    policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)
    comp_ne = _series_with_exact_p(0.08, n=25, seed_offset=5)
    assert dc.hac_upper_bound(comp_ne, level=0.90) < 0.0

    members = ("LightGBM", "ExtraTrees", "XGBoost", "TabM", "ALSTM")
    spec: list[tuple[str, str | None, str, list[float]]] = [
        ("composition", None, "net_excess", comp_ne),
        ("composition", None, "residual_ic", _series_with_exact_p(0.85, n=25, seed_offset=6)),
    ]
    for i, m in enumerate(members):
        spec.append(("recipe", m, "net_excess", _series_with_exact_p(0.75, n=25, seed_offset=20 + 2 * i)))
        spec.append(("recipe", m, "residual_ic", _series_with_exact_p(0.75, n=25, seed_offset=21 + 2 * i)))

    doc, raw, sha = _make_series_doc(spec)
    diag = dc.diagnostics(doc, **policy)
    ver = r33_switch.check_nonregression_receipt(
        raw, expected_sha256=sha, cohort_id="c-dec", bundle_sha256="a" * 64, roster=members,
        hac_level=policy["hac_level"], min_upper=policy["min_upper_bound"],
        min_paired_days=policy["min_paired_days"], recipe_bh_q=policy["recipe_bh_q"],
        recipe_net_excess_insufficient=policy["recipe_net_excess_insufficient"],
    )
    # Composition is evaluated by HAC90 upper < 0 directly (NOT BH, where p=0.08 with m=11 would not reject).
    assert diag["would_block_cutover"] is True
    assert ver["would_block_cutover"] is True
    assert diag["blocking"] == ver["blocking"] == ["composition:-:net_excess"]
    assert diag["bh"]["m"] == 10  # only the 10 recipe series enter BH


# --- A3 / A6 #5: Real 60-day market beta (beta_mkt_60d) ---

def test_a6_5_market_beta_recovers_exact_betas_first_oof_day_and_ex_dividend_differs():
    # Confirm BETA_60 is completely retired from NEUTRALIZER_COLUMNS and price_derived_neutralizers.
    assert dc.NEUTRALIZER_COLUMNS == ("return_5d", "l1_return20d", "beta_mkt_60d")
    assert "BETA_60" not in dc.NEUTRALIZER_COLUMNS

    rng = np.random.default_rng(20261222)
    # 61 prior days + 20 OOF days = 81 trading days -> 60 returns available on the very first OOF day!
    n_prior = 61
    n_oof = 20
    total_days = n_prior + n_oof
    cal = _trading_days(date(2026, 6, 1), total_days)
    first_oof_day = cal[n_prior - 1]  # index 60 -> 60 daily returns (indices 1..60)!

    # True betas 0.5, 1.0, 1.5 -> equal-weighted mean = 1.0, so mkt_ret1d == mkt_factor identically!
    mkt_factor = rng.normal(0.0005, 0.015, size=total_days - 1)
    true_betas = {"S_HALF": 0.5, "S_ONE": 1.0, "S_ONE_HALF": 1.5}

    adj_rows: list[dict[str, Any]] = []
    raw_rows: list[dict[str, Any]] = []
    for sym, beta in true_betas.items():
        px_adj = 100.0
        px_raw = 100.0
        for d_idx, day in enumerate(cal):
            if d_idx > 0:
                ret = float(beta * mkt_factor[d_idx - 1])
                px_adj = px_adj * (1.0 + ret)
                # Inject a 50% ex-dividend / split price drop on day 45 for S_ONE_HALF in raw (unadjusted) close.
                if sym == "S_ONE_HALF" and d_idx == 45:
                    px_raw = px_raw * (1.0 + ret) * 0.5
                else:
                    px_raw = px_raw * (1.0 + ret)
            adj_rows.append({"date": day, "symbol": sym, "adj_close": px_adj})
            raw_rows.append({"date": day, "symbol": sym, "close": px_raw})

    adj_df = pl.DataFrame(adj_rows)
    raw_df = pl.DataFrame(raw_rows)

    beta_adj = dc.compute_market_beta_60d(adj_df, dates={first_oof_day, cal[-1]})
    # Populated on the very first OOF day with error < 1e-9!
    for day in (first_oof_day, cal[-1]):
        day_map = {
            row["symbol"]: row["beta_mkt_60d"]
            for row in beta_adj.filter(pl.col("prediction_date") == day).iter_rows(named=True)
        }
        assert set(day_map.keys()) == set(true_betas.keys())
        for sym, expected in true_betas.items():
            assert day_map[sym] is not None
            assert abs(day_map[sym] - expected) < 1e-9, f"{sym} on {day}: {day_map[sym]} != {expected}"

    # Unadjusted close with ex-dividend drop yields a materially different beta than adj_close.
    beta_raw = dc.compute_market_beta_60d(raw_df, dates={first_oof_day})
    raw_map = {
        row["symbol"]: row["beta_mkt_60d"]
        for row in beta_raw.filter(pl.col("prediction_date") == first_oof_day).iter_rows(named=True)
    }
    assert abs(raw_map["S_ONE_HALF"] - true_betas["S_ONE_HALF"]) > 0.1

    # Min observations = 40: day index 39 (39 returns) is null; day index 40 (40 returns) is exact!
    beta_boundary = dc.compute_market_beta_60d(adj_df, dates={cal[39], cal[40]})
    b39 = beta_boundary.filter((pl.col("prediction_date") == cal[39]) & (pl.col("symbol") == "S_HALF"))["beta_mkt_60d"].to_list()
    b40 = beta_boundary.filter((pl.col("prediction_date") == cal[40]) & (pl.col("symbol") == "S_HALF"))["beta_mkt_60d"].to_list()
    assert b39 == [None]
    assert len(b40) == 1 and abs(b40[0] - 0.5) < 1e-9

    # price_derived_neutralizers uses beta_mkt_60d (no BETA_60).
    pdn = dc.price_derived_neutralizers(adj_df)
    assert set(pdn.columns) == {"prediction_date", "symbol", "return_5d", "l1_return20d", "beta_mkt_60d"}
    assert "BETA_60" not in pdn.columns


def test_a3_load_cohort_adj_close_verifies_sha_and_rejects_tamper():
    cal = _trading_days(date(2026, 9, 1), 15)
    prices = pl.DataFrame(
        [{"date": d, "symbol": s, "close": 100.0 + i} for i, d in enumerate(cal) for s in ("2330", "2317")]
    )
    store: dict[str, bytes] = {}
    pq_sha = _put_adj_close_fixture(store, "seq/run-1", prices, capture_id="cap-x", prepend_days=65)
    bucket = _FakeBucket(store)

    loaded, receipt = dc.load_cohort_adj_close(bucket, "seq/run-1", end_date=cal[-1])
    assert receipt["adj_close_sha256"] == pq_sha
    assert receipt["capture_id"] == "cap-x"
    assert not receipt["adj_close_path"].startswith("gs://")
    assert "fake-bucket" not in json.dumps(receipt)
    assert receipt["trading_days"] == 65 + 15  # includes 65 prior sessions before OOF start!
    assert loaded.height == (65 + 15) * 2

    # Tamper adj_close.parquet bytes -> fail-closed sha256 mismatch.
    store[receipt["adj_close_path"]] = b"tampered-parquet"
    with pytest.raises(ValueError, match="r33_adj_close_checksum_mismatch"):
        dc.load_cohort_adj_close(bucket, "seq/run-1", end_date=cal[-1])


# --- A4 / A6 #6: Provenance verification, upload order, idempotent retry & sanitization ---

def test_a6_6_prepare_and_validate_packet_reject_provenance_mismatches():
    # 1. Wrong prev_cohort_id -> rejected
    inp_prev = _switch_inputs()
    inp_prev["nonregression_provenance"] = _nonregression_provenance(
        series_sha256=inp_prev["nonregression_sha256"], prev_cohort_id="wrong-prev"
    )
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_provenance_prev_cohort_mismatch"):
        r33_switch.prepare(**inp_prev)

    # 2. Wrong serving_models -> rejected
    inp_srv = _switch_inputs()
    inp_srv["nonregression_provenance"] = _nonregression_provenance(
        series_sha256=inp_srv["nonregression_sha256"], serving_models=("LightGBM", "ExtraTrees")
    )
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_provenance_serving_models_mismatch"):
        r33_switch.prepare(**inp_srv)

    # 3. Wrong outputs.series_sha256 -> rejected
    inp_sha = _switch_inputs()
    inp_sha["nonregression_provenance"] = _nonregression_provenance(series_sha256="0" * 64)
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_provenance_series_sha_mismatch"):
        r33_switch.prepare(**inp_sha)

    # 4. Missing provenance -> rejected
    inp_miss = _switch_inputs()
    inp_miss["nonregression_provenance"] = None
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_provenance_required"):
        r33_switch.prepare(**inp_miss)

    # 5. Valid packet stores provenance verbatim, and validate_packet re-verifies it fail-closed.
    packet = r33_switch.prepare(**_switch_inputs())
    assert isinstance(packet["nonregression"]["provenance"]["provenance_text"], str)
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)

    # Tamper stored provenance_text (wrong prev_cohort_id) and reseal -> validate_packet MUST reject!
    tampered = deepcopy(packet)
    pdoc = json.loads(tampered["nonregression"]["provenance"]["provenance_text"])
    pdoc["prev_cohort_id"] = "wrong-prev"
    tampered["nonregression"]["provenance"]["provenance_text"] = json.dumps(pdoc, sort_keys=True)
    r33_switch.seal(tampered)
    with pytest.raises(RuntimeError, match="r33_switch:nonregression_provenance_prev_cohort_mismatch"):
        r33_switch.validate_packet(tampered, now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


def test_a4_upload_order_idempotent_provenance_retry_and_conflict(tmp_path: Path, monkeypatch):
    bucket, pool, loader = _make_cohort_store_fixture(identical_oof=True)
    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")
    monkeypatch.setattr(cli_mod, "_load_cohort_oof", loader)

    # Track upload order and simulate a transient failure on the first series upload.
    upload_order: list[str] = []
    fail_series_once = {"remaining": 1}

    class _TracingBlob:
        def __init__(self, inner):
            self._inner = inner
            self.name = inner.name

        def exists(self):
            return self._inner.exists()

        def download_as_bytes(self):
            return self._inner.download_as_bytes()

        def download_as_text(self, encoding="utf-8"):
            return self._inner.download_as_text(encoding)

        def upload_from_string(self, data, content_type="", if_generation_match=None):
            upload_order.append(self.name)
            if self.name.endswith("nonregression_series.json") and fail_series_once["remaining"] > 0:
                fail_series_once["remaining"] -= 1
                raise ConnectionError("simulated transient network failure on series upload")
            return self._inner.upload_from_string(data, content_type=content_type, if_generation_match=if_generation_match)

    class _TracingBucket:
        def __init__(self, inner):
            self._inner = inner
            self.name = inner.name

        def blob(self, path):
            return _TracingBlob(self._inner.blob(path))

    tracing_bucket = _TracingBucket(bucket)
    out1 = tmp_path / "run1"
    with pytest.raises(ConnectionError, match="simulated transient network failure"):
        cli_mod.run_build(
            bucket=tracing_bucket,
            new_cohort="c-new",
            prev_cohort="c-prev",
            serving_model_order_source="prev-bundle",
            out_dir=out1,
            policy_path=dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH,
            pool_json_path=pool_json,
            upload=True,
        )

    # Provenance was uploaded BEFORE series!
    prov_obj = "r33/auto_promotion/c-new/nonregression_provenance.json"
    series_obj = "r33/auto_promotion/c-new/nonregression_series.json"
    assert upload_order == [prov_obj, series_obj]
    assert prov_obj in bucket._store
    assert series_obj not in bucket._store

    # Verify provenance sanitization: no bucket, no gs://, no project/account.
    prov_doc = json.loads(bucket._store[prov_obj].decode("utf-8"))
    dc.assert_provenance_sanitized(prov_doc, bucket_name=bucket.name)
    assert "gs://" not in json.dumps(prov_doc)
    assert bucket.name not in json.dumps(prov_doc)

    # Change generated_at on stored provenance (simulating retry seconds later) -> identical content succeeds!
    prov_doc["generated_at"] = "2026-12-22T00:00:01+00:00"
    bucket._store[prov_obj] = json.dumps(prov_doc, sort_keys=True).encode("utf-8")

    out2 = tmp_path / "run2"
    res2 = cli_mod.run_build(
        bucket=tracing_bucket,
        new_cohort="c-new",
        prev_cohort="c-prev",
        serving_model_order_source="prev-bundle",
        out_dir=out2,
        policy_path=dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH,
        pool_json_path=pool_json,
        upload=True,
    )
    assert res2["exit_code"] == 0
    assert res2["provenance_upload_status"] == "already_present_identical"
    assert res2["uploaded_provenance_path"] == prov_obj
    assert res2["uploaded_path"] == series_obj
    assert series_obj in bucket._store

    # Differing existing provenance -> fail-closed conflict (and does not touch series)!
    del bucket._store[series_obj]
    prov_doc["prev_cohort_id"] = "different-cohort"
    bucket._store[prov_obj] = json.dumps(prov_doc, sort_keys=True).encode("utf-8")
    with pytest.raises(ValueError, match="nonregression_provenance_conflict"):
        cli_mod.run_build(
            bucket=tracing_bucket,
            new_cohort="c-new",
            prev_cohort="c-prev",
            serving_model_order_source="prev-bundle",
            out_dir=tmp_path / "run3",
            policy_path=dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH,
            pool_json_path=pool_json,
            upload=True,
        )
    assert series_obj not in bucket._store


def test_a4_provenance_sanitization_rejects_bucket_project_account_and_gs_uri():
    base = {"schema_version": dc.PROVENANCE_SCHEMA, "new_cohort_id": "c-new", "prev_cohort_id": "c-prev"}
    dc.assert_provenance_sanitized(base, bucket_name="my-models-bucket", project_id="my-gcp-proj")
    for bad in (
        {**base, "inputs": {"p": "gs://my-models-bucket/foo.json"}},
        {**base, "inputs": {"p": "my-models-bucket/foo.json"}},
        {**base, "inputs": {"p": "my-gcp-proj"}},
        {**base, "inputs": {"p": "svc@my-gcp-proj.iam.gserviceaccount.com"}},
        {**base, "inputs": {"p": "/Users/angus/secret.json"}},
        {**base, "bucket": "anything"},
        {**base, "project": "anything"},
    ):
        with pytest.raises(ValueError, match="provenance_forbidden_"):
            dc.assert_provenance_sanitized(bad, bucket_name="my-models-bucket", project_id="my-gcp-proj")


# --- A5: CLI exit codes 0 / 3 / 4 & upload refusal on non-zero ---

@pytest.mark.parametrize(
    "mode,expected_exit",
    [
        ("ok", 0),
        ("blocked", 3),
        ("insufficient", 4),
    ],
)
def test_a5_cli_exit_codes_write_files_print_summary_and_block_upload_on_nonzero(
    tmp_path: Path, monkeypatch, capsys, mode: str, expected_exit: int
):
    n_days = 15 if mode == "insufficient" else 30
    bucket, pool, loader = _make_cohort_store_fixture(n_days=n_days, identical_oof=(mode != "blocked"))
    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")
    monkeypatch.setattr(cli_mod, "_load_cohort_oof", loader)

    policy_file = tmp_path / "policy.json"
    min_upper = 1.0 if mode == "blocked" else 0.0
    policy_file.write_text(
        json.dumps(
            {
                "schema_version": "r33-auto-promotion-policy-v1",
                "thresholds": {
                    "l3_monthly_nonregression": {
                        "hac_level": 0.90,
                        "min_upper_bound": min_upper,
                        "min_paired_days": 20,
                        "recipe_bh_q": 0.10,
                        "recipe_net_excess_insufficient": "undetermined",
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    class _FakeClient:
        def bucket(self, name):
            return bucket

    import google.cloud.storage as gcs_storage

    monkeypatch.setattr(gcs_storage, "Client", lambda: _FakeClient())

    out_dir = tmp_path / f"out_{mode}"
    rc = cli_mod.main(
        [
            "--new-cohort", "c-new",
            "--prev-cohort", "c-prev",
            "--serving-model-order-source", "prev-bundle",
            "--policy", str(policy_file),
            "--pool-json", str(pool_json),
            "--bucket", bucket.name,
            "--out", str(out_dir),
            "--upload",
        ]
    )
    assert rc == expected_exit
    # Files ALWAYS written locally regardless of exit code.
    assert (out_dir / "series.json").is_file()
    assert (out_dir / "diagnostics.json").is_file()
    assert (out_dir / "provenance.json").is_file()

    stdout_summary = json.loads(capsys.readouterr().out)
    assert stdout_summary["exit_code"] == expected_exit
    assert "blocking" in stdout_summary
    assert "undetermined" in stdout_summary
    assert "insufficient_days" in stdout_summary

    prov_obj = "r33/auto_promotion/c-new/nonregression_provenance.json"
    series_obj = "r33/auto_promotion/c-new/nonregression_series.json"
    if expected_exit == 0:
        assert prov_obj in bucket._store and series_obj in bucket._store
        assert stdout_summary["uploaded_path"] == series_obj
        assert stdout_summary["uploaded_provenance_path"] == prov_obj
    else:
        # Non-zero exit code MUST NOT upload even though --upload was passed!
        assert prov_obj not in bucket._store and series_obj not in bucket._store
        assert stdout_summary["uploaded_path"] is None
        assert stdout_summary["uploaded_provenance_path"] is None
        if expected_exit == 3:
            assert len(stdout_summary["blocking"]) > 0
            assert stdout_summary["upload_skipped_reason"] == "would_block_cutover"
        else:
            assert len(stdout_summary["insufficient_days"]) > 0
            assert stdout_summary["upload_skipped_reason"] == "insufficient_days"
