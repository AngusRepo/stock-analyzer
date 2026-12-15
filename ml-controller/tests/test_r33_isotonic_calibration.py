import numpy as np
import pytest

from services.r33_isotonic_calibration import (PAVA_TIE_RULE, PAVA_TIE_RULES, _merge_light_blocks, build_payload,
                                               expected_excess, pava, pool_scores, predict, validate_payload)

MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")  # the live core4 roster (callers pass it; no module default)


def _pool(n=6):
    ranks = np.tile(np.arange(n, dtype=float)[:, None], (1, len(MODELS)))
    return ranks, np.ones(ranks.shape, dtype=bool)


def test_unavailable_model_contributes_zero_and_denominator_stays_the_roster_size():
    ranks, available = _pool()
    available[:, 0] = False
    score, z, uninformative = pool_scores(ranks, available, variant="mean_z", models=MODELS)
    assert (z[:, 0] == 0).all() and uninformative == []
    assert np.allclose(score, z[:, 1:].sum(axis=1) / len(MODELS))


def test_rank_is_reranked_among_available_pool_stocks_only():
    ranks, available = _pool()
    available[0, 2] = False
    ranks[0, 2] = 1e9  # an unavailable value must not move anyone's position
    _, z, _ = pool_scores(ranks, available, variant="mean_z", models=MODELS)
    expected = np.arange(1, 6, dtype=float)
    assert np.allclose(z[1:, 2], (expected - expected.mean()) / expected.std()) and z[0, 2] == 0


def test_model_without_dispersion_is_uninformative_not_fatal():
    ranks, available = _pool()
    ranks[:, 3] = 0.4
    _, z, uninformative = pool_scores(ranks, available, variant="mean_z", models=MODELS)
    assert uninformative == ["GNN"] and (z[:, 3] == 0).all()


def test_restandardized_variant_has_unit_dispersion_and_same_order():
    rng = np.random.default_rng(7)
    ranks = rng.random((40, len(MODELS)))
    available = rng.random(ranks.shape) > 0.2
    raw, _, _ = pool_scores(ranks, available, variant="mean_z", models=MODELS)
    rescaled, _, _ = pool_scores(ranks, available, variant="mean_z_restandardized", models=MODELS)
    assert np.isclose(rescaled.std(), 1.0) and np.isclose(rescaled.mean(), 0.0)
    assert (np.argsort(raw, kind="stable") == np.argsort(rescaled, kind="stable")).all()


def test_flat_pool_fails_closed_when_restandardizing():
    ranks, available = _pool()
    ranks[:] = 1.0
    with pytest.raises(ValueError, match="r33_pool_no_score_dispersion"):
        pool_scores(ranks, available, variant="mean_z_restandardized", models=MODELS)


def test_pava_is_monotone_weighted_and_merges_equal_scores():
    blocks = pava([0, 1, 1, 2, 3], [0.3, -0.1, 0.1, 0.0, 0.5], [1, 1, 1, 2, 1])
    means = [b["mean_excess"] for b in blocks]
    assert means == sorted(means)
    assert all(b["score_lo"] <= b["score_hi"] for b in blocks)
    assert sum(b["n"] for b in blocks) == 5
    assert np.isclose(sum(b["mean_excess"] * b["weight"] for b in blocks), 0.3 - 0.1 + 0.1 + 0.0 + 0.5)


def test_predict_is_a_step_lookup_clipped_at_both_ends():
    blocks = pava([0, 1, 2], [0.0, 1.0, 2.0], [1, 1, 1])
    assert list(predict(blocks, [-5, 0.5, 1.0, 9])) == [0.0, 0.0, 1.0, 2.0]


def _payload():
    blocks = pava([0, 1, 2], [0.0, 0.01, 0.02], [1, 1, 1])
    return build_payload(blocks=blocks, model_order=MODELS, variant="mean_z", horizon_sessions=5, inputs={"oof": "x"}, diagnostics={})


def test_payload_round_trips_and_rejects_tampering():
    payload = _payload()
    assert validate_payload(payload) is payload
    assert list(expected_excess(payload, [1.5])) == [0.01]
    tampered = dict(payload, blocks=[dict(b) for b in payload["blocks"]])
    tampered["blocks"][-1]["mean_excess"] = 0.5
    with pytest.raises(ValueError, match="checksum"):
        validate_payload(tampered)


def test_payload_rejects_unknown_variant():
    with pytest.raises(ValueError, match="r33_score_variant_unknown"):
        pool_scores(*_pool(), variant="mean_rank", models=MODELS)


def test_min_block_weight_merges_thin_tail_blocks_and_stays_monotone():
    x = np.arange(10, dtype=float)
    y = np.r_[np.zeros(9), 5.0]
    w = np.ones(10)
    assert pava(x, y, w)[-1]["n"] == 1
    blocks = pava(x, y, w, min_block_weight=3)
    assert min(b["weight"] for b in blocks) >= 3 and sum(b["n"] for b in blocks) == 10
    means = [b["mean_excess"] for b in blocks]
    assert means == sorted(means)
    assert np.isclose(sum(b["mean_excess"] * b["weight"] for b in blocks), y.sum())


def test_t1_pava_minimal_tie_example_aggregate_v1_vs_sequential_v0():
    """T1 (board#538 minimal example): x=[1,2,2], y=[1,0,3], w=[1,1,1]."""
    assert PAVA_TIE_RULE == "aggregate_v1"
    assert PAVA_TIE_RULES == ("sequential_v0", "aggregate_v1")

    agg = pava([1, 2, 2], [1, 0, 3], [1, 1, 1])
    assert len(agg) == 2
    assert [b["score_lo"] for b in agg] == [1.0, 2.0]
    assert [b["score_hi"] for b in agg] == [1.0, 2.0]
    assert [b["mean_excess"] for b in agg] == [pytest.approx(1.0), pytest.approx(1.5)]
    assert [b["weight"] for b in agg] == [pytest.approx(1.0), pytest.approx(2.0)]
    assert [b["n"] for b in agg] == [1, 2]

    seq = pava([1, 2, 2], [1, 0, 3], [1, 1, 1], tie_rule="sequential_v0")
    assert len(seq) == 1
    assert seq[0]["score_lo"] == 1.0 and seq[0]["score_hi"] == 2.0
    assert seq[0]["mean_excess"] == pytest.approx(4.0 / 3.0)
    assert seq[0]["weight"] == pytest.approx(3.0) and seq[0]["n"] == 3


def test_t2_pava_aggregate_v1_matches_sklearn_isotonic_regression_and_beats_sequential_objective():
    """T2 (a)-(d): 200 random heavy-tie cases match sklearn block-for-block and improve weighted SSE."""
    from sklearn.isotonic import IsotonicRegression, isotonic_regression

    rng = np.random.default_rng(538)
    strict_improvements = 0

    for idx in range(200):
        n = int(rng.integers(5, 401))
        grid_size = int(rng.integers(2, min(n, 30) + 1))
        x_int = rng.integers(0, grid_size, size=n).astype(float)
        y = rng.normal(0.0, 1.0, size=n)
        w = rng.uniform(0.01, 3.0, size=n)

        order = np.argsort(x_int, kind="stable")
        ux, starts = np.unique(x_int[order], return_index=True)
        sw = np.add.reduceat(w[order], starts)
        swy = np.add.reduceat(w[order] * y[order], starts)
        ybar = swy / sw

        # (a) Exact match to sklearn.isotonic.isotonic_regression on weighted-aggregated unique points.
        sk_fit = isotonic_regression(ybar, sample_weight=sw)
        agg_blocks = pava(x_int, y, w)
        agg_pred = predict(agg_blocks, ux)
        assert float(np.max(np.abs(agg_pred - sk_fit))) <= 1e-12
        assert sum(b["n"] for b in agg_blocks) == n

        # (b) No near-ties (distinct x spaced by >= 1e-6): match IsotonicRegression.fit().predict().
        x_spaced = x_int + 1e-6 * x_int
        ux_spaced = ux + 1e-6 * ux
        ir_pred = IsotonicRegression(increasing=True).fit(x_spaced, y, sample_weight=w).predict(ux_spaced)
        agg_spaced = predict(pava(x_spaced, y, w), ux_spaced)
        assert float(np.max(np.abs(agg_spaced - ir_pred))) <= 1e-12

        # (c) Block-by-block boundary match after merging equal-mean adjacent blocks.
        merged_lo = [agg_blocks[0]["score_lo"]]
        merged_mean = [agg_blocks[0]["mean_excess"]]
        for blk in agg_blocks[1:]:
            if abs(blk["mean_excess"] - merged_mean[-1]) > 1e-12:
                merged_lo.append(blk["score_lo"])
                merged_mean.append(blk["mean_excess"])
        sk_boundaries = [float(ux[i]) for i in range(1, len(ux)) if abs(sk_fit[i] - sk_fit[i - 1]) > 1e-12]
        assert merged_lo[1:] == sk_boundaries

        # (d) Weighted MSE objective (scale-invariant against float64 ULP): aggregate_v1 <= sequential_v0 + 1e-15.
        seq_pred = predict(pava(x_int, y, w, tie_rule="sequential_v0"), ux)
        total_w = float(np.sum(sw))
        obj_agg = float(np.sum(sw * (ybar - agg_pred) ** 2)) / total_w
        obj_seq = float(np.sum(sw * (ybar - seq_pred) ** 2)) / total_w
        assert obj_agg <= obj_seq + 1e-15
        if obj_agg < obj_seq - 1e-12:
            strict_improvements += 1

    assert strict_improvements > 0

    # Strict objective improvement on T1 minimal example as well.
    x1, y1, w1 = np.array([1.0, 2.0, 2.0]), np.array([1.0, 0.0, 3.0]), np.array([1.0, 1.0, 1.0])
    ux1, sw1, ybar1 = np.array([1.0, 2.0]), np.array([1.0, 2.0]), np.array([1.0, 1.5])
    obj1_agg = float(np.sum(sw1 * (ybar1 - predict(pava(x1, y1, w1), ux1)) ** 2))
    obj1_seq = float(np.sum(sw1 * (ybar1 - predict(pava(x1, y1, w1, tie_rule="sequential_v0"), ux1)) ** 2))
    assert obj1_agg < obj1_seq - 1e-6


def test_t3_min_block_weight_helper_is_shared_and_applied_after_tie_aggregation():
    """T3: min_block_weight merge runs identically for both rules and AFTER tie aggregation."""
    # Direct helper check on identical raw blocks.
    raw_a = [[0.0, 2.0, 2, 0.0, 0.0], [0.5, 0.5, 1, 1.0, 1.0], [4.0, 2.0, 2, 2.0, 2.0]]
    raw_b = [list(b) for b in raw_a]
    assert _merge_light_blocks(raw_a, 1.0) == _merge_light_blocks(raw_b, 1.0)

    # Tied points at x=2 each have weight 0.6 (<1.0), but aggregated weight is 1.2 (>=1.0):
    # min_block_weight=1.0 must NOT merge x=2 into x=1 when aggregation runs before min_block_weight.
    blocks = pava([1.0, 2.0, 2.0], [0.0, 1.0, 2.0], [2.0, 0.6, 0.6], min_block_weight=1.0)
    assert len(blocks) == 2
    assert blocks[0]["score_lo"] == 1.0 and blocks[0]["weight"] == pytest.approx(2.0)
    assert blocks[1]["score_lo"] == 2.0 and blocks[1]["weight"] == pytest.approx(1.2)
    assert blocks[1]["mean_excess"] == pytest.approx(1.5)


def test_t6_pava_rejects_unknown_tie_rule():
    """T6: unknown tie_rule fails closed."""
    with pytest.raises(ValueError, match="r33_calibration_pava_tie_rule_unknown"):
        pava([0, 1], [0.0, 1.0], [1, 1], tie_rule="x")
