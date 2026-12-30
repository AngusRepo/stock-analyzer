"""CR PR #972 repro: degenerate days must not pass as Grade R."""
import numpy as np
import pytest
from scripts.r33_colab.verify_publish.compare import ArrayPayload, compare_arrays


def _mk(days, n=50, seed=1):
    rng = np.random.default_rng(seed)
    keys = tuple((f"2026-{1 + d // 28:02d}-{1 + d % 28:02d}", f"S{i:03d}") for d in range(days) for i in range(n))
    ref = rng.normal(size=days * n)
    return keys, ref, ref + rng.normal(scale=0.05, size=ref.size), rng.normal(size=ref.size)


def _cmp(keys, ref, cand, tgt, model="TabM"):
    return compare_arrays(ArrayPayload(keys, ref, None, tgt), ArrayPayload(keys, cand, None, tgt.copy()),
                          gpu_type="A100", model_name=model)


def test_healthy_is_r():
    assert _cmp(*_mk(21)).grade == "R"


@pytest.mark.parametrize("bad_days", [1, 12, 20])
def test_constant_candidate_days_are_not_silently_dropped(bad_days):
    keys, ref, cand, tgt = _mk(21)
    cand[: bad_days * 50] = 0.5
    rep = _cmp(keys, ref, cand, tgt)
    assert rep.grade == "D"


def test_nan_candidate_is_drift():
    keys, ref, cand, tgt = _mk(21)
    cand[3] = np.nan
    assert _cmp(keys, ref, cand, tgt).grade == "D"


def test_single_day_is_not_enough():
    rep = _cmp(*_mk(1))
    assert rep.grade == "D"


def test_all_constant_same_value_is_drift():
    ref_k, ref, cand, tgt = _mk(21)
    ref[:] = 0.5; cand[:] = 0.6
    assert _cmp(ref_k, ref, cand, tgt).grade == "D"


def test_min_days_constant_boundary_4_drift_vs_5_rank_similar():
    from scripts.r33_colab.verify_publish.compare import RANK_SIMILAR_MIN_DAYS

    assert RANK_SIMILAR_MIN_DAYS == 5
    assert _cmp(*_mk(4)).grade == "D"
    assert _cmp(*_mk(5)).grade == "R"
