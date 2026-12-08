"""PatchTST_ROBUST / iTransformer_ROBUST: neuralforecast's robust scaler without Tensor.nanmedian (no deterministic
CUDA kernel), swapped in only while a scaler_type=robust run trains."""
import contextlib

import pytest
import torch
# CI's service env cannot import neuralforecast (ray -> pyarrow needs NumPy 2, the env pins 1.26); the Modal
# image and local venvs can, so skip there instead of failing collection.
_scalers = pytest.importorskip("neuralforecast.common._scalers", exc_type=ImportError)

from app import neuralforecast_sequence_runtime as runtime

ORIGINAL = _scalers.masked_median


@contextlib.contextmanager
def deterministic_algorithms():
    before = torch.are_deterministic_algorithms_enabled()
    torch.use_deterministic_algorithms(True)
    try:
        yield
    finally:
        torch.use_deterministic_algorithms(before)


@contextlib.contextmanager
def nanmedian_unavailable(monkeypatch):
    """What CUDA does under deterministic mode, on CPU."""
    def refuse(*_args, **_kwargs):
        raise RuntimeError("median CUDA with indices output does not have a deterministic implementation")
    with monkeypatch.context() as m:
        m.setattr(torch.Tensor, "nanmedian", refuse)
        yield


def cases(seed):
    gen = torch.Generator().manual_seed(seed)
    for shape in [(7,), (4, 6), (3, 5, 8), (2, 9, 4), (3, 1, 5)]:
        x = torch.randn(shape, generator=gen)
        x[torch.rand(shape, generator=gen) < 0.1] = float("nan")       # NaNs in the data itself
        x[torch.rand(shape, generator=gen) < 0.03] = float("inf")
        x = torch.where(torch.rand(shape, generator=gen) < 0.2, x.round(), x)  # ties
        mask = (torch.rand(shape, generator=gen) > 0.3).float()
        if len(shape) > 1:
            mask[0] = 0.0                                               # all-masked slices along every dim
        for dim in range(-len(shape), len(shape)):
            for keepdim in (True, False):
                yield x, mask, dim, keepdim


@pytest.mark.parametrize("seed", range(5))
def test_the_median_equals_nanmedian_values(seed):
    checked = 0
    for x, mask, dim, keepdim in cases(seed):
        ours = runtime.deterministic_masked_median(x, mask, dim=dim, keepdim=keepdim)
        reference = torch.nan_to_num(x.masked_fill(mask < 1, float("nan")).nanmedian(dim=dim, keepdim=keepdim).values,
                                     nan=0.0)
        assert ours.shape == reference.shape and ours.dtype == reference.dtype
        assert torch.equal(ours, reference), (x.shape, dim, keepdim)
        assert torch.equal(ours, ORIGINAL(x, mask, dim=dim, keepdim=keepdim))
        checked += 1
    assert checked == 2 * 2 * (1 + 2 + 3 + 3 + 3)  # every dim, negative and positive, both keepdim


def test_even_counts_take_the_lower_middle_and_all_masked_gives_zero():
    x = torch.tensor([[4.0, 1.0, 3.0, 2.0], [5.0, 6.0, 7.0, 8.0], [9.0, float("nan"), 1.0, 2.0]])
    mask = torch.tensor([[1, 1, 1, 1], [0, 0, 0, 0], [1, 1, 1, 1]])
    assert runtime.deterministic_masked_median(x, mask, dim=-1, keepdim=False).tolist() == [2.0, 0.0, 2.0]


def test_robust_statistics_runs_in_deterministic_mode_and_matches_the_original(monkeypatch):
    gen = torch.Generator().manual_seed(11)
    x = torch.randn(8, 64, 3, generator=gen) * 50 + 100
    mask = (torch.rand(8, 64, 3, generator=gen) > 0.2).float()
    mask[1, :, 2] = 0.0
    expected = _scalers.robust_statistics(x, mask, dim=1)
    with deterministic_algorithms(), nanmedian_unavailable(monkeypatch):
        with pytest.raises(RuntimeError, match="deterministic implementation"):
            _scalers.robust_statistics(x, mask, dim=1)
        with runtime.robust_scaler_deterministic_median("robust"):
            got = _scalers.robust_statistics(x, mask, dim=1)
            norm = _scalers.TemporalNorm(scaler_type="robust", dim=1)
            z = norm.transform(x, mask)
    for a, b in zip(got, expected):
        assert torch.equal(a, b)
    assert torch.equal(z, (x - expected[0]) / expected[1])


def test_the_patch_is_restored_and_only_robust_installs_it():
    with runtime.robust_scaler_deterministic_median("robust"):
        assert _scalers.masked_median is runtime.deterministic_masked_median
    assert _scalers.masked_median is ORIGINAL
    with pytest.raises(ValueError):
        with runtime.robust_scaler_deterministic_median("robust"):
            raise ValueError("training failed")
    assert _scalers.masked_median is ORIGINAL
    for scaler in ("identity", None, "standard", "invariant"):
        with runtime.robust_scaler_deterministic_median(scaler):
            assert _scalers.masked_median is ORIGINAL


@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
@pytest.mark.parametrize("payload, patched", [({"scaler_type": "robust"}, True), ({"scaler_type": "identity"}, False),
                                              ({}, False)])
def test_the_trainer_swaps_it_only_for_a_robust_run(monkeypatch, model_name, payload, patched):
    seen = []

    def train(p, *, model_name):
        seen.append(_scalers.masked_median)
        return {"ok": model_name}
    monkeypatch.setattr(runtime, "_train_neuralforecast_sequence_artifact", train)
    assert runtime.train_neuralforecast_sequence_artifact(dict(payload), model_name=model_name) == {"ok": model_name}
    assert seen == [runtime.deterministic_masked_median if patched else ORIGINAL]
    assert _scalers.masked_median is ORIGINAL


@pytest.mark.parametrize("model_name", ["PatchTST", "iTransformer"])
def test_a_robust_fit_and_predict_never_call_nanmedian(monkeypatch, model_name):
    """The real NeuralForecast fit + predict (deterministic trainer), with nanmedian refused as on CUDA."""
    import numpy as np
    gen = np.random.default_rng(3)
    rows = [{"unique_id": f"s{i}", "ds": t, "y": float(v)} for i in range(4)
            for t, v in enumerate(50 * np.exp(np.cumsum(gen.normal(0, 0.02, 40))))]
    options = runtime._resolve_nf_training_options({"scaler_type": "robust", "windows_batch_size": 8,
                                                    "inference_windows_batch_size": 8, "hidden_size": 16,
                                                    "n_heads": 2, "linear_hidden_size": 16, "d_ff": 16,
                                                    "encoder_layers": 1, "e_layers": 1}, model_name)
    assert options["scaler_type"] == "robust" and options["trainer_deterministic"] is True
    before = torch.are_deterministic_algorithms_enabled()
    try:
        with nanmedian_unavailable(monkeypatch), runtime.robust_scaler_deterministic_median("robust"):
            nf, df = runtime._train_nf(rows, model_name=model_name, pred_len=5, seq_len=16, max_steps=2, batch_size=4,
                                       seed=1, n_series=4, training_options=options)
            assert torch.are_deterministic_algorithms_enabled()
            preds = runtime._predict_horizon_by_id(nf, df, horizon_idx=5, model_name=model_name)
        assert sorted(preds) == ["s0", "s1", "s2", "s3"] and all(np.isfinite(list(preds.values())))
        with nanmedian_unavailable(monkeypatch), pytest.raises(RuntimeError, match="deterministic implementation"):
            runtime._train_nf(rows, model_name=model_name, pred_len=5, seq_len=16, max_steps=2, batch_size=4,
                              seed=1, n_series=4, training_options=options)
    finally:
        torch.use_deterministic_algorithms(before)
    assert _scalers.masked_median is ORIGINAL
