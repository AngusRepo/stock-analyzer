"""C28-10 / C28-11 T2 trainer options: the formal path is unchanged, the research options only exist inside a
research arm, and the GNN conv2 activation the trainer writes is the one serving rebuilds."""
from __future__ import annotations

import numpy as np
import pytest
import torch

from app import gnn_batch_runtime, gnn_training, research_arms, tabm_training


def _graph(n=12, f=5, seed=0):
    rng = np.random.default_rng(seed)
    x = torch.tensor(rng.normal(size=(n, f)), dtype=torch.float32)
    src = np.repeat(np.arange(n), 3)
    dst = (src + np.tile([1, 2, 3], n)) % n
    return x, torch.tensor(np.vstack([src, dst]), dtype=torch.long)


def _pair(activation):
    torch.manual_seed(0)
    train = gnn_training._build_model(n_features=5, hidden_dim=8, dropout=0.0, conv2_activation=activation)
    serve = gnn_batch_runtime._build_graphsage_ranker(
        {"n_features": 5, "hidden_dim": 8, "dropout": 0.0,
         **({"conv2_activation": activation} if activation != "relu" else {})})
    serve.load_state_dict(train.state_dict())
    return train.eval(), serve.eval()


@pytest.mark.parametrize("activation", ["relu", "leaky_relu_0.01"])
def test_serving_rebuilds_the_trained_conv2_activation(activation):
    train, serve = _pair(activation)
    x, edge = _graph()
    with torch.no_grad():
        np.testing.assert_allclose(torch.sigmoid(train(x, edge)).numpy(), serve(x, edge).numpy(), rtol=0, atol=1e-7)


def test_artifact_without_the_key_keeps_relu_and_leaky_breaks_the_dead_zone():
    torch.manual_seed(0)
    relu = gnn_training._build_model(n_features=5, hidden_dim=8, dropout=0.0)
    with torch.no_grad():
        relu.conv2.lin_l.weight.fill_(-1.0)  # every conv2 unit negative for positive h1: the dead zone
        relu.conv2.lin_r.weight.fill_(-1.0)
        relu.conv2.lin_l.bias.fill_(-1.0)
    leaky = gnn_training._build_model(n_features=5, hidden_dim=8, dropout=0.0, conv2_activation="leaky_relu_0.01")
    leaky.load_state_dict(relu.state_dict())
    legacy = gnn_batch_runtime._build_graphsage_ranker({"n_features": 5, "hidden_dim": 8, "dropout": 0.0})
    legacy.load_state_dict(relu.state_dict())
    x, edge = _graph()
    with torch.no_grad():
        dead, served, alive = relu(x, edge).numpy(), legacy(x, edge).numpy(), leaky(x, edge).numpy()
    assert np.unique(dead).size == 1  # the head bias for every row
    np.testing.assert_allclose(torch.sigmoid(torch.tensor(dead)).numpy(), served, atol=1e-7)
    assert np.unique(alive).size > 1


def test_unknown_activation_is_refused_on_both_sides():
    with pytest.raises(ValueError, match="gnn_conv2_activation_invalid"):
        gnn_training._build_model(n_features=5, hidden_dim=8, dropout=0.0, conv2_activation="gelu")
    with pytest.raises(RuntimeError, match="conv2_activation unsupported"):
        gnn_batch_runtime._build_graphsage_ranker({"n_features": 5, "conv2_activation": "gelu"})


@pytest.mark.parametrize("module", [gnn_training, tabm_training])
def test_scale_fallback_off_is_the_formal_standardization(module):
    rng = np.random.default_rng(1)
    x = rng.normal(size=(200, 4)).astype(np.float32)
    x[:150, 2] = 0.0  # IQR 0, std > 0
    x[:, 3] = 5.0     # constant
    formal = module._robust_standardize(x, x.copy(), clip_value=8.0)
    again = module._robust_standardize(x, x.copy(), clip_value=8.0, scale_fallback=None)
    for a, b in zip(formal, again):
        np.testing.assert_array_equal(a, b)
    assert formal[2][2] == 1.0 and formal[2][3] == 1.0
    report: dict = {}
    _, _, scales = module._robust_standardize(x, x.copy(), clip_value=8.0, scale_fallback="mad_std",
                                              fallback_report=report)
    assert scales[2] == pytest.approx(np.std(x[:, 2].astype(np.float64)), rel=1e-5)
    assert scales[3] == 1.0 and scales[0] == formal[2][0]
    assert report["iqr_zero_columns"] == [2, 3] and report["std"] == [2] and report["constant"] == [3]


def test_fallback_order_is_mad_then_std_then_constant():
    # An IQR of 0 normally implies a MAD of 0 (half the mass on the median), so the std decides; the MAD
    # branch is checked directly with a scale the caller reports unusable.
    x = np.asarray([[0.0, 0.0, 2.0], [1.0, 0.0, 2.0], [2.0, 0.0, 2.0], [3.0, 0.0, 2.0], [4.0, 9.0, 2.0]],
                   dtype=np.float32)
    medians = np.nanmedian(x, axis=0)
    scales, report = research_arms.fallback_scales(x, medians, np.zeros(3, dtype=np.float32), "mad_std")
    assert report["mad"] == [0] and scales[0] == pytest.approx(1.4826)
    assert report["std"] == [1] and scales[1] == pytest.approx(3.6)
    assert report["constant"] == [2] and scales[2] == 1.0
    same, none = research_arms.fallback_scales(x, medians, np.zeros(3, dtype=np.float32), None)
    assert none is None and same.tolist() == [0.0, 0.0, 0.0]


class _Stop(Exception):
    pass


@pytest.mark.parametrize("option", [{"gnn_conv2_activation": "leaky_relu_0.01"},
                                    {"standardization_scale_fallback": "mad_std"}])
def test_gnn_research_option_needs_a_research_arm(monkeypatch, option):
    monkeypatch.setattr(gnn_training, "_get_bucket", lambda: object())
    with pytest.raises(ValueError, match="gnn_research_option_outside_research_arm"):
        gnn_training.train_graphsage_universal(option)


def test_gnn_research_arm_never_full_fits(monkeypatch):
    monkeypatch.setattr(gnn_training, "_get_bucket", lambda: object())
    payload = research_arms.arm_payload({"cohort_id": "c", "output_model_version": "c-w0"}, "GNN_LEAKY",
                                        family_payload={})
    with pytest.raises(ValueError, match="research_arm_requires_purged_oof_fold"):
        gnn_training.train_graphsage_universal({**payload, "generation_mode": "native"})


def test_tabm_research_option_needs_a_research_arm(monkeypatch):
    monkeypatch.setattr(tabm_training, "_get_bucket", lambda: object())
    with pytest.raises(ValueError, match="tabm_research_option_outside_research_arm"):
        tabm_training.train_tabm_universal({"standardization_scale_fallback": "mad_std"})
