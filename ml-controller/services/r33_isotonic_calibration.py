"""R33 roster equal-weight score and isotonic E[excess | score].

Per model, ranks are re-ranked among the stocks available inside one day's
attested pool and standardized; an unavailable model contributes z=0 and the
denominator is always the roster size (the object's model_order). A model with no dispersion among its available
stocks carries no cross-sectional information that day and counts as
unavailable. Calibration is a weighted PAVA step function of daily-centered
excess on the score, every day weighing equally. Nothing here trains a model.
"""
from __future__ import annotations

import hashlib
import json
import math

import numpy as np
from scipy.stats import rankdata

from services.alpha_model_roster import is_r33_roster, validate_r33_roster

SCHEMA = "r33-roster-isotonic-excess-v2"  # v1 named seven models
# mean_z follows R33 literally; mean_z_restandardized rescales the composite to
# unit cross-sectional dispersion each day (D9 compares the two on OOF).
VARIANTS = ("mean_z", "mean_z_restandardized")
PAVA_TIE_RULES = ("sequential_v0", "aggregate_v1")
PAVA_TIE_RULE = "aggregate_v1"


def canonical_json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def checksum(value) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def model_family(name: str) -> str:
    """Derive model family from roster name prefix (e.g. ExtraTrees_MKT9 -> ExtraTrees).

    Families are never hardcoded to fixed weights: adding or removing roster members
    automatically recomputes per-model weights via `family_equal_weights`.
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError("r33_model_name_invalid")
    return name.split("_", 1)[0]


def family_equal_weights(models, *, available_models=None) -> tuple[float, ...]:
    """Equal weight per model family, equal weight among roster members within each family.

    Fail-closed when `available_models` is supplied and any family represented in `models`
    has zero available members (never silently re-weights remaining families).
    """
    ordered = validate_r33_roster(models)
    members_by_family: dict[str, list[str]] = {}
    for model in ordered:
        members_by_family.setdefault(model_family(model), []).append(model)
    if available_models is not None:
        present = set(available_models)
        absent = [fam for fam, members in members_by_family.items() if not any(m in present for m in members)]
        if absent:
            raise ValueError("r33_family_equal_family_absent:" + ",".join(absent))
    n_families = len(members_by_family)
    return tuple((1.0 / n_families) / len(members_by_family[model_family(m)]) for m in ordered)


def pool_scores(ranks, available, *, variant, models, weights=None, require_all_families=False):
    """Score one day's pool over `models` (columns). Returns (score, z, uninformative_models).

    When `weights` is None, preserves the exact equal-weight formula `z.sum(axis=1) / len(models)`
    bit-for-bit. When `weights` is provided, computes `z @ weights`; with `require_all_families=True`,
    fails closed if any family in `models` has no available informative model in this pool.
    """
    if variant not in VARIANTS:
        raise ValueError("r33_score_variant_unknown:" + str(variant))
    ranks = np.asarray(ranks, dtype=float)
    available = np.asarray(available, dtype=bool)
    models = validate_r33_roster(models)
    if ranks.ndim != 2 or ranks.shape[1] != len(models) or ranks.shape != available.shape or not len(ranks):
        raise ValueError("r33_pool_shape_invalid")
    if not np.isfinite(ranks[available]).all():
        raise ValueError("r33_available_rank_not_finite")
    weight_vec = None
    if weights is not None:
        weight_vec = np.asarray(weights, dtype=float)
        if (weight_vec.ndim != 1 or len(weight_vec) != len(models)
                or not np.isfinite(weight_vec).all() or (weight_vec <= 0).any()
                or abs(float(weight_vec.sum()) - 1.0) > 1e-9):
            raise ValueError("r33_pool_weights_invalid")
    z = np.zeros(ranks.shape)
    uninformative = []
    informative = []
    for i, model in enumerate(models):
        mask = available[:, i]
        if not mask.any():
            continue
        position = rankdata(ranks[mask, i], method="average")
        spread = position.std()
        if not spread > 0:
            uninformative.append(model)
            continue
        z[mask, i] = (position - position.mean()) / spread
        informative.append(model)
    if require_all_families:
        family_equal_weights(models, available_models=informative)
    if weight_vec is None:
        score = z.sum(axis=1) / len(models)
    else:
        score = z @ weight_vec
    if variant == "mean_z_restandardized":
        spread = score.std()
        if not spread > 0:
            raise ValueError("r33_pool_no_score_dispersion")
        score = (score - score.mean()) / spread
    return score, z, uninformative


def _validate_pava_inputs(x, y, w):
    x, y, w = (np.asarray(v, dtype=float).reshape(-1) for v in (x, y, w))
    if not len(x) or not (len(x) == len(y) == len(w)) or not np.isfinite(np.r_[x, y, w]).all() or (w <= 0).any():
        raise ValueError("r33_calibration_input_invalid")
    return x, y, w


def _merge_light_blocks(blocks, min_block_weight: float):
    while len(blocks) > 1 and min(b[1] for b in blocks) < min_block_weight:
        i = min(range(len(blocks)), key=lambda k: blocks[k][1])
        mean = blocks[i][0] / blocks[i][1]
        if i == 0 or (i < len(blocks) - 1 and
                      abs(blocks[i + 1][0] / blocks[i + 1][1] - mean) < abs(blocks[i - 1][0] / blocks[i - 1][1] - mean)):
            i += 1
        tail = blocks.pop(i)
        head = blocks[i - 1]
        head[0] += tail[0]; head[1] += tail[1]; head[2] += tail[2]; head[4] = tail[4]
    return blocks


def pava(x, y, w, *, min_block_weight=0.0, tie_rule: str = PAVA_TIE_RULE):
    """Weighted non-decreasing step fit; blocks are contiguous in sorted x.

    A block lighter than min_block_weight is merged into its nearer-mean neighbour
    until every block carries that much evidence; merging adjacent monotone blocks
    keeps the fit monotone."""
    if tie_rule not in PAVA_TIE_RULES:
        raise ValueError("r33_calibration_pava_tie_rule_unknown")
    x, y, w = _validate_pava_inputs(x, y, w)
    order = np.argsort(x, kind="stable")
    blocks = []  # [sum_wy, sum_w, n, x_lo, x_hi]
    if tie_rule == "sequential_v0":
        for xi, yi, wi in zip(x[order], y[order], w[order]):
            if blocks and blocks[-1][4] == xi:
                last = blocks[-1]
                last[0] += yi * wi; last[1] += wi; last[2] += 1
            else:
                blocks.append([yi * wi, wi, 1, xi, xi])
            while len(blocks) > 1 and blocks[-2][0] / blocks[-2][1] > blocks[-1][0] / blocks[-1][1]:
                tail = blocks.pop()
                head = blocks[-1]
                head[0] += tail[0]; head[1] += tail[1]; head[2] += tail[2]; head[4] = tail[4]
    else:
        xs = x[order]
        ux, starts, counts = np.unique(xs, return_index=True, return_counts=True)
        sw = np.add.reduceat(w[order], starts)
        swy = np.add.reduceat(w[order] * y[order], starts)
        for xi, wy_sum, w_sum, n in zip(ux, swy, sw, counts):
            blocks.append([float(wy_sum), float(w_sum), int(n), xi, xi])
            while len(blocks) > 1 and blocks[-2][0] / blocks[-2][1] > blocks[-1][0] / blocks[-1][1]:
                tail = blocks.pop()
                head = blocks[-1]
                head[0] += tail[0]; head[1] += tail[1]; head[2] += tail[2]; head[4] = tail[4]
    _merge_light_blocks(blocks, min_block_weight)
    return [dict(score_lo=float(b[3]), score_hi=float(b[4]), mean_excess=float(b[0] / b[1]),
                 weight=float(b[1]), n=int(b[2])) for b in blocks]


def predict(blocks, scores):
    """Step lookup: a score takes the block whose lower edge it last passed."""
    lo = np.array([b["score_lo"] for b in blocks])
    mean = np.array([b["mean_excess"] for b in blocks])
    idx = np.clip(np.searchsorted(lo, np.asarray(scores, dtype=float), side="right") - 1, 0, len(blocks) - 1)
    return mean[idx]


def build_payload(*, blocks, variant, horizon_sessions, inputs, diagnostics, model_order):
    """model_order is the roster the blocks were fit on (caller-owned; no module default)."""
    payload = dict(schema_version=SCHEMA, variant=variant, model_order=list(validate_r33_roster(model_order)),
                   horizon_sessions=int(horizon_sessions), target="daily_pool_centered_excess_return",
                   weighting="each_day_equal", blocks=blocks, inputs=inputs, diagnostics=diagnostics)
    validate_payload(dict(payload, payload_checksum=checksum(payload)))
    payload["payload_checksum"] = checksum(payload)
    return payload


def validate_payload(payload):
    body = {k: v for k, v in payload.items() if k != "payload_checksum"}
    if payload.get("schema_version") != SCHEMA or payload.get("payload_checksum") != checksum(body):
        raise ValueError("r33_calibration_payload_checksum_invalid")
    if payload.get("variant") not in VARIANTS or not is_r33_roster(payload.get("model_order")):
        raise ValueError("r33_calibration_payload_contract_invalid")
    if not isinstance(payload.get("horizon_sessions"), int) or payload["horizon_sessions"] < 1:
        raise ValueError("r33_calibration_horizon_invalid")
    blocks = payload.get("blocks") or []
    if not blocks:
        raise ValueError("r33_calibration_blocks_empty")
    previous = None
    for block in blocks:
        values = (block.get("score_lo"), block.get("score_hi"), block.get("mean_excess"))
        if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in values) or block["score_lo"] > block["score_hi"]:
            raise ValueError("r33_calibration_block_invalid")
        if previous is not None and (block["score_lo"] <= previous["score_hi"] or block["mean_excess"] < previous["mean_excess"]):
            raise ValueError("r33_calibration_blocks_not_monotone")
        previous = block
    return payload


def expected_excess(payload, scores):
    return predict(validate_payload(payload)["blocks"], scores)
