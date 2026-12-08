"""Research A/B arms (C28-11 / KD-10 / KD-11): fold OOF only, never a release candidate.

A research arm retrains one formal family on the cohort's purged folds with one change (a training
option, or a data-side transform) and is compared pairwise with that family's own fold OOF. Unlike
the market-conditioner challengers (app.market_conditioner.LIFECYCLE_SLOTS) an arm:

- never appears in the OOF manifest: not in model_set, not in windows[].challenger_metrics (the
  controller's r33_roster_selection.load_challenger_oof raises on an unknown challenger slot, which
  would fail the whole monthly run), not in the aggregate. Its evidence lives only under
  RESEARCH_PREFIX/<cohort_id>/ in GCS;
- never enters the roster selection S, full-fit, calibration or the candidate bundle;
- runs in its own Modal functions (own container pools), dispatched after the formal fold OOF has
  been published, and waits until the formal full-fit is done (or provably not running), so it
  cannot delay or queue ahead of a formal fold or full-fit;
- fails only itself: every failure or timeout is recorded in its receipt and the report.

Registry: one ResearchArm per alias. To add an arm, add one entry to RESEARCH_ARMS (and, for a data
transform, one function to DATA_TRANSFORMS). Nothing else in the lifecycle has to change.

Trainer side: the arm reaches the fold trainer as payload[PAYLOAD_KEY] (research_arm_spec), merged
over the formal family's own fold payload together with the arm's payload_config. A trainer:
- names its OOF and artifacts with spec["alias"] and writes them under spec["output_prefix"]
  (oof_output_prefix / artifact_folder below), never the formal family's paths;
- applies DATA_TRANSFORMS[spec["data_transform"]] (when set) right after it has loaded the prep,
  where app.market_conditioner.apply_block sits for the market challengers;
- for a market arm (spec["market_arm"], app.research_market_arms) reads the conditioner the runner built from
  the cohort's sealed capture at payload[MARKET_PAYLOAD_KEY] (market_conditioner(payload)).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

SCHEMA = "research-arm-registry-v1"
PAYLOAD_KEY = "research_arm"
# Modal timeout of train_research_arm_gpu / _cpu. The runner starts a fold only when its function's timeout
# (FUNCTION_TIMEOUTS) is left before its deadline, so even an input the runner lost (crash, spawn timeout) ends
# before the deadline.
FUNCTION_TIMEOUT_S = 3600
# GCS: <RESEARCH_PREFIX>/<cohort_id>/... (fold OOF: oof/<cohort_id>/<fold>/<alias>.npz, written by
# app.oof_lineage.save_oof_prediction_artifact with gcs_prefix=<RESEARCH_PREFIX>/<cohort_id>).
RESEARCH_PREFIX = "research_ab"
GPU_FUNCTION = "train_research_arm_gpu"
CPU_FUNCTION = "train_research_arm_cpu"
# TimeXer: its formal R33 folds took 3476-6018 s on an L4 (11/07 cohort), past FUNCTION_TIMEOUT_S.
TIMEXER_FUNCTION = "train_research_arm_timexer"
MODAL_FUNCTIONS = (GPU_FUNCTION, CPU_FUNCTION, TIMEXER_FUNCTION)
FUNCTION_TIMEOUTS = {GPU_FUNCTION: FUNCTION_TIMEOUT_S, CPU_FUNCTION: FUNCTION_TIMEOUT_S, TIMEXER_FUNCTION: 10800}
# Formal families an arm can be based on, and the function family each one runs in.
BASE_FUNCTIONS = {
    "GNN": GPU_FUNCTION, "TabM": GPU_FUNCTION, "PatchTST": GPU_FUNCTION, "iTransformer": GPU_FUNCTION,
    "LightGBM": CPU_FUNCTION, "ExtraTrees": CPU_FUNCTION, "TimeXer": TIMEXER_FUNCTION,
}
# payload key of a market arm's conditioner (app.research_market_arms.conditioner_for); never in the spec, so
# the spec a trainer writes into its metadata stays small.
MARKET_PAYLOAD_KEY = "research_market_conditioner"


def function_timeout_s(function: str) -> int:
    return FUNCTION_TIMEOUTS[function]


@dataclass(frozen=True)
class ResearchArm:
    alias: str                 # OOF model_name of the arm; unique, never a roster or challenger name
    base_model: str            # formal family it retrains (its trainer and fold payload)
    item: str                  # backlog id (C28-10, HL3-3, ...)
    description: str
    compare_to: str = ""       # formal family whose fold OOF is the A side; default base_model
    payload_config: dict = field(default_factory=dict)  # merged over the family's fold payload
    data_transform: str | None = None  # DATA_TRANSFORMS key (data side), applied after prep load
    owner: str = "model"       # "model" | "data": which agent maintains the entry
    market_arm: str | None = None  # W4(a) contract arm (mkt0 / mkt9 / mkt16), app.research_market_arms

    @property
    def modal_function(self) -> str:
        return BASE_FUNCTIONS[self.base_model]

    @property
    def paired_with(self) -> str:
        return self.compare_to or self.base_model


# Model-side arms (C28-10, C28-11 T2 / T3). Data-side arms (T1, T4, KD-10) add entries below.
_ARMS = (
    ResearchArm("GNN_LEAKY", "GNN", "C28-10/NEW-56",
                "GraphSAGE conv2 leaky_relu(0.01) instead of relu (dead-ReLU constant scores)",
                payload_config={"gnn_conv2_activation": "leaky_relu_0.01"}),
    ResearchArm("GNN_SCALEMAD", "GNN", "C28-11 T2/HL3-3",
                "robust scaler: IQR=0 falls back to 1.4826*MAD, then std, before scale=1",
                payload_config={"standardization_scale_fallback": "mad_std"}),
    ResearchArm("TabM_SCALEMAD", "TabM", "C28-11 T2/HL3-3",
                "robust scaler: IQR=0 falls back to 1.4826*MAD, then std, before scale=1",
                payload_config={"standardization_scale_fallback": "mad_std"}),
    ResearchArm("PatchTST_ROBUST", "PatchTST", "C28-11 T3/HL3-2",
                "neuralforecast scaler_type=robust instead of identity (loss off the price level)",
                payload_config={"scaler_type": "robust"}),
    ResearchArm("iTransformer_ROBUST", "iTransformer", "C28-11 T3/HL3-2",
                "neuralforecast scaler_type=robust instead of identity (loss off the price level)",
                payload_config={"scaler_type": "robust"}),
    # Data side (app.research_data_arms). NEW-52 / NEW-70 / NEW-75 are already in the champion prep and
    # NEW-46 has no missing advance_ratio day in the R33 training window, so none of them is an arm.
    # NEW-53 (exclude_etf) left the research registry on 2026-12-06: it is the servable data-variant challenger
    # LightGBM_NOETF (app.variant_challengers, alpha_model_roster.R33_VARIANT_CHALLENGER_BASE).
    ResearchArm("LightGBM_SUSPLABEL", "LightGBM", "C28-11 T1/NEW-54",
                "decision-day suspension excluded; a suspension inside the holding window takes the first "
                "tradable price after resumption (rows the formal prep drops come back)",
                data_transform="suspension_label", owner="data"),
    ResearchArm("LightGBM_ADJTECH", "LightGBM", "C28-11 T4/NEW-73",
                "scale-free technical columns rebuilt from adjusted OHLC",
                data_transform="adjusted_technicals", owner="data"),
    # Market arms (Wei 12/2): the W4(a) contract's arms on the families outside the tabular challengers. Each is
    # paired with its own formal family. iTransformer has no mkt0 (its formal input is close only, so mkt0 is the
    # formal model); TimeXer has no mkt0 for budget (one TimeXer arm is ~9-10 L4-hours: 7 folds of 58-100 min).
    # PatchTST has none: its channels are independent, so an added market channel cannot reach a stock's forecast.
    ResearchArm("GNN_MKT0", "GNN", "C28-11 market/W4a",
                "node features without FEATURES131's two market columns; the date graphs stay formal",
                market_arm="mkt0"),
    ResearchArm("GNN_MKT9", "GNN", "C28-11 market/W4a",
                "node features + 7 sealed-capture market columns (TAIEX, US quotes); the date graphs stay formal",
                market_arm="mkt9"),
    ResearchArm("GNN_MKT16", "GNN", "C28-11 market/W4a",
                "node features + mkt9 + 7 breadth/close/foreign columns; the date graphs stay formal",
                market_arm="mkt16"),
    ResearchArm("iTransformer_MKT9", "iTransformer", "C28-11 market/W4a",
                "9 market variate tokens (advance_ratio, us_sentiment_score + mkt9's 7) beside the stock tokens",
                market_arm="mkt9"),
    ResearchArm("iTransformer_MKT16", "iTransformer", "C28-11 market/W4a",
                "16 market variate tokens (mkt9's 9 + 7 breadth/close/foreign) beside the stock tokens",
                market_arm="mkt16"),
    ResearchArm("TimeXer_MKT9", "TimeXer", "C28-11 market/W4a",
                "exogenous FEATURES131 + 7 sealed-capture market columns (TAIEX, US quotes)",
                market_arm="mkt9"),
    ResearchArm("TimeXer_MKT16", "TimeXer", "C28-11 market/W4a",
                "exogenous FEATURES131 + mkt9's 7 + 7 breadth/close/foreign columns",
                market_arm="mkt16"),
)
RESEARCH_ARMS: dict[str, ResearchArm] = {arm.alias: arm for arm in _ARMS}

# Data-side transforms: name -> callable. Signature is owned by the data side; the fold trainer
# calls it right after the prep is loaded (see module docstring).
DATA_TRANSFORMS: dict[str, Callable[..., Any]] = {}


def _register_data_transforms() -> None:
    from .research_data_arms import TRANSFORMS
    DATA_TRANSFORMS.update(TRANSFORMS)


_register_data_transforms()


def validate_registry(arms: dict[str, ResearchArm] | None = None) -> dict[str, ResearchArm]:
    """Every alias unique (case-insensitive: paths lower-case it), not a roster family or a market
    challenger, based on a known family, and with a registered transform when it names one."""
    from .alpha_model_roster import R33_CHALLENGER_MODELS, SUPPORTED_MODELS
    arms = RESEARCH_ARMS if arms is None else arms
    reserved = {name.lower() for name in (*SUPPORTED_MODELS, *R33_CHALLENGER_MODELS)}
    seen: set[str] = set()
    for alias, arm in arms.items():
        low = alias.lower()
        if alias != arm.alias or low in reserved or low in seen or not alias.replace("_", "").isalnum():
            raise ValueError(f"research_arm_alias_invalid:{alias}")
        seen.add(low)
        if arm.base_model not in BASE_FUNCTIONS or arm.paired_with not in SUPPORTED_MODELS:
            raise ValueError(f"research_arm_base_invalid:{alias}")
        if arm.data_transform is not None and arm.data_transform not in DATA_TRANSFORMS:
            raise ValueError(f"research_arm_transform_unregistered:{alias}:{arm.data_transform}")
        if PAYLOAD_KEY in arm.payload_config or MARKET_PAYLOAD_KEY in arm.payload_config:
            raise ValueError(f"research_arm_payload_key_reserved:{alias}")
        if arm.market_arm is not None:
            from .research_market_arms import validate
            if arm.data_transform is not None or "market_conditioner_arm" in arm.payload_config:
                raise ValueError(f"research_arm_market_combined:{alias}")
            try:
                validate(arm.base_model, arm.market_arm)
            except ValueError as exc:
                raise ValueError(f"research_arm_market_invalid:{alias}:{exc}") from exc
    return arms


def cohort_prefix(cohort_id: str) -> str:
    cohort = str(cohort_id or "").strip()
    if not cohort or "/" in cohort:
        raise ValueError("research_arm_cohort_id_invalid")
    return f"{RESEARCH_PREFIX}/{cohort}"


def research_arm_spec(alias: str, *, cohort_id: str) -> dict[str, Any]:
    """The payload[PAYLOAD_KEY] dict a fold trainer receives."""
    arm = validate_registry()[alias]
    return {"schema_version": SCHEMA, "alias": arm.alias, "base_model": arm.base_model,
            "compare_to": arm.paired_with, "item": arm.item, "data_transform": arm.data_transform,
            "output_prefix": cohort_prefix(cohort_id), **({"market_arm": arm.market_arm} if arm.market_arm else {})}


def arm_payload(fold_payload: dict, alias: str, *, family_payload: dict) -> dict[str, Any]:
    """The formal family's fold payload (fold_payload + family_payload), then the arm's config, a version
    that never equals the family's, and the arm spec. Never mutates its inputs."""
    arm = validate_registry()[alias]
    base_version = str(fold_payload.get("output_model_version") or "")
    if not base_version or not fold_payload.get("cohort_id"):
        raise ValueError("research_arm_fold_payload_invalid")
    version = f"{base_version}-research-{alias.lower()}"
    return {**fold_payload, **family_payload, **arm.payload_config,
            "output_model_version": version, "version": version,
            PAYLOAD_KEY: research_arm_spec(alias, cohort_id=str(fold_payload["cohort_id"]))}


def spec_of(payload: dict | None) -> dict[str, Any] | None:
    """The arm spec of a trainer payload, or None for every formal (and market challenger) run."""
    spec = (payload or {}).get(PAYLOAD_KEY)
    if spec is None:
        return None
    if (not isinstance(spec, dict) or spec.get("schema_version") != SCHEMA or not spec.get("alias")
            or not str(spec.get("output_prefix") or "").startswith(RESEARCH_PREFIX + "/")):
        raise ValueError("research_arm_spec_invalid")
    return spec


def oof_output_prefix(payload: dict | None, default: str) -> str:
    """gcs_prefix for save_oof_prediction_artifact: the arm's research prefix, else the formal default."""
    spec = spec_of(payload)
    return spec["output_prefix"] if spec else default


def oof_model_name(payload: dict | None, default: str) -> str:
    spec = spec_of(payload)
    return spec["alias"] if spec else default


def artifact_folder(payload: dict | None, default: str) -> str:
    """GCS folder of the fold model artifact: <output_prefix>/models/<alias> for an arm."""
    spec = spec_of(payload)
    return f"{spec['output_prefix']}/models/{spec['alias'].lower()}" if spec else default


def data_transform(payload: dict | None) -> Callable[..., Any] | None:
    spec = spec_of(payload)
    name = (spec or {}).get("data_transform")
    if not name:
        return None
    if name not in DATA_TRANSFORMS:
        raise ValueError(f"research_arm_transform_unregistered:{name}")
    return DATA_TRANSFORMS[name]


def market_conditioner(payload: dict | None) -> dict | None:
    """A market arm's conditioner, or None. Only a research payload whose spec names a market arm carries one,
    and that arm must have it: a formal payload with a conditioner or a market arm without one raises."""
    payload = payload or {}
    spec = spec_of(payload)
    conditioner = payload.get(MARKET_PAYLOAD_KEY)
    arm = (spec or {}).get("market_arm")
    if arm is None:
        if conditioner is not None:
            raise ValueError("research_market_conditioner_outside_market_arm")
        return None
    if (not isinstance(conditioner, dict) or conditioner.get("arm") != arm
            or conditioner.get("base_model") != spec.get("base_model")):
        raise ValueError(f"research_market_conditioner_missing:{spec.get('alias')}")
    return conditioner


# Arms the monthly run trains when the payload names none (Wei 2026-12-05, after the tr60-te21 cohort's
# arm_eval): the three research arms with a positive read on the sealed roster (TabM_SCALEMAD swap,
# TimeXer_MKT16 / iTransformer_MKT9 add-ons) and the two ROBUST arms, whose CUDA median failure is fixed. The
# fourth positive read, NOETF, left the registry on 12/06 as the servable variant LightGBM_NOETF. The other arms
# stay registered so an explicit research_arms list can still run them and earlier cohorts' receipts still resolve.
DEFAULT_ARMS = ("TabM_SCALEMAD", "TimeXer_MKT16", "iTransformer_MKT9", "PatchTST_ROBUST", "iTransformer_ROBUST")


def enabled_arms(payload: dict | None) -> list[str]:
    """Arms a walk-forward payload runs: none when research_arms_disabled, else the explicit
    research_arms list (unknown names raise), else DEFAULT_ARMS in registry order."""
    payload = payload or {}
    if payload.get("research_arms_disabled"):
        return []
    arms = validate_registry()
    names = [str(name).strip() for name in (payload.get("research_arms") or []) if str(name).strip()]
    unknown = [name for name in names if name not in arms]
    if unknown:
        raise ValueError("research_arm_unknown:" + ",".join(unknown))
    return list(dict.fromkeys(names)) if names else [name for name in arms if name in DEFAULT_ARMS]


# T5 (NEW-64): the training image's library versions, recorded (never checked) next to the evidence.
RUNTIME_PACKAGES = ("neuralforecast", "torch", "pytorch-lightning", "torch-geometric", "numpy", "pandas",
                    "polars", "scikit-learn", "lightgbm")


def runtime_packages() -> dict[str, str | None]:
    from importlib.metadata import PackageNotFoundError, version
    out: dict[str, str | None] = {}
    for name in RUNTIME_PACKAGES:
        try:
            out[name] = version(name)
        except PackageNotFoundError:
            out[name] = None
    return out


# ------------------------------------------------------------------------------------------ trainer options
# C28-10: GraphSAGE conv2 activation. "relu" is the formal default and is never written into an artifact,
# so a formal artifact keeps its bytes; serving (gnn_batch_runtime) reads architecture.conv2_activation and
# treats a missing key as relu.
GNN_CONV2_ACTIVATIONS = ("relu", "leaky_relu_0.01")
# C28-11 T2 (HL3-3): what replaces a zero IQR. None is the formal behaviour (scale 1).
SCALE_FALLBACKS = ("mad_std",)
SCALE_EPS = 1e-9


def gnn_conv2_activation(payload: dict | None) -> str:
    value = str((payload or {}).get("gnn_conv2_activation") or "relu")
    if value not in GNN_CONV2_ACTIVATIONS:
        raise ValueError(f"gnn_conv2_activation_invalid:{value}")
    return value


def scale_fallback_mode(payload: dict | None) -> str | None:
    value = (payload or {}).get("standardization_scale_fallback")
    if value is None:
        return None
    if value not in SCALE_FALLBACKS:
        raise ValueError(f"standardization_scale_fallback_invalid:{value}")
    return str(value)


def fallback_scales(x_train, medians, scales, mode: str | None):
    """Replace the scale of every column whose IQR is not usable (<= SCALE_EPS or non-finite):
    1.4826 * MAD, else the std, else 1 (a constant column). Only those columns are read.
    Returns (scales, report); mode None returns the scales untouched and no report.
    (An IQR of 0 puts half the mass on one value, so the MAD is usually 0 too and the std decides.)"""
    import numpy as np
    if mode is None:
        return scales, None
    scales = np.asarray(scales, dtype=np.float32).copy()
    bad = np.flatnonzero(~(np.isfinite(scales) & (np.abs(scales) > SCALE_EPS)))
    used: dict[str, list[int]] = {"mad": [], "std": [], "constant": []}
    for col in bad.tolist():
        column = np.asarray(x_train[:, col], dtype=np.float64)
        column = column[np.isfinite(column)]
        mad = float(np.median(np.abs(column - float(medians[col])))) * 1.4826 if column.size else 0.0
        std = float(np.std(column)) if column.size else 0.0
        if mad > SCALE_EPS:
            scales[col], kind = mad, "mad"
        elif std > SCALE_EPS:
            scales[col], kind = std, "std"
        else:
            scales[col], kind = 1.0, "constant"
        used[kind].append(int(col))
    return scales.astype(np.float32), {"mode": mode, "iqr_zero_columns": [int(c) for c in bad.tolist()], **used}
