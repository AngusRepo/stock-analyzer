"""Pure HMM input protocol shared by Controller and Modal (no data or training I/O)."""
from datetime import date
import hashlib
import json
import math
import os

SOURCE = "finlab.taiex_total_index"
VERSION_V2 = "hmm-taiex-fraction-v2"
# v3 drops risk_score_fraction: market_risk.risk_score already contains bias and volatility,
# so feeding it to the HMM double-counts them. Sessions stay gated on verified risk quality.
VERSION_V3 = "hmm-taiex-fraction-v3"
CONTRACT_VERSION_ENV = "HMM_INPUT_CONTRACT_VERSION"
_FEATURES = {
    VERSION_V2: ("return_1d", "return_5d", "risk_score_fraction", "bias_20d_fraction", "abs_return_1d", "realized_vol_3d"),
    VERSION_V3: ("return_1d", "return_5d", "bias_20d_fraction", "abs_return_1d", "realized_vol_3d"),
}
_CONTRACTS = {version: {"version": version, "benchmark": "TAIEX", "source": SOURCE,
            "features": features, "risk_owner": "market-risk-quality-v1",
            "risk_quality_rule":"complete_or_proven_equal_score_bounds", "units": "fraction", "volatility_window": "3_consecutive_price_sessions_ddof0"}
              for version, features in _FEATURES.items()}

SHADOW_VERSION_V4C = "hmm-taiex-v4c-shadow"
SHADOW_VERSION_V4D = "hmm-taiex-v4d-shadow"
SHADOW_VERSION_A3 = "hmm-taiex-a3-shadow"
SHADOW_CANDIDATES = ("v4c", "v4d", "a3")
SHADOW_CANDIDATE_VERSIONS = {
    "v4c": SHADOW_VERSION_V4C,
    "v4d": SHADOW_VERSION_V4D,
    "a3": SHADOW_VERSION_A3,
}
_SHADOW_BASE = {
    "benchmark": "TAIEX",
    "source": SOURCE,
    "risk_owner": "none",
    "covariance_type": "diag",
    "sticky_kappa": 50.0,
    "transmat_prior_formula": "ones(K,K)+eye(K)*sticky_kappa",
    "random_state": 42,
    "n_iter": 300,
    "posterior_threshold": 0.75,
    "confirm_sessions": 2,
    "context_window_sessions": 251,
    "train_start": "2020-05-04",
    "warmup_sessions": 60,
    "min_sessions": 500,
    "expanding": True,
    "refresh_after_days": 28,
    "max_age_days": 35,
    "gates": {
        "min_transmat_diag": 0.80,
        "max_diag_cov_ratio": 100.0,
        "label_agreement_60d_mode": "record_only",
        "fixed_k_no_bic": True,
    },
}
SHADOW_CONTRACTS = {
    SHADOW_VERSION_V4C: {
        **_SHADOW_BASE,
        "version": SHADOW_VERSION_V4C,
        "candidate": "v4c",
        "n_components": 4,
        "features": ("return_20d", "bias_20d", "bias_60d", "downside_vol_20d", "drawdown_60d"),
        "feature_definitions": {
            "return_20d": "close[t]/close[t-20]-1",
            "bias_20d": "close[t]/mean(close[t-19:t+1])-1",
            "bias_60d": "close[t]/mean(close[t-59:t+1])-1",
            "downside_vol_20d": "sqrt(mean(min(r1[t-19:t+1],0)^2))",
            "drawdown_60d": "close[t]/max(close[t-59:t+1])-1",
        },
        "semantic_mapping_version": "v4_med_k4_b60_dd60_dvol20_v1",
    },
    SHADOW_VERSION_V4D: {
        **_SHADOW_BASE,
        "version": SHADOW_VERSION_V4D,
        "candidate": "v4d",
        "n_components": 3,
        "features": ("return_20d", "bias_20d", "bias_60d", "drawdown_60d"),
        "feature_definitions": {
            "return_20d": "close[t]/close[t-20]-1",
            "bias_20d": "close[t]/mean(close[t-19:t+1])-1",
            "bias_60d": "close[t]/mean(close[t-59:t+1])-1",
            "drawdown_60d": "close[t]/max(close[t-59:t+1])-1",
        },
        "semantic_mapping_version": "v4_med_k3_b60_dd60_v1",
    },
    SHADOW_VERSION_A3: {
        **_SHADOW_BASE,
        "version": SHADOW_VERSION_A3,
        "candidate": "a3",
        "n_components": 3,
        "features": ("return_20d", "bias_20d", "bias_60d", "vol_20d", "drawdown_60d"),
        "feature_definitions": {
            "return_20d": "close[t]/close[t-20]-1",
            "bias_20d": "close[t]/mean(close[t-19:t+1])-1",
            "bias_60d": "close[t]/mean(close[t-59:t+1])-1",
            "vol_20d": "std(r1[t-19:t+1],ddof=0)",
            "drawdown_60d": "close[t]/max(close[t-59:t+1])-1",
        },
        "semantic_mapping_version": "v4_med_k3_b60_dd60_vol20_v1",
    },
}

def checksum(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()

CONTRACT_HASHES = {version: checksum(contract) for version, contract in _CONTRACTS.items()}
SHADOW_CONTRACT_HASHES = {version: checksum(contract) for version, contract in SHADOW_CONTRACTS.items()}


def resolve_shadow_version(candidate_or_version):
    key = str(candidate_or_version or "").strip()
    if key in SHADOW_CONTRACTS:
        return key
    lower = key.lower()
    if lower in SHADOW_CANDIDATE_VERSIONS:
        return SHADOW_CANDIDATE_VERSIONS[lower]
    raise ValueError(f"HMM_SHADOW_CONTRACT_UNKNOWN:{candidate_or_version}")


def get_shadow_contract(candidate_or_version):
    return SHADOW_CONTRACTS[resolve_shadow_version(candidate_or_version)]


def shadow_contract_hash(candidate_or_version):
    return SHADOW_CONTRACT_HASHES[resolve_shadow_version(candidate_or_version)]


def _selected_version():
    version = (os.environ.get(CONTRACT_VERSION_ENV) or VERSION_V2).strip()
    if version in SHADOW_CONTRACTS:
        raise ValueError(f"HMM_INPUT_CONTRACT_SHADOW_FORBIDDEN:{version}")
    if version not in _CONTRACTS:
        # A misspelled flag must not silently fall back to another contract.
        raise ValueError(f"HMM_INPUT_CONTRACT_VERSION_UNKNOWN:{version}")
    return version

VERSION = _selected_version()
FEATURES = _FEATURES[VERSION]
CONTRACT = _CONTRACTS[VERSION]
CONTRACT_HASH = CONTRACT_HASHES[VERSION]

def feature_vector(row, features=FEATURES):
    """One HMM feature row in contract order; the single place a history row becomes features."""
    ret = float(row["market_return_1d"])
    values = {"return_1d": ret, "return_5d": float(row["market_return_5d"]), "risk_score_fraction": float(row["risk_score"])/100,
              "bias_20d_fraction": float(row["market_bias_20d"]), "abs_return_1d": abs(ret), "realized_vol_3d": float(row["realized_vol_3d"])}
    return [values[name] for name in features]

def validate_environment(env):
    if not isinstance(env, dict) or env.get("hmm_input_contract") != CONTRACT_HASH:
        raise ValueError("HMM_INPUT_CONTRACT_MISMATCH")
    requested = date.fromisoformat(env["requested_run_date"]).isoformat()
    history = env.get("history")
    if not isinstance(history, dict) or len(history) < 20 or max(history) != requested:
        raise ValueError("HMM_INPUT_HISTORY_INCOMPLETE_OR_STALE")
    if env.get("hmm_input_checksum") != checksum(history):
        raise ValueError("HMM_INPUT_CHECKSUM_MISMATCH")
    for key, row in history.items():
        if date.fromisoformat(key).isoformat() != key or key > requested:
            raise ValueError("HMM_INPUT_FUTURE_DATE")
        if row.get("benchmark_source") != SOURCE or row.get("risk_quality_status") != "score_verified":
            raise ValueError("HMM_INPUT_SOURCE_OR_QUALITY_MISMATCH")
        values = [row.get(k) for k in ("market_return_1d", "market_return_5d", "risk_score", "market_bias_20d", "realized_vol_3d")]
        if any(v is None or isinstance(v, bool) or not math.isfinite(float(v)) for v in values):
            raise ValueError("HMM_INPUT_NONFINITE")
        if not 0 <= float(values[2]) <= 100 or float(values[4]) < 0:
            raise ValueError("HMM_INPUT_RANGE_INVALID")
        if any(abs(float(values[i])) > 1 for i in (0, 1, 3, 4)):
            raise ValueError("HMM_INPUT_FRACTION_UNIT_INVALID")
    return history


def training_input_key(env):
    """Retry identity ignores macro annotations that are not HMM training features."""
    import struct
    history = validate_environment(env)
    digest = hashlib.sha256()
    for day in sorted(history):
        digest.update(day.encode('ascii'))
        digest.update(struct.pack(f'<{len(FEATURES)}d', *feature_vector(history[day])))
    return digest.hexdigest()
