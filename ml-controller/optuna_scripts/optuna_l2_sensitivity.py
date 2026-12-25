"""
optuna_l2_sensitivity.py — 2026-04-20 #28 P7
TPE search over L2 / circuit dims that Mode B now consumes (P2-P5 done).

Bandit dims (5) excluded by design — LinUCB runtime not simulated in Mode B.
Clarification: `adaptive_meta_policy_replay` compares LinUCB / NeuralUCB /
NeuralTS / NeuCB family-routing policies. It is not a substitute for searching
`bandit_loss_thresh_*` or `bandit_max_mult_*` constants; those are evaluated
by the separate read-only LinUCB multiplier replay until this Optuna objective
explicitly consumes that replay evidence.
Remaining 9 Mode-B-consumable dims split into:
  2 circuit (position scale) + 4 night + 3 PF-search
  (PF 90d_weight = 1 - 30d_weight constrained, so 3 search dims cover 4 consumers).
  circuit.bullAlignmentThreshold is retired (Wei 10/29 A2 Q5 / Card #213 D12 / #939):
  P4 no longer triggers on bull alignment and Mode B replay no longer reads it.
  circuit.drawdownHalt and circuit.maxPositionPct are risk-owner limits (Wei 10/28 NEW-H1e,
  Card #132 Q1=A): owned by trading:config (Phase 2 migrates to trading:risk_config),
  excluded from Optuna search via RISK_OWNER_PATHS / UNSEARCHED_PATHS.
  The confidence dims are retired (Wei 10/30, replay aligned to Paper): Paper computes
  a buy confidence threshold but no buy reads it since 06-14 (the L4 sparse BUY
  decides), so the replay has no confidence entry gate. They also feed Paper's sell
  threshold, read only by the EOD ML SELL exit, which has no SELL rows: they come
  back with sellConfThreshold (SELL_COUPLED_CONFIDENCE_PATHS) if SELL rows return.
  SLTP-add and medium scale are retired (Wei 10/30 B): Paper applies neither
  (medium scale stays off while L2_formula.medium_risk_levels is []).
  circuit.sellConfThreshold is retired for now (Wei 10/30): Paper's EOD ML SELL exit
  has had no SELL row to act on since 2026-03-31 (re-checked 2026-12-02: none through
  2026-12-01), so the dimension cannot move the objective of a Paper-faithful replay.

Design citations (see task_plan.md Item #28):
  D3 NSGA-II — Deb et al. (2002) IEEE Trans. Evol. Comp
  D4 log-uniform mults — Bergstra & Bengio (2012) JMLR
  Mode B Kelly sensitivity — Pedersen 2015 "Efficiently Inefficient"

Search space source-of-truth: trading:config.optuna_l2.search_space KV.
This script accepts search_space as input (KV read is caller's responsibility).
DEFAULT_SEARCH_SPACE is seeded fallback for bootstrap — production caller
should override with KV read so Wei can retune ranges without code change.

Live push gate:
  Search completion is not enough to mutate trading:config. KV push requires
  Mode B replay candidate evidence, CSCV rank-logit PBO PASS, and attached
  walk-forward evidence PASS.

Objective (single scalar, optimized with TPE):
  score = sharpe - dd_penalty * max_drawdown
  with dd_penalty configurable (default 2.0).

To use NSGA-II multi-objective (future extension), swap to
`direction=["maximize","minimize"]` and return (sharpe, max_dd) tuple.
"""
from __future__ import annotations

import copy
import hashlib
import json
import logging
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

_CONTROLLER_DIR = Path(__file__).resolve().parent.parent
if str(_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(_CONTROLLER_DIR))


# Default search space - 9 dims (SLTP-add and medium scale retired, Wei 10/30 B; sellConfThreshold and the confidence dims retired, Wei 10/30; circuit.bullAlignmentThreshold retired, Wei 10/29 A2 Q5 / Card #939; circuit.drawdownHalt and circuit.maxPositionPct owned by risk config, Wei 10/28 NEW-H1e / Card #132). Caller (endpoint) should prefer KV override.
# Each entry: name, path (dot-notation into trading:config), type, low, high.
# Ranges sourced from task_plan.md Item #28 with Bergstra (2012) log-uniform
# for mult coefficients, uniform for threshold percentages / scores.
# Paths that no longer drive a decision. Wei 10/30 (B): Paper applies no risk-level
# SL/TP add (it never consumes ml:adaptive_params.sl_tp_override), so the replay
# dropped it and the search must not tune it. medium_risk_scale only acts on the
# levels in L2_formula.medium_risk_levels, which the validator holds at [] (11/24
# stress v2), so neither Paper nor the replay scales by it; re-add the dim when a
# level is enabled. circuit.bullAlignmentThreshold is retired (Wei 10/29 A2 Q5 / Card #939):
# Paper's P4 no longer triggers on bull alignment and the replay no longer reads it.
# Wei 10/30: Paper's only consumer of circuit.sellConfThreshold is the EOD ML SELL
# exit (paperExitTasks.ts), which has had no SELL recommendation to read since
# 2026-03-31; the KV field stays.
# Wei 10/30 (replay aligned to Paper): buyConfThreshold, the accuracy raise
# (lowAccuracyThreshold, drawdownRaisedConf) and the six L2 confidence terms produce
# Paper's buy threshold, which no buy reads (pendingBuyOrchestrator dropped the
# confidence filter on 06-14), and Paper's sell threshold (effectiveSell = clip(
# sellConfThreshold + confidence_delta); P1/P2 raise it to max(effectiveBuy,
# drawdownRaisedConf)), which only the EOD ML SELL exit reads. So they share
# sellConfThreshold's premise: retired while no SELL recommendation exists, and
# restored together with it if SELL rows return. The KV fields stay.
SELL_COUPLED_CONFIDENCE_PATHS = frozenset({
    "circuit.sellConfThreshold",
    "circuit.buyConfThreshold",
    "circuit.lowAccuracyThreshold",
    "circuit.drawdownRaisedConf",
    *(f"L2_formula.confidence_{name}" for name in (
        "risk_mult", "perf_mult", "delta_clip_lo", "delta_clip_hi", "effective_clip_lo", "effective_clip_hi")),
})
RETIRED_PATHS = frozenset({
    *SELL_COUPLED_CONFIDENCE_PATHS,
    *(f"L2_formula.sltp_add_{level}_{side}" for level in ("orange", "red", "black") for side in ("sl", "tp")),
    "L2_formula.medium_risk_scale",
    "circuit.bullAlignmentThreshold",
})
# Risk-owner circuit limits (Wei 10/28 NEW-H1e, Card #132 Q1=A): active in Paper/backtest,
# owned by human risk policy (currently trading:config, migrating to trading:risk_config in Phase 2),
# never searched by Optuna even if a KV-supplied space still lists them.
RISK_OWNER_PATHS = frozenset({
    "circuit.drawdownHalt",
    "circuit.maxPositionPct",
})
UNSEARCHED_PATHS = RETIRED_PATHS | RISK_OWNER_PATHS

DEFAULT_SEARCH_SPACE: list[dict[str, Any]] = [
    # ── circuit.* (2 dims: position scale) ────────────────────────────────
    {"name": "drawdownScaleStart",     "path": "circuit.drawdownScaleStart",     "type": "uniform",     "low": 0.01,  "high": 0.08},
    {"name": "mddMultFloor",           "path": "circuit.mddMultFloor",           "type": "log_uniform", "low": 0.10,  "high": 0.50},

    # ── L2_formula night drop + PF quality (7 dims, 3 PF derived) ─────────
    {"name": "night_drop_severe_pct",     "path": "L2_formula.night_drop_severe_pct",     "type": "uniform", "low": -0.030, "high": -0.005},
    {"name": "night_drop_mild_pct",       "path": "L2_formula.night_drop_mild_pct",       "type": "uniform", "low": -0.020, "high": -0.002},
    {"name": "night_drop_severe_adjust",  "path": "L2_formula.night_drop_severe_adjust",  "type": "uniform", "low": 0.95,   "high": 1.00},
    {"name": "night_drop_mild_adjust",    "path": "L2_formula.night_drop_mild_adjust",    "type": "uniform", "low": 0.97,   "high": 1.00},
    {"name": "pf_quality_30d_weight",     "path": "L2_formula.pf_quality_30d_weight",     "type": "uniform", "low": 0.40,   "high": 0.90},
    {"name": "pf_quality_clip_lo",        "path": "L2_formula.pf_quality_clip_lo",        "type": "uniform", "low": 0.20,   "high": 0.50},
    {"name": "pf_quality_clip_hi",        "path": "L2_formula.pf_quality_clip_hi",        "type": "uniform", "low": 1.30,   "high": 2.50},
]


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class OptunaL2Policy:
    """Runtime-tunable guardrails for L2 Optuna candidate selection."""

    min_trades: int = 5
    dd_penalty: float = 2.0
    pbo_max_candidates: int = 50
    pbo_min_partitions: int = 4

    @classmethod
    def from_env(cls) -> "OptunaL2Policy":
        return cls(
            min_trades=_env_int("OPTUNA_L2_MIN_TRADES", cls.min_trades),
            dd_penalty=_env_float("OPTUNA_L2_DD_PENALTY", cls.dd_penalty),
            pbo_max_candidates=_env_int("OPTUNA_L2_PBO_MAX_CANDIDATES", cls.pbo_max_candidates),
            pbo_min_partitions=_env_int("OPTUNA_L2_PBO_MIN_PARTITIONS", cls.pbo_min_partitions),
        )


def _set_nested(d: dict, path: str, value: Any) -> None:
    """Set d[k1][k2]...[kN] = value for dot-notation `path`; creates intermediate dicts."""
    keys = path.split(".")
    cur = d
    for k in keys[:-1]:
        if k not in cur or not isinstance(cur[k], dict):
            cur[k] = {}
        cur = cur[k]
    cur[keys[-1]] = value


def _suggest(trial: "optuna.Trial", dim: dict[str, Any]) -> Any:
    """Translate a search-space dim descriptor into an Optuna suggestion call."""
    name = dim["name"]
    dim_type = dim["type"]
    lo, hi = dim["low"], dim["high"]
    if dim_type == "uniform":
        return trial.suggest_float(name, lo, hi)
    if dim_type == "log_uniform":
        return trial.suggest_float(name, lo, hi, log=True)
    if dim_type == "int":
        return trial.suggest_int(name, int(lo), int(hi))
    if dim_type == "categorical":
        return trial.suggest_categorical(name, dim["choices"])
    raise ValueError(f"optuna_l2_sensitivity: unsupported search type '{dim_type}'")


def _strategy_returns_by_partition_from_trials(
    trials: list[Any],
    *,
    max_candidates: int | None = None,
    min_partitions: int | None = None,
) -> dict[str, list[float]]:
    """Extract equal-length candidate partition returns for CSCV rank-logit PBO."""
    policy = OptunaL2Policy.from_env()
    max_candidates = max_candidates if max_candidates is not None else policy.pbo_max_candidates
    min_partitions = min_partitions if min_partitions is not None else policy.pbo_min_partitions
    candidates: list[tuple[float, int, list[float]]] = []
    expected_len: int | None = None

    for trial in trials:
        value = getattr(trial, "value", None)
        attrs = getattr(trial, "user_attrs", {}) or {}
        raw_returns = attrs.get("partition_returns")
        if value is None or not isinstance(raw_returns, list):
            continue
        if len(raw_returns) < min_partitions:
            continue
        partition_returns = [float(v) for v in raw_returns]
        if expected_len is None:
            expected_len = len(partition_returns)
        if len(partition_returns) != expected_len:
            continue
        candidates.append((float(value), int(getattr(trial, "number", 0)), partition_returns))

    candidates.sort(key=lambda item: item[0], reverse=True)
    return {
        f"trial_{number}": partition_returns
        for _, number, partition_returns in candidates[:max_candidates]
    }


def _pbo_audit_from_strategy_returns(
    strategy_returns_by_partition: dict[str, list[float]],
) -> dict[str, Any]:
    """Run CSCV rank-logit PBO on Optuna candidate partition returns."""
    from services.pbo_service import _run_cscv_rank_logit_pbo

    result = _run_cscv_rank_logit_pbo(strategy_returns_by_partition)
    pbo_value = 1.0 if not strategy_returns_by_partition else float(result.pbo)
    return {
        "method": result.method,
        "pbo": round(pbo_value, 6),
        "go_live_verdict": result.go_live_verdict,
        "verdict_reason": result.verdict_reason,
        "n_partitions": result.n_partitions,
        "n_combinations": result.n_combinations,
        "n_candidates": len(strategy_returns_by_partition),
        "oos_mean_return": round(float(result.oos_mean_return), 6),
        "degradation": round(float(result.degradation), 6),
        "selected_strategy_counts": result.selected_strategy_counts,
    }


def _l2_push_allowed(
    *,
    push_kv: bool,
    dry_run: bool,
    best_params_nested: dict[str, Any] | None,
    pbo_audit: dict[str, Any] | None,
    walk_forward_evidence: dict[str, Any] | None = None,
    require_walk_forward: bool = True,
) -> bool:
    return not _l2_push_blockers(
        push_kv=push_kv,
        dry_run=dry_run,
        best_params_nested=best_params_nested,
        pbo_audit=pbo_audit,
        walk_forward_evidence=walk_forward_evidence,
        require_walk_forward=require_walk_forward,
    )


def _walk_forward_evidence_passed(walk_forward_evidence: dict[str, Any] | None) -> bool:
    if not isinstance(walk_forward_evidence, dict) or not walk_forward_evidence:
        return False
    decision = str(walk_forward_evidence.get("decision") or walk_forward_evidence.get("status") or "").upper()
    return bool(
        walk_forward_evidence.get("passed")
        or walk_forward_evidence.get("gate_pass")
        or decision == "PASS"
    )


def _l2_push_blockers(
    *,
    push_kv: bool,
    dry_run: bool,
    best_params_nested: dict[str, Any] | None,
    pbo_audit: dict[str, Any] | None,
    walk_forward_evidence: dict[str, Any] | None = None,
    require_walk_forward: bool = True,
) -> list[str]:
    blockers: list[str] = []
    if not push_kv or dry_run or not best_params_nested:
        if not push_kv:
            blockers.append("push_kv_disabled")
        if dry_run:
            blockers.append("dry_run")
        if not best_params_nested:
            blockers.append("best_params_missing")
        return blockers
    if str((pbo_audit or {}).get("go_live_verdict") or "").upper() != "PASS":
        blockers.append("pbo_audit_not_passed")
    if require_walk_forward and not _walk_forward_evidence_passed(walk_forward_evidence):
        blockers.append("walk_forward_evidence_not_passed")
    return blockers


def _score_l2_trial(
    *,
    sharpe: float,
    max_drawdown: float,
    n_trades: int,
    policy: OptunaL2Policy,
) -> float:
    """Score a Mode B replay trial with policy-driven guardrails."""
    if n_trades < policy.min_trades:
        return -1.0
    return sharpe - policy.dd_penalty * max_drawdown


def run_l2_sensitivity_search(
    search_space: Optional[list[dict[str, Any]]],
    start_date: str,
    end_date: str,
    baseline_config: dict,
    n_trials: int = 50,
    dd_penalty: float | None = None,
    initial_capital: float = 1_000_000.0,
    sampler_name: str = "tpe",
    seed: int = 42,
    policy: OptunaL2Policy | None = None,
    corporate_history: bool = True,
) -> dict[str, Any]:
    """NSGA-II (or TPE) search over L2 dims against Mode B replay.

    Args:
        search_space: list of dim descriptors; None → DEFAULT_SEARCH_SPACE.
            When production-driven, caller reads trading:config.optuna_l2.search_space
            from KV and passes it here (D4 citation — no code change to retune).
        start_date / end_date: backtest replay period (inclusive).
        baseline_config: full trading:config snapshot — trial params override
            leaves into a deep copy each iteration.
        n_trials: total trials (50 for sanity, 200-300 for full search).
        dd_penalty: single-objective weight; score = sharpe - dd_penalty * max_dd.
        sampler_name: must be 'tpe'. NSGA-II is reserved for a separate,
            genuinely multi-objective study; it is forbidden on this scalar route.
        seed: deterministic trial sequence. M14 discipline.

    Returns dict:
        best_value, best_params (flat), best_params_nested (trading:config shape),
        n_trials, all_trials (audit).
    """
    import optuna  # lazy; Cloud Run image has it
    optuna.logging.set_verbosity(optuna.logging.WARNING)

    policy = policy or OptunaL2Policy.from_env()
    if dd_penalty is not None:
        policy = OptunaL2Policy(
            min_trades=policy.min_trades,
            dd_penalty=float(dd_penalty),
            pbo_max_candidates=policy.pbo_max_candidates,
            pbo_min_partitions=policy.pbo_min_partitions,
        )

    # A KV-supplied space may still carry a retired or risk-owned dimension; filter both out.
    space = [dim for dim in (search_space or DEFAULT_SEARCH_SPACE) if dim.get("path") not in UNSEARCHED_PATHS]
    if not space:
        raise ValueError("run_l2_sensitivity_search: empty search_space")
    from services.position_risk_owner import require_position_risk_contract
    require_position_risk_contract(baseline_config)

    # Mode B objective — import lazily so unit-test stubs can intercept
    from services.backtest_engine import replay_period, BacktestDataset, FeeParams  # type: ignore
    from dataclasses import asdict

    # Load dataset ONCE outside objective — D6 pattern. Replay loop + D1 query
    # per trial would be N+1 disaster (200+ trials × 580+ days). Module docstring
    # on replay_period_loading spells this out.
    logger.info(f"[L2 Optuna] Loading BacktestDataset {start_date}~{end_date}")
    dataset, data_access = BacktestDataset.load_for_research(
        lane="optuna.l2_sensitivity",
        start_date=start_date,
        end_date=end_date,
        business_date=end_date,
        mode="snapshot",
        corporate_history=corporate_history,
    )
    if data_access.get("source") != "snapshot":
        raise RuntimeError("optuna_l2_requires_immutable_snapshot")
    # A corporate gap would otherwise fail every trial into the -1e9 floor.
    from services.research_corporate_preflight import require_corporate_coverage
    require_corporate_coverage(dataset, start_date, end_date)
    logger.info(f"[L2 Optuna] Dataset loaded, starting {n_trials} trials")

    def objective(trial: "optuna.Trial") -> float:
        # Deep-copy baseline so trial overrides don't leak
        params = copy.deepcopy(baseline_config or {})
        flat: dict[str, Any] = {}
        for dim in space:
            v = _suggest(trial, dim)
            flat[dim["name"]] = v
            _set_nested(params, dim["path"], v)

        # PF 90d_weight constraint: if 30d_weight suggested, derive 90d = 1 - 30d
        if "pf_quality_30d_weight" in flat:
            _set_nested(params, "L2_formula.pf_quality_90d_weight", 1.0 - flat["pf_quality_30d_weight"])

        try:
            result = replay_period(
                dataset=dataset,
                start_date=start_date,
                end_date=end_date,
                params=params,
                mode="B",
                initial_capital=initial_capital,
            )
        except Exception as e:
            from services.research_corporate_preflight import is_corporate_data_error
            if is_corporate_data_error(e):
                raise  # missing corporate evidence is never a fitness score
            trial.set_user_attr("replay_error", type(e).__name__)
            logger.warning(f"[L2 Optuna] trial {trial.number} replay crashed: {e}")
            return -1e9

        # replay_period returns BacktestMetrics dataclass, not dict.
        sharpe   = float(getattr(result, "sharpe", None) or 0.0)
        max_dd   = float(getattr(result, "max_drawdown", 0.0) or 0.0)
        n_trades = int(getattr(result, "total_trades", 0) or 0)
        partition_returns = getattr(result, "partition_returns", None) or []

        # Min-trade guard — avoid rewarding "no-trade high-sharpe" degenerate solutions
        if n_trades < policy.min_trades:
            logger.info(f"[L2 Optuna] trial {trial.number} only {n_trades} trades → penalized")

        score = _score_l2_trial(
            sharpe=sharpe,
            max_drawdown=max_dd,
            n_trades=n_trades,
            policy=policy,
        )
        trial.set_user_attr("partition_returns", partition_returns)
        trial.set_user_attr("sharpe", sharpe)
        trial.set_user_attr("n_trades", n_trades)
        logger.info(
            f"[L2 Optuna] trial {trial.number} sharpe={sharpe:.3f} "
            f"dd={max_dd:.3f} trades={n_trades} score={score:.3f}"
        )
        return score

    if sampler_name != "tpe":
        raise ValueError("optuna_l2_scalar_objective_requires_tpe")
    sampler = optuna.samplers.TPESampler(seed=seed, multivariate=True)

    study = optuna.create_study(
        direction="maximize",
        sampler=sampler,
        study_name="l2_sensitivity",
    )
    from services.research_study_capture import recorded_optimize
    recorded_optimize(study, objective, n_trials=n_trials, show_progress_bar=False,
        ledger_context={'data_snapshot':data_access, 'search_window':[start_date,end_date],
            'evaluation_scope':'optimization',
            'cost':asdict(FeeParams.from_trading_config(baseline_config)), 'search_space':space,
            'gaps':['mode_b_prediction_inputs_not_sealed']})

    best = study.best_trial

    # Reconstruct nested form for KV push (trading:config shape)
    nested: dict[str, Any] = {}
    for dim in space:
        if dim["name"] in best.params:
            _set_nested(nested, dim["path"], best.params[dim["name"]])
    # Apply PF constraint again in nested payload
    if "pf_quality_30d_weight" in best.params:
        _set_nested(nested, "L2_formula.pf_quality_90d_weight",
                    1.0 - best.params["pf_quality_30d_weight"])

    strategy_returns_by_partition = _strategy_returns_by_partition_from_trials(
        study.trials,
        max_candidates=policy.pbo_max_candidates,
        min_partitions=policy.pbo_min_partitions,
    )
    pbo_audit = _pbo_audit_from_strategy_returns(strategy_returns_by_partition)
    trial_sharpes = [
        round(float(trial.user_attrs["sharpe"]), 12)
        for trial in sorted(study.trials, key=lambda item: item.number)
        if trial.value is not None and trial.user_attrs.get("sharpe") is not None
    ]
    trial_payload = json.dumps(trial_sharpes, separators=(",", ":"), allow_nan=False)
    trial_checksum = hashlib.sha256(trial_payload.encode("utf-8")).hexdigest()
    optimizer_evidence = {
        "trial_sharpe_distribution": trial_sharpes,
        "effective_trials": len(trial_sharpes),
        "trial_distribution_lineage": {
            "artifact_id": f"optuna-l2-trials-{trial_checksum[:40]}",
            "payload_checksum": trial_checksum,
            "as_of_date": end_date,
            "pit_fenced": True,
            "dataset_snapshot": data_access,
            "sampler": sampler_name,
            "seed": seed,
            "effective_trials_policy": "all_completed_trials_conservative_upper_bound",
        },
    }

    return {
        "best_value": best.value,
        "best_params": dict(best.params),
        "best_params_nested": nested,
        "n_trials": len(study.trials),
        "strategy_returns_by_partition": strategy_returns_by_partition,
        "pbo_audit": pbo_audit,
        "optimizer_evidence": optimizer_evidence,
        "data_access": data_access,
        "policy": {
            "min_trades": policy.min_trades,
            "dd_penalty": policy.dd_penalty,
            "pbo_max_candidates": policy.pbo_max_candidates,
            "pbo_min_partitions": policy.pbo_min_partitions,
        },
        "research_ledger_run_key": study.user_attrs.get("research_ledger_run_key"),
        "all_trials": [
            {
                "number": t.number,
                "value": t.value,
                "params": dict(t.params),
                "partition_returns": t.user_attrs.get("partition_returns"),
            }
            for t in study.trials if t.value is not None
        ],
    }
