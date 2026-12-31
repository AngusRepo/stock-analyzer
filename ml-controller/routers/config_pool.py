"""
config_pool.py — #28b T3.5 Weekly challenger eval + shadow stability gate

Mirrors Plan A model_pool weekly IC tracker pattern, adapted for
trading:config parameter set.

Weekly Friday 19:30 TW cron (worker side) calls /config_pool/weekly_eval
which:
  1. Fetch champion config (KV trading:config) + challenger (KV
     trading:config:challenger, may be null).
  2. If no challenger → skip (return {status: 'no_challenger'}).
  3. Run replay_period on last N days (Mode A, default lookback=30d calendar)
     with each config as params. Compare paired cost-net daily NAV.
  4. Update Worker D1 config_lifecycle_state via REST (worker admin endpoint)
     + append event to config_lifecycle_events.
  5. Persist a historical diagnostic, not an independent promotion/retirement
     vote. Candidate-specific prospective evidence owns lifecycle decisions.

Threshold / window are resolved by services.config_pool_policy from
trading:config configPool / alphaFramework.configPool with audited defaults.
"""
from __future__ import annotations
import asyncio
import json
import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Optional

import anyio
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from services.alpha_evidence_runner import run_alpha_candidate_evidence, run_parameter_candidate_evidence
from services.alpha_policy_search import load_alpha_outcome_rows
from services.alpha_quality import evaluate_alpha_quality
from services.alpha_quality_policy import resolve_alpha_quality_inputs
from services.config_pool_policy import DEFAULT_CONFIG_POOL_POLICY, ConfigPoolPolicy
from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.market_structure_validation import load_market_structure_rows, validate_market_structure
from services.pg_native_routing import flow_routing_dependency
from services.promotion_service import evaluate_alpha_policy_evidence_gate
from services.worker_config_client import WorkerConfigClientError, worker_fetch

LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)

logger = logging.getLogger(__name__)
router = APIRouter(
    prefix="/config_pool",
    tags=["config_pool"],
    dependencies=[Depends(flow_routing_dependency(("research",)))],
)
PARAMETER_VALIDATION_JOB_NAME = os.environ.get("OPTUNA_JOB_NAME", "optuna-research-sweep").strip() or "optuna-research-sweep"


async def fetch_worker_admin(*args, **kwargs) -> dict:
    try:
        return await worker_fetch(*args, **kwargs)
    except WorkerConfigClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


class WeeklyEvalRequest(BaseModel):
    """Weekly challenger evaluation request body."""
    lookback_days: int = Field(default=DEFAULT_CONFIG_POOL_POLICY.lookback_days, ge=7, le=180)
    apply: bool = Field(default=False, description="If true, apply lifecycle events. Scheduled callers must remain dry-run.")
    confirm: bool = Field(default=False, description="Required with apply=true; scheduled callers must send false.")
    end_date: Optional[str] = None  # default: today TW


class AlphaChallengerRequest(BaseModel):
    sandbox_id: str = Field(..., description="Worker config sandbox id from source=alpha_framework")
    apply: bool = Field(default=False, description="false=dry-run gate only; true=set challenger after PASS")
    confirm: bool = Field(default=False, description="Required with apply=true")
    source: str = Field(default="backtest", pattern="^(backtest)$")
    pbo_source: Optional[str] = Field(default=None, pattern="^(backtest|optuna_l2)$")
    generate_evidence: bool = Field(
        default=False,
        description="Run candidate-specific replay, Monte Carlo, and PBO evidence before challenger gate.",
    )
    start_date: Optional[str] = Field(default=None, description="Backtest start date when generate_evidence=true.")
    end_date: Optional[str] = Field(default=None, description="Backtest end date when generate_evidence=true.")
    initial_capital: float = Field(default=1_000_000, gt=0)
    mc_simulations: int = Field(default=1000, ge=100, le=10000)
    parity_audit: Optional[dict] = Field(default=None)
    evidence: Optional[dict] = Field(
        default=None,
        description="Candidate-specific evidence bundle {candidate_id, backtest, monte_carlo, pbo}.",
    )
    note: Optional[str] = None


class ParameterCandidateValidationChainRequest(BaseModel):
    candidate_ids: list[str] = Field(default_factory=list)
    cadence: Optional[str] = None
    run_date: Optional[str] = None
    run_id: Optional[str] = None
    source: str = "manual"
    metadata: dict[str, Any] = Field(default_factory=dict)
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    lookback_days: int = Field(default=180, ge=30, le=730)
    initial_capital: float = Field(default=1_000_000, gt=0)
    mc_simulations: int = Field(default=1000, ge=100, le=10000)
    limit: int = Field(default=20, ge=1, le=100)
    persist: bool = True


_CONFIG_POOL_ALPHA_CHALLENGER_LOCK = asyncio.Lock()
_CONFIG_POOL_VALIDATION_CHAIN_LOCK = asyncio.Lock()
_CONFIG_POOL_WEEKLY_EVAL_LOCK = asyncio.Lock()


@router.get("/alpha_quality")
async def alpha_quality_report(
    limit: int | None = Query(default=None, ge=100, le=5000),
    min_samples: int | None = Query(default=None, ge=1, le=1000),
    min_bucket_samples: int | None = Query(default=None, ge=1, le=500),
) -> dict:
    """Read-only quality report for realized alpha bucket outcomes."""
    config = await fetch_worker_admin("/api/admin/config")
    resolved = resolve_alpha_quality_inputs(
        config,
        limit=limit,
        min_samples=min_samples,
        min_bucket_samples=min_bucket_samples,
    )
    resolved_limit = resolved["limit"]

    def _load_and_evaluate():
        rows = load_alpha_outcome_rows(limit=resolved_limit)
        return evaluate_alpha_quality(
            rows,
            min_samples=resolved["min_samples"],
            min_bucket_samples=resolved["min_bucket_samples"],
            return_pct_per_r=resolved["return_pct_per_r"],
            direction_correct_fallback_r=resolved["direction_correct_fallback_r"],
        )

    evaluated = await anyio.to_thread.run_sync(_load_and_evaluate)
    return {
        "source": "alpha_quality",
        "limit": resolved_limit,
        "policy_source": "trading:config.alphaFramework.quality",
        "query_overrides": resolved["query_overrides"],
        **evaluated,
    }


@router.get("/market_structure_validation")
async def market_structure_validation_report(
    limit: int = Query(default=1000, ge=100, le=5000),
    min_samples: int = Query(default=30, ge=1, le=1000),
):
    def _load_and_validate():
        rows = load_market_structure_rows(limit=limit)
        return validate_market_structure(rows, min_samples=min_samples)

    validated = await anyio.to_thread.run_sync(_load_and_validate)
    return {
        "source": "market_structure_validation",
        "limit": limit,
        "method": {
            "value_band": "recent volume-weighted price +/- range envelope",
            "purpose": "validate market-structure overlay before using it as a gate",
            "not_intrinsic_value": True,
        },
        **validated,
    }


@router.post("/alpha_challenger")
async def alpha_challenger_gate(req: AlphaChallengerRequest = Body(default=...)):
    """Gate an alpha_framework sandbox before setting it as config challenger.

    This is intentionally not a production promotion endpoint. It only moves a
    verified sandbox candidate into the shadow/challenger slot.
    """
    async with _CONFIG_POOL_ALPHA_CHALLENGER_LOCK:
        return await _alpha_challenger_gate_impl(req)


async def _alpha_challenger_gate_impl(req: AlphaChallengerRequest):
    sandbox = await fetch_worker_admin(f"/api/admin/config/sandbox/{req.sandbox_id}", method="GET")
    if sandbox.get("source") != "alpha_framework":
        return {
            "status": "rejected",
            "reason": "sandbox_source_not_alpha_framework",
            "sandbox_source": sandbox.get("source"),
        }
    candidate_id = _candidate_id_from_sandbox(str(sandbox.get("source") or "alpha_framework"), req.sandbox_id)
    sandbox["id"] = candidate_id
    sandbox["candidate_id"] = candidate_id

    evidence = req.evidence
    if req.generate_evidence:
        if not req.start_date or not req.end_date:
            raise HTTPException(status_code=400, detail="generate_evidence=true requires start_date and end_date")
        baseline_config = await fetch_worker_admin("/api/admin/config", method="GET")
        if not isinstance(baseline_config, dict):
            baseline_config = {}
        from services.position_risk_owner import with_formal_position_risk
        baseline_config = with_formal_position_risk(baseline_config)

        evidence = await anyio.to_thread.run_sync(
            lambda: run_alpha_candidate_evidence(
                sandbox,
                start_date=req.start_date or "",
                end_date=req.end_date or "",
                baseline_config=baseline_config,
                initial_capital=req.initial_capital,
                mc_simulations=req.mc_simulations,
                parity_audit=req.parity_audit,
                alpha_replay_applied=True,
            )
        )

    # Never borrow unrelated latest research or trust an embedded PASS. Both
    # supplied and locally generated packets must bind this candidate and pass
    # the same raw-evidence evaluator. Keep extra producer failures as failures.
    evidence = evidence if isinstance(evidence, dict) else {}
    gate = await anyio.to_thread.run_sync(lambda: evaluate_alpha_policy_evidence_gate(sandbox, evidence))
    producer_gate = evidence.get('gate')
    if req.generate_evidence and isinstance(producer_gate, dict) and producer_gate.get('decision') != 'PASS':
        failures = producer_gate.get('failed_gates') or ['alpha_evidence_producer_not_pass']
        gate.update(decision='FAIL', passed=False,
                    failed_gates=list(dict.fromkeys([*gate.get('failed_gates', []), *failures])))
    if gate.get("decision") != "PASS":
        return {
            "status": "gate_failed",
            "sandbox_id": req.sandbox_id,
            "gate": gate,
            "evidence": evidence,
        }

    if not req.apply:
        return {
            "status": "dry_run",
            "sandbox_id": req.sandbox_id,
            "gate": gate,
            "evidence": evidence,
            "hint": "Set apply=true and confirm=true to move this alpha policy into challenger.",
        }

    if not req.confirm:
        raise HTTPException(status_code=400, detail="apply=true requires confirm=true")

    challenger = await fetch_worker_admin(
        "/api/admin/config/challenger",
        method="POST",
        json_body={
            "sandbox_id": req.sandbox_id,
            "candidate_id": candidate_id,
            "promotion_packet_id": (
                evidence.get("promotion_packet_id")
                if isinstance(evidence, dict) and evidence.get("promotion_packet_id")
                else None
            ),
            "note": req.note or "alpha_framework gate PASS",
            "gate": gate,
            "evidence_packet": {**evidence, "gate": gate, "decision": gate["decision"]},
        },
    )
    return {
        "status": "applied",
        "sandbox_id": req.sandbox_id,
        "gate": gate,
        "evidence": evidence,
        "challenger": challenger,
    }

def _canonical_json(v: Any) -> str:
    """Recursive canonical JSON (RFC 8785 style) — sorts keys at every level.
    Mirrors worker lib/tradingConfig.ts canonicalJson for hash parity."""
    import json as _json
    if v is None or not isinstance(v, (dict, list)):
        return _json.dumps(v)
    if isinstance(v, list):
        return '[' + ','.join(_canonical_json(x) for x in v) + ']'
    keys = sorted(v.keys())
    return '{' + ','.join(f'{_json.dumps(k)}:{_canonical_json(v[k])}' for k in keys) + '}'


def _client_hash(cfg: dict) -> str:
    """Client-side 8-hex-char SHA-256 prefix (mirrors worker hashConfig)."""
    import hashlib
    h = hashlib.sha256(_canonical_json(cfg).encode("utf-8")).digest()
    return h[:4].hex()


def _twdate(dt: Optional[datetime] = None) -> str:
    tw = timezone(timedelta(hours=8))
    return (dt or datetime.now(tw)).strftime("%Y-%m-%d")


def _candidate_id_from_sandbox(source: str, sandbox_id: str) -> str:
    import re

    suffix = sandbox_id.replace("trading:config:sandbox:", "")
    safe_source = re.sub(r"[^A-Za-z0-9:._-]+", "_", str(source or "unknown").strip().lower())
    safe_suffix = re.sub(r"[^A-Za-z0-9:._-]+", "_", suffix)
    return f"parameter:{safe_source}:{safe_suffix}"


def _load_parameter_candidate_rows(candidate_ids: list[str], limit: int) -> list[dict[str, Any]]:
    try:
        if candidate_ids:
            placeholders = ",".join("?" for _ in candidate_ids)
            return LEARNING_D1_CLIENT.query(
                f"""
                SELECT candidate_id, source, config_hash, sandbox_id, cadence, run_id, status,
                       metadata_json, latest_evidence_json, promotion_packet_id, created_at, updated_at
                FROM parameter_candidate_registry
                WHERE candidate_id IN ({placeholders})
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                [*candidate_ids, limit],
            )
        return LEARNING_D1_CLIENT.query(
            """
            SELECT candidate_id, source, config_hash, sandbox_id, cadence, run_id, status,
                   metadata_json, latest_evidence_json, promotion_packet_id, created_at, updated_at
            FROM parameter_candidate_registry
            WHERE status IN ('SHADOW_COLLECTING', 'VALIDATION_BLOCKED', 'APPROVAL_REQUIRED')
            ORDER BY updated_at DESC
            LIMIT ?
            """,
            [limit],
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("[parameter_candidates/validation_chain] registry query failed: %s", exc)
        return []


def _safe_json(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        import json as _json

        parsed = _json.loads(str(raw))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


async def _persist_parameter_candidate_evidence(
    candidate_id: str,
    evidence: dict[str, Any],
    decision: str,
    *,
    source: str = "unknown",
    validation_run_id: str | None = None,
) -> str | None:
    import json as _json
    from services.row_image_sql import mark_row_image_sql

    evidence_type = "candidate_specific_validation"
    promotion_packet_id = (
        f"promotion_packet:{candidate_id}:{int(datetime.now(timezone.utc).timestamp())}"
        if decision == "PASS"
        else None
    )
    status = "PROMOTION_READY" if decision == "PASS" else "VALIDATION_BLOCKED"
    persisted = {
        **evidence,
        "candidate_id": candidate_id,
        "decision": decision,
        "promotion_packet_id": promotion_packet_id,
        "validation_run_id": validation_run_id,
    }
    statements = [
        (
            mark_row_image_sql(
                (
                    "DELETE FROM parameter_candidate_evidence "
                    "WHERE candidate_id = ? AND evidence_type = ? "
                    "AND json_extract(evidence_json, '$.validation_run_id') = ?"
                ),
                op="delete",
                table="parameter_candidate_evidence",
                pk=("id",),
            ),
            [
                candidate_id,
                evidence_type,
                validation_run_id,
            ],
        ),
        (
            (
                        "INSERT INTO parameter_candidate_registry "
                        "(candidate_id, source, status, latest_evidence_json, promotion_packet_id, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, datetime('now')) "
                        "ON CONFLICT(candidate_id) DO NOTHING"
                    ),
            [
                        candidate_id,
                        source or "unknown",
                        status,
                        _json.dumps(persisted, ensure_ascii=False),
                        promotion_packet_id,
                    ],
        ),
        (
            (
                        "INSERT INTO parameter_candidate_evidence "
                        "(candidate_id, evidence_type, decision, evidence_json, promotion_packet_id) "
                        "VALUES (?, ?, ?, ?, ?)"
                    ),
            [
                        candidate_id,
                        evidence_type,
                        decision,
                        _json.dumps(persisted, ensure_ascii=False),
                        promotion_packet_id,
                    ],
        ),
        (
            (
                        "UPDATE parameter_candidate_registry "
                        "SET status = ?, latest_evidence_json = ?, promotion_packet_id = ?, updated_at = datetime('now') "
                        "WHERE candidate_id = ?"
                    ),
            [
                        status,
                        _json.dumps(persisted, ensure_ascii=False),
                        promotion_packet_id,
                        candidate_id,
                    ],
        ),
        (
            (
                        "INSERT INTO parameter_candidate_events "
                        "(candidate_id, event_type, detail_json) VALUES (?, ?, ?)"
                    ),
            [
                        candidate_id,
                        "candidate_specific_validation",
                        _json.dumps({
                            "decision": decision,
                            "status": status,
                            "promotion_packet_id": promotion_packet_id,
                            "validation_run_id": validation_run_id,
                        }, ensure_ascii=False),
                    ],
        ),
    ]
    await anyio.to_thread.run_sync(
        lambda: LEARNING_D1_CLIENT.atomic_batch_execute(statements)
    )
    return promotion_packet_id


async def _record_parameter_candidate_validation_running(
    candidate_id: str,
    *,
    source: str,
    validation_run_id: str | None,
) -> None:
    import json as _json

    statements = [
        (
            (
                "INSERT INTO parameter_candidate_events "
                "(candidate_id, event_type, detail_json) VALUES (?, ?, ?)"
            ),
            [
                candidate_id,
                "candidate_validation_running",
                _json.dumps({
                    "source": source,
                    "validation_run_id": validation_run_id,
                }, ensure_ascii=False),
            ],
        ),
    ]
    await anyio.to_thread.run_sync(
        lambda: LEARNING_D1_CLIENT.atomic_batch_execute(statements)
    )


@router.post("/parameter_candidates/validation_chain/run")
def trigger_parameter_candidates_validation_chain_job(
    req: ParameterCandidateValidationChainRequest = Body(default=ParameterCandidateValidationChainRequest()),
) -> dict:
    """Trigger candidate-specific validation as a Cloud Run Job.

    The synchronous validation route remains useful for local tests and manual
    diagnostics, but production callback closure must not depend on a long HTTP
    request staying open.
    """
    run_id = req.run_id or f"parameter-validation-{int(time.time())}-{uuid.uuid4().hex[:8]}"
    env_overrides = {
        "OPTUNA_JOB_MODE": "parameter_validation",
        "PARAMETER_VALIDATION_RUN_ID": run_id,
        "PARAMETER_VALIDATION_CADENCE": req.cadence or "",
        "PARAMETER_VALIDATION_RUN_DATE": req.run_date or "",
        "PARAMETER_VALIDATION_SOURCE": req.source or "validation_chain_run",
        "PARAMETER_VALIDATION_CANDIDATE_IDS": json.dumps(req.candidate_ids, ensure_ascii=False),
        "PARAMETER_VALIDATION_START_DATE": req.start_date or "",
        "PARAMETER_VALIDATION_END_DATE": req.end_date or "",
        "PARAMETER_VALIDATION_LOOKBACK_DAYS": str(req.lookback_days),
        "PARAMETER_VALIDATION_INITIAL_CAPITAL": str(req.initial_capital),
        "PARAMETER_VALIDATION_MC_SIMULATIONS": str(req.mc_simulations),
        "PARAMETER_VALIDATION_LIMIT": str(req.limit),
        "PARAMETER_VALIDATION_PERSIST": "1" if req.persist else "0",
        "PARAMETER_VALIDATION_METADATA": json.dumps(req.metadata or {}, ensure_ascii=False),
    }
    try:
        from services.cloud_run_jobs_client import CloudRunJobsClient, JobAlreadyRunningError
    except Exception as e:  # noqa: BLE001
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run parameter validation Job client unavailable: {type(e).__name__}: {e}",
        ) from e

    try:
        execution = CloudRunJobsClient(job_name=PARAMETER_VALIDATION_JOB_NAME, require_source_alignment=True).run_job(
            env_overrides=env_overrides,
            reject_if_running=False,
        )
    except JobAlreadyRunningError as e:
        raise HTTPException(
            status_code=409,
            detail={
                "message": f"{PARAMETER_VALIDATION_JOB_NAME} already has an active execution",
                "execution_id": e.execution.execution_id,
                "execution_name": e.execution.execution_name,
                "run_id": run_id,
            },
        ) from e
    except Exception as e:  # noqa: BLE001
        logger.exception("[parameter_candidates/validation_chain/run] failed to trigger Job")
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run parameter validation Job trigger failed: {type(e).__name__}: {e}",
        ) from e

    return {
        "status": "triggered",
        "job": PARAMETER_VALIDATION_JOB_NAME,
        "source": "parameter_candidate_validation",
        "run_id": run_id,
        "execution_id": execution.execution_id,
        "execution_name": execution.execution_name,
        "candidate_ids": req.candidate_ids,
        "message": "parameter candidate validation Job triggered; callback expected",
    }


@router.post("/parameter_candidates/validation_chain")
async def parameter_candidates_validation_chain(
    req: ParameterCandidateValidationChainRequest = Body(default=ParameterCandidateValidationChainRequest()),
) -> dict:
    """Run candidate-specific validation for parameter/config challengers.

    The chain is candidate-specific: same snapshot baseline/challenger replay,
    Mode B backtest, regime-aware Monte Carlo, CSCV rank-logit PBO,
    paired partition walk-forward, and Hansen SPA data-snooping guard. Proxy
    PBO remains proxy_pbo_blocked and cannot create a promotion_packet_id.
    """
    async with _CONFIG_POOL_VALIDATION_CHAIN_LOCK:
        return await _parameter_candidates_validation_chain_impl(req)


async def _parameter_candidates_validation_chain_impl(
    req: ParameterCandidateValidationChainRequest,
) -> dict:
    validation_run_id = req.run_id or f"parameter-validation-{int(time.time())}-{uuid.uuid4().hex[:8]}"
    await fetch_worker_admin("/api/admin/config/parameter-candidates?limit=1", method="GET")
    rows = await anyio.to_thread.run_sync(lambda: _load_parameter_candidate_rows(req.candidate_ids, req.limit))
    if not rows:
        return {
            "status": "NO_CANDIDATE",
            "total": 0,
            "ready": 0,
            "blocked": 0,
            "shadow_stability_only": False,
            "message": "No parameter candidate rows found in D1 registry.",
        }

    from services.research_data_access import resolve_research_end_date

    end_date = await anyio.to_thread.run_sync(
        lambda: resolve_research_end_date(
            kind="backtest_dataset", as_of_date=req.run_date or _twdate(), explicit_end_date=req.end_date,
        )
    )
    start_date = req.start_date or (datetime.fromisoformat(end_date) - timedelta(days=req.lookback_days)).strftime("%Y-%m-%d")
    if start_date > end_date:
        raise HTTPException(status_code=422, detail="parameter_validation_start_after_end")
    baseline_config = await fetch_worker_admin("/api/admin/config", method="GET")
    baseline_config = baseline_config if isinstance(baseline_config, dict) else {}
    from services.position_risk_owner import with_formal_position_risk
    baseline_config = with_formal_position_risk(baseline_config)

    results: list[dict[str, Any]] = []
    for row in rows:
        candidate_id = str(row.get("candidate_id") or "")
        sandbox_id = row.get("sandbox_id")
        source = str(row.get("source") or "")
        await _record_parameter_candidate_validation_running(
            candidate_id,
            source=source,
            validation_run_id=validation_run_id,
        )
        if not sandbox_id:
            results.append({
                "candidate_id": candidate_id,
                "source": source,
                "status": "VALIDATION_BLOCKED",
                "reason": "sandbox_missing_or_non_config_shadow_state",
                "proxy_pbo_blocked": True,
            })
            continue

        try:
            sandbox = await fetch_worker_admin(f"/api/admin/config/sandbox/{sandbox_id}", method="GET")
        except HTTPException as exc:
            results.append({
                "candidate_id": candidate_id,
                "source": source,
                "status": "VALIDATION_BLOCKED",
                "reason": "sandbox_body_unavailable",
                "detail": exc.detail,
                "proxy_pbo_blocked": True,
            })
            continue

        candidate = {
            **sandbox,
            "id": candidate_id,
            "candidate_id": candidate_id,
            "sandbox_id": sandbox_id,
            "metadata": {
                **_safe_json(row.get("metadata_json")),
                "registry": {
                    "cadence": row.get("cadence"),
                    "run_id": row.get("run_id"),
                    "status": row.get("status"),
                    "source": source,
                },
            },
        }
        evidence = await anyio.to_thread.run_sync(
            lambda: run_parameter_candidate_evidence(
                candidate,
                start_date=start_date,
                end_date=end_date,
                baseline_config=baseline_config,
                initial_capital=req.initial_capital,
                mc_simulations=req.mc_simulations,
                parity_audit={"worker_parity": {"decision": "MISSING", "source": "validation_chain"}},
            )
        )
        gate = evidence.get("gate") if isinstance(evidence.get("gate"), dict) else {}
        validation_packet = gate.get("validation_packet") if isinstance(gate.get("validation_packet"), dict) else {}
        pbo_method = (((gate.get("inputs") or {}).get("pbo") or {}).get("method") if isinstance(gate.get("inputs"), dict) else None) \
            or (((evidence.get("pbo") or {}).get("method")) if isinstance(evidence.get("pbo"), dict) else None)
        proxy_pbo_blocked = str(pbo_method or "").lower() != "cscv_rank_logit"
        decision = (
            "PASS"
            if gate.get("decision") == "PASS"
            and validation_packet.get("decision") == "PASS"
            and not proxy_pbo_blocked
            else "FAIL"
        )
        if proxy_pbo_blocked:
            failed = list(gate.get("failed_gates") or [])
            if "proxy_pbo_blocked" not in failed:
                failed.append("proxy_pbo_blocked")
            gate["failed_gates"] = failed
            gate["decision"] = "FAIL"
            gate["passed"] = False
            evidence["gate"] = gate
            decision = "FAIL"

        promotion_packet_id = await _persist_parameter_candidate_evidence(
            candidate_id,
            evidence,
            decision,
            source=source,
            validation_run_id=validation_run_id,
        ) if req.persist else None
        results.append({
            "candidate_id": candidate_id,
            "source": source,
            "status": "PROMOTION_READY" if decision == "PASS" else "VALIDATION_BLOCKED",
            "decision": decision,
            "promotion_packet_id": promotion_packet_id,
            "failed_gates": gate.get("failed_gates") or [],
            "validation_packet_decision": validation_packet.get("decision"),
            "pbo_method": pbo_method,
            "proxy_pbo_blocked": proxy_pbo_blocked,
        })

    ready = sum(1 for item in results if item.get("status") == "PROMOTION_READY")
    blocked = sum(1 for item in results if item.get("status") == "VALIDATION_BLOCKED")
    return {
        "status": "completed",
        "mode": "candidate-specific",
        "start_date": start_date,
        "end_date": end_date,
        "cadence": req.cadence,
        "run_id": req.run_id,
        "validation_run_id": validation_run_id,
        "source": req.source,
        "validation": {
            "backtest": "Mode B paired replay",
            "monte_carlo": "regime-aware block bootstrap",
            "pbo": "cscv_rank_logit",
            "walk_forward": "paired partition walk-forward",
            "data_snooping": "Studentized stationary-bootstrap SPA; full search coverage required",
        },
        "total": len(results),
        "ready": ready,
        "blocked": blocked,
        "results": results,
    }


def _perf_summary(metrics: Any) -> dict:
    """Extract comparable subset from BacktestMetrics dataclass (or dict)."""
    g = lambda k, d=None: getattr(metrics, k, d) if not isinstance(metrics, dict) else metrics.get(k, d)
    def diagnostic(key: str) -> float | None:
        try:
            raw = g(key)
            value = float(raw) if raw is not None else None
            return value if value is not None and math.isfinite(value) else None
        except (TypeError, ValueError, OverflowError):
            return None
    return {
        "sharpe":        diagnostic('sharpe'),
        "win_rate":      diagnostic('win_rate'),
        "max_drawdown":  diagnostic('max_drawdown'),
        "total_trades":  int(g("total_trades") or 0),
        "total_return":  float(g("total_return") or 0.0),
        "profit_factor": diagnostic('profit_factor'),
    }


@router.post("/weekly_eval")
async def weekly_eval(
    req: WeeklyEvalRequest = Body(default=WeeklyEvalRequest()),
    apply_query: Optional[bool] = Query(
        default=None, alias="apply",
        description="URL query override for apply flag. "
                    "When present, overrides body apply (useful for CLI dry-run: "
                    "?apply=false). None = use body value (default).",
    ),
    lookback_query: Optional[int] = Query(
        default=None, alias="lookback_days", ge=7, le=180,
        description="URL query override for lookback_days (same semantic as apply query).",
    ),
):
    """
    Weekly champion vs challenger replay-based comparison. Called by worker
    Friday 19:30 TW cron chain after model promote_check.

    Query params override body for ad-hoc testing:
      ?apply=false          → force dry-run regardless of body
      ?lookback_days=30     → override lookback window
    """
    # Apply query overrides to request object (preserves body as secondary source).
    if apply_query is not None:
        req.apply = apply_query
    if lookback_query is not None:
        req.lookback_days = lookback_query
    if req.apply and not req.confirm:
        raise HTTPException(status_code=400, detail="weekly_eval apply=true requires confirm=true")

    async with _CONFIG_POOL_WEEKLY_EVAL_LOCK:
        return await _weekly_eval_impl(req)


async def _weekly_eval_impl(req: WeeklyEvalRequest):

    from services.backtest_engine import BacktestDataset, replay_period

    # ── 1. Fetch both configs via worker ────────────────────────────────────
    # /api/admin/config returns bare config JSON (legacy endpoint). Hash
    # computed client-side below.
    champion_config = await fetch_worker_admin("/api/admin/config", method="GET")
    if not isinstance(champion_config, dict) or not champion_config:
        raise HTTPException(status_code=502, detail='config_pool_champion_config_unavailable')
    policy = ConfigPoolPolicy.from_config(champion_config)
    champion_hash = _client_hash(champion_config)

    challenger_resp = await fetch_worker_admin("/api/admin/config/challenger?full=1")
    if not challenger_resp.get("challenger"):
        return {
            "status": "no_challenger",
            "message": "No active challenger. Skipped eval.",
        }

    challenger_state = challenger_resp["challenger"]
    challenger_config = challenger_state["config"]
    if not isinstance(challenger_config, dict) or not challenger_config:
        raise HTTPException(status_code=502, detail='config_pool_challenger_config_unavailable')
    challenger_hash = challenger_state["hash"]
    shadow_since = challenger_state["shadow_since"]

    # ── 2. Resolve date range ──────────────────────────────────────────────
    end_date = req.end_date or _twdate()
    start_date = (datetime.fromisoformat(end_date) - timedelta(days=req.lookback_days)).strftime("%Y-%m-%d")

    logger.info(
        f"[config_pool/weekly_eval] range={start_date}~{end_date} "
        f"champion_hash={champion_hash} challenger_hash={challenger_hash} apply={req.apply}"
    )

    # ── 3. Run paired replays (load dataset once, both configs) ────────────
    def _run_paired_replays_sync():
        ds, access = BacktestDataset.load_for_research(
            lane="config_pool.weekly_eval",
            start_date=start_date,
            end_date=end_date,
        )
        # Both arms replay under the one KV-owned position-risk contract (K16a).
        from services.position_risk_owner import load_formal_position_risk, with_formal_position_risk
        position_risk = load_formal_position_risk()
        champ_m = replay_period(
            dataset=ds, start_date=start_date, end_date=end_date,
            params=with_formal_position_risk(champion_config, formal=position_risk), mode="A", initial_capital=1_000_000,
        )
        chall_m = replay_period(
            dataset=ds, start_date=start_date, end_date=end_date,
            params=with_formal_position_risk(challenger_config, formal=position_risk), mode="A", initial_capital=1_000_000,
        )
        p_nav = policy.evaluate(champ_m, chall_m, [
            day for day in ds.trading_days if start_date <= day <= end_date
        ])
        return ds, access, champ_m, chall_m, p_nav

    dataset, data_access, champion_metrics, challenger_metrics, paired_nav = await anyio.to_thread.run_sync(
        _run_paired_replays_sync
    )

    champion_perf = _perf_summary(champion_metrics)
    challenger_perf = _perf_summary(challenger_metrics)
    def delta(key):
        a, b = champion_perf[key], challenger_perf[key]
        return b - a if a is not None and b is not None else None
    sharpe_delta = delta('sharpe')
    win_rate_delta = delta('win_rate')
    max_dd_delta = delta('max_drawdown')

    # ── 4. Fetch previous state to compute consecutive counters ────────────
    prev_state_resp = await fetch_worker_admin("/api/admin/config/challenger/state")
    prev_state = (prev_state_resp.get("state") or {}) if prev_state_resp.get("success") else {}
    consecutive_wins = int(prev_state.get("consecutive_wins", 0))
    consecutive_losses = int(prev_state.get("consecutive_losses", 0))

    # Reset counters if challenger hash changed (new challenger starts fresh)
    if prev_state.get("challenger_hash") and prev_state.get("challenger_hash") != challenger_hash:
        consecutive_wins = 0
        consecutive_losses = 0

    if paired_nav.get('status') == 'invalid':
        raise HTTPException(status_code=422, detail={
            'error': 'config_pool_paired_nav_not_evaluable', 'evidence': paired_nav,
        })
    # Rolling historical replays are not new votes. Keep prior counters only
    # as legacy diagnostics; never accumulate or consume them for an action.
    this_is_win = this_is_loss = False

    # Shadow age
    shadow_age_days = (datetime.now(timezone.utc) - datetime.fromisoformat(shadow_since.replace("Z", "+00:00"))).days

    # ── 5. Decide action ────────────────────────────────────────────────────
    action = paired_nav['action']
    action_reason = paired_nav.get('action_reason') or paired_nav.get('reason', '')

    eval_result = {
        "evaluated_at": datetime.now(timezone.utc).isoformat(),
        "lookback_days": req.lookback_days,
        "start_date": start_date,
        "end_date": end_date,
        "data_access": data_access,
        "champion_hash": champion_hash,
        "challenger_hash": challenger_hash,
        "shadow_since": shadow_since,
        "shadow_age_days": shadow_age_days,
        "policy": policy.to_dict(),
        "paired_nav_evidence": paired_nav,
        "legacy_counters_diagnostic_only": True,
        "champion_perf": champion_perf,
        "challenger_perf": challenger_perf,
        "sharpe_delta": round(sharpe_delta, 4) if sharpe_delta is not None else None,
        "win_rate_delta": round(win_rate_delta, 4) if win_rate_delta is not None else None,
        "max_dd_delta": round(max_dd_delta, 4) if max_dd_delta is not None else None,
        "this_is_win": this_is_win,
        "this_is_loss": this_is_loss,
        "consecutive_wins": consecutive_wins,
        "consecutive_losses": consecutive_losses,
        "action": action,
        "action_reason": action_reason,
        "shadow_stability_only": True,
        "apply": req.apply,
    }

    # ── 6. If apply=true, write state + events + execute action ────────────
    if not req.apply:
        return {"status": "dry_run", **eval_result}

    new_state = {
        "champion_hash": champion_hash,
        "challenger_hash": challenger_hash,
        "champion_perf": champion_perf,
        "challenger_perf": challenger_perf,
        "consecutive_wins": consecutive_wins,
        "consecutive_losses": consecutive_losses,
        "shadow_since": shadow_since,
        "shadow_age_days": shadow_age_days,
        "last_action": action,
        "policy_version": policy.to_dict()['policy_version'],
        "paired_nav_evidence": paired_nav,
    }

    # Write state + event via worker admin (single call bundles both)
    await fetch_worker_admin("/api/admin/config/challenger/eval_commit", method="POST", json_body={
        "state": new_state,
        "event": {
            "event_type": "eval_done",
            "challenger_hash": challenger_hash,
            "champion_hash": champion_hash,
            "sharpe_delta": sharpe_delta,
            "win_rate_delta": win_rate_delta,
            "max_dd_delta": max_dd_delta,
            "detail": eval_result,
        },
    })

    return {"status": "applied", **eval_result}


# ── Card #954 (P1 learning Batch 4): PG-native SQL (additive; D1 unchanged) ──
# Shared writers on `learning.parameter_candidate_registry`:
#   - ml-controller/routers/config_pool.py (954-b4): candidate-scoped INSERT/UPDATE by `candidate_id`
#   - worker/src/lib/gaProductionShadow.ts (954-b4): single-row status UPDATE by `candidate_id`


def build_load_parameter_candidate_rows_by_ids_pg_sql(candidate_id_count: int) -> str:
    if not isinstance(candidate_id_count, int) or candidate_id_count < 1:
        raise ValueError(f"config_pool_invalid_candidate_id_count:{candidate_id_count}")
    placeholders = ", ".join(f"${i}" for i in range(1, candidate_id_count + 1))
    limit_param = f"${candidate_id_count + 1}"
    return (
        "SELECT candidate_id, source, config_hash, sandbox_id, cadence, run_id, status,\n"
        "       metadata_json, latest_evidence_json, promotion_packet_id, created_at, updated_at\n"
        "  FROM learning.parameter_candidate_registry\n"
        f" WHERE candidate_id IN ({placeholders})\n"
        " ORDER BY updated_at DESC NULLS LAST, candidate_id ASC\n"
        f" LIMIT {limit_param}"
    )


LOAD_PARAMETER_CANDIDATE_ROWS_BY_STATUS_PG_SQL = """
SELECT candidate_id, source, config_hash, sandbox_id, cadence, run_id, status,
       metadata_json, latest_evidence_json, promotion_packet_id, created_at, updated_at
  FROM learning.parameter_candidate_registry
 WHERE status IN ('SHADOW_COLLECTING', 'VALIDATION_BLOCKED', 'APPROVAL_REQUIRED')
 ORDER BY updated_at DESC NULLS LAST, status ASC, legacy_rowid ASC
 LIMIT $1
""".strip()

DELETE_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL = """
DELETE FROM learning.parameter_candidate_evidence
 WHERE candidate_id = $1
   AND evidence_type = $2
   AND CASE
         WHEN sv_compat.json_valid(evidence_json)
         THEN evidence_json::jsonb ->> 'validation_run_id'
       END = $3
""".strip()

INSERT_PARAMETER_CANDIDATE_REGISTRY_PG_SQL = """
INSERT INTO learning.parameter_candidate_registry (
  candidate_id, source, status, latest_evidence_json, promotion_packet_id, updated_at
) VALUES ($1, $2, $3, $4, $5, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (candidate_id) DO NOTHING
""".strip()

INSERT_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL = """
INSERT INTO learning.parameter_candidate_evidence (
  candidate_id, evidence_type, decision, evidence_json, promotion_packet_id
) VALUES ($1, $2, $3, $4, $5)
""".strip()

CONFIG_POOL_CANDIDATE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
CONFIG_POOL_CANDIDATE_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:parameter_candidate:' || $1::text, 0))"
)

UPDATE_PARAMETER_CANDIDATE_REGISTRY_PG_SQL = """
UPDATE learning.parameter_candidate_registry
   SET status = $1,
       latest_evidence_json = $2,
       promotion_packet_id = $3,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE candidate_id = $4
""".strip()

INSERT_PARAMETER_CANDIDATE_EVENT_PG_SQL = (
    "INSERT INTO learning.parameter_candidate_events (candidate_id, event_type, detail_json) "
    "VALUES ($1, $2, $3)"
)

RECORD_PARAMETER_CANDIDATE_VALIDATION_RUNNING_PG_SQL = INSERT_PARAMETER_CANDIDATE_EVENT_PG_SQL
