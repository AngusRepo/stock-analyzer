"""Bounded shadow HMM v4 maintenance (board#733 S4).

Strictly isolated from production serving (`market_regime/`):
- Controlled by `market_regime_shadow_v4/maintenance-policy.json` (no-op when absent or mismatched).
- Enforces 4 admission gates (Gate 1 min transmat diag >= 0.80, Gate 2 diag cov ratio <= 100,
  Gate 3 60d effective label agreement record-only per Q3, Gate 4 fixed K / no BIC).
- Write-once (`if_generation_match=0`) under `market_regime_shadow_v4/<candidate>/versions/<token>/`.
- On gate failure, preserves existing active shadow model and writes a `gate_failed` receipt.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from typing import Any, Callable, Mapping
import uuid

import numpy as np

from .hmm_input_contract import (
    SHADOW_CANDIDATES,
    SHADOW_CONTRACT_HASHES,
    get_shadow_contract,
    shadow_contract_hash,
)
from .regime_v4 import (
    REGIME_LABELS,
    SHADOW_GCS_PREFIX,
    V4FittedModel,
    apply_hysteresis,
    features_v4,
    filter_posterior,
    fit_v4,
    load_shadow_v4_from_gcs,
    valid_feature_rows,
    validate_v4_market_env,
)

SHADOW_POLICY_PATH = f"{SHADOW_GCS_PREFIX}/maintenance-policy.json"
SHADOW_LEASE_PATH = f"{SHADOW_GCS_PREFIX}/maintenance-lease.json"
SHADOW_POLICY_SCHEMA = "hmm-shadow-v4-maintenance-policy-v1"
SHADOW_REFRESH_AFTER_DAYS = 28
SHADOW_MAX_AGE_DAYS = 35
SHADOW_MAX_ATTEMPTS = 2
SHADOW_LEASE_SECONDS = 600  # Exceeds Modal function's hard 300-second timeout.


def _assert_shadow_path(path: str) -> str:
    normalized = str(path or "").lstrip("/")
    if not normalized.startswith(f"{SHADOW_GCS_PREFIX}/") or normalized.startswith("market_regime/"):
        raise ValueError(f"HMM_SHADOW_V4_FORBIDDEN_WRITE_PATH:{normalized}")
    return normalized


def _parse_ts(value: Any) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("HMM_SHADOW_V4_CLOCK_UNZONED")
    return parsed.astimezone(timezone.utc)


def _read_json(bucket: Any, name: str) -> tuple[Any, int]:
    from google.api_core.exceptions import NotFound

    blob = bucket.blob(_assert_shadow_path(name))
    try:
        blob.reload()
        generation = int(blob.generation)
        raw = blob.download_as_bytes(if_generation_match=generation)
        return json.loads(raw), generation
    except NotFound:
        return None, 0


def _write_json(bucket: Any, name: str, value: Any, generation: int) -> int:
    safe_path = _assert_shadow_path(name)
    blob = bucket.blob(safe_path)
    blob.upload_from_string(
        json.dumps(value, sort_keys=True, allow_nan=False),
        content_type="application/json",
        if_generation_match=generation,
    )
    return int(getattr(blob, "generation", generation + 1) or (generation + 1))


def validate_shadow_policy(
    policy: Any,
    *,
    candidates: tuple[str, ...] | list[str] = SHADOW_CANDIDATES,
) -> tuple[bool, str]:
    """Return `(ok, reason)`. Missing or mismatched policy is always a safe no-op."""
    if not isinstance(policy, dict):
        return False, "policy_missing"
    if policy.get("schema_version") != SHADOW_POLICY_SCHEMA:
        return False, "policy_schema_mismatch"
    if policy.get("enabled") is not True:
        return False, "policy_disabled"
    if policy.get("approved_by") != "Wei":
        return False, "policy_not_approved_by_wei"
    if not str(policy.get("approval_ref") or "").strip():
        return False, "policy_approval_ref_missing"
    if policy.get("target_prefix") != SHADOW_GCS_PREFIX:
        return False, "policy_target_prefix_mismatch"
    if policy.get("refresh_after_days") != SHADOW_REFRESH_AFTER_DAYS:
        return False, "policy_refresh_after_days_mismatch"
    if policy.get("max_age_days") != SHADOW_MAX_AGE_DAYS:
        return False, "policy_max_age_days_mismatch"
    if policy.get("max_attempts_per_input") != SHADOW_MAX_ATTEMPTS:
        return False, "policy_max_attempts_mismatch"
    if "gate3_min_agreement" in policy or policy.get("gate3_mode") not in (None, "record_only"):
        return False, "policy_gate3_enforce_forbidden_during_shadow"
    contracts = policy.get("contracts")
    if not isinstance(contracts, dict):
        return False, "policy_contracts_missing"
    for cand in candidates:
        contract = get_shadow_contract(cand)
        expected_hash = SHADOW_CONTRACT_HASHES[contract["version"]]
        actual_hash = contracts.get(cand) or contracts.get(contract["version"])
        if actual_hash != expected_hash:
            return False, f"policy_contract_hash_mismatch:{cand}"
    return True, "ok"


def shadow_model_fresh(metadata: Any, *, as_of: datetime, contract_hash: str) -> bool:
    try:
        if not isinstance(metadata, dict):
            return False
        if metadata.get("contract_hash") != contract_hash:
            return False
        if not str(metadata.get("artifact_generation") or "").isdigit():
            return False
        age = as_of - _parse_ts(metadata["trained_at"])
        return timedelta(0) <= age <= timedelta(days=SHADOW_MAX_AGE_DAYS)
    except (ValueError, TypeError, KeyError, OverflowError):
        return False


def shadow_refresh_due(
    metadata: Any,
    *,
    now: datetime,
    required_until: datetime,
    contract_hash: str,
) -> bool:
    if required_until < now:
        raise ValueError("HMM_SHADOW_V4_COVERAGE_IN_PAST")
    if not shadow_model_fresh(metadata, as_of=now, contract_hash=contract_hash):
        return True
    if not shadow_model_fresh(metadata, as_of=required_until, contract_hash=contract_hash):
        return True
    age = now - _parse_ts(metadata["trained_at"])
    return age >= timedelta(days=SHADOW_REFRESH_AFTER_DAYS)


def _extract_diag_variances(covars: np.ndarray) -> np.ndarray:
    arr = np.asarray(covars, dtype=np.float64)
    if arr.ndim == 3:
        return np.array([np.diag(c) for c in arr], dtype=np.float64)
    if arr.ndim == 2:
        return arr
    raise ValueError(f"HMM_SHADOW_V4_UNEXPECTED_COVARS_SHAPE:{arr.shape}")


def _simulate_window_effective(
    fitted: V4FittedModel,
    valid_features: np.ndarray,
    contract: Mapping[str, Any],
    *,
    window_days: int = 60,
) -> list[str]:
    total = len(valid_features)
    start = max(0, total - window_days)
    posteriors = [filter_posterior(fitted, valid_features[: idx + 1]) for idx in range(start, total)]
    if not posteriors:
        return []
    first_raw = max(REGIME_LABELS, key=lambda label: posteriors[0][label])
    eff = [first_raw]
    pending_label: str | None = None
    confirm_count = 0
    for surf in posteriors[1:]:
        step = apply_hysteresis(
            eff[-1],
            [surf],
            contract,
            prev_pending_label=pending_label,
            prev_confirm_count=confirm_count,
        )
        eff.append(step["effective_label"])
        pending_label = step["pending_label"]
        confirm_count = step["confirm_count"]
    return eff


def evaluate_shadow_gates(
    fitted: V4FittedModel,
    valid_features: np.ndarray,
    contract: Mapping[str, Any],
    *,
    old_fitted: V4FittedModel | None = None,
    gate3_min_agreement: float | None = None,
) -> dict[str, Any]:
    """Evaluate all 4 AQ-3 gates + numerical health checks for a shadow candidate."""
    gate_cfg = contract["gates"]
    model = fitted.model

    # Basic numerical integrity (mirrors hmm_maintenance.validate_candidate)
    converged = bool(getattr(getattr(model, "monitor_", None), "converged", True))
    transmat = np.asarray(model.transmat_, dtype=np.float64)
    startprob = np.asarray(model.startprob_, dtype=np.float64)
    Z_tail = (valid_features[-int(contract["context_window_sessions"]) :] - fitted.mu) / fitted.sd
    posterior = np.asarray(model.predict_proba(Z_tail), dtype=np.float64)

    probs_valid = True
    for mat in (posterior, transmat, startprob):
        if not np.isfinite(mat).all() or (mat < 0.0).any() or not np.allclose(mat.sum(axis=-1), 1.0, atol=1e-5):
            probs_valid = False
            break

    # Gate 1: min(diag(transmat_)) >= 0.80
    diag_t = np.diag(transmat)
    min_diag = float(np.min(diag_t)) if len(diag_t) else float("nan")
    g1_thresh = float(gate_cfg["min_transmat_diag"])
    g1_pass = bool(np.isfinite(min_diag) and min_diag >= g1_thresh)

    # Gate 2: diag covariance max/min variance ratio <= 100
    g2_thresh = float(gate_cfg["max_diag_cov_ratio"])
    try:
        diag_vars = _extract_diag_variances(model.covars_)
        if not np.isfinite(diag_vars).all() or (diag_vars <= 0.0).any():
            max_cov_ratio = float("inf")
            g2_pass = False
        else:
            ratios = [float(np.max(row) / np.min(row)) for row in diag_vars]
            max_cov_ratio = float(max(ratios))
            g2_pass = bool(np.isfinite(max_cov_ratio) and max_cov_ratio <= g2_thresh)
    except ValueError:
        max_cov_ratio = float("inf")
        g2_pass = False

    # Gate 3: 60d effective label agreement (Q3: record_only by default during shadow)
    g3_mode = "enforce" if gate3_min_agreement is not None else str(gate_cfg["label_agreement_60d_mode"])
    agreement_rate: float | None = None
    agreement_days = 0
    if old_fitted is not None:
        old_eff = _simulate_window_effective(old_fitted, valid_features, contract, window_days=60)
        new_eff = _simulate_window_effective(fitted, valid_features, contract, window_days=60)
        agreement_days = min(len(old_eff), len(new_eff))
        if agreement_days > 0:
            matches = sum(1 for a, b in zip(old_eff[-agreement_days:], new_eff[-agreement_days:]) if a == b)
            agreement_rate = round(matches / agreement_days, 6)
    if g3_mode == "enforce" and gate3_min_agreement is not None:
        g3_pass = agreement_rate is None or agreement_rate >= float(gate3_min_agreement)
    else:
        g3_pass = True

    # Gate 4: fixed K, no BIC, diag covariance
    expected_k = int(contract["n_components"])
    actual_k = int(getattr(model, "n_components", -1))
    actual_cov = str(getattr(model, "covariance_type", ""))
    bic_used = bool(getattr(fitted, "bic_used", False))
    g4_pass = bool(actual_k == expected_k and not bic_used and actual_cov == "diag")

    all_passed = bool(converged and probs_valid and g1_pass and g2_pass and g3_pass and g4_pass)
    failed_gates = []
    if not converged:
        failed_gates.append("not_converged")
    if not probs_valid:
        failed_gates.append("probabilities_invalid")
    if not g1_pass:
        failed_gates.append("gate1_min_transmat_diag")
    if not g2_pass:
        failed_gates.append("gate2_max_diag_cov_ratio")
    if not g3_pass:
        failed_gates.append("gate3_label_agreement_60d")
    if not g4_pass:
        failed_gates.append("gate4_fixed_k_no_bic")

    return {
        "passed": all_passed,
        "failed_gates": failed_gates,
        "converged": converged,
        "probabilities_valid": probs_valid,
        "gate1_min_transmat_diag": {
            "passed": g1_pass,
            "value": round(min_diag, 6) if np.isfinite(min_diag) else None,
            "threshold": g1_thresh,
        },
        "gate2_max_diag_cov_ratio": {
            "passed": g2_pass,
            "value": round(max_cov_ratio, 4) if np.isfinite(max_cov_ratio) else None,
            "threshold": g2_thresh,
        },
        "gate3_label_agreement_60d": {
            "passed": g3_pass,
            "mode": g3_mode,
            "agreement_rate": agreement_rate,
            "window_days": agreement_days,
            "threshold": gate3_min_agreement,
        },
        "gate4_fixed_k_no_bic": {
            "passed": g4_pass,
            "expected_k": expected_k,
            "actual_k": actual_k,
            "covariance_type": actual_cov,
            "bic_used": bic_used,
        },
    }


def _training_input_key(candidate: str, contract_hash: str, input_checksum: str) -> str:
    raw = f"{candidate}:{contract_hash}:{input_checksum}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def maintain_shadow_v4(
    payload: dict[str, Any],
    *,
    bucket: Any = None,
    clock: Callable[[], datetime] | None = None,
    fit_fn: Callable[[np.ndarray, Mapping[str, Any], str], V4FittedModel] | None = None,
    min_sessions: int | None = None,
) -> dict[str, Any]:
    """Fit & gate-admit shadow v4 candidate models under `market_regime_shadow_v4/` only."""
    from google.api_core.exceptions import PreconditionFailed
    import joblib
    from .model_store import _get_bucket

    bkt = bucket or _get_bucket()
    if bkt is None:
        raise RuntimeError("HMM_SHADOW_V4_STORAGE_UNAVAILABLE")

    now_fn = clock or (lambda: datetime.now(timezone.utc))
    now = now_fn()

    requested_candidates = tuple(payload.get("candidates") or SHADOW_CANDIDATES)
    for cand in requested_candidates:
        get_shadow_contract(cand)

    policy, _ = _read_json(bkt, SHADOW_POLICY_PATH)
    policy_ok, policy_reason = validate_shadow_policy(policy, candidates=requested_candidates)
    if not policy_ok:
        if policy_reason == "policy_gate3_enforce_forbidden_during_shadow":
            raise ValueError("HMM_SHADOW_V4_POLICY_GATE3_ENFORCE_FORBIDDEN_DURING_SHADOW")
        return {
            "status": "noop",
            "reason": policy_reason,
            "training_calls": 0,
            "candidates": {},
        }

    env = validate_v4_market_env(payload.get("market_env"))
    required_until = _parse_ts(payload.get("required_until") or (now + timedelta(days=1)).isoformat())
    if required_until < now or required_until > now + timedelta(days=SHADOW_MAX_AGE_DAYS):
        raise ValueError("HMM_SHADOW_V4_CLOCK_INVALID")
    if payload.get("mode") != "live":
        raise ValueError("HMM_SHADOW_V4_REQUIRES_LIVE_INPUT")

    lease, lease_generation = _read_json(bkt, SHADOW_LEASE_PATH)
    if lease and _parse_ts(lease["expires_at"]) > now:
        return {"status": "running", "training_calls": 0, "candidates": {}}

    lease_token = uuid.uuid4().hex
    lease_payload = {
        "token": lease_token,
        "expires_at": (now + timedelta(seconds=SHADOW_LEASE_SECONDS)).isoformat(),
    }
    try:
        _write_json(bkt, SHADOW_LEASE_PATH, lease_payload, lease_generation)
    except PreconditionFailed:
        return {"status": "running", "training_calls": 0, "candidates": {}}

    # Gate 3 is strictly hardcoded record_only during shadow (Wei Q3 / SA ruling).
    training_calls = 0
    results: dict[str, Any] = {}

    try:
        for cand in requested_candidates:
            contract = get_shadow_contract(cand)
            c_hash = shadow_contract_hash(cand)
            meta_path = f"{SHADOW_GCS_PREFIX}/{cand}/metadata.json"
            meta, meta_generation = _read_json(bkt, meta_path)

            if not shadow_refresh_due(meta, now=now_fn(), required_until=required_until, contract_hash=c_hash):
                results[cand] = {
                    "status": "fresh",
                    "trained_at": meta["trained_at"],
                    "contract_hash": c_hash,
                }
                continue

            input_key = _training_input_key(cand, c_hash, env["hmm_v4_input_checksum"])
            attempt_path = f"{SHADOW_GCS_PREFIX}/{cand}/maintenance-attempts/{input_key}.json"
            prev_attempt, attempt_gen = _read_json(bkt, attempt_path)
            attempts = int((prev_attempt or {}).get("attempts", 0))
            if attempts >= SHADOW_MAX_ATTEMPTS:
                results[cand] = {"status": "attempt_limit", "attempts": attempts}
                continue

            token = uuid.uuid4().hex
            attempt_record: dict[str, Any] = {
                "status": "running",
                "candidate": cand,
                "attempts": attempts + 1,
                "input_checksum": env["hmm_v4_input_checksum"],
                "contract_hash": c_hash,
                "approval_ref": policy["approval_ref"],
                "token": token,
                "started_at": now_fn().isoformat(),
            }
            _write_json(bkt, attempt_path, attempt_record, attempt_gen)
            _, attempt_gen = _read_json(bkt, attempt_path)

            try:
                old_fitted: V4FittedModel | None = None
                if isinstance(meta, dict) and meta.get("artifact_path"):
                    try:
                        old_fitted, _ = load_shadow_v4_from_gcs(cand, bucket=bkt)
                    except (LookupError, RuntimeError):
                        old_fitted = None

                full_feats = features_v4(env["closes"], cand)
                valid_feats = valid_feature_rows(full_feats, warmup=int(contract["warmup_sessions"]))

                training_calls += 1
                if fit_fn is not None:
                    fitted = fit_fn(valid_feats, contract, env["hmm_v4_input_checksum"])
                else:
                    fitted = fit_v4(
                        valid_feats,
                        contract,
                        training_input_checksum=env["hmm_v4_input_checksum"],
                        min_sessions=min_sessions,
                    )
                trained_at = now_fn().isoformat()

                gates = evaluate_shadow_gates(
                    fitted,
                    valid_feats,
                    contract,
                    old_fitted=old_fitted,
                    gate3_min_agreement=None,
                )

                if not gates["passed"]:
                    receipt_path = f"{SHADOW_GCS_PREFIX}/{cand}/receipts/{token}_gate_failed.json"
                    gate_receipt = {
                        "status": "gate_failed",
                        "candidate": cand,
                        "contract_version": contract["version"],
                        "contract_hash": c_hash,
                        "input_checksum": env["hmm_v4_input_checksum"],
                        "trained_at": trained_at,
                        "train_start": env["dates"][0],
                        "train_end": env["dates"][-1],
                        "session_count": len(env["dates"]),
                        "valid_feature_rows": len(valid_feats),
                        "gates": gates,
                        "preserved_previous_metadata": meta,
                        "token": token,
                        "approval_ref": policy["approval_ref"],
                    }
                    _write_json(bkt, receipt_path, gate_receipt, 0)
                    attempt_record.update(
                        status="gate_failed",
                        completed_at=now_fn().isoformat(),
                        receipt_path=receipt_path,
                        failed_gates=gates["failed_gates"],
                        gates=gates,
                    )
                    _write_json(bkt, attempt_path, attempt_record, attempt_gen)
                    results[cand] = gate_receipt
                    continue

                raw_buf = io.BytesIO()
                joblib.dump(fitted, raw_buf)
                model_bytes = raw_buf.getvalue()
                model_sha = hashlib.sha256(model_bytes).hexdigest()

                version_prefix = f"{SHADOW_GCS_PREFIX}/{cand}/versions/{token}"
                model_path = _assert_shadow_path(f"{version_prefix}/model.joblib")
                model_blob = bkt.blob(model_path)
                model_blob.upload_from_string(
                    model_bytes,
                    content_type="application/octet-stream",
                    if_generation_match=0,
                )
                model_blob.reload()

                pinned = bkt.blob(model_path, generation=int(model_blob.generation)).download_as_bytes()
                if hashlib.sha256(pinned).hexdigest() != model_sha:
                    raise ValueError("HMM_SHADOW_V4_STAGED_ARTIFACT_CHANGED")
                restored = joblib.load(io.BytesIO(pinned))
                restored_gates = evaluate_shadow_gates(
                    restored,
                    valid_feats,
                    contract,
                    old_fitted=old_fitted,
                    gate3_min_agreement=None,
                )
                if not restored_gates["passed"]:
                    raise ValueError("HMM_SHADOW_V4_RESTORED_GATE_FAILED")

                candidate_meta = {
                    "schema_version": "hmm-shadow-v4-model-metadata-v1",
                    "candidate": cand,
                    "contract_version": contract["version"],
                    "contract_hash": c_hash,
                    "trained_at": trained_at,
                    "artifact_path": model_path,
                    "artifact_generation": str(model_blob.generation),
                    "artifact_sha256": model_sha,
                    "gcs_prefix": f"{SHADOW_GCS_PREFIX}/{cand}",
                    "training_input_checksum": env["hmm_v4_input_checksum"],
                    "training_feature_checksum": fitted.training_feature_checksum,
                    "train_start": env["dates"][0],
                    "train_end": env["dates"][-1],
                    "session_count": len(env["dates"]),
                    "valid_feature_rows": len(valid_feats),
                    "n_components": int(contract["n_components"]),
                    "covariance_type": str(contract["covariance_type"]),
                    "sticky_kappa": float(contract["sticky_kappa"]),
                    "gates": gates,
                    "approval_ref": policy["approval_ref"],
                    "previous_metadata_generation": str(meta_generation),
                }

                # Write-once version metadata alongside artifact
                _write_json(bkt, f"{version_prefix}/metadata.json", candidate_meta, 0)

                # Re-verify lease & policy before activation CAS
                current_lease, _ = _read_json(bkt, SHADOW_LEASE_PATH)
                current_policy, _ = _read_json(bkt, SHADOW_POLICY_PATH)
                cur_ok, _ = validate_shadow_policy(current_policy, candidates=requested_candidates)
                if (
                    not cur_ok
                    or current_policy != policy
                    or not current_lease
                    or current_lease.get("token") != lease_token
                    or _parse_ts(current_lease["expires_at"]) <= now_fn()
                ):
                    raise ValueError("HMM_SHADOW_V4_LEASE_OR_POLICY_CHANGED")

                # Single CAS activation of active pointer
                _write_json(bkt, meta_path, candidate_meta, meta_generation)
                active, active_gen = _read_json(bkt, meta_path)
                if active != candidate_meta:
                    raise ValueError("HMM_SHADOW_V4_ACTIVATION_READBACK_MISMATCH")

                attempt_record.update(
                    status="admitted",
                    completed_at=now_fn().isoformat(),
                    model=candidate_meta,
                    metadata_generation=str(active_gen),
                    gates=gates,
                )
                _write_json(bkt, attempt_path, attempt_record, attempt_gen)
                results[cand] = {
                    "status": "admitted",
                    "model": candidate_meta,
                    "gates": gates,
                }
            except Exception as exc:
                failure = {
                    **attempt_record,
                    "status": "failed",
                    "error_type": type(exc).__name__,
                    "error": str(exc)[:400],
                    "completed_at": now_fn().isoformat(),
                }
                _write_json(bkt, attempt_path, failure, attempt_gen)
                raise

        return {
            "status": "completed",
            "training_calls": training_calls,
            "candidates": results,
        }
    finally:
        current, gen = _read_json(bkt, SHADOW_LEASE_PATH)
        if current and current.get("token") == lease_token:
            _write_json(
                bkt,
                SHADOW_LEASE_PATH,
                {**current, "expires_at": now_fn().isoformat()},
                gen,
            )
