"""Audit and gate checks for regenerating the pymoo-only feature registry (Card #851 T1.4).

Checks performed (deterministic, read-only):
1. Diff table between v1 (unified_feature_registry_v1.json) and the new pymoo registry
   (added, removed, role-changed across core_prior / evidence_watch / drop_research_candidate).
2. _feature_triage_check(protocol, window) == "clean" across every T0-2 window in T0_windows.json.
3. Fail-closed drop guard for 0081 (alpha_miner_pymoo_nsga3_novelty_0081) and all active strategies:
   if ANY factor used by 0081 or an active strategy becomes drop_research_candidate or ineligible,
   lists every offender and exits non-zero (halt_for_claude_review=True).
4. ML v1 integrity pin: unified_feature_registry_v1.json still matches
   market_conditioner_contract_v1.json (formal_feature_count + formal_feature_names_sha256).
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
TOOLS_DIR = ROOT / "tools"
DATA_DIR = ROOT / "data" / "feature_registry"
V1_REGISTRY_PATH = DATA_DIR / "unified_feature_registry_v1.json"
MARKET_CONDITIONER_PATH = DATA_DIR / "market_conditioner_contract_v1.json"
STRATEGY_REF_CONTRACT_PATH = DATA_DIR / "strategy_feature_ref_contract_v1.json"
DEFAULT_RUNTIME_SPECS_PATH = ROOT / "output" / "finlab_strategy_backtests" / "current_runtime_23_strategy_specs.json"
SMRC_ACTIVE_SPEC_PATH = ROOT / "data" / "strategy_specs" / "smrc_vwap_reclaim_v1_active.json"
STRATEGY_0081_ID = "alpha_miner_pymoo_nsga3_novelty_0081"


def _load_module(path: Path, name: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot_load_module:{path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def _feature_map(registry: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        str(row["feature_id"]): row
        for row in registry.get("features", [])
        if isinstance(row, dict) and row.get("feature_id")
    }


def compute_registry_diff(v1_registry: dict[str, Any], new_registry: dict[str, Any]) -> dict[str, Any]:
    """Compare alpha-mining pool (strategy95+ml106) roles between v1 and new pymoo registry."""
    v1_map = _feature_map(v1_registry)
    new_map = _feature_map(new_registry)

    def _is_alpha_lineage(row: dict[str, Any] | None) -> bool:
        return bool(row) and str(row.get("origin_pool") or "") in {"strategy95", "ml106"}

    all_ids = sorted(
        fid for fid in (set(v1_map) | set(new_map)) if _is_alpha_lineage(v1_map.get(fid)) or _is_alpha_lineage(new_map.get(fid))
    )

    added: list[dict[str, Any]] = []
    removed: list[dict[str, Any]] = []
    role_changed: list[dict[str, Any]] = []
    transition_counts: Counter[str] = Counter()

    for fid in all_ids:
        old = v1_map.get(fid)
        cur = new_map.get(fid)
        old_role = str(old.get("selector_role") or "") if old else None
        new_role = str(cur.get("selector_role") or "") if cur else None
        old_eligible = bool(old.get("eligible_for_alpha_mining")) if old else False
        new_eligible = bool(cur.get("eligible_for_alpha_mining")) if cur else False

        if old is None and cur is not None:
            added.append({
                "feature_id": fid,
                "origin_pool": cur.get("origin_pool"),
                "v1_role": None,
                "new_role": new_role,
                "v1_eligible": False,
                "new_eligible": new_eligible,
            })
            transition_counts[f"<absent>->{new_role}"] += 1
        elif old is not None and cur is None:
            removed.append({
                "feature_id": fid,
                "origin_pool": old.get("origin_pool"),
                "v1_role": old_role,
                "new_role": None,
                "v1_eligible": old_eligible,
                "new_eligible": False,
            })
            transition_counts[f"{old_role}-><absent>"] += 1
        elif old_role != new_role or old_eligible != new_eligible:
            entry = {
                "feature_id": fid,
                "origin_pool": (cur or old).get("origin_pool"),
                "v1_role": old_role,
                "new_role": new_role,
                "v1_eligible": old_eligible,
                "new_eligible": new_eligible,
                "prune_reason": ((cur or {}).get("triage") or {}).get("prune_reason"),
            }
            role_changed.append(entry)
            if not old_eligible and new_eligible:
                added.append(entry)
            elif old_eligible and not new_eligible:
                removed.append(entry)
            transition_counts[f"{old_role}->{new_role}"] += 1

    v1_roles = Counter(
        str(row.get("selector_role") or "")
        for row in v1_map.values()
        if _is_alpha_lineage(row)
    )
    new_roles = Counter(
        str(row.get("selector_role") or "")
        for row in new_map.values()
        if _is_alpha_lineage(row)
    )

    return {
        "v1_role_counts": dict(v1_roles),
        "new_role_counts": dict(new_roles),
        "v1_eligible_count": sum(1 for row in v1_map.values() if row.get("eligible_for_alpha_mining")),
        "new_eligible_count": sum(1 for row in new_map.values() if row.get("eligible_for_alpha_mining")),
        "transition_counts": dict(transition_counts),
        "added_to_eligible_or_registry": added,
        "removed_from_eligible_or_registry": removed,
        "role_changed": role_changed,
    }


def _extract_dsl_signals(node: Any) -> list[str]:
    signals: list[str] = []
    if isinstance(node, dict):
        sig = node.get("signal")
        if isinstance(sig, str) and sig.strip():
            signals.append(sig.strip())
        for value in node.values():
            signals.extend(_extract_dsl_signals(value))
    elif isinstance(node, list):
        for item in node:
            signals.extend(_extract_dsl_signals(item))
    return signals


def collect_active_and_0081_feature_refs(
    *,
    ref_contract_path: Path = STRATEGY_REF_CONTRACT_PATH,
    active_spec_paths: list[Path] | None = None,
) -> dict[str, set[str]]:
    """Collect feature_ids referenced by 0081 and active strategies from contract + spec JSONs."""
    ref_builder = _load_module(TOOLS_DIR / "build_strategy_feature_ref_contract.py", "stockvision_audit_ref_builder")
    direct_map: dict[str, str] = getattr(ref_builder, "DIRECT_THRESHOLD_SIGNAL", {})
    signal_map: dict[str, str] = getattr(ref_builder, "SIGNAL_TO_FEATURE_ID", {})

    by_strategy: dict[str, set[str]] = {}

    if ref_contract_path.exists():
        contract = _load_json(ref_contract_path)
        for row in contract.get("refs") or []:
            if not isinstance(row, dict):
                continue
            if row.get("ref_type") != "registry_feature":
                continue
            sid = str(row.get("strategy_id") or "").strip()
            fid = str(row.get("feature_id") or "").strip()
            if sid and fid:
                by_strategy.setdefault(sid, set()).add(fid)

    spec_paths = list(active_spec_paths or [])
    for spec_path in spec_paths:
        if not spec_path.exists():
            continue
        raw = _load_json(spec_path)
        specs = raw if isinstance(raw, list) else [raw]
        for spec in specs:
            if not isinstance(spec, dict):
                continue
            sid = str(spec.get("id") or spec.get("strategy_id") or "").strip()
            status = str(spec.get("status") or "active").strip().lower()
            if not sid:
                continue
            # Always include 0081 regardless of status field in historical exports; include active strategies.
            if status != "active" and sid != STRATEGY_0081_ID:
                continue
            thresholds = spec.get("thresholds")
            if isinstance(thresholds, str):
                try:
                    thresholds = json.loads(thresholds)
                except json.JSONDecodeError:
                    thresholds = {}
            if not isinstance(thresholds, dict):
                thresholds = {}

            found: set[str] = set()
            for key, value in thresholds.items():
                if key in direct_map:
                    sig = direct_map[key]
                    fid = signal_map.get(sig)
                    if fid:
                        found.add(fid)
                elif key in {"minTechnicalIndicators", "maxTechnicalIndicators", "minFactorSignals", "maxFactorSignals"} and isinstance(value, dict):
                    prefix = "technicalIndicators" if "Technical" in key else "factorSignals"
                    for nested_key in value:
                        fid = signal_map.get(f"{prefix}.{nested_key}") or (nested_key if prefix == "factorSignals" else None)
                        if fid:
                            found.add(fid)
                elif key == "featureRefs" and isinstance(value, dict):
                    weighted = value.get("weightedScore") if isinstance(value.get("weightedScore"), dict) else {}
                    for term in weighted.get("terms") or []:
                        if isinstance(term, dict) and term.get("featureRef"):
                            found.add(str(term["featureRef"]).strip())
                    for block in ("all", "any", "not"):
                        for cond in value.get(block) or []:
                            if isinstance(cond, dict) and cond.get("featureRef"):
                                found.add(str(cond["featureRef"]).strip())
                elif key in {"dsl", "ruleDsl"}:
                    for sig in _extract_dsl_signals(value):
                        fid = signal_map.get(sig)
                        if fid:
                            found.add(fid)
            if isinstance(spec.get("ruleDsl"), dict):
                for sig in _extract_dsl_signals(spec["ruleDsl"]):
                    fid = signal_map.get(sig)
                    if fid:
                        found.add(fid)
            if found:
                by_strategy.setdefault(sid, set()).update(found)

    return by_strategy


def check_active_and_0081_drops(
    v1_registry: dict[str, Any],
    new_registry: dict[str, Any],
    refs_by_strategy: dict[str, set[str]],
) -> dict[str, Any]:
    """Fail closed if any factor used by 0081 or active strategies is changed to drop/ineligible."""
    v1_map = _feature_map(v1_registry)
    new_map = _feature_map(new_registry)

    offenders: list[dict[str, Any]] = []
    preexisting_non_eligible: list[dict[str, Any]] = []
    for sid in sorted(refs_by_strategy):
        for fid in sorted(refs_by_strategy[sid]):
            lookup_fid = fid
            if lookup_fid not in v1_map and f"l1_{fid}" in v1_map:
                lookup_fid = f"l1_{fid}"
            old = v1_map.get(lookup_fid)
            cur = new_map.get(lookup_fid)
            old_role = str(old.get("selector_role") or "") if old else "missing"
            old_eligible = bool(old.get("eligible_for_alpha_mining")) if old else False
            cur_role = str(cur.get("selector_role") or "") if cur else "missing"
            cur_eligible = bool(cur.get("eligible_for_alpha_mining")) if cur else False

            newly_dropped = (
                (old_role != "drop_research_candidate" and cur_role == "drop_research_candidate")
                or (old_eligible and not cur_eligible)
            )
            entry = {
                "strategy_id": sid,
                "is_0081": sid == STRATEGY_0081_ID,
                "feature_id": lookup_fid,
                "v1_role": old_role,
                "v1_eligible_for_alpha_mining": old_eligible,
                "new_role": cur_role,
                "new_eligible_for_alpha_mining": cur_eligible,
            }
            if newly_dropped:
                offenders.append(entry)
            elif not cur_eligible or cur_role == "drop_research_candidate":
                preexisting_non_eligible.append(entry)

    has_0081 = STRATEGY_0081_ID in refs_by_strategy and bool(refs_by_strategy[STRATEGY_0081_ID])
    return {
        "checked_strategy_count": len(refs_by_strategy),
        "checked_0081_included": has_0081,
        "checked_0081_feature_count": len(refs_by_strategy.get(STRATEGY_0081_ID, set())),
        "dropped_active_or_0081_factors": offenders,
        "preexisting_non_eligible_factors": preexisting_non_eligible,
        "halt_for_claude_review": bool(offenders) or not has_0081,
    }


def _normalize_windows_payload(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [row for row in payload if isinstance(row, dict)]
    if isinstance(payload, dict):
        if isinstance(payload.get("runs"), list):
            return [row for row in payload["runs"] if isinstance(row, dict)]
        if isinstance(payload.get("windows"), list):
            return [row for row in payload["windows"] if isinstance(row, dict)]
        if isinstance(payload.get("windows"), dict):
            return [
                {"run_date": key, **val}
                for key, val in payload["windows"].items()
                if isinstance(val, dict)
            ]
        if "train_end" in payload and "validation_start" in payload:
            return [payload]
        out = [
            {"run_date": key, **val}
            for key, val in payload.items()
            if isinstance(val, dict) and "train_end" in val
        ]
        if out:
            return out
    raise ValueError("unrecognized_t0_windows_payload")


def check_triage_windows_clean(
    protocol: dict[str, Any],
    windows_payload: Any,
) -> dict[str, Any]:
    """Verify _feature_triage_check returns clean for every T0-2 window."""
    miner = _load_module(TOOLS_DIR / "finlab_alpha_miner_bakeoff.py", "stockvision_audit_miner")
    entries = _normalize_windows_payload(windows_payload)
    results: list[dict[str, Any]] = []
    for entry in entries:
        win = {
            "train_end": entry["train_end"],
            "validation_start": entry.get("validation_start") or entry["train_end"],
        }
        verdict = miner._feature_triage_check(protocol, win)
        results.append({
            "run_date": entry.get("run_date"),
            "train_end": win["train_end"],
            "validation_start": win["validation_start"],
            "status": verdict["status"],
            "overlaps_validation_or_holdout": verdict["overlaps_validation_or_holdout"],
            "triage_window": verdict["triage_window"],
        })
    all_clean = bool(results) and all(
        row["status"] == "clean" and row["overlaps_validation_or_holdout"] is False
        for row in results
    )
    return {
        "window_count": len(results),
        "all_clean": all_clean,
        "results": results,
    }


def check_v1_ml_pin(
    v1_registry_path: Path = V1_REGISTRY_PATH,
    declaration_path: Path = MARKET_CONDITIONER_PATH,
) -> dict[str, Any]:
    """Verify unified_feature_registry_v1.json still matches the ML formal137 SHA-256 pin."""
    raw = v1_registry_path.read_bytes()
    registry = json.loads(raw.decode("utf-8"))
    features = [
        str(row.get("feature_id"))
        for row in registry.get("features", [])
        if isinstance(row, dict)
        and row.get("eligible_for_ml")
        and row.get("active_pool_status") == "candidate"
        and row.get("feature_id")
    ]
    declared = _load_json(declaration_path)
    names_sha256 = hashlib.sha256(json.dumps(features, separators=(",", ":")).encode()).hexdigest()
    expected_count = int(declared["formal_feature_count"])
    expected_sha = str(declared["formal_feature_names_sha256"])
    return {
        "v1_file_sha256": hashlib.sha256(raw).hexdigest(),
        "ml_feature_count": len(features),
        "expected_ml_feature_count": expected_count,
        "ml_names_sha256": names_sha256,
        "expected_ml_names_sha256": expected_sha,
        "passed": len(features) == expected_count and names_sha256 == expected_sha,
    }


def render_diff_markdown(audit: dict[str, Any]) -> str:
    diff = audit["diff"]
    lines = [
        "# Pymoo Registry vs v1 Audit Diff",
        "",
        f"- v1 eligible: {diff['v1_eligible_count']} ({diff['v1_role_counts']})",
        f"- new eligible: {diff['new_eligible_count']} ({diff['new_role_counts']})",
        f"- transitions: {diff['transition_counts']}",
        "",
        "## Role / Eligibility Changes",
        "",
        "| feature_id | origin_pool | v1_role | new_role | v1_eligible | new_eligible |",
        "|---|---|---|---|---|---|",
    ]
    for row in diff["role_changed"]:
        lines.append(
            f"| `{row['feature_id']}` | {row.get('origin_pool') or ''} | {row.get('v1_role')} | "
            f"{row.get('new_role')} | {row.get('v1_eligible')} | {row.get('new_eligible')} |"
        )
    if not diff["role_changed"]:
        lines.append("| *(none)* | | | | | |")
    return "\n".join(lines) + "\n"


def run_audit(
    *,
    v1_registry_path: Path = V1_REGISTRY_PATH,
    new_registry_path: Path,
    mining_config_path: Path,
    t0_windows_path: Path | None = None,
    ref_contract_path: Path = STRATEGY_REF_CONTRACT_PATH,
    active_spec_paths: list[Path] | None = None,
    declaration_path: Path = MARKET_CONDITIONER_PATH,
) -> dict[str, Any]:
    v1_reg = _load_json(v1_registry_path)
    new_reg = _load_json(new_registry_path)
    config = _load_json(mining_config_path)
    protocol = config.get("research_protocol") if isinstance(config.get("research_protocol"), dict) else {}

    diff = compute_registry_diff(v1_reg, new_reg)
    refs = collect_active_and_0081_feature_refs(
        ref_contract_path=ref_contract_path,
        active_spec_paths=active_spec_paths,
    )
    drop_guard = check_active_and_0081_drops(v1_reg, new_reg, refs)
    v1_pin = check_v1_ml_pin(v1_registry_path, declaration_path)
    triage_check = (
        check_triage_windows_clean(protocol, _load_json(t0_windows_path))
        if t0_windows_path is not None
        else None
    )

    passed = (
        v1_pin["passed"]
        and not drop_guard["halt_for_claude_review"]
        and (triage_check is None or triage_check["all_clean"])
    )
    return {
        "schema_version": "stockvision-pymoo-triage-registry-audit-v1",
        "passed": passed,
        "v1_ml_pin": v1_pin,
        "diff": diff,
        "active_and_0081_drop_guard": drop_guard,
        "triage_windows_check": triage_check,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit regenerated pymoo registry against v1, T0 windows, and active/0081 strategies.")
    parser.add_argument("--v1-registry", default=str(V1_REGISTRY_PATH))
    parser.add_argument("--new-registry", required=True)
    parser.add_argument("--mining-config", default=str(DATA_DIR / "pymoo_monthly_mining_config_v1.json"))
    parser.add_argument("--t0-windows", default="", help="Path to T0_windows.json (optional if T0-2 not yet run).")
    parser.add_argument("--ref-contract", default=str(STRATEGY_REF_CONTRACT_PATH))
    parser.add_argument("--active-specs", action="append", default=[], help="Additional active strategy spec JSON path(s).")
    parser.add_argument("--declaration", default=str(MARKET_CONDITIONER_PATH))
    parser.add_argument("--output-json", default="")
    parser.add_argument("--output-md", default="")
    args = parser.parse_args(argv)

    spec_paths = [Path(p) for p in args.active_specs] if args.active_specs else [
        p for p in (DEFAULT_RUNTIME_SPECS_PATH, SMRC_ACTIVE_SPEC_PATH) if p.exists()
    ]
    audit = run_audit(
        v1_registry_path=Path(args.v1_registry),
        new_registry_path=Path(args.new_registry),
        mining_config_path=Path(args.mining_config),
        t0_windows_path=Path(args.t0_windows) if args.t0_windows else None,
        ref_contract_path=Path(args.ref_contract),
        active_spec_paths=spec_paths,
        declaration_path=Path(args.declaration),
    )
    if args.output_json:
        out_json = Path(args.output_json)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(audit, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.output_md:
        out_md = Path(args.output_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(render_diff_markdown(audit), encoding="utf-8")
    print(json.dumps(audit, ensure_ascii=False, indent=2))
    return 0 if audit["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
