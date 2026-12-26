"""Gates G-B3 & G-C4 checker: interrupted-resume vs uninterrupted parity & cryptographic no-recompute proof.

Implements SPEC §5.2 G-B3 & §5.3 G-C4 (board#888) and CR r1 fix F5:
- Model lists are ALWAYS derived from the live roster (`load_live_roster`) — NEVER trusted from
  untrusted manifests or `resume_audit.json` to shrink verification scope.
- E-grade family/model sets are ALWAYS loaded from the C6 equivalence table (`r33_colab_equivalence_v1.json`)
  via `load_colab_equivalence_table`; empty tables, missing lock SHA, or empty E-grade sets FAIL CLOSED!
- G-B3 (OOF):
  * Verifies BOTH `uninterrupted` and `resumed` manifests: valid recomputed `manifest_checksum`,
    identical `cohort_id`, identical 40-hex `producer_source_sha` (across prep & all windows),
    exact expected fold count (default 7), and artifact checksum integrity.
  * Strict audit fields (missing any -> FAIL): `interrupted_window_id` MUST be the 3rd window
    (`windows[2]`), NOT in `completed_windows_before_stop`, all window IDs valid members of the
    cohort window set, `recomputed_windows_after_resume` explicitly present & disjoint from completed
    windows, and distinct D5 grants (`go` then `resume`).
  * `pre_resume_outbox/` is MANDATORY: cryptographically proves no recomputation by matching file
    SHA-256 of EVERY completed window's artifacts between `pre_resume_outbox/` and `resumed/outbox/`,
    confirming the interrupted window was incomplete before resume, and running `select_oof_resume_artifacts`.
- G-C4 (full-fit):
  * Confirms `select_full_fit_resume_artifacts().full_rerun is True`, explicit `full_rerun=True`,
    distinct D5 grants (`go` then `resume`), live-roster model coverage, C6 E-grade parity, and finite outputs.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.runner.runner import (
    model_slug,
    select_full_fit_resume_artifacts,
    select_oof_resume_artifacts,
)
from scripts.r33_colab.verify_publish.common import (
    ensure_controller_on_sys_path,
    is_hex40,
    is_hex64,
    normalize_rel_path,
    sha256_file,
)
from scripts.r33_colab.verify_publish.compare import (
    GRADE_DRIFT,
    GRADE_EXACT,
    GRADE_NUMERIC,
    compare_arrays,
    load_array_payload,
)

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    assert_finite_array_payload,
    build_gate_report,
    compute_manifest_checksum,
    default_repo_root,
    load_json_strict,
    load_live_roster,
    parse_candidate_list,
    write_gate_report,
)
from .modal_ephemeral_loader import (
    D7_DEC29_NEW_ALIASES,
    D7_REQUIRED_NEW_ALIASES,
    KNOWN_MODEL_TYPE_SPECS,
)
from .shadow_b_cu_guard import (
    SHADOW_B_MONTHLY_CU_CAP,
    ShadowBCuGuardError,
    infer_shadow_b_year_month,
    verify_shadow_b_cu_cap,
)

DEFAULT_EXPECTED_FOLDS = 7


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _require_int_list_field(audit: Mapping[str, Any], field_name: str) -> list[int]:
    if field_name not in audit:
        raise ValueError(f"missing_audit_field:{field_name}")
    raw = audit[field_name]
    if not isinstance(raw, list):
        raise ValueError(f"invalid_audit_field_type:{field_name}:expected_list")
    out: list[int] = []
    for item in raw:
        if not _is_strict_int(item):
            raise ValueError(f"invalid_audit_field_element:{field_name}:{item!r}")
        out.append(int(item))
    return out


def _resolve_lock_sha256(
    audit: Mapping[str, Any],
    *,
    explicit_lock_sha256: str | None,
    repo_root: Path | None,
) -> str:
    candidate = str(explicit_lock_sha256 or audit.get("lock_sha256") or "").strip().lower()
    if not candidate:
        root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
        lock_file = root / "scripts" / "r33_colab" / "env" / "lock" / "lock.sha256"
        if lock_file.is_file():
            candidate = lock_file.read_text(encoding="utf-8").strip().split()[0].lower()
    if not is_hex64(candidate):
        raise ValueError(f"missing_or_invalid_lock_sha256_for_c6_table:{candidate!r}")
    return candidate


def _resolve_required_e_grade_set(
    *,
    target_models: Sequence[str],
    audit: Mapping[str, Any],
    audit_e_field: str,
    explicit_e_grade_models: Sequence[str] | None,
    equivalence_table_path: Path | None,
    lock_sha256: str | None,
    repo_root: Path | None,
) -> tuple[set[str], str]:
    """Derive required E-grade models from C6 equivalence table (`r33_colab_equivalence_v1.json`).

    NEVER allows empty E-grade lists or untrusted audit overrides to bypass E-grade parity.
    """
    # Fail closed if caller or audit explicitly supplies an empty E-grade list trying to disable E checks.
    if audit_e_field in audit:
        raw_audit_e = audit.get(audit_e_field)
        if not isinstance(raw_audit_e, list) or not [x for x in raw_audit_e if str(x).strip()]:
            raise ValueError(f"empty_audit_e_grade_list_forbidden:{audit_e_field}")
    if explicit_e_grade_models is not None and not [x for x in explicit_e_grade_models if str(x).strip()]:
        raise ValueError("empty_explicit_e_grade_models_forbidden")

    ensure_controller_on_sys_path(repo_root)
    from services.r33_monthly_lifecycle import (
        EQUIVALENCE_METADATA_KEYS,
        load_colab_equivalence_table,
    )

    table, err = load_colab_equivalence_table(equivalence_table_path)
    if err or not isinstance(table, dict) or not table:
        raise ValueError(f"c6_equivalence_table_unavailable:{err or 'empty_table'}")

    resolved_lock = _resolve_lock_sha256(audit, explicit_lock_sha256=lock_sha256, repo_root=repo_root)
    lock_entry = table.get(resolved_lock)
    if not isinstance(lock_entry, dict):
        raise ValueError(f"c6_equivalence_table_lock_sha_missing:{resolved_lock}")

    # Check if any target model is grade D in the C6 table (fail-closed per Wei D6).
    d_in_table = [m for m in target_models if lock_entry.get(m) == "D"]
    if d_in_table:
        raise ValueError(f"c6_equivalence_table_contains_grade_D:{','.join(d_in_table)}")

    e_from_table = {
        m for m in target_models
        if m not in EQUIVALENCE_METADATA_KEYS and lock_entry.get(m) == "E"
    }
    if not e_from_table:
        raise ValueError(f"c6_equivalence_table_e_grade_set_empty:lock={resolved_lock}")

    if explicit_e_grade_models is not None:
        explicit_set = {str(m).strip() for m in explicit_e_grade_models if str(m).strip()}
        # Explicit arg may ONLY tighten (add to) the C6 E-grade set, never remove C6 E-grade models!
        missing_c6_e = sorted(e_from_table - explicit_set)
        if missing_c6_e:
            raise ValueError(f"explicit_e_grade_cannot_weaken_c6_table:{','.join(missing_c6_e)}")
        return explicit_set, resolved_lock

    return e_from_table, resolved_lock


def _discover_manifest_in_outbox(outbox_dir: Path) -> tuple[Path, dict[str, Any]]:
    candidates = sorted(outbox_dir.glob("walk_forward/oof_cohorts/*/manifest.json"))
    if not candidates:
        raise ValueError(f"missing_manifest_in_outbox:{outbox_dir.name}")
    if len(candidates) > 1:
        raise ValueError(f"ambiguous_manifests_in_outbox:{outbox_dir.name}")
    return candidates[0], load_json_strict(candidates[0], label=f"{outbox_dir.name}/manifest.json")


def _verify_manifest_integrity(
    outbox_dir: Path,
    manifest: Mapping[str, Any],
    *,
    label: str,
    slots_map: Mapping[str, str],
    retired_slots: set[str],
) -> tuple[str, str, dict[tuple[int, str], tuple[str, Path, str]]]:
    """Verify manifest checksum, cohort_id, uniform 40-hex producer SHA, and artifact checksums."""
    declared_checksum = str(manifest.get("manifest_checksum") or "").strip().lower()
    recomputed_checksum = compute_manifest_checksum(manifest)
    if not is_hex64(declared_checksum) or declared_checksum != recomputed_checksum:
        raise ValueError(f"manifest_checksum_invalid:{label}")

    cohort_id = str(manifest.get("cohort_id") or "").strip()
    if not cohort_id:
        raise ValueError(f"manifest_cohort_id_missing:{label}")

    prep_block = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), Mapping) else {}
    prep_sha = str(prep_block.get("producer_source_sha") or "").strip().lower()
    if not is_hex40(prep_sha):
        raise ValueError(f"manifest_producer_sha_missing_or_invalid:{label}")

    mapping: dict[tuple[int, str], tuple[str, Path, str]] = {}
    for window in manifest.get("windows") or ():
        wid = int(window["window_id"])
        w_sha = str(window.get("source_producer_source_sha") or "").strip().lower()
        if w_sha != prep_sha:
            raise ValueError(f"manifest_window_producer_sha_mismatch:{label}:w{wid}:{w_sha}!={prep_sha}")
        for model_name, metric in (window.get("model_metrics") or {}).items():
            art = (metric or {}).get("oof_artifact")
            if art:
                rel = normalize_rel_path(str(art))
                art_path = outbox_dir / rel
                decl_sha = str((metric or {}).get("artifact_checksum") or "").strip().lower().removeprefix("sha256:")
                if art_path.is_file() and decl_sha:
                    actual_sha = sha256_file(art_path)
                    if actual_sha != decl_sha:
                        raise ValueError(f"manifest_artifact_checksum_mismatch:{label}:w{wid}:{model_name}")
                mapping[(wid, str(model_name))] = (rel, art_path, decl_sha)
        for slot, metric in (window.get("challenger_metrics") or {}).items():
            if slot in retired_slots:
                continue
            name = str((metric or {}).get("model") or slots_map.get(slot) or "").strip()
            art = (metric or {}).get("oof_artifact")
            if name and art:
                rel = normalize_rel_path(str(art))
                art_path = outbox_dir / rel
                decl_sha = str((metric or {}).get("artifact_checksum") or "").strip().lower().removeprefix("sha256:")
                if art_path.is_file() and decl_sha:
                    actual_sha = sha256_file(art_path)
                    if actual_sha != decl_sha:
                        raise ValueError(f"manifest_artifact_checksum_mismatch:{label}:w{wid}:{name}")
                mapping[(wid, name)] = (rel, art_path, decl_sha)
    return cohort_id, prep_sha, mapping


def _find_pre_resume_artifact(
    pre_resume_dir: Path,
    *,
    cand_rel: str,
    cohort_id: str,
    prep_prefix: str,
    wid: int,
    model_name: str,
) -> Path | None:
    slug = model_slug(model_name)
    candidates = (
        pre_resume_dir / cand_rel,
        pre_resume_dir / f"walk_forward/oof_cohorts/{cohort_id}/w{wid}/{slug}.npz",
        pre_resume_dir / f"{prep_prefix.strip('/')}/oof/{cohort_id}/w{wid}/{slug}.npz",
    )
    for p in candidates:
        if p.is_file():
            return p
    return None


def _extract_used_grant_ids(state_doc: Mapping[str, Any], *, label: str) -> list[str]:
    """Extract non-empty, unique `used_grant_ids` list from runner `session_state.json` (CR r4 F5)."""
    raw = state_doc.get("used_grant_ids")
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"missing_or_empty_used_grant_ids:{label}")
    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"invalid_used_grant_id:{label}:{item!r}")
        clean = item.strip()
        if clean in seen:
            raise ValueError(f"duplicate_used_grant_id:{label}:{clean}")
        seen.add(clean)
        out.append(clean)
    return out


def _assert_distinct_paths(path_a: Path, path_b: Path, *, error_code: str) -> None:
    """Fail closed if two paths resolve to the same directory/file (symlink, hardlink, or identical path; CR r4 F5)."""
    real_a = path_a.resolve(strict=True)
    real_b = path_b.resolve(strict=True)
    if real_a == real_b or os.path.samefile(real_a, real_b):
        raise ValueError(f"{error_code}:{path_a.name}=={path_b.name}")


def _verify_pair_run_evidence(
    *,
    ref_run_dir: Path,
    cand_run_dir: Path,
    audit: Mapping[str, Any],
    gate_prefix: str,
    expected_ref_cohort: str | None = None,
    expected_cand_cohort: str | None = None,
) -> tuple[list[str], list[str], list[str]]:
    """Verify independent runner `run.json` & `session_state.json` for uninterrupted vs resumed runs (CR r4 F5 + CR r5 F2/F3).

    Fail-closed invariants enforced identically on BOTH G-B3 and G-C4:
    - Both `uninterrupted/` and `resumed/` MUST contain valid `run.json` and `session_state.json`.
    - `uninterrupted/session_state.json` MUST have `len(used_grant_ids) == 1` (D5: 1 grant = 1 session;
      >= 2 grants means the reference run itself disconnected and resumed!).
    - `uninterrupted` and `resumed` `used_grant_ids` MUST be completely disjoint, and `uninterrupted`
      grants MUST NOT overlap `resume_audit.json` `[session_1_grant_id, session_2_grant_id]`.
    - `resumed/session_state.json` `used_grant_ids` MUST equal `[session_1_grant_id, session_2_grant_id]`.
    - BOTH `run.json` and `session_state.json` on BOTH sides MUST carry a non-empty `run_key`,
      intra-side `run.json.run_key == session_state.json.run_key`, cross-side
      `uninterrupted.run_key == resumed.run_key`, and audit `run_key` (if present) MUST match both.
    """
    ref_run_doc = load_json_strict(ref_run_dir / "run.json", label="uninterrupted_run_json")
    ref_state_doc = load_json_strict(ref_run_dir / "session_state.json", label="uninterrupted_session_state")
    cand_run_doc = load_json_strict(cand_run_dir / "run.json", label="resumed_run_json")
    cand_state_doc = load_json_strict(cand_run_dir / "session_state.json", label="resumed_session_state")

    ref_used_grants = _extract_used_grant_ids(ref_state_doc, label="uninterrupted_session_state")
    cand_used_grants = _extract_used_grant_ids(cand_state_doc, label="resumed_session_state")

    failures: list[str] = []

    # CR r5 F2/F3: Uninterrupted reference MUST prove exactly 1 grant (never disconnected & resumed).
    if len(ref_used_grants) != 1:
        failures.append(f"{gate_prefix}_uninterrupted_grant_count_not_1:actual={len(ref_used_grants)}")

    g1 = str(audit.get("session_1_grant_id") or "").strip()
    g2 = str(audit.get("session_2_grant_id") or "").strip()
    audit_grants = [g for g in (g1, g2) if g]

    grant_overlap = sorted(set(ref_used_grants) & set(cand_used_grants))
    if grant_overlap:
        failures.append(f"{gate_prefix}_grant_overlap_uninterrupted_vs_resumed:{','.join(grant_overlap)}")
    ref_audit_overlap = sorted(set(ref_used_grants) & set(audit_grants))
    if ref_audit_overlap:
        failures.append(f"{gate_prefix}_uninterrupted_grant_overlaps_audit:{','.join(ref_audit_overlap)}")
    if g1 and g2 and cand_used_grants != [g1, g2]:
        failures.append(
            f"resumed_session_state_grants_mismatch_audit:state={cand_used_grants}:audit={[g1, g2]}"
        )

    side_run_keys: dict[str, str] = {}
    side_state_keys: dict[str, str] = {}
    side_cohorts: dict[str, str] = {}
    for side_label, r_doc, s_doc, expected_cohort in (
        ("uninterrupted", ref_run_doc, ref_state_doc, expected_ref_cohort),
        ("resumed", cand_run_doc, cand_state_doc, expected_cand_cohort),
    ):
        r_rk = str(r_doc.get("run_key") or "").strip()
        s_rk = str(s_doc.get("run_key") or "").strip()
        r_cohort = str(r_doc.get("cohort_id") or "").strip()
        side_run_keys[side_label] = r_rk
        side_state_keys[side_label] = s_rk
        side_cohorts[side_label] = r_cohort
        if not r_rk:
            failures.append(f"run_json_missing_run_key:{side_label}")
        if not s_rk:
            failures.append(f"session_state_missing_run_key:{side_label}")
        if r_rk and s_rk and r_rk != s_rk:
            failures.append(f"run_key_mismatch_run_json_vs_session_state:{side_label}:{r_rk}!={s_rk}")
        if not r_cohort:
            failures.append(f"run_json_missing_cohort_id:{side_label}")
        elif expected_cohort and r_cohort != expected_cohort:
            failures.append(f"run_json_cohort_mismatch_manifest:{side_label}:{r_cohort}!={expected_cohort}")

    # CR r5 F2/F3: Both sides MUST share the exact same `run_key` (same request, distinct runs_root).
    ref_rk = side_run_keys["uninterrupted"] or side_state_keys["uninterrupted"]
    cand_rk = side_run_keys["resumed"] or side_state_keys["resumed"]
    if ref_rk and cand_rk and ref_rk != cand_rk:
        failures.append(f"{gate_prefix}_run_key_mismatch_uninterrupted_vs_resumed:uninterrupted={ref_rk}:resumed={cand_rk}")
    elif (
        side_state_keys["uninterrupted"]
        and side_state_keys["resumed"]
        and side_state_keys["uninterrupted"] != side_state_keys["resumed"]
    ):
        failures.append(
            f"{gate_prefix}_run_key_mismatch_uninterrupted_vs_resumed:"
            f"uninterrupted={side_state_keys['uninterrupted']}:resumed={side_state_keys['resumed']}"
        )

    if (
        side_cohorts["uninterrupted"]
        and side_cohorts["resumed"]
        and side_cohorts["uninterrupted"] != side_cohorts["resumed"]
    ):
        failures.append(
            f"{gate_prefix}_run_json_cohort_mismatch_uninterrupted_vs_resumed:"
            f"uninterrupted={side_cohorts['uninterrupted']}:resumed={side_cohorts['resumed']}"
        )

    audit_rk = str(audit.get("run_key") or "").strip()
    if audit_rk and side_run_keys["resumed"] and audit_rk != side_run_keys["resumed"]:
        failures.append(f"resumed_run_key_mismatch_audit:run_json={side_run_keys['resumed']}:audit={audit_rk}")
    if audit_rk and side_run_keys["uninterrupted"] and audit_rk != side_run_keys["uninterrupted"]:
        failures.append(f"uninterrupted_run_key_mismatch_audit:run_json={side_run_keys['uninterrupted']}:audit={audit_rk}")

    return ref_used_grants, cand_used_grants, failures


def _check_gb3_oof(
    oof_dir: Path,
    *,
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
    expected_folds: int = DEFAULT_EXPECTED_FOLDS,
    equivalence_table_path: Path | None = None,
    lock_sha256: str | None = None,
    live_sha: str | None = None,
    disabled_families: Sequence[str] | None = None,
    explicit_challenger_slots: Sequence[str] | None = None,
    challengers_disabled: bool = False,
    extra_shadow_b_runs_roots: Sequence[Path | str] | None = None,
    cu_month: str | None = None,
    repo_root: Path | None = None,
) -> tuple[GateRow, dict[str, Any]]:
    """Verify G-B3 OOF interrupted-resume parity and cryptographic no-recompute proof."""
    provenance: dict[str, Any] = {}
    try:
        if not oof_dir.is_dir():
            raise ValueError(f"missing_directory:gb3_oof:{oof_dir}")

        ref_run_dir = oof_dir / "uninterrupted"
        cand_run_dir = oof_dir / "resumed"
        ref_outbox = ref_run_dir / "outbox"
        if not ref_outbox.is_dir():
            ref_outbox = ref_run_dir
        cand_outbox = cand_run_dir / "outbox"
        if not cand_outbox.is_dir():
            cand_outbox = cand_run_dir

        if not ref_outbox.is_dir():
            raise ValueError("missing_directory:uninterrupted")
        if not cand_outbox.is_dir():
            raise ValueError("missing_directory:resumed")

        # CR r4 F5: Prevent self-comparison via symlinks or identical resolved paths.
        _assert_distinct_paths(ref_run_dir, cand_run_dir, error_code="gb3_self_comparison_same_resolved_path")
        _assert_distinct_paths(ref_outbox, cand_outbox, error_code="gb3_self_comparison_same_resolved_path")

        # F5 #4: pre_resume_outbox is MANDATORY (no-recompute MUST be proven by file sha256).
        pre_resume_dir = oof_dir / "pre_resume_outbox"
        if not pre_resume_dir.is_dir():
            raise ValueError("missing_required_directory:pre_resume_outbox")
        _assert_distinct_paths(pre_resume_dir, ref_outbox, error_code="gb3_pre_resume_same_resolved_path")
        _assert_distinct_paths(pre_resume_dir, cand_outbox, error_code="gb3_pre_resume_same_resolved_path")

        audit_path = cand_run_dir / "resume_audit.json"
        if not audit_path.is_file():
            audit_path = oof_dir / "resume_audit.json"
        audit = load_json_strict(audit_path, label="gb3_resume_audit")

        # F5 #1: Read target model list strictly from live roster (NEVER shrink from untrusted manifest!).
        roster = load_live_roster(
            repo_root,
            disabled_families=disabled_families,
            explicit_challenger_slots=explicit_challenger_slots,
            challengers_disabled=challengers_disabled,
        )
        slots_map = roster["challenger_slots"]
        retired_slots = set(roster["retired_challenger_slots"])
        live_candidates = tuple(roster["active_candidates"])
        if candidates is not None:
            requested = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
            if not requested:
                raise ValueError("candidate_list_empty")
            missing_live = sorted(set(live_candidates) - set(requested))
            if missing_live:
                raise ValueError(f"gb3_candidates_cannot_shrink_live_roster:missing={','.join(missing_live[:5])}")
            target_models = requested
        else:
            target_models = live_candidates

        # F5 #3: Verify BOTH manifests (checksum, cohort, producer SHA, window count, artifact checksums).
        _, ref_manifest = _discover_manifest_in_outbox(ref_outbox)
        _, cand_manifest = _discover_manifest_in_outbox(cand_outbox)

        ref_cohort, ref_sha, ref_map = _verify_manifest_integrity(
            ref_outbox, ref_manifest, label="uninterrupted", slots_map=slots_map, retired_slots=retired_slots
        )
        cand_cohort, cand_sha, cand_map = _verify_manifest_integrity(
            cand_outbox, cand_manifest, label="resumed", slots_map=slots_map, retired_slots=retired_slots
        )

        provenance = {
            "live_sha": cand_sha,
            "cohort_id": cand_cohort,
            "run_key": audit.get("run_key"),
        }

        failures: list[str] = []
        if ref_cohort != cand_cohort:
            failures.append(f"cohort_id_mismatch_ref_vs_resumed:ref={ref_cohort}:resumed={cand_cohort}")
        if ref_sha != cand_sha:
            failures.append(f"producer_sha_mismatch_ref_vs_resumed:ref={ref_sha}:resumed={cand_sha}")
        if live_sha is not None and str(live_sha).strip():
            norm_live = str(live_sha).strip().lower()
            if ref_sha != norm_live or cand_sha != norm_live:
                failures.append(f"manifest_producer_sha_mismatch_live_sha:expected={norm_live}:ref={ref_sha}:resumed={cand_sha}")

        ref_windows = sorted({int(w["window_id"]) for w in (ref_manifest.get("windows") or ())})
        cand_windows = sorted({int(w["window_id"]) for w in (cand_manifest.get("windows") or ())})
        if not ref_windows or ref_windows != cand_windows:
            raise ValueError(f"window_set_mismatch:ref={ref_windows}:resumed={cand_windows}")
        if len(ref_windows) != expected_folds:
            failures.append(f"fold_count_mismatch:actual={len(ref_windows)}:expected={expected_folds}")
        if len(ref_windows) < 3:
            raise ValueError(f"insufficient_windows_for_3rd_window_interruption:count={len(ref_windows)}")

        # F5 #1: Load E-grade set strictly from C6 equivalence table (empty -> FAIL).
        required_e_set, resolved_lock = _resolve_required_e_grade_set(
            target_models=target_models,
            audit=audit,
            audit_e_field="e_grade_families",
            explicit_e_grade_models=e_grade_models,
            equivalence_table_path=equivalence_table_path,
            lock_sha256=lock_sha256,
            repo_root=repo_root,
        )

        # F5 #2: Strict audit fields + 3rd window interruption invariant.
        if "interrupted_window_id" not in audit or not _is_strict_int(audit["interrupted_window_id"]):
            raise ValueError("missing_or_invalid_audit_field:interrupted_window_id")
        interrupted_window = int(audit["interrupted_window_id"])
        completed_before = _require_int_list_field(audit, "completed_windows_before_stop")
        recomputed_after = _require_int_list_field(audit, "recomputed_windows_after_resume")

        valid_window_set = set(ref_windows)
        expected_3rd_window = ref_windows[2]
        expected_completed_before = list(ref_windows[:2])

        if not completed_before:
            failures.append("completed_windows_before_stop_empty")
        if not recomputed_after:
            failures.append("recomputed_windows_after_resume_empty")
        invalid_completed = sorted(set(completed_before) - valid_window_set)
        if invalid_completed:
            failures.append(f"invalid_completed_window_ids:{invalid_completed}")
        invalid_recomputed = sorted(set(recomputed_after) - valid_window_set)
        if invalid_recomputed:
            failures.append(f"invalid_recomputed_window_ids:{invalid_recomputed}")
        if interrupted_window != expected_3rd_window:
            failures.append(
                f"interrupted_window_not_3rd_window:actual={interrupted_window}:expected={expected_3rd_window}"
            )
        if interrupted_window in completed_before:
            failures.append(f"interrupted_window_in_completed_before_stop:{interrupted_window}")
        if sorted(completed_before) != expected_completed_before:
            failures.append(
                f"completed_windows_before_stop_mismatch:actual={sorted(completed_before)}:expected={expected_completed_before}"
            )
        if interrupted_window not in recomputed_after:
            failures.append(f"interrupted_window_not_in_recomputed_after_resume:{interrupted_window}")
        recomputed_completed = sorted(set(completed_before) & set(recomputed_after))
        if recomputed_completed:
            failures.append(f"completed_windows_recomputed:{recomputed_completed}")
        uncovered_windows = sorted(valid_window_set - (set(completed_before) | set(recomputed_after)))
        if uncovered_windows:
            failures.append(f"audit_windows_incomplete_coverage:{uncovered_windows}")

        # D5 distinct grants + explicit actions (no silent default!) + CR r4 F5 runner run.json/session_state.json binding.
        g1 = str(audit.get("session_1_grant_id") or "").strip()
        g2 = str(audit.get("session_2_grant_id") or "").strip()
        if not g1 or not g2:
            failures.append("resume_grant_ids_missing")
        elif g1 == g2:
            failures.append("d5_violation_same_grant_reused_for_resume")
        action1 = str(audit.get("session_1_action") or "").strip().lower()
        action2 = str(audit.get("session_2_action") or "").strip().lower()
        if action1 != "go" or action2 != "resume":
            failures.append(f"invalid_resume_actions:s1={action1 or '<missing>'}:s2={action2 or '<missing>'}")

        # CR r4 F5 + CR r5 F2: Independent runner `run.json` + `session_state.json` binding,
        # exactly 1 grant on uninterrupted reference, disjoint grants, and identical `run_key` on both sides.
        ref_used_grants, cand_used_grants, evidence_failures = _verify_pair_run_evidence(
            ref_run_dir=ref_run_dir,
            cand_run_dir=cand_run_dir,
            audit=audit,
            gate_prefix="gb3",
            expected_ref_cohort=ref_cohort,
            expected_cand_cohort=cand_cohort,
        )
        failures.extend(evidence_failures)

        # Card #917 / SPEC Appendix + CR r1 F3: Verify same-month `shadow_b` CU sum across uninterrupted + resumed
        # (and any extra sibling shadow_b roots) is <= 150.0 CU, settled, with valid `cumulative_cu`.
        # When `--cu-month` is omitted, infer month from the two compared runs (fails closed if mixed months!).
        cu_roots_to_check: list[Path | str] = [ref_run_dir, cand_run_dir, *(extra_shadow_b_runs_roots or ())]
        shadow_b_cu_summary: dict[str, Any] | None = None
        uninterrupted_cu: float | None = None
        resumed_cu: float | None = None
        shadow_b_total_cu: float | None = None
        shadow_b_run_count: int | None = None
        shadow_b_cu_within_cap = False
        try:
            eff_cu_month = cu_month if cu_month is not None else infer_shadow_b_year_month([ref_run_dir, cand_run_dir])
            shadow_b_cu_summary = verify_shadow_b_cu_cap(
                cu_roots_to_check,
                year_month=eff_cu_month,
                cap_cu=SHADOW_B_MONTHLY_CU_CAP,
                check_locks=False,
            )
            shadow_b_total_cu = float(shadow_b_cu_summary["total_cu"])
            shadow_b_run_count = int(shadow_b_cu_summary["shadow_b_run_count"])
            shadow_b_cu_within_cap = bool(shadow_b_cu_summary["within_cap"])
            for entry in shadow_b_cu_summary.get("runs") or ():
                if entry.get("run_dir") == ref_run_dir.name:
                    uninterrupted_cu = float(entry["effective_cu"])
                elif entry.get("run_dir") == cand_run_dir.name:
                    resumed_cu = float(entry["effective_cu"])
        except ShadowBCuGuardError as exc:
            failures.append(f"gb3_{exc.code}:{exc.message}")
            shadow_b_cu_summary = {"error_code": exc.code, "error": exc.message, **exc.details}
            if "total_cu" in exc.details:
                shadow_b_total_cu = float(exc.details["total_cu"])
            if "shadow_b_run_count" in exc.details:
                shadow_b_run_count = int(exc.details["shadow_b_run_count"])
            for entry in exc.details.get("runs") or ():
                if entry.get("run_dir") == ref_run_dir.name:
                    uninterrupted_cu = float(entry["effective_cu"])
                elif entry.get("run_dir") == cand_run_dir.name:
                    resumed_cu = float(entry["effective_cu"])

        # F5 #4: Cryptographic file-SHA no-recompute proof on mandatory `pre_resume_outbox/`.
        prep_prefix = str(ref_manifest.get("prep_gcs_prefix") or "universal").strip()
        sha_verified_count = 0
        sha_mismatches: list[str] = []
        pre_resume_missing: list[str] = []

        for wid in completed_before:
            if wid not in valid_window_set:
                continue
            for model in target_models:
                cand_entry = cand_map.get((wid, model))
                if cand_entry is None or not cand_entry[1].is_file():
                    pre_resume_missing.append(f"resumed:w{wid}:{model}")
                    continue
                cand_rel, cand_path, _ = cand_entry
                pre_file = _find_pre_resume_artifact(
                    pre_resume_dir,
                    cand_rel=cand_rel,
                    cohort_id=cand_cohort,
                    prep_prefix=prep_prefix,
                    wid=wid,
                    model_name=model,
                )
                if pre_file is None:
                    pre_resume_missing.append(f"pre_resume:w{wid}:{model}")
                    continue
                if sha256_file(pre_file) != sha256_file(cand_path):
                    sha_mismatches.append(f"w{wid}:{model}")
                else:
                    sha_verified_count += 1

        if pre_resume_missing:
            failures.append(f"pre_resume_completed_artifacts_missing:{len(pre_resume_missing)}")
        if sha_mismatches:
            failures.append(f"completed_window_artifact_sha_changed_after_resume:{','.join(sha_mismatches[:5])}")

        # Verify interrupted window (and later windows) were NOT already complete in pre_resume_outbox.
        for wid in [w for w in ref_windows if w >= interrupted_window]:
            present_in_pre = 0
            for model in target_models:
                cand_entry = cand_map.get((wid, model))
                cand_rel = cand_entry[0] if cand_entry is not None else f"walk_forward/oof_cohorts/{cand_cohort}/w{wid}/{model_slug(model)}.npz"
                if _find_pre_resume_artifact(
                    pre_resume_dir,
                    cand_rel=cand_rel,
                    cohort_id=cand_cohort,
                    prep_prefix=prep_prefix,
                    wid=wid,
                    model_name=model,
                ) is not None:
                    present_in_pre += 1
            if present_in_pre == len(target_models):
                failures.append(f"pre_resume_outbox_already_complete_for_window_ge_interrupted:w{wid}")

        # Run real C3 `select_oof_resume_artifacts` when canonical runner paths are present.
        req_fams = tuple(roster["active_families"])
        req_challs = tuple(roster["active_challengers"])
        plan = select_oof_resume_artifacts(
            pre_resume_dir,
            cohort_id=cand_cohort,
            prep_prefix=prep_prefix,
            required_families=req_fams,
            required_challengers=req_challs,
            window_ids=ref_windows,
            require_recovery_evidence=bool(audit.get("require_recovery_evidence", False)),
        )
        pre_resume_plan_summary = {
            "complete_windows": list(plan.complete_windows),
            "partial_windows_skipped": list(plan.partial_windows_skipped),
            "missing_windows": list(plan.missing_windows),
            "staged_count": len(plan.staged_rel_paths),
            "sha_verified_completed_artifacts": sha_verified_count,
        }
        if plan.staged_rel_paths or plan.complete_windows or plan.partial_windows_skipped:
            if sorted(plan.complete_windows) != sorted(completed_before):
                failures.append(
                    f"pre_resume_complete_windows_mismatch:runner={list(plan.complete_windows)}:audit={completed_before}"
                )
            if interrupted_window in plan.complete_windows:
                failures.append(f"interrupted_window_incorrectly_staged:{interrupted_window}")

        # Compare every (window, candidate) pair via verify_publish/compare.py + finiteness guard.
        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        missing_files: list[str] = []
        non_finite_pairs: list[str] = []
        non_e_violations: list[str] = []
        drift_pairs: list[str] = []

        for wid in ref_windows:
            for model in target_models:
                pair_key = f"w{wid}:{model}"
                ref_entry = ref_map.get((wid, model))
                cand_entry = cand_map.get((wid, model))
                if ref_entry is None or not ref_entry[1].is_file():
                    missing_files.append(f"ref:{pair_key}")
                    continue
                if cand_entry is None or not cand_entry[1].is_file():
                    missing_files.append(f"resumed:{pair_key}")
                    continue
                if os.path.samefile(ref_entry[1], cand_entry[1]):
                    failures.append(f"gb3_self_comparison_same_artifact_file:{pair_key}")
                    continue
                ref_payload = load_array_payload(ref_entry[1], legacy=False)
                cand_payload = load_array_payload(cand_entry[1], legacy=False)
                try:
                    assert_finite_array_payload(ref_payload, label=f"ref:{pair_key}")
                    assert_finite_array_payload(cand_payload, label=f"resumed:{pair_key}")
                except ValueError as exc:
                    non_finite_pairs.append(str(exc))
                    grades[pair_key] = GRADE_DRIFT
                    grade_counts[GRADE_DRIFT] += 1
                    continue
                rep = compare_arrays(ref_payload, cand_payload)
                grades[pair_key] = rep.grade
                grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
                if rep.grade == GRADE_DRIFT:
                    drift_pairs.append(f"{pair_key}({rep.reason})")
                elif model in required_e_set and rep.grade != GRADE_EXACT:
                    non_e_violations.append(f"{pair_key}(grade={rep.grade})")

        if missing_files:
            failures.append(f"missing_comparison_artifacts:{len(missing_files)}")
        if non_finite_pairs:
            failures.append(f"non_finite_oof_arrays:{','.join(non_finite_pairs[:5])}")
        if drift_pairs:
            failures.append(f"drift_detected:{','.join(drift_pairs[:5])}")
        if non_e_violations:
            failures.append(f"e_grade_parity_failed:{','.join(non_e_violations[:5])}")

        passed = not failures
        reason = "gb3_resume_no_recompute_and_e_parity_passed" if passed else ";".join(failures)
        row = GateRow(
            gate="G-B3",
            passed=passed,
            reason=reason,
            metrics={
                "expected_folds": expected_folds,
                "windows_compared": len(ref_windows),
                "candidates_compared": len(target_models),
                "pairs_compared": len(grades),
                "completed_windows_before_stop": completed_before,
                "interrupted_window_id": interrupted_window,
                "recomputed_completed_windows_count": len(recomputed_completed),
                "pre_resume_sha_verified_count": sha_verified_count,
                "uninterrupted_grant_count": len(ref_used_grants),
                "resumed_grant_count": len(cand_used_grants),
                "uninterrupted_cu": uninterrupted_cu,
                "resumed_cu": resumed_cu,
                "shadow_b_total_cu": shadow_b_total_cu,
                "shadow_b_run_count": shadow_b_run_count,
                "shadow_b_cu_cap": SHADOW_B_MONTHLY_CU_CAP,
                "shadow_b_cu_within_cap": shadow_b_cu_within_cap,
                "required_e_model_count": len(required_e_set),
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "missing_artifact_count": len(missing_files),
            },
            details={
                "cohort_id": cand_cohort,
                "producer_source_sha": cand_sha,
                "c6_lock_sha256": resolved_lock,
                "required_e_models": sorted(required_e_set),
                "interrupted_window_id": interrupted_window,
                "recomputed_windows_after_resume": recomputed_after,
                "pre_resume_plan": pre_resume_plan_summary,
                "pre_resume_missing": pre_resume_missing[:10],
                "pre_resume_sha_mismatches": sha_mismatches[:10],
                "missing_files": missing_files[:10],
                "non_e_violations": non_e_violations[:10],
                "drift_pairs": drift_pairs[:10],
                "shadow_b_cu_check": shadow_b_cu_summary,
                "grades": grades,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B3",
            passed=False,
            reason=f"gb3_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance


def _find_forward_file(base_dir: Path, model_name: str) -> Path | None:
    for ext in (".json", ".npz"):
        candidate = base_dir / f"{model_name}{ext}"
        if candidate.is_file():
            return candidate
        nested = base_dir / "forward" / f"{model_name}{ext}"
        if nested.is_file():
            return nested
    return None


def _check_gc4_full_fit(
    ff_dir: Path,
    *,
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
    equivalence_table_path: Path | None = None,
    lock_sha256: str | None = None,
    disabled_families: Sequence[str] | None = None,
    repo_root: Path | None = None,
) -> tuple[GateRow, dict[str, Any]]:
    """Verify G-C4 full-fit interrupted-rerun parity against uninterrupted reference."""
    provenance: dict[str, Any] = {}
    try:
        if not ff_dir.is_dir():
            raise ValueError(f"missing_directory:gc4_full_fit:{ff_dir}")

        ref_dir = ff_dir / "uninterrupted"
        cand_dir = ff_dir / "resumed"
        if not ref_dir.is_dir():
            raise ValueError("missing_directory:uninterrupted")
        if not cand_dir.is_dir():
            raise ValueError("missing_directory:resumed")
        _assert_distinct_paths(ref_dir, cand_dir, error_code="gc4_self_comparison_same_resolved_path")

        audit_path = cand_dir / "resume_audit.json"
        if not audit_path.is_file():
            audit_path = ff_dir / "resume_audit.json"
        audit = load_json_strict(audit_path, label="gc4_resume_audit")

        provenance = {
            "live_sha": audit.get("live_sha") or audit.get("producer_source_sha"),
            "cohort_id": audit.get("cohort_id"),
            "run_key": audit.get("run_key"),
        }

        # F5 #1: Read target model list from live roster — NEVER trust audit["models"] to shrink scope!
        roster = load_live_roster(repo_root, disabled_families=disabled_families)
        live_families = tuple(roster["active_families"])
        known_all = set(roster["all_candidates"]) | set(KNOWN_MODEL_TYPE_SPECS.keys())

        if candidates is not None:
            requested = tuple(dict.fromkeys(str(c).strip() for c in candidates if str(c).strip()))
            if not requested:
                raise ValueError("candidate_list_empty")
            unknown = sorted(set(requested) - known_all)
            if unknown:
                raise ValueError(f"gc4_unknown_candidates:{','.join(unknown)}")
            req_set = set(requested)
            covers_valid_scope = (
                set(live_families).issubset(req_set)
                or set(D7_REQUIRED_NEW_ALIASES).issubset(req_set)
                or set(D7_DEC29_NEW_ALIASES).issubset(req_set)
            )
            if not covers_valid_scope:
                raise ValueError("gc4_candidates_narrowed_below_live_or_d7_scope")
            target_models = requested
        else:
            target_models = live_families

        # F5 #1: Derive E-grade set strictly from C6 equivalence table (empty -> FAIL!).
        required_e_set, resolved_lock = _resolve_required_e_grade_set(
            target_models=target_models,
            audit=audit,
            audit_e_field="e_grade_models",
            explicit_e_grade_models=e_grade_models,
            equivalence_table_path=equivalence_table_path,
            lock_sha256=lock_sha256,
            repo_root=repo_root,
        )

        # Verify runner policy invariant: full-fit interruptions ALWAYS do full_rerun=True.
        runner_plan = select_full_fit_resume_artifacts()

        failures: list[str] = []
        if not runner_plan.full_rerun:
            failures.append("runner_full_fit_resume_plan_not_full_rerun")
        if audit.get("full_rerun") is not True:
            failures.append("audit_full_rerun_not_true")

        # If audit lists `models`, it MUST cover all `target_models` (cannot shrink to 1 model like LightGBM!).
        if "models" in audit:
            raw_audit_models = audit.get("models")
            if not isinstance(raw_audit_models, list) or not raw_audit_models:
                failures.append("gc4_audit_models_invalid")
            else:
                audit_model_set = {str(m).strip() for m in raw_audit_models if str(m).strip()}
                missing_in_audit = sorted(set(target_models) - audit_model_set)
                if missing_in_audit:
                    failures.append(f"gc4_audit_models_missing_live_roster:{','.join(missing_in_audit[:5])}")

        g1 = str(audit.get("session_1_grant_id") or "").strip()
        g2 = str(audit.get("session_2_grant_id") or "").strip()
        if not g1 or not g2:
            failures.append("resume_grant_ids_missing")
        elif g1 == g2:
            failures.append("d5_violation_same_grant_reused_for_full_fit_rerun")

        action1 = str(audit.get("session_1_action") or "").strip().lower()
        action2 = str(audit.get("session_2_action") or "").strip().lower()
        if action1 != "go" or action2 != "resume":
            failures.append(f"invalid_full_fit_resume_actions:s1={action1 or '<missing>'}:s2={action2 or '<missing>'}")

        # CR r5 F3: Enforce the exact same anti-self-copy / run-evidence checks as G-B3.
        expected_ff_cohort = str(audit.get("cohort_id") or "").strip() or None
        ref_used_grants, cand_used_grants, evidence_failures = _verify_pair_run_evidence(
            ref_run_dir=ref_dir,
            cand_run_dir=cand_dir,
            audit=audit,
            gate_prefix="gc4",
            expected_ref_cohort=expected_ff_cohort,
            expected_cand_cohort=expected_ff_cohort,
        )
        failures.extend(evidence_failures)

        grades: dict[str, str] = {}
        grade_counts = {GRADE_EXACT: 0, GRADE_NUMERIC: 0, GRADE_DRIFT: 0}
        missing_files: list[str] = []
        non_finite_models: list[str] = []
        non_e_violations: list[str] = []
        drift_models: list[str] = []

        for model in target_models:
            ref_file = _find_forward_file(ref_dir, model)
            cand_file = _find_forward_file(cand_dir, model)
            if ref_file is None:
                missing_files.append(f"ref:{model}")
                continue
            if cand_file is None:
                missing_files.append(f"resumed:{model}")
                continue
            if os.path.samefile(ref_file, cand_file):
                failures.append(f"gc4_self_comparison_same_forward_file:{model}")
                continue
            ref_payload = load_array_payload(ref_file, legacy=False)
            cand_payload = load_array_payload(cand_file, legacy=False)
            try:
                assert_finite_array_payload(ref_payload, label=f"ref:{model}")
                assert_finite_array_payload(cand_payload, label=f"resumed:{model}")
            except ValueError as exc:
                non_finite_models.append(str(exc))
                grades[model] = GRADE_DRIFT
                grade_counts[GRADE_DRIFT] += 1
                continue
            rep = compare_arrays(ref_payload, cand_payload)
            grades[model] = rep.grade
            grade_counts[rep.grade] = grade_counts.get(rep.grade, 0) + 1
            if rep.grade == GRADE_DRIFT:
                drift_models.append(f"{model}({rep.reason})")
            elif model in required_e_set and rep.grade != GRADE_EXACT:
                non_e_violations.append(f"{model}(grade={rep.grade})")

        if missing_files:
            failures.append(f"missing_full_fit_forward_files:{len(missing_files)}")
        if non_finite_models:
            failures.append(f"non_finite_full_fit_arrays:{','.join(non_finite_models[:5])}")
        if drift_models:
            failures.append(f"drift_detected:{','.join(drift_models[:5])}")
        if non_e_violations:
            failures.append(f"e_grade_parity_failed:{','.join(non_e_violations[:5])}")

        passed = not failures
        reason = "gc4_full_fit_rerun_e_parity_passed" if passed else ";".join(failures)
        row = GateRow(
            gate="G-C4",
            passed=passed,
            reason=reason,
            metrics={
                "models_compared": len(grades),
                "expected_model_count": len(target_models),
                "required_e_model_count": len(required_e_set),
                "full_rerun": bool(audit.get("full_rerun")),
                "uninterrupted_grant_count": len(ref_used_grants),
                "resumed_grant_count": len(cand_used_grants),
                "grade_E_count": grade_counts[GRADE_EXACT],
                "grade_N_count": grade_counts[GRADE_NUMERIC],
                "grade_D_count": grade_counts[GRADE_DRIFT],
                "missing_file_count": len(missing_files),
            },
            details={
                "c6_lock_sha256": resolved_lock,
                "required_e_models": sorted(required_e_set),
                "missing_files": missing_files,
                "non_e_violations": non_e_violations,
                "drift_models": drift_models,
                "grades": grades,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-C4",
            passed=False,
            reason=f"gc4_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, provenance


def check_gb3_gc4(
    input_dir: Path,
    *,
    mode: str = "both",
    candidates: Sequence[str] | None = None,
    e_grade_models: Sequence[str] | None = None,
    expected_folds: int = DEFAULT_EXPECTED_FOLDS,
    equivalence_table_path: Path | None = None,
    lock_sha256: str | None = None,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    disabled_families: Sequence[str] | None = None,
    explicit_challenger_slots: Sequence[str] | None = None,
    challengers_disabled: bool = False,
    extra_shadow_b_runs_roots: Sequence[Path | str] | None = None,
    cu_month: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Run G-B3 (OOF), G-C4 (full-fit), or both against `input_dir`."""
    base = Path(input_dir)
    if mode not in {"oof", "full-fit", "both"}:
        row = GateRow(gate="G-B3", passed=False, reason=f"invalid_mode:{mode}")
        return build_gate_report(
            script="check_gb3_gc4",
            input_dir=base,
            gates=[row],
            live_sha=live_sha,
            cohort_id=cohort_id,
            run_key=run_key,
        )

    gates: list[GateRow] = []
    merged_prov: dict[str, Any] = {}
    if mode in {"oof", "both"}:
        oof_dir = base / "oof" if (base / "oof").is_dir() or mode == "both" else base
        row, prov = _check_gb3_oof(
            oof_dir,
            candidates=candidates,
            e_grade_models=e_grade_models,
            expected_folds=expected_folds,
            equivalence_table_path=equivalence_table_path,
            lock_sha256=lock_sha256,
            live_sha=live_sha,
            disabled_families=disabled_families,
            explicit_challenger_slots=explicit_challenger_slots,
            challengers_disabled=challengers_disabled,
            extra_shadow_b_runs_roots=extra_shadow_b_runs_roots,
            cu_month=cu_month,
            repo_root=repo_root,
        )
        gates.append(row)
        merged_prov.update({k: v for k, v in prov.items() if v})
    if mode in {"full-fit", "both"}:
        ff_dir = base / "full_fit" if (base / "full_fit").is_dir() or mode == "both" else base
        row, prov = _check_gc4_full_fit(
            ff_dir,
            candidates=candidates,
            e_grade_models=e_grade_models,
            equivalence_table_path=equivalence_table_path,
            lock_sha256=lock_sha256,
            disabled_families=disabled_families,
            repo_root=repo_root,
        )
        gates.append(row)
        merged_prov.update({k: v for k, v in prov.items() if v})

    return build_gate_report(
        script="check_gb3_gc4",
        input_dir=base,
        gates=gates,
        live_sha=live_sha or merged_prov.get("live_sha"),
        cohort_id=cohort_id or merged_prov.get("cohort_id"),
        run_key=run_key or merged_prov.get("run_key"),
    )


def build_parser() -> argparse.ArgumentParser:
    epilog = (
        "Required files inside --input-dir (for G-B3 OOF under oof/ and G-C4 full-fit under full_fit/):\n"
        "  uninterrupted/outbox/             : uninterrupted reference OOF outbox (G-B3, distinct physical path)\n"
        "  uninterrupted/run.json            : runner run.json for uninterrupted run (run_key, cohort_id)\n"
        "  uninterrupted/session_state.json  : runner session_state.json (run_key matching resumed, exactly 1 grant, disjoint from resumed, settled cumulative_cu)\n"
        "  resumed/outbox/                   : resumed OOF outbox (G-B3, distinct physical path)\n"
        "  resumed/run.json                  : runner run.json for resumed run (run_key == uninterrupted, cohort_id)\n"
        "  resumed/session_state.json        : runner session_state.json (run_key == uninterrupted, used_grant_ids == [s1_grant, s2_grant], settled cumulative_cu; G-B3 total <= 150 CU)\n"
        "  pre_resume_outbox/                : snapshot of outbox taken BEFORE resume (G-B3, proves SHA no-recompute)\n"
        "  resumed/resume_audit.json         : assembled by M1-c from session_state.json + runner logs;\n"
        "    REQUIRED fields: interrupted_window_id (3rd window, G-B3), completed_windows_before_stop (G-B3),\n"
        "                     recomputed_windows_after_resume (G-B3), full_rerun=true (G-C4), session_1_grant_id,\n"
        "                     session_2_grant_id, session_1_action='go', session_2_action='resume', lock_sha256.\n"
        "Note: report.py requires G-B3 windows_compared == 7."
    )
    parser = argparse.ArgumentParser(
        prog="check_gb3_gc4",
        description="G-B3 (OOF) & G-C4 (full-fit) interrupted-resume parity checker",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with uninterrupted/ & resumed/")
    parser.add_argument("--mode", choices=("oof", "full-fit", "both"), default="both", help="Which gate(s) to check")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--candidates", default=None, help="Optional comma-separated candidate list (must cover valid scope)")
    parser.add_argument("--candidates-file", type=Path, default=None, help="Optional file containing candidate list")
    parser.add_argument("--expected-folds", type=int, default=DEFAULT_EXPECTED_FOLDS, help="Expected fold count (default 7)")
    parser.add_argument("--e-grade-models", default=None, help="Optional comma-separated models to add to C6 E-grade set")
    parser.add_argument("--equivalence-table", type=Path, default=None, help="Optional path to C6 r33_colab_equivalence_v1.json")
    parser.add_argument("--lock-sha256", default=None, help="Optional 64-hex lock sha256 for C6 equivalence table lookup")
    parser.add_argument("--disabled-families", default=None, help="Comma-separated R33_FAMILY_DISABLED list")
    parser.add_argument("--challenger-slots", default=None, help="Comma-separated explicit R33_OOF_CHALLENGER_MODELS list")
    parser.add_argument("--challengers-disabled", action="store_true", default=False, help="R33_OOF_CHALLENGERS_DISABLED=1")
    parser.add_argument(
        "--extra-shadow-b-runs-root",
        action="append",
        type=Path,
        default=None,
        help="Optional extra same-month shadow_b runs_root included in G-B3 <= 150 CU total check (repeatable)",
    )
    parser.add_argument("--cu-month", default=None, help="Optional YYYY-MM month (Asia/Taipei) for G-B3 Shadow-B CU check")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        candidates = parse_candidate_list(
            candidates_csv=args.candidates,
            candidates_file=args.candidates_file,
        )
    except ValueError as exc:
        report = build_gate_report(
            script="check_gb3_gc4",
            input_dir=args.input_dir,
            gates=[GateRow(gate="G-B3", passed=False, reason=str(exc))],
            live_sha=args.live_sha,
            cohort_id=args.cohort_id,
            run_key=args.run_key,
        )
        text = write_gate_report(report, args.output)
        if args.output is None:
            sys.stdout.write(text)
        return 1

    e_models = [x.strip() for x in args.e_grade_models.split(",") if x.strip()] if args.e_grade_models is not None else None
    disabled_fams = [x.strip() for x in args.disabled_families.split(",") if x.strip()] if args.disabled_families else None
    challenger_slots = [x.strip() for x in args.challenger_slots.split(",") if x.strip()] if args.challenger_slots else None

    report = check_gb3_gc4(
        args.input_dir,
        mode=args.mode,
        candidates=candidates,
        e_grade_models=e_models,
        expected_folds=args.expected_folds,
        equivalence_table_path=args.equivalence_table,
        lock_sha256=args.lock_sha256,
        live_sha=args.live_sha,
        cohort_id=args.cohort_id,
        run_key=args.run_key,
        disabled_families=disabled_fams,
        explicit_challenger_slots=challenger_slots,
        challengers_disabled=bool(args.challengers_disabled),
        extra_shadow_b_runs_roots=args.extra_shadow_b_runs_root,
        cu_month=args.cu_month,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
