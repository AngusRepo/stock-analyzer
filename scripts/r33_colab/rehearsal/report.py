"""Rehearsal report aggregator: merges gate JSONs into REPORT.md with plain-language first sentence.

Implements board#888 + SPEC §5.3 / SUBCARDS C8-C10 reporting contract, CR r1 F3, and CR r2 F2:
- By default requires ALL 11 rehearsal gates:
    G-B1, G-B2, G-B3, G-B4, G-B5, G-B6, G-C1, G-C2, G-C3, G-C4, D7
  (NEVER reports "全部通過" when only 1 gate JSON is supplied or when G-C1 is absent!).
- Whenever G-C1 is missing, explicitly states "還缺 G-C1，不能判定 Part 2" and marks `part2_decidable=False`.
- Duplicate gate appearance (even if both are PASS!) -> FAIL-CLOSED (`duplicate_gate:<gate>`).
- 3-group rehearsal provenance & freshness checks (CR r2 F2):
    * Group 1 — OOF gates (`G-B1`..`G-B6`): identical `live_sha`, `cohort_id`, and valid `r33-oof-` `run_key`.
    * Group 2 — Full-fit gates (`G-C2`, `G-C3`, `G-C4`, `D7`): identical `live_sha` and `cohort_id` matching
      Group 1 (`G-B`); `G-C2..G-C4` share an identical valid `r33-ff-` `run_key`, and `D7` carries either
      that same `r33-ff-` key or its own separate valid `r33-ff-` `run_key` if opened as a separate request.
    * Group 3 — Historical December baseline (`G-C1`): matched explicitly against caller-supplied
      `--gc1-sha` / `--gc1-cohort` (12月 SHA & 12月 cohort per SPEC §5.3), NOT compared against live
      `G-B`/`G-C2..G-C4`/`D7` identity and NOT counted in the 7-day cross-gate timestamp span.
    * Live gate timestamp span (all gates except `G-C1`) MUST be <= `max_span_hours` (default 168 h / 7 d),
      and every gate JSON MUST be within `max_age_hours` (default 336 h / 14 d) of `now`.
- Strict boolean check on `passed` (`isinstance(val, bool)` — never accepts string `"true"`).
- Outputs `REPORT.md` where:
  1. The VERY FIRST LINE is a plain-language zh-TW verdict (白話結論).
  2. Verified findings (`【已證實】`) and inferences (`【推論】`) are strictly separated.
  3. All bucket names, tokens, and TOTP codes are redacted.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
from typing import Any, Sequence

from scripts.r33_colab.verify_publish.common import is_hex40

from .common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    GATE_REPORT_SCHEMA_VERSION,
    sanitize_report_payload,
)

DEFAULT_EXPECTED_GATES: tuple[str, ...] = (
    "G-B1",
    "G-B2",
    "G-B3",
    "G-B4",
    "G-B5",
    "G-B6",
    "G-C1",
    "G-C2",
    "G-C3",
    "G-C4",
    "D7",
)

OOF_GROUP_GATES: frozenset[str] = frozenset({"G-B1", "G-B2", "G-B3", "G-B4", "G-B5", "G-B6"})
FULL_FIT_GROUP_GATES: frozenset[str] = frozenset({"G-C2", "G-C3", "G-C4"})
D7_GATE: str = "D7"
GC1_GATE: str = "G-C1"
LIVE_REHEARSAL_GATES: frozenset[str] = OOF_GROUP_GATES | FULL_FIT_GROUP_GATES | {D7_GATE}

_RUN_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{3,80}$")

_GATE_ORDER: tuple[str, ...] = DEFAULT_EXPECTED_GATES
REQUIRED_OOF_FOLDS: int = 7
DEFAULT_MAX_SPAN_HOURS: float = 168.0  # 7 days across live C8-C10 rehearsal window (excluding G-C1)
DEFAULT_MAX_AGE_HOURS: float = 336.0   # 14 days freshness ceiling
_MAX_FUTURE_SKEW_SECONDS: float = 600.0


def _is_valid_run_key(value: str, *, required_prefix: str | None = None) -> bool:
    clean = str(value or "").strip()
    if not _RUN_KEY_RE.fullmatch(clean):
        return False
    if required_prefix is not None and not clean.startswith(required_prefix):
        return False
    return True


def _gate_sort_key(gate_name: str) -> tuple[int, str]:
    try:
        return (_GATE_ORDER.index(gate_name), gate_name)
    except ValueError:
        return (len(_GATE_ORDER), gate_name)


def _summarize_metrics(metrics: dict[str, Any]) -> str:
    if not metrics:
        return "—"
    parts: list[str] = []
    for k in sorted(metrics):
        v = metrics[k]
        if isinstance(v, (dict, list)) and len(str(v)) > 48:
            continue
        parts.append(f"{k}={v}")
        if len(parts) >= 5:
            break
    return ", ".join(parts) if parts else "—"


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def merge_gate_reports(
    *,
    input_dir: Path | None = None,
    gate_json_paths: Sequence[Path] | None = None,
    expected_gates: Sequence[str] | None = None,
    gc1_expected_sha: str | None = None,
    gc1_expected_cohort: str | None = None,
    title: str = "R33 Colab 演練報告",
    max_span_hours: float = DEFAULT_MAX_SPAN_HOURS,
    max_age_hours: float = DEFAULT_MAX_AGE_HOURS,
    now: datetime | None = None,
) -> tuple[dict[str, Any], str]:
    """Merge gate JSONs into `(summary_dict, report_markdown)`.

    Fail-closed on: missing expected gates (defaults to all 11 gates incl. G-C1),
    duplicate gates, missing/conflicting 3-group rehearsal provenance (`G-B` OOF,
    `G-C2..G-C4/D7` full-fit, and `G-C1` December baseline), stale or out-of-window
    `generated_at`, unreadable JSON, wrong schema, or any failed gate.
    """
    ref_now = (now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc))
    effective_expected: tuple[str, ...] = (
        tuple(dict.fromkeys(str(g).strip() for g in expected_gates if str(g).strip()))
        if expected_gates is not None
        else DEFAULT_EXPECTED_GATES
    )

    files: list[Path] = []
    errors: list[str] = []

    if gate_json_paths:
        files.extend(Path(p) for p in gate_json_paths)
    elif input_dir is not None:
        base = Path(input_dir)
        if not base.is_dir():
            errors.append(f"missing_input_dir:{base}")
        else:
            files.extend(
                sorted(
                    p for p in base.glob("*.json")
                    if p.name != "summary.json"
                )
            )
    else:
        errors.append("no_input_dir_or_gate_json_provided")

    if not files and not errors:
        errors.append("no_gate_json_files_found")

    gate_rows: list[dict[str, Any]] = []
    inferred_notes: list[str] = []
    source_files: list[str] = []

    # Per-group provenance accumulators (CR r2 F2).
    live_shas: dict[str, str] = {}
    live_cohorts: dict[str, str] = {}
    oof_run_keys: dict[str, str] = {}
    ff_run_keys: dict[str, str] = {}
    d7_run_keys: dict[str, str] = {}
    gc1_shas: dict[str, str] = {}
    gc1_cohorts: dict[str, str] = {}
    live_timestamps: list[tuple[str, datetime]] = []

    for fp in files:
        if not fp.is_file():
            errors.append(f"missing_gate_json:{fp.name}")
            continue
        try:
            doc = json.loads(fp.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"unreadable_gate_json:{fp.name}:{exc}")
            continue
        if not isinstance(doc, dict) or doc.get("schema_version") != GATE_REPORT_SCHEMA_VERSION:
            errors.append(f"invalid_gate_schema:{fp.name}")
            continue
        raw_gates = doc.get("gates")
        if not isinstance(raw_gates, list) or not raw_gates:
            errors.append(f"empty_gates_in_file:{fp.name}")
            continue

        # Strict provenance checks on every gate JSON (live_sha, cohort_id, run_key, generated_at).
        doc_live_sha = str(doc.get("live_sha") or "").strip().lower()
        doc_cohort = str(doc.get("cohort_id") or "").strip()
        doc_run_key = str(doc.get("run_key") or "").strip()
        doc_ts = _parse_iso_utc(doc.get("generated_at"))

        sha_ok = is_hex40(doc_live_sha)
        if not sha_ok:
            errors.append(f"missing_or_invalid_live_sha:{fp.name}")

        if not doc_cohort:
            errors.append(f"missing_cohort_id:{fp.name}")

        if not doc_run_key:
            errors.append(f"missing_run_key:{fp.name}")

        if doc_ts is None:
            errors.append(f"missing_or_invalid_generated_at:{fp.name}")
        else:
            age_hours = (ref_now - doc_ts).total_seconds() / 3600.0
            if age_hours > max_age_hours:
                errors.append(
                    f"stale_gate_timestamp:{fp.name}:{doc.get('generated_at')}:age_h={round(age_hours, 2)}"
                )
            elif (doc_ts - ref_now).total_seconds() > _MAX_FUTURE_SKEW_SECONDS:
                errors.append(f"future_gate_timestamp:{fp.name}:{doc.get('generated_at')}")

        source_files.append(fp.name)
        file_has_live_gate = False
        for g in raw_gates:
            if not isinstance(g, dict) or "gate" not in g or "passed" not in g:
                errors.append(f"malformed_gate_row:{fp.name}")
                continue
            if not isinstance(g.get("passed"), bool):
                errors.append(f"invalid_passed_type:{fp.name}:{g.get('gate')}:{type(g.get('passed')).__name__}")
                continue
            gate_name = str(g["gate"])
            row = dict(g)
            row["_source_file"] = fp.name
            gate_rows.append(row)

            # CR r4 F4: Enforce SPEC V2 full-scope invariants on G-B1 (7 folds + live_import) and G-B3 (7 folds).
            row_metrics = g.get("metrics") if isinstance(g.get("metrics"), dict) else {}
            if gate_name == "G-B1":
                exp_folds = row_metrics.get("expected_folds")
                if isinstance(exp_folds, bool) or not isinstance(exp_folds, int) or exp_folds != REQUIRED_OOF_FOLDS:
                    errors.append(f"gb1_expected_folds_not_{REQUIRED_OOF_FOLDS}:{fp.name}:{exp_folds!r}")
                r_src = str(row_metrics.get("roster_source") or "").strip()
                if r_src != "live_import":
                    errors.append(f"gb1_roster_source_not_live_import:{fp.name}:{r_src or '<missing>'}")
            elif gate_name == "G-B3":
                win_cmp = row_metrics.get("windows_compared")
                if isinstance(win_cmp, bool) or not isinstance(win_cmp, int) or win_cmp != REQUIRED_OOF_FOLDS:
                    errors.append(f"gb3_windows_compared_not_{REQUIRED_OOF_FOLDS}:{fp.name}:{win_cmp!r}")
                if "expected_folds" in row_metrics:
                    gb3_exp = row_metrics.get("expected_folds")
                    if isinstance(gb3_exp, bool) or not isinstance(gb3_exp, int) or gb3_exp != REQUIRED_OOF_FOLDS:
                        errors.append(f"gb3_expected_folds_not_{REQUIRED_OOF_FOLDS}:{fp.name}:{gb3_exp!r}")

            key_tag = f"{fp.name}:{gate_name}"
            if gate_name == GC1_GATE:
                if sha_ok:
                    gc1_shas[key_tag] = doc_live_sha
                if doc_cohort:
                    gc1_cohorts[key_tag] = doc_cohort
                if doc_run_key and not _is_valid_run_key(doc_run_key):
                    errors.append(f"invalid_run_key_format:{key_tag}:{doc_run_key}")
            else:
                file_has_live_gate = True
                if sha_ok:
                    live_shas[key_tag] = doc_live_sha
                if doc_cohort:
                    live_cohorts[key_tag] = doc_cohort
                if gate_name in OOF_GROUP_GATES:
                    if doc_run_key:
                        if not _is_valid_run_key(doc_run_key, required_prefix="r33-oof-"):
                            errors.append(f"oof_run_key_invalid:{key_tag}:{doc_run_key}")
                        else:
                            oof_run_keys[key_tag] = doc_run_key
                elif gate_name in FULL_FIT_GROUP_GATES:
                    if doc_run_key:
                        if not _is_valid_run_key(doc_run_key, required_prefix="r33-ff-"):
                            errors.append(f"full_fit_run_key_invalid:{key_tag}:{doc_run_key}")
                        else:
                            ff_run_keys[key_tag] = doc_run_key
                elif gate_name == D7_GATE:
                    if doc_run_key:
                        if not _is_valid_run_key(doc_run_key, required_prefix="r33-ff-"):
                            errors.append(f"d7_run_key_invalid:{key_tag}:{doc_run_key}")
                        else:
                            d7_run_keys[key_tag] = doc_run_key
                else:
                    if doc_run_key and not _is_valid_run_key(doc_run_key):
                        errors.append(f"invalid_run_key_format:{key_tag}:{doc_run_key}")

        if file_has_live_gate and doc_ts is not None:
            live_timestamps.append((fp.name, doc_ts))

        for note in doc.get("inferred_notes") or ():
            clean_note = str(note).strip()
            if clean_note:
                inferred_notes.append(clean_note)

    # CR r2 F2: 3-group cross-file rehearsal coherence checks:
    # 1. Live gates (G-B1..G-B6, G-C2, G-C3, G-C4, D7) MUST share one live_sha and one cohort_id.
    unique_live_shas = sorted(set(live_shas.values()))
    unique_live_cohorts = sorted(set(live_cohorts.values()))
    if len(unique_live_shas) > 1:
        errors.append(f"live_sha_mismatch_across_gates:{','.join(unique_live_shas)}")
    if len(unique_live_cohorts) > 1:
        errors.append(f"cohort_id_mismatch_across_gates:{','.join(unique_live_cohorts)}")

    # 2. OOF gates (G-B1..G-B6) MUST share one `r33-oof-` run_key; Full-fit gates (G-C2..G-C4)
    #    MUST share one `r33-ff-` run_key; D7 may either match G-C2..G-C4 or carry its own valid `r33-ff-` run_key.
    unique_oof_keys = sorted(set(oof_run_keys.values()))
    unique_ff_keys = sorted(set(ff_run_keys.values()))
    unique_d7_keys = sorted(set(d7_run_keys.values()))
    if len(unique_oof_keys) > 1:
        errors.append(f"oof_run_key_mismatch_across_gb_gates:{','.join(unique_oof_keys)}")
    if len(unique_ff_keys) > 1:
        errors.append(f"full_fit_run_key_mismatch_across_gc_gates:{','.join(unique_ff_keys)}")

    # 3. G-C1 (December baseline): verified explicitly against caller-provided --gc1-sha and --gc1-cohort,
    #    NOT compared against live SHA/cohort and NOT included in live 7-day timestamp span.
    seen_gates = {str(r["gate"]) for r in gate_rows}
    unique_gc1_shas = sorted(set(gc1_shas.values()))
    unique_gc1_cohorts = sorted(set(gc1_cohorts.values()))
    if GC1_GATE in seen_gates:
        exp_gc1_sha = str(gc1_expected_sha or "").strip().lower()
        exp_gc1_cohort = str(gc1_expected_cohort or "").strip()
        if not exp_gc1_sha:
            errors.append("gc1_expected_sha_required")
        elif not is_hex40(exp_gc1_sha):
            errors.append(f"gc1_expected_sha_invalid:{exp_gc1_sha}")
        elif unique_gc1_shas != [exp_gc1_sha]:
            errors.append(
                f"gc1_live_sha_mismatch:actual={','.join(unique_gc1_shas) or '<missing>'}:expected={exp_gc1_sha}"
            )
        if not exp_gc1_cohort:
            errors.append("gc1_expected_cohort_required")
        elif unique_gc1_cohorts != [exp_gc1_cohort]:
            errors.append(
                f"gc1_cohort_id_mismatch:actual={','.join(unique_gc1_cohorts) or '<missing>'}:expected={exp_gc1_cohort}"
            )

    # 4. Timestamp span check over live gates only (G-C1 excluded per CR r2 F2).
    if len(live_timestamps) >= 2:
        min_ts = min(ts for _, ts in live_timestamps)
        max_ts = max(ts for _, ts in live_timestamps)
        span_hours = (max_ts - min_ts).total_seconds() / 3600.0
        if span_hours > max_span_hours:
            errors.append(
                f"rehearsal_timestamp_span_exceeded:span_h={round(span_hours, 2)}:max_h={max_span_hours}"
            )

    # Duplicate gate appearance ALWAYS fails closed (even if both rows are PASS!).
    gate_counts = Counter(str(r["gate"]) for r in gate_rows)
    duplicate_gates = sorted(g for g, cnt in gate_counts.items() if cnt > 1)
    for dup in duplicate_gates:
        errors.append(f"duplicate_gate:{dup}:count={gate_counts[dup]}")

    # Check expected gates coverage (defaults to all 11 gates incl. G-C1).
    missing_expected: list[str] = []
    for g_name in effective_expected:
        if g_name not in seen_gates:
            missing_expected.append(g_name)
            gate_rows.append({
                "gate": g_name,
                "passed": False,
                "status": "FAIL",
                "evidence_level": EVIDENCE_VERIFIED,
                "metrics": {},
                "reason": (
                    "missing_gate_json_for:G-C1（還缺 G-C1，不能判定 Part 2）"
                    if g_name == "G-C1"
                    else f"missing_gate_json_for:{g_name}"
                ),
                "details": {},
                "_source_file": "missing",
            })

    gate_rows.sort(key=lambda r: _gate_sort_key(str(r.get("gate") or "")))

    total = len(gate_rows)
    passed_rows = [r for r in gate_rows if r.get("passed") is True]
    failed_rows = [r for r in gate_rows if r.get("passed") is not True]
    aq_rows = [
        str(r["gate"])
        for r in gate_rows
        if isinstance(r.get("metrics"), dict) and r["metrics"].get("aq_required") is True
    ]

    # Determine G-C1 / Part 2 decidability explicitly (F3 + Wei D1).
    gc1_present = "G-C1" in seen_gates
    gc1_passed = any(r["gate"] == "G-C1" and r.get("passed") is True for r in gate_rows) and ("G-C1" not in duplicate_gates)
    has_any_gc = any(str(r["gate"]).startswith("G-C") for r in gate_rows)
    part2_gates_all_present = all(g in seen_gates for g in ("G-C1", "G-C2", "G-C3", "G-C4"))
    part2_decidable = gc1_present and part2_gates_all_present and (not errors)
    gc1_missing_notice = (not gc1_present) and (has_any_gc or "G-C1" in effective_expected)

    overall_passed = (
        (total > 0)
        and (not failed_rows)
        and (not errors)
        and (not missing_expected)
        and (not duplicate_gates)
    )

    verified_rows = [r for r in gate_rows if r.get("evidence_level", EVIDENCE_VERIFIED) == EVIDENCE_VERIFIED]
    inferred_rows = [r for r in gate_rows if r.get("evidence_level") == EVIDENCE_INFERRED]

    # Plain-language verdict as the VERY FIRST SENTENCE (board#888 + F3 + CR r4 S2 requirement).
    if overall_passed:
        inferred_names = "、".join(str(r["gate"]) for r in inferred_rows)
        if gc1_missing_notice and inferred_rows:
            first_sentence = (
                f"結論：目前子集 {len(passed_rows)}/{total} 個 gate 通過（含推論：{inferred_names}），"
                f"但還缺 G-C1，不能判定 Part 2。"
            )
        elif gc1_missing_notice:
            first_sentence = (
                f"結論：目前子集 {len(passed_rows)}/{total} 個 gate 通過，但還缺 G-C1，不能判定 Part 2。"
            )
        elif inferred_rows:
            first_sentence = (
                f"結論：本次演練全部 {len(passed_rows)}/{total} 個 gate 通過（含推論：{inferred_names}），"
                f"非全實測證據，推論項目須補齊實測後方可完全達標。"
            )
        else:
            first_sentence = (
                f"結論：本次演練全部 {len(passed_rows)}/{total} 個 gate 通過，各項實測證據達標，可依計畫往下一階段推進。"
            )
    else:
        failed_names = "、".join(str(r["gate"]) for r in failed_rows) if failed_rows else "輸入檢核失敗"
        aq_hint = f"（{'、'.join(aq_rows)} 出現 D 級漂移，須依 Wei D6 立即開 AQ）" if aq_rows else ""
        gc1_hint = "；還缺 G-C1，不能判定 Part 2" if gc1_missing_notice else ""
        first_sentence = (
            f"結論：本次演練未通過（{len(passed_rows)}/{total} 個通過，失敗：{failed_names}）{aq_hint}{gc1_hint}，"
            f"依 fail-closed 原則不得推進，須先排除異常。"
        )

    # Derive explicit inferred operational notes (strictly separated into 【推論】).
    gc_gates = {r["gate"]: r.get("passed") is True for r in gate_rows if str(r["gate"]).startswith("G-C")}
    if gc1_missing_notice:
        inferred_notes.append(
            "還缺 G-C1（由 C8 產出），目前不能判定 Part 2；依 Wei D1 降級規則，未齊備前不得啟用 Colab full-fit。"
        )
    elif gc_gates and (not all(gc_gates.values()) or not gc1_passed):
        inferred_notes.append(
            "依 Wei D1 降級規則：若 12/28 判定前 G-C 未全過，1 月月訓將只上 Part 1（oof_producer=colab），"
            "full-fit 維持 Modal（full_fit_producer=modal）。"
        )
    elif gc_gates and all(gc_gates.values()) and gc1_passed and overall_passed:
        inferred_notes.append(
            "依目前演練通過項目推估，若 12/28 全數 G-C1–G-C4 維持通過，1 月月訓可啟用 Part 1＋Part 2（Colab full-fit）。"
        )
    if not inferred_notes:
        inferred_notes.append("無額外推論項目；最終 1 月 producer 仍以 12/28 實跑結果為準。")

    resolved_live_sha = unique_live_shas[0] if len(unique_live_shas) == 1 else None
    resolved_cohort = unique_live_cohorts[0] if len(unique_live_cohorts) == 1 else None
    resolved_oof_run_key = unique_oof_keys[0] if len(unique_oof_keys) == 1 else None
    resolved_ff_run_key = unique_ff_keys[0] if len(unique_ff_keys) == 1 else None
    resolved_d7_run_key = unique_d7_keys[0] if len(unique_d7_keys) == 1 else None
    resolved_gc1_sha = unique_gc1_shas[0] if len(unique_gc1_shas) == 1 else None
    resolved_gc1_cohort = unique_gc1_cohorts[0] if len(unique_gc1_cohorts) == 1 else None
    resolved_run_key = resolved_oof_run_key or resolved_ff_run_key or resolved_d7_run_key

    md_lines: list[str] = [
        first_sentence,
        "",
        f"# {title}",
        "",
        f"- 產生時間（UTC）：`{ref_now.isoformat()}`",
        f"- 整體判定：**{'PASS' if overall_passed else 'FAIL'}**（通過 {len(passed_rows)} / {total}）",
        (
            f"- 演練身分（G-B / G-C2–C4 / D7）：live_sha=`{resolved_live_sha or '<mismatch/missing>'}`、"
            f"cohort=`{resolved_cohort or '<mismatch/missing>'}`、"
            f"oof_run_key=`{resolved_oof_run_key or '<none/mismatch>'}`、"
            f"ff_run_key=`{resolved_ff_run_key or '<none/mismatch>'}`"
            + (f"、d7_run_key=`{resolved_d7_run_key}`" if resolved_d7_run_key else "")
        ),
        (
            f"- G-C1 基準身分（12 月）：sha=`{resolved_gc1_sha or '<missing>'}`、"
            f"cohort=`{resolved_gc1_cohort or '<missing>'}`"
        ),
        f"- Part 2 可否判定：{'是' if part2_decidable else '否（還缺 G-C1，不能判定 Part 2）' if gc1_missing_notice else '否'}",
        f"- 來源檔案數：{len(source_files)}",
        "",
        "## Gate 總表",
        "",
        "| Gate | 狀態 | 關鍵數字 | 原因 | 證據等級 |",
        "|---|---|---|---|---|",
    ]
    for r in gate_rows:
        lvl_label = "【已證實】" if r.get("evidence_level", EVIDENCE_VERIFIED) == EVIDENCE_VERIFIED else "【推論】"
        status_label = "PASS" if r.get("passed") is True else "FAIL"
        metrics_str = _summarize_metrics(r.get("metrics") if isinstance(r.get("metrics"), dict) else {})
        reason_str = str(r.get("reason") or "—").replace("|", "/")
        md_lines.append(f"| {r['gate']} | {status_label} | {metrics_str} | {reason_str} | {lvl_label} |")

    md_lines.extend([
        "",
        "## 【已證實】",
        "",
    ])
    if gc1_missing_notice:
        md_lines.append("- **Part 2 缺件**：還缺 G-C1，不能判定 Part 2。")
    if errors:
        for err in errors:
            md_lines.append(f"- 報告彙整錯誤（fail-closed）：`{err}`")
    if verified_rows:
        for r in verified_rows:
            status_label = "通過" if r.get("passed") is True else "不通過"
            metrics_str = _summarize_metrics(r.get("metrics") if isinstance(r.get("metrics"), dict) else {})
            md_lines.append(f"- **{r['gate']}（{status_label}）**：{r.get('reason')}（指標：{metrics_str}）")
    else:
        md_lines.append("- 無已證實之 gate 紀錄。")

    md_lines.extend([
        "",
        "## 【推論】",
        "",
    ])
    for r in inferred_rows:
        status_label = "通過" if r.get("passed") is True else "不通過"
        md_lines.append(f"- **{r['gate']}（{status_label}）**：{r.get('reason')}")
    for note in dict.fromkeys(inferred_notes):
        md_lines.append(f"- {note}")
    md_lines.append("")

    summary = sanitize_report_payload({
        "schema_version": "r33-colab-rehearsal-summary-v1",
        "generated_at": ref_now.isoformat(),
        "title": title,
        "first_sentence": first_sentence,
        "overall_passed": overall_passed,
        "overall_status": "PASS" if overall_passed else "FAIL",
        "live_sha": resolved_live_sha,
        "cohort_id": resolved_cohort,
        "run_key": resolved_run_key,
        "oof_run_key": resolved_oof_run_key,
        "full_fit_run_key": resolved_ff_run_key,
        "d7_run_key": resolved_d7_run_key,
        "gc1_live_sha": resolved_gc1_sha,
        "gc1_cohort_id": resolved_gc1_cohort,
        "part2_decidable": part2_decidable,
        "gc1_present": gc1_present,
        "expected_gates": list(effective_expected),
        "duplicate_gates": duplicate_gates,
        "passed_count": len(passed_rows),
        "total_count": total,
        "failed_gates": [str(r["gate"]) for r in failed_rows],
        "missing_expected_gates": missing_expected,
        "aq_required_gates": aq_rows,
        "errors": errors,
        "source_files": source_files,
        "gates": gate_rows,
        "inferred_notes": list(dict.fromkeys(inferred_notes)),
    })

    rendered_md = "\n".join(md_lines)
    rendered_md = str(sanitize_report_payload(rendered_md))
    return summary, rendered_md


def build_parser() -> argparse.ArgumentParser:
    gc1_help_epilog = (
        "Manual G-C1 gate JSON schema (required when G-C1 is included; no script auto-generates G-C1):\n"
        f"  schema_version : {GATE_REPORT_SCHEMA_VERSION!r}\n"
        "  generated_at   : ISO-8601 UTC timestamp within --max-age-hours (default 336h / 14 days)\n"
        "  live_sha       : 40-hex December baseline commit SHA (MUST match --gc1-sha)\n"
        "  cohort_id      : December baseline cohort_id (MUST match --gc1-cohort)\n"
        "  run_key        : valid run_key (4-81 chars matching ^[A-Za-z0-9][A-Za-z0-9._-]{3,80}$,\n"
        "                   e.g. derive_run_key(cohort_id, 'oof', request_sha256))\n"
        "  gates          : [{\"gate\": \"G-C1\", \"passed\": true|false, \"status\": \"PASS\"|\"FAIL\",\n"
        "                    \"evidence_level\": \"verified\", \"reason\": \"...\", \"metrics\": {...}}]\n"
        "\n"
        "When G-C1 is present, you MUST also pass both --gc1-sha <40-hex> and --gc1-cohort <cohort_id>."
    )
    parser = argparse.ArgumentParser(
        prog="report",
        description="Merge R33 Colab rehearsal gate JSONs into REPORT.md (plain-language first sentence + 【已證實】/【推論】)",
        epilog=gc1_help_epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--input-dir", type=Path, default=None, help="Directory containing gate JSON outputs")
    parser.add_argument("--gate-json", action="append", type=Path, default=None, help="Explicit gate JSON file(s)")
    parser.add_argument("--output", required=True, type=Path, help="Output REPORT.md path")
    parser.add_argument("--summary-json", type=Path, default=None, help="Optional merged summary JSON output path")
    parser.add_argument(
        "--expected-gates",
        default=None,
        help="Optional comma-separated expected gates (defaults to all 11 gates: G-B1..G-B6,G-C1,G-C2..G-C4,D7)",
    )
    parser.add_argument(
        "--gc1-sha",
        default=None,
        help="Expected 40-hex December baseline SHA for G-C1 (required when G-C1 is present)",
    )
    parser.add_argument(
        "--gc1-cohort",
        default=None,
        help="Expected December baseline cohort_id for G-C1 (required when G-C1 is present)",
    )
    parser.add_argument("--max-span-hours", type=float, default=DEFAULT_MAX_SPAN_HOURS, help="Max allowed time span across live gate JSONs excluding G-C1 (hours)")
    parser.add_argument("--max-age-hours", type=float, default=DEFAULT_MAX_AGE_HOURS, help="Max allowed age of any gate JSON (hours)")
    parser.add_argument("--title", default="R33 Colab 演練報告", help="Report title")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    expected = (
        [g.strip() for g in args.expected_gates.split(",") if g.strip()]
        if args.expected_gates
        else None
    )
    summary, md = merge_gate_reports(
        input_dir=args.input_dir,
        gate_json_paths=args.gate_json,
        expected_gates=expected,
        gc1_expected_sha=args.gc1_sha,
        gc1_expected_cohort=args.gc1_cohort,
        title=args.title,
        max_span_hours=args.max_span_hours,
        max_age_hours=args.max_age_hours,
    )
    out_md = Path(args.output)
    out_md.parent.mkdir(parents=True, exist_ok=True)
    out_md.write_text(md, encoding="utf-8")
    if args.summary_json is not None:
        out_json = Path(args.summary_json)
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(summary, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return 0 if summary["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
