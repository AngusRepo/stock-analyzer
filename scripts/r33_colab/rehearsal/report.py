"""Rehearsal report aggregator: merges gate JSONs into REPORT.md with plain-language first sentence.

Implements board#888 + SPEC §5.3 / SUBCARDS C8-C10 reporting contract:
- Reads gate JSON files from `--input-dir` (or explicit `--gate-json` list).
- Fail-closed if any expected gate is missing, any file is unreadable/invalid JSON, or any gate failed.
- Outputs `REPORT.md` where:
  1. The VERY FIRST LINE is a plain-language zh-TW verdict (白話結論).
  2. Verified findings (`【已證實】`) and inferences (`【推論】`) are strictly separated.
  3. All bucket names, tokens, and TOTP codes are redacted.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any, Sequence

from .common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    GATE_REPORT_SCHEMA_VERSION,
    sanitize_report_payload,
)

_GATE_ORDER: tuple[str, ...] = (
    "G-B1",
    "G-B2",
    "G-B3",
    "G-B4",
    "G-B5",
    "G-B6",
    "G-C2",
    "G-C3",
    "G-C4",
    "D7",
)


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


def merge_gate_reports(
    *,
    input_dir: Path | None = None,
    gate_json_paths: Sequence[Path] | None = None,
    expected_gates: Sequence[str] | None = None,
    title: str = "R33 Colab 演練報告",
) -> tuple[dict[str, Any], str]:
    """Merge gate JSONs into `(summary_dict, report_markdown)`.

    Fail-closed: unreadable JSON, wrong schema, empty input, duplicate conflicting gates,
    or missing `expected_gates` all force `overall_passed=False`.
    """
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
        source_files.append(fp.name)
        for g in raw_gates:
            if not isinstance(g, dict) or "gate" not in g or "passed" not in g:
                errors.append(f"malformed_gate_row:{fp.name}")
                continue
            row = dict(g)
            row["_source_file"] = fp.name
            gate_rows.append(row)
        for note in doc.get("inferred_notes") or ():
            clean_note = str(note).strip()
            if clean_note:
                inferred_notes.append(clean_note)

    # Check expected gates coverage (fail-closed if any expected gate is missing).
    seen_gates = {str(r["gate"]) for r in gate_rows}
    missing_expected: list[str] = []
    if expected_gates:
        for g_name in expected_gates:
            clean = str(g_name).strip()
            if clean and clean not in seen_gates:
                missing_expected.append(clean)
                gate_rows.append({
                    "gate": clean,
                    "passed": False,
                    "status": "FAIL",
                    "evidence_level": EVIDENCE_VERIFIED,
                    "metrics": {},
                    "reason": f"missing_gate_json_for:{clean}",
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

    overall_passed = (total > 0) and (not failed_rows) and (not errors) and (not missing_expected)

    # Plain-language verdict as the VERY FIRST SENTENCE (board#888 requirement).
    if overall_passed:
        first_sentence = (
            f"結論：本次演練全部 {len(passed_rows)}/{total} 個 gate 通過，各項實測證據達標，可依計畫往下一階段推進。"
        )
    else:
        failed_names = "、".join(str(r["gate"]) for r in failed_rows) if failed_rows else "輸入檢核失敗"
        aq_hint = f"（{ '、'.join(aq_rows) } 出現 D 級漂移，須依 Wei D6 立即開 AQ）" if aq_rows else ""
        first_sentence = (
            f"結論：本次演練未通過（{len(passed_rows)}/{total} 個通過，失敗：{failed_names}）{aq_hint}，"
            f"依 fail-closed 原則不得推進，須先排除異常。"
        )

    # Derive explicit inferred operational notes (strictly separated into 【推論】).
    gc_gates = {r["gate"]: r.get("passed") is True for r in gate_rows if str(r["gate"]).startswith("G-C")}
    if gc_gates and not all(gc_gates.values()):
        inferred_notes.append(
            "依 Wei D1 降級規則：若 12/28 判定前 G-C 未全過，1 月月訓將只上 Part 1（oof_producer=colab），"
            "full-fit 維持 Modal（full_fit_producer=modal）。"
        )
    elif gc_gates and all(gc_gates.values()) and overall_passed:
        inferred_notes.append(
            "依目前演練通過項目推估，若 12/28 全數 G-C1–G-C4 維持通過，1 月月訓可啟用 Part 1＋Part 2（Colab full-fit）。"
        )
    if not inferred_notes:
        inferred_notes.append("無額外推論項目；最終 1 月 producer 仍以 12/28 實跑結果為準。")

    verified_rows = [r for r in gate_rows if r.get("evidence_level", EVIDENCE_VERIFIED) == EVIDENCE_VERIFIED]
    inferred_rows = [r for r in gate_rows if r.get("evidence_level") == EVIDENCE_INFERRED]

    md_lines: list[str] = [
        first_sentence,
        "",
        f"# {title}",
        "",
        f"- 產生時間（UTC）：`{datetime.now(timezone.utc).isoformat()}`",
        f"- 整體判定：**{'PASS' if overall_passed else 'FAIL'}**（通過 {len(passed_rows)} / {total}）",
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
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "title": title,
        "first_sentence": first_sentence,
        "overall_passed": overall_passed,
        "overall_status": "PASS" if overall_passed else "FAIL",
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
    # Apply the exact same redaction pass to markdown text.
    rendered_md = str(sanitize_report_payload(rendered_md))
    return summary, rendered_md


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="report",
        description="Merge R33 Colab rehearsal gate JSONs into REPORT.md (plain-language first sentence + 【已證實】/【推論】)",
    )
    parser.add_argument("--input-dir", type=Path, default=None, help="Directory containing gate JSON outputs")
    parser.add_argument("--gate-json", action="append", type=Path, default=None, help="Explicit gate JSON file(s)")
    parser.add_argument("--output", required=True, type=Path, help="Output REPORT.md path")
    parser.add_argument("--summary-json", type=Path, default=None, help="Optional merged summary JSON output path")
    parser.add_argument("--expected-gates", default=None, help="Optional comma-separated expected gates (fail-closed if missing)")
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
        title=args.title,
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
