#!/usr/bin/env python3
"""Card #952 CI Ratchet: Enforce 0 unhandled untranslatable formal-flow learning SQL
statements and 0 unclassified dynamic/unextracted learning SQL statements.

SPEC: `output/cloudsql-same-time-write-20261225/SPEC.md` (#9, #10, 驗收 #3).

Checks:
  1. Every extracted static learning DML statement where `pg_mirror.translate.translate_dml`
     returns `status != 'ok'` MUST either:
       - be an explicitly listed `one_off_tool` (under `tools/`), OR
       - have a live, valid `markRowImageStatement` (TS) / `mark_row_image_sql` (Py)
         annotation in source code targeting that exact table and authoritative `learning.sql` PK!
     Removing ANY `row_image` annotation from ANY of the 7 static (or 6 dynamic) formal-flow
     statements causes this script to fail immediately (exit 1).
  2. Every active learning writer (`scan_learning_writers`: 295 static + 14 dynamic) AND every
     `unextracted_dynamic_fragments` item in `build_pg_mirror_corpus.measure_static_coverage`
     (119 + 3 = 122, superset of PR #880's 121) MUST have an explicit verified conclusion:
       - `direct_translate` (verified live via `translate_dml(...) == 'ok'`)
       - `row_image` (verified live via source `markRowImageStatement` / `mark_row_image_sql` + schema PK/column check)
       - `one_off_tool` (restricted to `tools/` or retired migration tool with explicit `reload_tables`)
     Zero unclassified statements allowed!
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_DIR = Path(__file__).resolve().parent
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(ML_CONTROLLER_DIR), str(SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_mirror_corpus as bcorp  # noqa: E402
import scan_learning_writers as slw  # noqa: E402
from pg_mirror.translate import default_learning_schema, translate_dml  # noqa: E402

DEFAULT_DISPOSITIONS_PATH = SCRIPT_DIR / "learning_dynamic_sql_dispositions.json"
DEFAULT_CAPTURED_TS_PATH = SCRIPT_DIR / "pg_mirror_retention_ts_captured.json"
ALLOWED_NON_TOOLS_ONE_OFF = frozenset({"worker/src/lib/dataDomainShadowBackfill.ts"})
VALID_CONCLUSIONS = frozenset({"direct_translate", "row_image", "one_off_tool"})


def _has_row_image_marker_for_table(
    repo_root: Path,
    rel_file: str,
    table: str,
    *,
    near_line: int | None = None,
    window: int = 80,
) -> bool:
    """Verify `markRowImageStatement` (TS) or `mark_row_image_sql` (Py) actually wraps
    a write to `table` in `rel_file` (and optionally near `near_line`)."""
    p = repo_root / rel_file
    if not p.is_file():
        return False
    text = p.read_text(encoding="utf-8", errors="ignore")
    lines = text.splitlines()
    if near_line is not None:
        lo = max(0, near_line - window)
        hi = min(len(lines), near_line + window)
        scope = "\n".join(lines[lo:hi])
    else:
        scope = text

    if rel_file.endswith(".py"):
        if "mark_row_image_sql(" not in scope:
            return False
        # Either literal `table="<table_name>"` or dynamic `table=table` with table in PK dict
        if re.search(rf"table\s*=\s*['\"]{re.escape(table)}['\"]", scope):
            return True
        if re.search(r"mark_row_image_sql\([\s\S]{0,400}?table\s*=\s*table", scope) and re.search(
            rf"['\"]{re.escape(table)}['\"]\s*:", text
        ):
            return True
        return False

    # TypeScript
    if "markRowImageStatement(" not in scope:
        # Special case: `strategyLabelMatrixRunSummary.ts` exports `MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC`
        if "MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC" in scope and re.search(
            rf"table\s*:\s*['\"]{re.escape(table)}['\"]", scope
        ):
            return True
        return False

    # Direct inline spec `{ ... table: '<table_name>' ... }`
    if re.search(
        rf"markRowImageStatement\([\s\S]{{0,3500}}?table\s*:\s*['\"]{re.escape(table)}['\"]",
        scope,
    ):
        return True
    # Shared constant spec (`MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC`)
    if re.search(r"markRowImageStatement\([\s\S]{0,600}?MATRIX_RUN_SUMMARY_ROW_IMAGE_SPEC", scope):
        if table == "strategy_label_matrix_runs_v4":
            return True
    # Target-table guard (`target.table === 'strategy_decision_log'` -> `table: target.table`)
    if (
        table == "strategy_decision_log"
        and re.search(
            r"target\.table\s*===\s*['\"]strategy_decision_log['\"][\s\S]{0,200}?markRowImageStatement\(",
            scope,
        )
    ):
        return True
    return False


def _verb_family(verb: str) -> str:
    """Normalize SQL verb into line-independent DML family (`INSERT` | `UPDATE` | `DELETE`)."""
    v = verb.strip().upper()
    if v.startswith("INSERT") or v.startswith("REPLACE"):
        return "INSERT"
    if v.startswith("UPDATE"):
        return "UPDATE"
    if v.startswith("DELETE"):
        return "DELETE"
    return v


def _extract_sql_verb_family(sql: str) -> str:
    m = re.match(r"^\s*(?:--[^\n]*\n\s*)*(?:WITH\b[\s\S]*?\)\s*)?(INSERT|REPLACE|UPDATE|DELETE)\b", sql, re.IGNORECASE)
    if not m:
        return ""
    return _verb_family(m.group(1))


def _verify_marker_sites(
    repo_root: Path,
    marker_sites: list[dict[str, Any]],
    errors: list[str],
    ctx: str,
    *,
    extra_returning_columns: list[str] | None = None,
) -> int:
    """CR r1 F5: Verify EVERY concrete call site (all 16 across static + dynamic) individually.

    Removing ANY ONE call-site marker (including duplicate callers in the same file such as
    `selectionReferenceEvidence.ts:1387` vs `:1857` or `strategyLearning.ts:3170` vs `:3187`)
    MUST fail this check.
    """
    verified_occurrences = 0
    if not marker_sites:
        errors.append(f"{ctx}: missing marker_sites declaration")
        return 0
    for site in marker_sites:
        site_id = str(site.get("site_id") or "unknown")
        rel_file = str(site.get("file") or "")
        expected = int(site.get("expected_occurrences", 1))
        p = repo_root / rel_file
        if not p.is_file():
            errors.append(f"{ctx} ({site_id}): file missing {rel_file}")
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        lines = text.splitlines()
        marker_token = "mark_row_image_sql(" if rel_file.endswith(".py") else "markRowImageStatement("

        def _check_extra_returning(start_idx: int) -> None:
            if not extra_returning_columns or rel_file.endswith(".py"):
                return
            spec_scope = "\n".join(lines[start_idx : min(len(lines), start_idx + 80)])
            if "extraReturningColumns" not in spec_scope:
                errors.append(
                    f"{ctx} ({site_id} at {rel_file}:{start_idx + 1}): missing extraReturningColumns={extra_returning_columns!r}"
                )
                return
            for col in extra_returning_columns:
                has_literal = bool(re.search(rf"extraReturningColumns\s*:\s*\[[^\]]*['\"]{re.escape(col)}['\"]", spec_scope))
                has_date_col_ref = (
                    col == "date"
                    and bool(re.search(r"extraReturningColumns\s*:\s*\[[^\]]*target\.dateColumn", spec_scope))
                )
                if not (has_literal or has_date_col_ref):
                    errors.append(
                        f"{ctx} ({site_id} at {rel_file}:{start_idx + 1}): extraReturningColumns missing required column {col!r}"
                    )

        if "anchor_pattern" in site:
            pat = re.compile(site["anchor_pattern"], re.MULTILINE)
            matches = list(pat.finditer(text))
            if len(matches) != expected:
                errors.append(
                    f"{ctx} ({site_id}): expected {expected} anchor match(es) in {rel_file}, found {len(matches)}"
                )
                continue
            win_after = int(site.get("marker_window_after_anchor", 25))
            for idx, m in enumerate(matches):
                start_line = text.count("\n", 0, m.start())
                scope = "\n".join(lines[start_line : min(len(lines), start_line + win_after + 1)])
                if marker_token not in scope:
                    errors.append(
                        f"{ctx} ({site_id} #{idx + 1} at {rel_file}:{start_line + 1}): missing {marker_token} after anchor"
                    )
                else:
                    _check_extra_returning(start_line)
                    verified_occurrences += 1
        else:
            pat = re.compile(site["call_pattern"], re.MULTILINE)
            matches = list(pat.finditer(text))
            if len(matches) != expected:
                errors.append(
                    f"{ctx} ({site_id}): expected {expected} call-site match(es) in {rel_file}, found {len(matches)}"
                )
                continue
            for idx, m in enumerate(matches):
                start_line = text.count("\n", 0, m.start())
                # Look strictly within the 3 lines immediately preceding (and including) the matched line
                # so a marker on a DIFFERENT statement elsewhere in the same file can NEVER mask a removed marker!
                lo = max(0, start_line - 3)
                prefix_scope = "\n".join(lines[lo : start_line + 1])
                if marker_token not in prefix_scope:
                    errors.append(
                        f"{ctx} ({site_id} #{idx + 1} at {rel_file}:{start_line + 1}): NOT wrapped by {marker_token}"
                    )
                else:
                    _check_extra_returning(lo)
                    verified_occurrences += 1
    return verified_occurrences


def _verify_schema_spec(
    schema: Any,
    table: str,
    op: str,
    pk: list[str],
    columns: list[str],
    errors: list[str],
    ctx: str,
    conflict_keys: list[str] | None = None,
    extra_returning_columns: list[str] | None = None,
) -> None:
    ts = schema.tables.get(table)
    if ts is None:
        errors.append(f"{ctx}: table {table!r} not in learning.sql schema")
        return
    if tuple(pk) != tuple(ts.pk_columns):
        errors.append(f"{ctx}: pk {pk!r} != learning.sql pk {list(ts.pk_columns)!r} for {table}")
    allowed = {c.name for c in ts.columns}
    bad_cols = [c for c in columns if c not in allowed]
    if bad_cols:
        errors.append(f"{ctx}: columns {bad_cols!r} not in learning.sql schema for {table}")
    if extra_returning_columns:
        bad_extra = [c for c in extra_returning_columns if c not in allowed]
        if bad_extra:
            errors.append(f"{ctx}: extra_returning_columns {bad_extra!r} not in learning.sql schema for {table}")
    if op == "delete" and columns:
        errors.append(f"{ctx}: delete row_image must have empty columns")
    if op in ("insert", "update") and not columns:
        errors.append(f"{ctx}: {op} row_image must specify columns")
    if op == "insert":
        missing = sorted(allowed - set(columns) - set(pk))
        if missing:
            errors.append(f"{ctx}: insert row_image for {table} missing table columns {missing}")
    if conflict_keys is not None:
        if op != "insert":
            errors.append(f"{ctx}: conflict_keys only allowed on insert")
        else:
            valid_sets = {tuple(ts.pk_columns)} | {
                tuple(uc.columns)
                for uc in getattr(ts, "unique_constraints", ()) or ()
                if not getattr(uc, "is_partial", False) and getattr(uc, "columns", None)
            }
            if tuple(conflict_keys) not in valid_sets:
                errors.append(
                    f"{ctx}: conflict_keys {conflict_keys!r} not a non-partial UNIQUE/PK constraint on {table}"
                )


def run_check(
    repo_root: Path = REPO_ROOT,
    dispositions_path: Path = DEFAULT_DISPOSITIONS_PATH,
) -> dict[str, Any]:
    errors: list[str] = []
    schema = default_learning_schema()
    doc = json.loads(dispositions_path.read_text(encoding="utf-8"))
    captured_ts = json.loads(DEFAULT_CAPTURED_TS_PATH.read_text(encoding="utf-8"))

    static_row_image = doc.get("static_untranslatable_formal_row_image") or []
    dyn_entries = doc.get("dynamic_sql_dispositions") or []
    drifted_entries = doc.get("inventory_static_drifted_conclusions") or []
    verified_call_sites = 0

    # 1. Verify every static untranslatable formal-flow statement in live repo!
    cov = bcorp.measure_static_coverage(repo_root, schema)
    static_ri_index: dict[tuple[str, str, str], dict[str, Any]] = {}
    for entry in static_row_image:
        key = (entry["file"], entry["verb"].upper(), entry["table"].lower())
        static_ri_index[key] = entry
        extra_ret = (
            list(entry["extra_returning_columns"])
            if entry.get("extra_returning_columns") is not None
            else None
        )
        _verify_schema_spec(
            schema,
            entry["table"],
            entry["op"],
            list(entry["pk"]),
            list(entry["columns"]),
            errors,
            f"static_row_image:{entry['id']}",
            conflict_keys=list(entry["conflict_keys"]) if entry.get("conflict_keys") is not None else None,
            extra_returning_columns=extra_ret,
        )
        for mf in entry["marker_files"]:
            if not _has_row_image_marker_for_table(repo_root, mf, entry["table"]):
                errors.append(
                    f"Missing row_image marker in {mf} for formal-flow table {entry['table']} ({entry['id']})"
                )
        verified_call_sites += _verify_marker_sites(
            repo_root,
            list(entry.get("marker_sites") or []),
            errors,
            f"static_row_image:{entry['id']}",
            extra_returning_columns=extra_ret,
        )

    formal_overrides = [
        o for o in cov["overrides"] if o.get("disposition") != "dynamic_fragment_excluded"
    ]
    for ov in formal_overrides:
        key = (ov["file"], ov["verb"].upper(), ov["table"].lower())
        if key not in static_ri_index:
            errors.append(
                f"Untranslatable formal-flow statement lacks row_image disposition: "
                f"{ov['file']}:{ov['line']} ({ov['verb']} {ov['table']}, reason={ov['reason']})"
            )
            continue
        if not _has_row_image_marker_for_table(
            repo_root, ov["file"], ov["table"], near_line=int(ov["line"])
        ):
            errors.append(
                f"Formal-flow untranslatable statement at {ov['file']}:{ov['line']} ({ov['table']}) "
                f"is NOT wrapped with markRowImageStatement / mark_row_image_sql!"
            )

    # 2. Validate every entry in dynamic_sql_dispositions
    dyn_by_ftv: dict[tuple[str, str, str], dict[str, Any]] = {}
    dyn_registered_live_counts: dict[tuple[str, str, str], int] = {}
    conclusions_count: dict[str, int] = {"direct_translate": 0, "row_image": 0, "one_off_tool": 0}

    for entry in dyn_entries:
        rel = entry["file"]
        verb = entry["verb"].upper()
        tables = [t.lower() for t in entry.get("tables") or []]
        category = str(entry.get("category") or "")
        conclusion = entry.get("conclusion")
        if conclusion not in VALID_CONCLUSIONS:
            errors.append(f"Invalid conclusion {conclusion!r} for {rel}:{entry.get('line')}")
            continue
        conclusions_count[conclusion] += 1
        if not (repo_root / rel).is_file():
            errors.append(f"Stale disposition file missing: {rel}")
            continue
        for tbl in tables:
            dyn_by_ftv[(rel, verb, tbl)] = entry
            if category != "dynamic_fragment_excluded":
                dyn_registered_live_counts[(rel, verb, tbl)] = (
                    dyn_registered_live_counts.get((rel, verb, tbl), 0) + 1
                )

        if conclusion == "direct_translate":
            cap_key = entry.get("verify_from_captured_ts")
            if cap_key == "exact_delete_sql_by_table":
                by_tbl = captured_ts["exact_delete_sql_by_table"]
                for tbl in tables:
                    item = by_tbl.get(tbl)
                    if not item:
                        errors.append(f"{rel}: missing captured exact_delete SQL for {tbl}")
                        continue
                    sql = item["sql"] if isinstance(item, dict) else item
                    res = translate_dml(sql, ["[]", "2025-01-01"], schema=schema)
                    if res.status != "ok":
                        errors.append(f"{rel} ({tbl}): captured exact_delete translate failed: {res.reason}")
            elif cap_key == "receipt_insert_sql":
                rec = captured_ts["receipt_insert_sql"]
                sql = rec["sql"] if isinstance(rec, dict) else rec
                res = translate_dml(
                    sql,
                    ["a1", "chk", "predictions", 2, 2],
                    schema=schema,
                    d1_meta={"prev_changes": 2},
                )
                if res.status != "ok":
                    errors.append(f"{rel}: captured receipt_insert translate failed: {res.reason}")
            else:
                sample_sql = entry.get("sample_sql")
                sample_params = entry.get("sample_params")
                if not isinstance(sample_sql, str) or not sample_sql.strip():
                    errors.append(f"{rel}:{entry.get('line')}: direct_translate missing sample_sql")
                else:
                    res = translate_dml(
                        sample_sql,
                        list(sample_params or []),
                        schema=schema,
                        d1_meta=entry.get("sample_d1_meta") or {},
                    )
                    if res.status != "ok":
                        errors.append(
                            f"{rel}:{entry.get('line')} ({tables}): direct_translate sample_sql "
                            f"FAILED translate_dml: {res.reason}"
                        )
        elif conclusion == "row_image":
            op = entry.get("op", "")
            cols = list(entry.get("columns") or [])
            marker_files = list(entry.get("marker_files") or [])
            if not marker_files:
                errors.append(f"{rel}:{entry.get('line')}: row_image missing marker_files")
            pk_by_table = entry.get("pk_by_table")
            extra_ret = (
                list(entry["extra_returning_columns"])
                if entry.get("extra_returning_columns") is not None
                else None
            )
            for tbl in tables:
                pk_list = list(pk_by_table[tbl]) if isinstance(pk_by_table, dict) else list(entry.get("pk") or [])
                _verify_schema_spec(
                    schema,
                    tbl,
                    op,
                    pk_list,
                    cols,
                    errors,
                    f"dynamic_row_image:{rel}:{entry.get('line')}:{tbl}",
                    conflict_keys=list(entry["conflict_keys"]) if entry.get("conflict_keys") is not None else None,
                    extra_returning_columns=extra_ret,
                )
                for mf in marker_files:
                    if not _has_row_image_marker_for_table(repo_root, mf, tbl):
                        errors.append(
                            f"Missing row_image marker in {mf} for dynamic formal-flow table {tbl} ({rel}:{entry.get('line')})"
                        )
            verified_call_sites += _verify_marker_sites(
                repo_root,
                list(entry.get("marker_sites") or []),
                errors,
                f"dynamic_row_image:{rel}:{entry.get('line')}",
                extra_returning_columns=extra_ret,
            )
        elif conclusion == "one_off_tool":
            if not rel.startswith("tools/") and rel not in ALLOWED_NON_TOOLS_ONE_OFF:
                errors.append(
                    f"Formal-flow file {rel}:{entry.get('line')} cannot be classified as one_off_tool"
                )
            if "reload_tables" not in entry or not isinstance(entry["reload_tables"], list):
                errors.append(f"one_off_tool {rel}:{entry.get('line')} missing reload_tables list")

    # 3. Verify 0 unclassified writers across live scan_learning_writers AND measure_static_coverage!
    fresh = slw.scan_learning_writers(repo_root)
    _, extracted_all, _, _ = bcorp.collect_static_dml_statements(repo_root, schema)
    ext_by_fl: dict[tuple[str, int], list[tuple[int, str, str]]] = {}
    ext_ok_by_fvt: dict[tuple[str, str, str], int] = {}
    override_file_lines = {(o["file"], int(o["line"])) for o in cov["overrides"]}
    for ext_idx, e in enumerate(extracted_all):
        vf = _extract_sql_verb_family(str(e.get("sql") or "")) or _verb_family(str(e.get("verb") or ""))
        tbl_l = e["table"].lower()
        ext_by_fl.setdefault((e["file"], int(e["line"])), []).append((ext_idx, vf, tbl_l))
        if (e["file"], int(e["line"])) not in override_file_lines:
            key_fvt = (e["file"], vf, tbl_l)
            ext_ok_by_fvt[key_fvt] = ext_ok_by_fvt.get(key_fvt, 0) + 1

    # Card #961 CR r1 F1: match each static_writer to an extracted static statement strictly
    # within line delta (-1, 0, +1), with matching DML verb family, and 1-to-1 consumption so
    # an unregistered dynamic write near an existing static write can NEVER hide in its shadow.
    consumed_ext_indices: set[int] = set()
    unclassified_static_dynamic: list[str] = []
    live_dynamic_lines_by_ftv: dict[tuple[str, str, str], list[int]] = {}
    truly_dynamic_count = 0
    for w in fresh["static_writers"]:
        if not w.get("writes_learning_db"):
            continue
        f, ln, verb, tbl = w["file"], int(w["line"]), w["verb"].upper(), w["table"].lower()
        w_vf = _verb_family(verb)
        matched_ext_idx: int | None = None
        for d in (0, -1, 1):
            for ext_idx, ext_vf, ext_tbl in ext_by_fl.get((f, ln + d), ()):
                if ext_idx not in consumed_ext_indices and ext_tbl == tbl and ext_vf == w_vf:
                    matched_ext_idx = ext_idx
                    break
            if matched_ext_idx is not None:
                break
        if matched_ext_idx is not None:
            consumed_ext_indices.add(matched_ext_idx)
            continue
        truly_dynamic_count += 1
        live_dynamic_lines_by_ftv.setdefault((f, verb, tbl), []).append(ln)
        if (f, verb, tbl) not in dyn_by_ftv:
            unclassified_static_dynamic.append(f"{f}:{ln} ({verb} {tbl})")

    unclassified_dynamic_writers: list[str] = []
    dynamic_writers_count = 0
    for d in fresh["dynamic_writers"]:
        if not d.get("writes_learning_db"):
            continue
        dynamic_writers_count += 1
        f, ln, verb = d["file"], int(d["line"]), d["verb"].upper()
        tables = [t.lower() for t in d.get("resolved_learning_tables") or []]
        for tbl in tables:
            live_dynamic_lines_by_ftv.setdefault((f, verb, tbl), []).append(ln)
        if not tables or any((f, verb, tbl) not in dyn_by_ftv for tbl in tables):
            unclassified_dynamic_writers.append(f"{f}:{ln} ({verb} {tables})")

    # Card #961 #2: Count guard — for every (file, verb, table) tuple, if live detected
    # dynamic writes exceed the registered disposition count, fail RED immediately so a
    # newly added dynamic statement in an already-registered (file, verb, table) can NEVER slip through!
    dynamic_count_exceeded: list[str] = []
    for key_ftv, lines_list in sorted(live_dynamic_lines_by_ftv.items()):
        f, verb, tbl = key_ftv
        reg_cnt = dyn_registered_live_counts.get(key_ftv, 0)
        if len(lines_list) > reg_cnt:
            sorted_lines = sorted(lines_list)
            dynamic_count_exceeded.append(
                f"{f} ({verb} {tbl}): live={len(lines_list)} > registered={reg_cnt} lines={sorted_lines}"
            )

    # CR r2 F1: Line-number-independent matching for inventory fragments!
    # 1) Validate every declared line-free entry in `inventory_static_drifted_conclusions` has valid schema.
    # 2) Any inventory fragment whose line number drifted (e.g. >6 lines due to main edits) yet is
    #    extracted & cleanly translated in live `ext_ok_by_fvt` (same file, DML verb family, table)
    #    AUTOMATICALLY passes as `drifted_static_ok` — no line-number re-pinning needed.
    for de in drifted_entries:
        if de.get("conclusion") != "direct_translate":
            errors.append(
                f"Invalid drifted static conclusion for {de.get('file')} ({de.get('verb')} {de.get('table')})"
            )
            continue
        if "inventory_line" in de or "current_extracted_line" in de:
            errors.append(
                f"CR r2 F1: inventory_static_drifted_conclusions must NOT pin line numbers ({de.get('file')})"
            )

    unaccounted_inventory_fragments: list[str] = []
    inventory_unextracted = list(cov["unextracted_dynamic_fragments"]) + [
        o for o in cov["overrides"] if o.get("disposition") == "dynamic_fragment_excluded"
    ]
    drifted_static_ok_count = 0
    dynamic_manifest_matched_count = 0
    for frag in inventory_unextracted:
        f = frag["file"]
        ln = int(frag["line"])
        verb = frag["verb"].upper()
        tbl = frag["table"].lower()
        vf = _verb_family(verb)
        if (f, verb, tbl) in dyn_by_ftv or (f, verb, tbl) in static_ri_index:
            dynamic_manifest_matched_count += 1
        elif ext_ok_by_fvt.get((f, vf, tbl), 0) > 0:
            drifted_static_ok_count += 1
        else:
            unaccounted_inventory_fragments.append(f"{f}:{ln} ({verb} {tbl})")

    if unclassified_static_dynamic:
        errors.append(
            f"Unclassified truly-dynamic static_writers ({len(unclassified_static_dynamic)}): "
            + ", ".join(unclassified_static_dynamic[:10])
        )
    if unclassified_dynamic_writers:
        errors.append(
            f"Unclassified dynamic_writers ({len(unclassified_dynamic_writers)}): "
            + ", ".join(unclassified_dynamic_writers[:10])
        )
    if dynamic_count_exceeded:
        errors.append(
            f"Dynamic write count exceeded registered dispositions ({len(dynamic_count_exceeded)}): "
            + "; ".join(dynamic_count_exceeded[:10])
        )
    if unaccounted_inventory_fragments:
        errors.append(
            f"Unaccounted inventory unextracted fragments ({len(unaccounted_inventory_fragments)}): "
            + ", ".join(unaccounted_inventory_fragments[:10])
        )

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "summary": {
            "static_untranslatable_formal_row_image": len(formal_overrides),
            "dynamic_formal_row_image": conclusions_count["row_image"],
            "total_formal_row_image": len(formal_overrides) + conclusions_count["row_image"],
            "verified_call_sites": verified_call_sites,
            "dynamic_direct_translate": conclusions_count["direct_translate"],
            "dynamic_one_off_tool": conclusions_count["one_off_tool"],
            "live_truly_dynamic_static_writers": truly_dynamic_count,
            "live_learning_dynamic_writers": dynamic_writers_count,
            "dynamic_count_exceeded": len(dynamic_count_exceeded),
            "inventory_unextracted_total": len(inventory_unextracted),
            "inventory_unextracted_matched_manifest": dynamic_manifest_matched_count,
            "inventory_unextracted_drifted_static_ok": drifted_static_ok_count,
            "unclassified_total": (
                len(unclassified_static_dynamic)
                + len(unclassified_dynamic_writers)
                + len(dynamic_count_exceeded)
                + len(unaccounted_inventory_fragments)
            ),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #952 learning same-time write CI ratchet.")
    parser.add_argument("--json", action="store_true", help="Print JSON summary.")
    args = parser.parse_args(argv)
    report = run_check()
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        s = report["summary"]
        if report["ok"]:
            print(
                "OK: learning same-time write ratchet passed "
                f"(static_row_image={s['static_untranslatable_formal_row_image']}, "
                f"dynamic_row_image={s['dynamic_formal_row_image']}, "
                f"total_row_image={s['total_formal_row_image']}, "
            f"verified_call_sites={s['verified_call_sites']}, "
                f"dynamic_direct_translate={s['dynamic_direct_translate']}, "
                f"one_off_tool={s['dynamic_one_off_tool']}, "
                f"inventory_unextracted={s['inventory_unextracted_total']} "
                f"[manifest={s['inventory_unextracted_matched_manifest']}, "
                f"drifted_static_ok={s['inventory_unextracted_drifted_static_ok']}], "
                f"unclassified={s['unclassified_total']})"
            )
        else:
            for err in report["errors"]:
                print(f"FAIL: {err}", file=sys.stderr)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
