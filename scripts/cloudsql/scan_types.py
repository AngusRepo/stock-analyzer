#!/usr/bin/env python3
"""Card #684 (S0-5): Offline A8 JSONL Type Anomaly Scanner & G11 Catch-Up Classifier.

Two responsibilities (100% offline, 0 prod calls):
  1. **A8 Type Anomaly Scanner (`--scan-jsonl`)**:
     Scans exported JSONL files column-by-column against SPEC §3 #3 logical schema JSONs
     to detect all 5 A8 anomaly classes:
       - `numeric_empty_str`: empty string `""` in INTEGER / REAL / NUMERIC column
       - `numeric_text`: non-empty string in numeric column
       - `nan_or_inf_str`: `'NaN'`, `'Infinity'`, `'-Infinity'`, `'Inf'`, `'-Inf'` strings
       - `non_finite_float`: `math.isnan()` or `math.isinf()` floats (`±Inf`, `NaN`)
       - `text_nul_byte`: `\\x00` inside TEXT/string value (PG rejects NUL bytes in TEXT)
       - `invalid_json_check_col`: non-null value in a `json_valid(<col>)` CHECK column that
         fails `json.loads()` or contains `\\x00` (invalid for PG `jsonb`)
       - `null_in_not_null`: `NULL` value in a column declared `NOT NULL` (or PK) in logical schema
         (catches prod D1 vs repo `domain-schemas` NOT NULL drift before COPY).
     STRICT HYGIENE: Outputs ONLY counts + up to 5 sample PKs (`sample_pks`) — NEVER prints
     or writes raw cell text/data content! Also generates a `type_overrides.json` proposal.

  2. **G11 Catch-Up Classifier (`--catchup-class`)**:
     Classifies all non-excluded tables across all 7 domains (`learning`, `market`, `ops`,
     `core`, `paper`, `research`, `execution` — 360 tables after excluding `core.stock_analysis_reports`)
     into Stage 1 dual-write gap catch-up classes:
       - `append_only`: proven by unconditional BEFORE UPDATE + BEFORE DELETE `RAISE(...)` triggers
       - `updated_at`: has an `updated_at` (or `modified_at` / `last_updated_at`) timestamp column
       - `full`: must use full table re-export for gap catch-up.

Usage:
  python3 scripts/cloudsql/scan_types.py --scan-jsonl \\
    --domain-pair learning:<logical_dir>/learning.json:<export_dir>/learning \\
    --domain-pair market:<logical_dir>/market.json:<export_dir>/market \\
    --out-anomalies <scratch_dir>/type_anomalies.json \\
    --out-overrides <scratch_dir>/type_overrides.json

  python3 scripts/cloudsql/scan_types.py --catchup-class \\
    --logical-dir <logical_dir> \\
    --exclusions scripts/cloudsql/s1_exclusions.json \\
    --out-catchup <scratch_dir>/catchup_class.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from pathlib import Path
import re
import sys
from typing import Any

MAX_SAMPLE_PKS = 5
JSON_VALID_COL_RE = re.compile(r"json_valid\s*\(\s*\"?([A-Za-z_][A-Za-z0-9_]*)\"?\s*\)", re.IGNORECASE)
NAN_INF_STRINGS = frozenset({"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"})
UPDATED_AT_COL_NAMES = frozenset({"updated_at", "modified_at", "last_updated_at"})


def _col_kind(decl_type: str) -> str:
    up = (decl_type or "").strip().upper()
    if "INT" in up:
        return "int"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "float"
    if "BLOB" in up:
        return "blob"
    return "text"


def _json_check_columns(table_meta: dict[str, Any]) -> set[str]:
    cols: set[str] = set()
    for chk in table_meta.get("checks") or []:
        for m in JSON_VALID_COL_RE.finditer(str(chk)):
            cols.add(m.group(1))
    return cols


def _pk_columns(table_meta: dict[str, Any]) -> list[str]:
    pks = [c for c in (table_meta.get("columns") or []) if c.get("pk_pos")]
    return [str(c["name"]) for c in sorted(pks, key=lambda x: int(x["pk_pos"]))]


def _extract_pk_repr(row: dict[str, Any], pk_cols: list[str]) -> Any:
    if pk_cols:
        if len(pk_cols) == 1:
            return row.get(pk_cols[0])
        return {k: row.get(k) for k in pk_cols}
    if "__d1_rowid" in row:
        return {"__d1_rowid": row["__d1_rowid"]}
    return None


def scan_jsonl_table(
    jsonl_path: Path,
    table_meta: dict[str, Any],
    *,
    max_rows: int | None = None,
) -> dict[str, Any]:
    """Scan one exported JSONL table column-by-column; records counts + sample PKs ONLY (zero raw cell text)."""
    tname = str(table_meta["name"])
    cols = list(table_meta.get("columns") or [])
    col_kinds = {str(c["name"]): _col_kind(str(c.get("decl_type") or "")) for c in cols}
    notnull_cols = {str(c["name"]) for c in cols if c.get("notnull") or c.get("pk_pos")}
    json_cols = _json_check_columns(table_meta)
    pk_cols = _pk_columns(table_meta)

    anomalies: dict[str, dict[str, dict[str, Any]]] = {}

    def _record(col_name: str, kind: str, pk_val: Any) -> None:
        c_entry = anomalies.setdefault(col_name, {})
        k_entry = c_entry.setdefault(kind, {"count": 0, "sample_pks": []})
        k_entry["count"] += 1
        if len(k_entry["sample_pks"]) < MAX_SAMPLE_PKS and pk_val is not None:
            k_entry["sample_pks"].append(pk_val)

    rows_scanned = 0
    invalid_json_lines = 0

    with jsonl_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            if max_rows is not None and rows_scanned >= max_rows:
                break
            if not raw_line.strip():
                continue
            rows_scanned += 1
            try:
                row = json.loads(raw_line)
            except json.JSONDecodeError:
                invalid_json_lines += 1
                continue
            if not isinstance(row, dict):
                invalid_json_lines += 1
                continue

            pk_val = _extract_pk_repr(row, pk_cols)
            for col_name, ckind in col_kinds.items():
                val = row.get(col_name)
                if val is None:
                    if col_name in notnull_cols:
                        _record(col_name, "null_in_not_null", pk_val)
                    continue

                if ckind in ("int", "float"):
                    if isinstance(val, str):
                        stripped = val.strip()
                        if stripped == "":
                            _record(col_name, "numeric_empty_str", pk_val)
                        elif stripped.lower() in NAN_INF_STRINGS:
                            _record(col_name, "nan_or_inf_str", pk_val)
                        else:
                            _record(col_name, "numeric_text", pk_val)
                    elif isinstance(val, float) and not math.isfinite(val):
                        _record(col_name, "non_finite_float", pk_val)
                    elif ckind == "int" and isinstance(val, float):
                        _record(col_name, "int_col_has_float", pk_val)
                elif ckind == "text":
                    if isinstance(val, str):
                        if "\x00" in val:
                            _record(col_name, "text_nul_byte", pk_val)
                        if col_name in json_cols:
                            if "\x00" in val:
                                _record(col_name, "invalid_json_check_col", pk_val)
                            else:
                                try:
                                    json.loads(val)
                                except Exception:
                                    _record(col_name, "invalid_json_check_col", pk_val)
                    else:
                        _record(col_name, "text_col_non_str", pk_val)

    return {
        "table": tname,
        "rows_scanned": rows_scanned,
        "columns_checked": len(cols),
        "json_check_columns": sorted(json_cols),
        "invalid_jsonl_lines": invalid_json_lines,
        "anomaly_count": sum(k["count"] for c in anomalies.values() for k in c.values()),
        "columns": anomalies,
    }


def build_type_overrides_proposal(anomalies_report: dict[str, Any]) -> dict[str, Any]:
    """Generate SA-signoff type_overrides.json proposal from A8 scan results."""
    action_map = {
        "numeric_empty_str": "coerce_empty_str_to_null_on_load",
        "nan_or_inf_str": "coerce_nan_inf_to_null_on_load",
        "non_finite_float": "coerce_nan_inf_to_null_on_load",
        "numeric_text": "sa_review_widen_to_text_or_parse",
        "int_col_has_float": "sa_review_widen_to_double_precision_or_truncate",
        "text_nul_byte": "sa_review_strip_or_reject_nul_byte",
        "invalid_json_check_col": "sa_review_keep_text_or_repair_json",
        "text_col_non_str": "stringify_scalar_to_text_on_load",
        "null_in_not_null": "sa_review_drop_not_null_or_backfill_drift",
    }
    proposals: list[dict[str, Any]] = []
    for dom_name, dom_data in sorted((anomalies_report.get("domains") or {}).items()):
        for tname, tdata in sorted((dom_data.get("tables") or {}).items()):
            for cname, kinds in sorted((tdata.get("columns") or {}).items()):
                for kind, info in sorted(kinds.items()):
                    proposals.append(
                        {
                            "domain": dom_name,
                            "table": tname,
                            "column": cname,
                            "anomaly_kind": kind,
                            "count": int(info["count"]),
                            "proposed_action": action_map.get(kind, "sa_manual_review"),
                            "sa_approved": False,
                        }
                    )
    return {
        "schema": "stockvision-cloudsql-type-overrides-v1",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "status": "clean_no_overrides_needed" if not proposals else "pending_sa_signoff",
        "overrides": proposals,
    }


def scan_domains_jsonl(
    domain_specs: list[tuple[str, Path, Path]],
    *,
    max_rows_per_table: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Scan all exported JSONL tables across `(domain, logical_schema_path, data_dir)` tuples."""
    domains_out: dict[str, Any] = {}
    total_tables = 0
    total_rows = 0
    total_anomalies = 0

    for domain, schema_path, data_dir in domain_specs:
        lschema = json.loads(schema_path.read_text(encoding="utf-8"))
        tmap = {str(t["name"]): t for t in (lschema.get("tables") or [])}
        tbl_results: dict[str, Any] = {}
        for jsonl_path in sorted(data_dir.glob("*.jsonl")):
            tname = jsonl_path.stem
            if tname not in tmap:
                continue
            res = scan_jsonl_table(jsonl_path, tmap[tname], max_rows=max_rows_per_table)
            tbl_results[tname] = res
            total_tables += 1
            total_rows += int(res["rows_scanned"])
            total_anomalies += int(res["anomaly_count"])
        domains_out[domain] = {
            "tables_scanned": len(tbl_results),
            "tables": tbl_results,
        }

    anomalies_report = {
        "schema": "stockvision-cloudsql-type-anomalies-v1",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "privacy_guarantee": "counts_and_sample_pks_only_zero_raw_cell_text",
        "total_tables_scanned": total_tables,
        "total_rows_scanned": total_rows,
        "total_anomalies": total_anomalies,
        "domains": domains_out,
    }
    overrides = build_type_overrides_proposal(anomalies_report)
    return anomalies_report, overrides


def _load_exclusions(exclusions_path: Path | None) -> tuple[set[tuple[str, str]], set[str], list[str]]:
    excl_pairs: set[tuple[str, str]] = {("core", "stock_analysis_reports")}
    sys_tables = {"d1_migrations", "sqlite_sequence", "sqlite_stat1", "sqlite_stat4"}
    sys_prefixes = ["_cf_", "sqlite_"]
    if exclusions_path is not None and exclusions_path.is_file():
        data = json.loads(exclusions_path.read_text(encoding="utf-8"))
        excl_pairs = {
            (str(e["domain"]), str(e["table"]))
            for e in (data.get("excluded_tables") or [])
            if e.get("domain") and e.get("table")
        }
        sys_tables = set(data.get("allowed_system_tables") or sys_tables)
        sys_prefixes = list(data.get("allowed_system_table_prefixes") or sys_prefixes)
    return excl_pairs, sys_tables, sys_prefixes


def classify_catchup_domains(
    logical_dir: Path,
    *,
    exclusions_path: Path | None = None,
) -> dict[str, Any]:
    """Classify all non-excluded tables across all 7 domains into G11 catch-up classes."""
    excl_pairs, sys_tables, sys_prefixes = _load_exclusions(exclusions_path)
    schema_files = sorted(logical_dir.glob("*.json"))
    if not schema_files:
        raise FileNotFoundError(f"No logical schema JSONs found in {logical_dir}")

    domains_out: dict[str, Any] = {}
    class_totals = {"append_only": 0, "updated_at": 0, "full": 0}
    excluded_tables_out: list[dict[str, str]] = []
    total_classified = 0

    for sf in schema_files:
        lschema = json.loads(sf.read_text(encoding="utf-8"))
        dom = str(lschema["domain"])
        trigs_by_table: dict[str, list[dict[str, Any]]] = {}
        for tr in lschema.get("triggers") or []:
            trigs_by_table.setdefault(str(tr["table"]), []).append(tr)

        dom_tables: dict[str, dict[str, Any]] = {}
        dom_counts = {"append_only": 0, "updated_at": 0, "full": 0}

        for tmeta in lschema.get("tables") or []:
            tname = str(tmeta["name"])
            if (dom, tname) in excl_pairs or tname in sys_tables or any(tname.startswith(p) for p in sys_prefixes):
                excluded_tables_out.append({"domain": dom, "table": tname})
                continue

            t_trigs = trigs_by_table.get(tname, [])
            # Unconditional BEFORE UPDATE RAISE and unconditional BEFORE DELETE RAISE -> proven append-only
            imm_upd = [
                tr["name"]
                for tr in t_trigs
                if str(tr.get("timing")).upper() == "BEFORE"
                and str(tr.get("event")).upper() == "UPDATE"
                and not tr.get("when")
                and not tr.get("update_of")
                and "RAISE(" in str(tr.get("body") or "").upper()
            ]
            imm_del = [
                tr["name"]
                for tr in t_trigs
                if str(tr.get("timing")).upper() == "BEFORE"
                and str(tr.get("event")).upper() == "DELETE"
                and not tr.get("when")
                and "RAISE(" in str(tr.get("body") or "").upper()
            ]
            col_names = [str(c["name"]) for c in (tmeta.get("columns") or [])]
            upd_col = next((c for c in col_names if c.lower() in UPDATED_AT_COL_NAMES), None)

            if imm_upd and imm_del:
                cls = "append_only"
                watermark = str(tmeta["rowid_alias"]) if tmeta.get("rowid_alias") else (
                    None if tmeta.get("without_rowid") else "legacy_rowid"
                )
                evidence = {"immutable_update_triggers": imm_upd, "immutable_delete_triggers": imm_del}
            elif upd_col is not None:
                cls = "updated_at"
                watermark = upd_col
                evidence = {"updated_at_column": upd_col}
            else:
                cls = "full"
                watermark = None
                evidence = {"reason": "no_unconditional_immutable_triggers_and_no_updated_at_column"}

            dom_tables[tname] = {
                "catchup_class": cls,
                "watermark_column": watermark,
                "without_rowid": bool(tmeta.get("without_rowid")),
                "rowid_alias": tmeta.get("rowid_alias"),
                "evidence": evidence,
            }
            dom_counts[cls] += 1
            class_totals[cls] += 1
            total_classified += 1

        domains_out[dom] = {
            "table_count": len(dom_tables),
            "counts": dom_counts,
            "tables": dom_tables,
        }

    return {
        "schema": "stockvision-cloudsql-catchup-class-v1",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "total_classified_tables": total_classified,
        "excluded_tables": excluded_tables_out,
        "class_totals": class_totals,
        "domains": domains_out,
    }


def _parse_domain_pair(spec: str) -> tuple[str, Path, Path]:
    parts = spec.split(":")
    if len(parts) != 3:
        raise ValueError(f"Expected domain:logical_schema.json:data_dir, got {spec!r}")
    return parts[0].strip(), Path(parts[1]), Path(parts[2])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5) A8 JSONL type scanner & G11 catch-up classifier.")
    parser.add_argument("--scan-jsonl", action="store_true", help="Scan JSONL files for A8 type anomalies.")
    parser.add_argument(
        "--domain-pair",
        action="append",
        default=[],
        help="Format: <domain>:<logical_schema.json>:<data_dir> (repeatable).",
    )
    parser.add_argument("--max-rows-per-table", type=int, default=None)
    parser.add_argument("--out-anomalies", type=Path, default=None)
    parser.add_argument("--out-overrides", type=Path, default=None)
    parser.add_argument("--catchup-class", action="store_true", help="Generate G11 catchup_class.json across 7 domains.")
    parser.add_argument("--logical-dir", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--out-catchup", type=Path, default=None)
    args = parser.parse_args(argv)

    if not args.scan_jsonl and not args.catchup_class:
        parser.error("Specify --scan-jsonl and/or --catchup-class")

    if args.scan_jsonl:
        if not args.domain_pair:
            parser.error("--scan-jsonl requires at least one --domain-pair")
        specs = [_parse_domain_pair(s) for s in args.domain_pair]
        anomalies, overrides = scan_domains_jsonl(specs, max_rows_per_table=args.max_rows_per_table)
        if args.out_anomalies is not None:
            args.out_anomalies.parent.mkdir(parents=True, exist_ok=True)
            args.out_anomalies.write_text(json.dumps(anomalies, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        if args.out_overrides is not None:
            args.out_overrides.parent.mkdir(parents=True, exist_ok=True)
            args.out_overrides.write_text(json.dumps(overrides, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(
            f"SCAN_TYPES_OK: tables={anomalies['total_tables_scanned']} "
            f"rows={anomalies['total_rows_scanned']} anomalies={anomalies['total_anomalies']} "
            f"overrides={len(overrides['overrides'])}"
        )

    if args.catchup_class:
        if args.logical_dir is None:
            parser.error("--catchup-class requires --logical-dir")
        cu = classify_catchup_domains(args.logical_dir, exclusions_path=args.exclusions)
        if args.out_catchup is not None:
            args.out_catchup.parent.mkdir(parents=True, exist_ok=True)
            args.out_catchup.write_text(json.dumps(cu, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(
            f"CATCHUP_CLASS_OK: total={cu['total_classified_tables']} "
            f"excluded={len(cu['excluded_tables'])} totals={cu['class_totals']}"
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
