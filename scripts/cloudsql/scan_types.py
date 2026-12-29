#!/usr/bin/env python3
"""Card #684 (S0-5 r2): Offline A8 JSONL Type Anomaly Scanner & G11 Catch-Up Classifier.

Two responsibilities (100% offline, 0 prod calls):
  1. **A8 Type Anomaly Scanner (`--scan-jsonl`)**:
     Scans exported JSONL files column-by-column against S0-1 v2 logical schema JSONs
     to detect all A8 anomaly classes + F7 wrangler serialization fidelity sentinels:
       - `numeric_empty_str`: empty string `""` in INTEGER / REAL / NUMERIC column
       - `numeric_text`: non-empty string in numeric column
       - `nan_or_inf_str`: `'NaN'`, `'Infinity'`, `'-Infinity'`, `'Inf'`, `'-Inf'` strings
       - `non_finite_float`: `math.isnan()`, `math.isinf()` floats OR exporter F7 sentinels
         `__SV_POS_INF__` / `__SV_NEG_INF__`
       - `bigint_beyond_js_safe`: exporter F7 sentinel `__SV_BIGINT__:<digits>` for integers
         outside JS `Number.MAX_SAFE_INTEGER` (`±9007199254740991`)
       - `bigint_out_of_range`: integer outside signed 64-bit PostgreSQL BIGINT range
       - `blob_invalid_encoding`: BLOB value not encoded as valid `__SV_HEX__:<even-hex>`
         (catches wrangler stringifying BLOB as `"[0, 255, 16]"`)
       - `text_nul_byte`: `\\x00` inside TEXT/string value (PG rejects NUL bytes in TEXT)
       - `invalid_json_check_col`: non-null value in a `json_valid(<col>)` CHECK column that
         fails `json.loads()` or contains `\\x00`
       - `null_in_not_null`: `NULL` value in a column declared `NOT NULL` (or PK) in logical schema.
     STRICT HYGIENE: Outputs ONLY counts + up to 5 sample PKs (`sample_pks`) — NEVER prints
     or writes raw cell text/data content! Also generates a `type_overrides.json` proposal.

  2. **G11 Catch-Up Classifier (`--catchup-class`)**:
     Classifies all non-excluded tables across all 7 domains (360 tables after excluding
     `core.stock_analysis_reports`) into `append_only`, `updated_at`, and `full` (noting F8
     post-export `data_retention_runs` DELETE replay requirement for `updated_at` tables).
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
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
JS_MAX_SAFE_INT = 9007199254740991

POS_INF_SENTINEL = "__SV_POS_INF__"
NEG_INF_SENTINEL = "__SV_NEG_INF__"
BIGINT_PREFIX = "__SV_BIGINT__:"
HEX_BLOB_PREFIX = "__SV_HEX__:"
HEX_RE = re.compile(r"^[0-9A-Fa-f]*$")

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
                        if val in (POS_INF_SENTINEL, NEG_INF_SENTINEL):
                            _record(col_name, "non_finite_float", pk_val)
                            continue
                        if ckind == "int" and val.startswith(BIGINT_PREFIX):
                            raw_digits = val[len(BIGINT_PREFIX) :]
                            try:
                                iv = int(raw_digits)
                                _record(col_name, "bigint_beyond_js_safe", pk_val)
                                if iv < INT64_MIN or iv > INT64_MAX:
                                    _record(col_name, "bigint_out_of_range", pk_val)
                            except ValueError:
                                _record(col_name, "numeric_text", pk_val)
                            continue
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
                    elif ckind == "int" and isinstance(val, int) and not isinstance(val, bool):
                        if val < INT64_MIN or val > INT64_MAX:
                            _record(col_name, "bigint_out_of_range", pk_val)
                        elif abs(val) > JS_MAX_SAFE_INT:
                            _record(col_name, "bigint_beyond_js_safe", pk_val)
                elif ckind == "blob":
                    if isinstance(val, str):
                        if val.startswith(HEX_BLOB_PREFIX):
                            hbody = val[len(HEX_BLOB_PREFIX) :]
                            if len(hbody) % 2 != 0 or not HEX_RE.fullmatch(hbody):
                                _record(col_name, "blob_invalid_encoding", pk_val)
                        else:
                            # F7: wrangler stringifies raw BLOB as "[0, 255, 16]" if hex() wasn't used
                            _record(col_name, "blob_invalid_encoding", pk_val)
                    elif isinstance(val, list) and all(isinstance(b, int) and 0 <= b <= 255 for b in val):
                        pass
                    else:
                        _record(col_name, "blob_invalid_encoding", pk_val)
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
        "bigint_beyond_js_safe": "sa_review_decode_bigint_text_sentinel",
        "bigint_out_of_range": "sa_review_widen_to_numeric_or_reject",
        "blob_invalid_encoding": "sa_review_reexport_with_hex_blob",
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
    domain_pairs: list[tuple[str, Path, Path]],
    *,
    max_rows_per_table: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    domains_out: dict[str, Any] = {}
    total_tables = 0
    total_rows = 0
    total_anomalies = 0

    for dom_name, logical_path, data_dir in domain_pairs:
        lschema = json.loads(logical_path.read_text(encoding="utf-8"))
        tmap = {str(t["name"]): t for t in (lschema.get("tables") or [])}
        dom_tables_out: dict[str, Any] = {}
        for jsonl_fp in sorted(data_dir.glob("*.jsonl")):
            tname = jsonl_fp.stem
            if tname not in tmap:
                continue
            tres = scan_jsonl_table(jsonl_fp, tmap[tname], max_rows=max_rows_per_table)
            dom_tables_out[tname] = tres
            total_tables += 1
            total_rows += tres["rows_scanned"]
            total_anomalies += tres["anomaly_count"]
        domains_out[dom_name] = {
            "tables_scanned": len(dom_tables_out),
            "tables": dom_tables_out,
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
    overrides_report = build_type_overrides_proposal(anomalies_report)
    return anomalies_report, overrides_report


def _is_unconditional_raise_trigger(trig: dict[str, Any]) -> bool:
    if (trig.get("when") or "").strip():
        return False
    body = str(trig.get("body") or "")
    return bool(re.search(r"RAISE\s*\(\s*(?:ABORT|FAIL|ROLLBACK)\b", body, re.IGNORECASE))


def classify_table_catchup(
    table_meta: dict[str, Any],
    table_triggers: list[dict[str, Any]],
) -> dict[str, Any]:
    """Classify one table into G11 catch-up class: append_only | updated_at | full."""
    upd_imm = [
        str(tr["name"])
        for tr in table_triggers
        if str(tr.get("timing") or "").upper() == "BEFORE"
        and str(tr.get("event") or "").upper() == "UPDATE"
        and not (tr.get("update_of") or [])
        and _is_unconditional_raise_trigger(tr)
    ]
    del_imm = [
        str(tr["name"])
        for tr in table_triggers
        if str(tr.get("timing") or "").upper() == "BEFORE"
        and str(tr.get("event") or "").upper() == "DELETE"
        and _is_unconditional_raise_trigger(tr)
    ]
    col_names = [str(c["name"]) for c in (table_meta.get("columns") or [])]
    upd_cols = [c for c in col_names if c.lower() in UPDATED_AT_COL_NAMES]

    if upd_imm and del_imm:
        cls = "append_only"
        method = "keyset_watermark_insert_only"
        requires_retention_replay = False
        reason = f"Immutable proven by unconditional BEFORE UPDATE ({upd_imm}) + BEFORE DELETE ({del_imm}) RAISE triggers"
    elif upd_cols:
        cls = "updated_at"
        method = "updated_at_incremental_upsert_plus_f8_retention_delete_replay"
        requires_retention_replay = True
        reason = (
            f"Has timestamp column(s) {upd_cols}; requires F8 post-export ops.data_retention_runs DELETE replay "
            "after gap catch-up"
        )
    else:
        cls = "full"
        method = "full_table_reexport_and_replace"
        requires_retention_replay = False
        reason = "No immutable BEFORE UPDATE+DELETE triggers and no updated_at column"

    return {
        "table": str(table_meta["name"]),
        "catchup_class": cls,
        "catchup_method": method,
        "requires_retention_delete_replay": requires_retention_replay,
        "without_rowid": bool(table_meta.get("without_rowid")),
        "rowid_alias": table_meta.get("rowid_alias"),
        "evidence": {
            "immutable_update_triggers": upd_imm,
            "immutable_delete_triggers": del_imm,
            "updated_at_columns": upd_cols,
        },
        "reason": reason,
    }


def classify_catchup_domains(
    logical_dir: Path,
    exclusions_path: Path | None = None,
) -> dict[str, Any]:
    resolved_excl = (
        exclusions_path
        if exclusions_path is not None
        else Path(__file__).resolve().parent / "s1_exclusions.json"
    )
    excl_data = (
        json.loads(resolved_excl.read_text(encoding="utf-8"))
        if resolved_excl.is_file()
        else {
            "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
            "allowed_system_tables": ["_cf_KV", "d1_migrations", "sqlite_sequence"],
            "allowed_system_table_prefixes": ["sqlite_autoindex_"],
        }
    )
    excluded_pairs = {(e["domain"], e["table"]) for e in (excl_data.get("excluded_tables") or [])}
    sys_tables = set(excl_data.get("allowed_system_tables") or [])
    sys_prefixes = tuple(excl_data.get("allowed_system_table_prefixes") or [])

    domains_out: dict[str, Any] = {}
    totals = {"append_only": 0, "updated_at": 0, "full": 0}
    excluded_recorded: list[dict[str, str]] = []

    for jp in sorted(logical_dir.glob("*.json")):
        lschema = json.loads(jp.read_text(encoding="utf-8"))
        dom = str(lschema["domain"])
        trigs_by_table: dict[str, list[dict[str, Any]]] = {}
        for tr in lschema.get("triggers") or []:
            trigs_by_table.setdefault(str(tr["table"]), []).append(tr)

        dom_tables: dict[str, Any] = {}
        dom_counts = {"append_only": 0, "updated_at": 0, "full": 0}
        for tmeta in sorted(lschema.get("tables") or [], key=lambda t: str(t["name"])):
            tname = str(tmeta["name"])
            if tname in sys_tables or any(tname.startswith(p) for p in sys_prefixes):
                continue
            if (dom, tname) in excluded_pairs:
                excluded_recorded.append({"domain": dom, "table": tname})
                continue
            entry = classify_table_catchup(tmeta, trigs_by_table.get(tname, []))
            dom_tables[tname] = entry
            dom_counts[entry["catchup_class"]] += 1
            totals[entry["catchup_class"]] += 1

        domains_out[dom] = {
            "table_count": len(dom_tables),
            "class_counts": dom_counts,
            "tables": dom_tables,
        }

    return {
        "schema": "stockvision-cloudsql-catchup-class-v2",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "total_classified_tables": sum(totals.values()),
        "excluded_tables": excluded_recorded,
        "class_totals": totals,
        "f8_retention_delete_replay_tables": totals["updated_at"],
        "domains": domains_out,
    }


def _parse_domain_pair(spec: str) -> tuple[str, Path, Path]:
    parts = spec.split(":", 2)
    if len(parts) != 3:
        raise ValueError(f"Expected --domain-pair '<domain>:<logical.json>:<data_dir>', got {spec!r}")
    return parts[0].strip(), Path(parts[1]), Path(parts[2])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5 r2) A8 JSONL type scanner & G11 catch-up classifier.")
    parser.add_argument("--scan-jsonl", action="store_true")
    parser.add_argument("--domain-pair", action="append", default=[])
    parser.add_argument("--max-rows-per-table", type=int, default=None)
    parser.add_argument("--out-anomalies", type=Path, default=None)
    parser.add_argument("--out-overrides", type=Path, default=None)
    parser.add_argument("--catchup-class", action="store_true")
    parser.add_argument("--logical-dir", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--out-catchup", type=Path, default=None)
    args = parser.parse_args(argv)

    if not args.scan_jsonl and not args.catchup_class:
        parser.error("Specify --scan-jsonl and/or --catchup-class")

    if args.scan_jsonl:
        if not args.domain_pair:
            parser.error("--scan-jsonl requires at least one --domain-pair")
        pairs = [_parse_domain_pair(s) for s in args.domain_pair]
        anomalies, overrides = scan_domains_jsonl(pairs, max_rows_per_table=args.max_rows_per_table)
        if args.out_anomalies:
            args.out_anomalies.parent.mkdir(parents=True, exist_ok=True)
            args.out_anomalies.write_text(json.dumps(anomalies, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        if args.out_overrides:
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
        cu = classify_catchup_domains(args.logical_dir, args.exclusions)
        if args.out_catchup:
            args.out_catchup.parent.mkdir(parents=True, exist_ok=True)
            args.out_catchup.write_text(json.dumps(cu, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(
            f"CATCHUP_CLASS_OK: total={cu['total_classified_tables']} "
            f"excluded={len(cu['excluded_tables'])} totals={cu['class_totals']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
