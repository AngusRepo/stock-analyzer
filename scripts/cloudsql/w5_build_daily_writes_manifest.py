#!/usr/bin/env python3
"""Card #991 (W5, SPEC §6.2 #1): Build & merge the production daily-write denominator manifest.

Converts D1 query-insights daily write exports (e.g. `w5-daily-writes-20261227.json`, plus
subsequent 12/28-12/30 M1-c exports) into W5's `--expected-daily-sql` manifest format,
cross-checking against `scripts/cloudsql/all_sql_inventory.json` and documenting every
inventory-supplemented daily write with explicit evidence.

Rules (SPEC §6.2 #1):
  - Cutover domains (6): core, market, ops, execution, paper, research.
  - Non-blocking domain: learning (reported alongside, never blocks the 6 cutover domains).
  - SQL truncated near D1's 4,096-char query-insights cap (`len(sql) >= 4000`) is matched by
    clean prefix (`match_mode = "prefix"`).
  - Zero secrets, zero DSNs, zero raw dates/financial values in the output manifest.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

MANIFEST_SCHEMA_VERSION = "stockvision-cloudsql-w5-daily-writes-v2"
CUTOVER_DOMAINS: tuple[str, ...] = ("core", "market", "ops", "execution", "paper", "research")
NON_BLOCKING_DOMAINS: tuple[str, ...] = ("learning",)
ALL_DOMAINS: tuple[str, ...] = CUTOVER_DOMAINS + NON_BLOCKING_DOMAINS
TRUNCATED_SQL_CHAR_THRESHOLD = 4000

_WRITE_TABLE_RE = re.compile(
    r"(?:^\s*|;\s*|\b)"
    r"(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|(?<!DO\s)UPDATE(?:\s+OR\s+\w+)?(?!\s+SET\b)|DELETE\s+FROM|REPLACE\s+INTO)\s+"
    r"(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\.)?[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_WRITE_VERB_RE = re.compile(
    r"^\s*(?:WITH\b[\s\S]*?\)\s*)?(INSERT|UPDATE|DELETE|REPLACE)\b",
    re.IGNORECASE,
)
_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"postgresql://", re.IGNORECASE),
    re.compile(r"postgres://", re.IGNORECASE),
    re.compile(r"\bgserviceaccount\.com\b", re.IGNORECASE),
    re.compile(r"\b(?:ghp_|github_pat_|sk-[A-Za-z0-9]{20,}|AIza[0-9A-Za-z\-_]{20,})\b"),
    re.compile(r"Bearer\s+[A-Za-z0-9_\-\.]{16,}", re.IGNORECASE),
)


def canonicalize_sql(sql: str) -> str:
    """Strip `--` line comments outside quotes and collapse ASCII whitespace outside quotes."""
    out: list[str] = []
    i = 0
    n = len(sql)
    in_quote: str | None = None
    prev_ws = False
    while i < n:
        ch = sql[i]
        if in_quote is not None:
            out.append(ch)
            if ch == in_quote:
                if i + 1 < n and sql[i + 1] == in_quote:
                    out.append(sql[i + 1])
                    i += 2
                    continue
                in_quote = None
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            j = sql.find("\n", i + 2)
            i = n if j == -1 else j
            continue
        if ch in ("'", '"'):
            in_quote = ch
            prev_ws = False
            out.append(ch)
            i += 1
            continue
        if ch in " \t\r\n\f\v":
            if out and not prev_ws:
                out.append(" ")
                prev_ws = True
            i += 1
            continue
        prev_ws = False
        out.append(ch)
        i += 1
    if out and out[-1] == " ":
        out.pop()
    return "".join(out)


def sql_sha8(sql: str) -> str:
    return hashlib.sha256(canonicalize_sql(sql).encode("utf-8")).hexdigest()[:8]


def normalize_dynamic_sql_pattern(sql: str) -> str:
    """Collapse repeated placeholder tuples (`(?, ?, ...)` -> `(?+)`) for arity-independent matching."""
    canon = canonicalize_sql(sql)
    collapsed_lists = re.sub(r"\(\s*\?(?:\s*,\s*\?)+\s*\)", "(?+)", canon)
    return re.sub(r"\(\?\+\)(?:\s*,\s*\(\?\+\))+", "(?+)+", collapsed_lists)


def extract_tables(sql: str) -> list[str]:
    out: list[str] = []
    for m in _WRITE_TABLE_RE.finditer(sql):
        tbl = m.group(1)
        if tbl and tbl not in out:
            out.append(tbl)
    return out


def extract_verb(sql: str) -> str:
    m = _WRITE_VERB_RE.match(canonicalize_sql(sql))
    return m.group(1).upper() if m else "UNKNOWN"


def safe_truncated_prefix(canon_sql: str) -> str:
    """Trim the last potentially cut-off token from a >=4000-char truncated SQL string."""
    if len(canon_sql) <= 128:
        return canon_sql
    # Drop the final 48 chars where D1's 4096-char cap can slice mid-identifier, then trim to token boundary.
    clipped = canon_sql[: min(len(canon_sql) - 48, 3800)]
    for sep in (", ", " ", "("):
        idx = clipped.rfind(sep)
        if idx > 256:
            return clipped[:idx].rstrip()
    return clipped.rstrip()


def _execution_lifecycle_supplements() -> list[dict[str, Any]]:
    """SPEC §6.2 #1 & #2: Supplement execution order create/fill/cancel/reject writes.

    Production D1 query insights for 12/21-12/27 contain only 1 execution write (`risk_audit_log`)
    because live broker order execution was not enabled during that week. SPEC §6.2 #2 requires
    W5 to exercise the complete test order create/fill/cancel lifecycle through real production
    `D1BrokerExecutionRepository` methods.
    """
    from services.broker_execution_repository import EXECUTION_REPO_DUAL_SQLS  # noqa: PLC0415

    # Core lifecycle writes exercised by create -> ack -> fill, create -> ack -> cancel, and create -> reject
    required_ids: dict[str, str] = {
        "exec.intents.reserve": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.reserve_intent — create order intent (live trading off during 12/21-12/27)",
        "exec.legs.reserve": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.reserve_intent — create order leg (live trading off during 12/21-12/27)",
        "exec.legs.claim": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.claim_leg — claim reserved leg for submission",
        "exec.intents.mark_submitting": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.claim_leg — transition intent to SUBMITTING",
        "exec.legs.mark_submit_ack": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.mark_submit_ack — record broker order acknowledgment",
        "exec.events.insert": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.record_broker_event — persist ack/fill/cancel/reject broker event",
        "exec.legs.apply_event": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository._apply_event_to_leg — apply FILLED / CANCELLED callback to leg",
        "exec.intents.refresh_status": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository._refresh_intent_status — update intent status on fill/cancel/reject",
        "exec.legs.mark_submit_rejected": "SPEC §6.2 #1/#2: D1BrokerExecutionRepository.mark_submit_rejected — persist broker order rejection",
    }
    supplements: list[dict[str, Any]] = []
    for dual in EXECUTION_REPO_DUAL_SQLS:
        if dual.statement_id not in required_ids:
            continue
        canon = canonicalize_sql(dual.d1_sql)
        supplements.append(
            {
                "domain": "execution",
                "d1_sql": canon,
                "sha8": sql_sha8(canon),
                "statement_id": dual.statement_id,
                "source": "inventory_supplement",
                "evidence": required_ids[dual.statement_id],
                "function": "ml-controller/services/broker_execution_repository.py::D1BrokerExecutionRepository",
                "tables": extract_tables(canon),
                "verb": extract_verb(canon),
                "in_cutover_scope": True,
                "match_mode": "exact",
                "truncated": False,
                "runs_7d_estimated": 0,
                "rows_written_7d_estimated": 0,
            }
        )
    return supplements


def _assert_zero_secrets(payload_text: str) -> None:
    for pat in _SECRET_PATTERNS:
        if pat.search(payload_text):
            raise ValueError(f"w5_manifest_secret_detected:{pat.pattern}")


def build_daily_writes_manifest(
    input_paths: Sequence[str | Path],
    *,
    inventory_path: str | Path = SCRIPT_DIR / "all_sql_inventory.json",
    include_inventory_supplements: bool = True,
    base_manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Merge one or more D1 query-insights daily-writes JSON files and cross-check inventory."""
    if not input_paths:
        raise ValueError("w5_manifest_requires_at_least_one_input")

    inv_data = json.loads(Path(inventory_path).read_text(encoding="utf-8"))
    inv_writes = [
        e for e in (inv_data.get("statements") or [])
        if str(e.get("direction") or "").lower() == "write"
    ]
    inv_by_dom_table_verb: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for entry in inv_writes:
        dom = str(entry.get("domain") or "").lower()
        verb = str(entry.get("verb") or "").split()[0].upper() if entry.get("verb") else ""
        for tbl in entry.get("tables") or []:
            inv_by_dom_table_verb[(dom, str(tbl).lower(), verb)].append(entry)

    source_files: list[dict[str, Any]] = []
    merged: dict[tuple[str, str], dict[str, Any]] = {}
    raw_prod_counts_by_domain: Counter[str] = Counter()
    prod_counts_by_domain: Counter[str] = Counter()
    canonical_deduped_count = 0

    for raw_path in input_paths:
        p = Path(raw_path)
        raw_bytes = p.read_bytes()
        file_sha = hashlib.sha256(raw_bytes).hexdigest()
        doc = json.loads(raw_bytes.decode("utf-8"))
        source_files.append(
            {
                "filename": p.name,
                "sha256": file_sha,
                "sha256_prefix12": file_sha[:12],
                "source_description": str(doc.get("source") or ""),
                "statement_count": len(doc.get("statements") or []),
            }
        )
        for item in doc.get("statements") or []:
            dom = str(item.get("domain") or "").strip().lower()
            if dom not in ALL_DOMAINS:
                raise ValueError(f"w5_manifest_unknown_domain:{dom}")
            raw_sql = str(item.get("sql") or "").strip()
            if not raw_sql:
                continue
            raw_prod_counts_by_domain[dom] += 1
            canon = canonicalize_sql(raw_sql)
            sha8 = sql_sha8(canon)
            truncated = len(raw_sql) >= TRUNCATED_SQL_CHAR_THRESHOLD
            tables = extract_tables(canon)
            verb = extract_verb(canon)
            norm_pat = normalize_dynamic_sql_pattern(canon)
            has_dynamic_in = "(?+)" in norm_pat

            # Cross-check against all_sql_inventory.json by (domain, table, verb)
            inv_matches: list[str] = []
            for tbl in tables:
                for inv_e in inv_by_dom_table_verb.get((dom, tbl.lower(), verb), []):
                    ref = f"{inv_e.get('file', '')}::{inv_e.get('function', '')}"
                    if ref not in inv_matches:
                        inv_matches.append(ref)

            key = (dom, sha8)
            runs_est = int(item.get("runs_7d_estimated") or 0)
            rows_est = int(item.get("rows_written_7d_estimated") or 0)
            if key in merged:
                canonical_deduped_count += 1
                merged[key]["runs_7d_estimated"] += runs_est
                merged[key]["rows_written_7d_estimated"] += rows_est
                continue

            prod_counts_by_domain[dom] += 1
            entry_out: dict[str, Any] = {
                "domain": dom,
                "sha8": sha8,
                "d1_sql": canon,
                "source": "d1_query_insights",
                "source_sql_sha256": str(item.get("sql_sha256") or hashlib.sha256(raw_sql.encode("utf-8")).hexdigest()),
                "in_cutover_scope": dom in CUTOVER_DOMAINS,
                "tables": tables,
                "verb": verb,
                "truncated": truncated,
                "match_mode": "prefix" if truncated else ("pattern" if has_dynamic_in else "exact"),
                "runs_7d_estimated": runs_est,
                "rows_written_7d_estimated": rows_est,
                "inventory_matched": bool(inv_matches),
                "inventory_refs": inv_matches[:5],
            }
            if truncated:
                entry_out["sql_prefix"] = safe_truncated_prefix(canon)
            if has_dynamic_in:
                entry_out["normalized_pattern"] = norm_pat
            merged[key] = entry_out

    supplements_added: list[dict[str, Any]] = []
    if include_inventory_supplements:
        for sup in _execution_lifecycle_supplements():
            key = (sup["domain"], sup["sha8"])
            if key not in merged:
                merged[key] = sup
                supplements_added.append(
                    {
                        "domain": sup["domain"],
                        "sha8": sup["sha8"],
                        "statement_id": sup["statement_id"],
                        "tables": sup["tables"],
                        "evidence": sup["evidence"],
                    }
                )

    # The reviewed manifest is the floor: later exports only add statements.
    base = dict(base_manifest or {})
    for entry in base.get("writes") or []:
        key = (str(entry["domain"]), str(entry["sha8"]))
        if key in merged:
            entry = {
                **entry,
                "runs_7d_estimated": int(entry.get("runs_7d_estimated") or 0) + int(merged[key].get("runs_7d_estimated") or 0),
                "rows_written_7d_estimated": int(entry.get("rows_written_7d_estimated") or 0)
                + int(merged[key].get("rows_written_7d_estimated") or 0),
            }
        merged[key] = dict(entry)
    source_files = list(base.get("source_files") or []) + source_files

    ordered_writes = sorted(
        merged.values(),
        key=lambda e: (
            ALL_DOMAINS.index(e["domain"]),
            0 if e["source"] == "d1_query_insights" else 1,
            -int(e.get("runs_7d_estimated") or 0),
            e["sha8"],
        ),
    )

    cutover_writes = [e for e in ordered_writes if e["in_cutover_scope"]]
    learning_writes = [e for e in ordered_writes if not e["in_cutover_scope"]]
    count_by_domain = dict(sorted(Counter(e["domain"] for e in ordered_writes).items()))
    prod_count_by_domain_out = dict(sorted(prod_counts_by_domain.items()))

    inv_table_set = {
        (str(e.get("domain") or "").lower(), str(t).lower())
        for e in inv_writes
        for t in (e.get("tables") or [])
    }
    manifest_table_set = {
        (e["domain"], t.lower())
        for e in ordered_writes
        for t in (e.get("tables") or [])
    }

    manifest: dict[str, Any] = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "spec_ref": "output/cloudsql-wiring-20261227/SPEC.md §6.2 #1",
        "source_files": source_files,
        "summary": {
            "total_writes": len(ordered_writes),
            "raw_prod_insights_cutover_6domain": sum(
                raw_prod_counts_by_domain.get(d, 0) for d in CUTOVER_DOMAINS
            ),
            "raw_prod_insights_learning": raw_prod_counts_by_domain.get("learning", 0),
            "raw_prod_insights_count_by_domain": dict(sorted(raw_prod_counts_by_domain.items())),
            "canonical_deduped_count": canonical_deduped_count,
            "cutover_6domain_total": len(cutover_writes),
            "cutover_6domain_prod_insights": sum(
                prod_counts_by_domain.get(d, 0) for d in CUTOVER_DOMAINS
            ),
            "cutover_6domain_inventory_supplements": sum(
                1 for e in cutover_writes if e["source"] == "inventory_supplement"
            ),
            "learning_total": len(learning_writes),
            "truncated_prefix_matched_count": sum(1 for e in ordered_writes if e.get("truncated")),
            "dynamic_pattern_count": sum(1 for e in ordered_writes if e.get("match_mode") == "pattern"),
            "prod_insights_count_by_domain": prod_count_by_domain_out,
            "total_count_by_domain": count_by_domain,
        },
        "inventory_cross_check": {
            "inventory_write_statements_total": len(inv_writes),
            "manifest_statements_matched_in_inventory": sum(
                1 for e in ordered_writes if e.get("inventory_matched") or e["source"] == "inventory_supplement"
            ),
            "manifest_tables_covered": len(manifest_table_set),
            "inventory_tables_total": len(inv_table_set),
            "supplements_added": supplements_added,
        },
        "writes": ordered_writes,
        "reads": list(base.get("reads") or []),
        "accepted_gaps": list(base.get("accepted_gaps") or []),
        "non_daily_exclusions": list(base.get("non_daily_exclusions") or []),
    }
    rendered = json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False)
    _assert_zero_secrets(rendered)
    return manifest


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build W5 --expected-daily-sql manifest from D1 query-insights daily writes."
    )
    parser.add_argument(
        "--input",
        action="append",
        required=True,
        help="Path to D1 query-insights JSON file (repeatable to merge multiple days).",
    )
    parser.add_argument(
        "--inventory",
        default=str(SCRIPT_DIR / "all_sql_inventory.json"),
        help="Path to all_sql_inventory.json for cross-checking.",
    )
    parser.add_argument(
        "--out",
        required=True,
        help="Output path for W5 expected-daily-sql JSON manifest.",
    )
    parser.add_argument(
        "--no-supplements",
        action="store_true",
        help="Skip adding documented execution lifecycle inventory supplements.",
    )
    parser.add_argument(
        "--base",
        default=str(SCRIPT_DIR / "w5_expected_daily_writes.json"),
        help="Reviewed manifest to extend (writes, signed exclusions and gaps are carried over); 'none' builds from --input only.",
    )
    args = parser.parse_args(argv)

    manifest = build_daily_writes_manifest(
        args.input,
        inventory_path=args.inventory,
        include_inventory_supplements=not args.no_supplements,
        base_manifest=None if args.base == "none" else json.loads(Path(args.base).read_text(encoding="utf-8")),
    )
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(manifest["summary"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
