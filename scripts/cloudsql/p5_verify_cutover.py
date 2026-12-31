#!/usr/bin/env python3
"""Card #958 (P5, Tool 3): Raw-Receipt-Driven Pre-Cutover Go / No-Go Gate Verifier.

SPEC & Claude SA Decisions:
  - SA #11: Gate 8 (`db_routing_strict_precheck`) validates that `db:routing:strict` is
    ENABLEABLE before Phase 4 flips it (all 6 domain keys pre-created as `d1_only` + KV cache
    TTL elapsed + Controller `DB_ROUTING_STRICT=true` + Worker & Monitoring Hyperdrive bindings
    + W4 role grants + `pg_migrations` clean + `kv_routing_runtime_registry.json` valid).
    Phase 4 (`pg_native_routing_switch.py`) then enables `strict=true` and verifies readback.
  - SA #12: All 8 gates read raw receipts directly (`load_evidence_from_raw_receipts(...)` /
    `--receipts-dir` / explicit `--*-receipt` flags) — NEVER hand-filled JSON summaries!

Enforces ALL 8 mandatory gates fail-closed (exit 0 ONLY on GO, exit 2 on NO_GO):
  1. table_parity              : Raw `p5_export_import` receipt (or live SQLite vs PG16 parity) == 0 diffs
  2. db_routing_scope_missing  : Raw scope audit receipt == 0
  3. registry_missing          : Raw PG SQL registry receipt per-domain missing == 0
  4. w5_e2e_parity_3day        : Raw 3-day W5 E2E parity receipt (>= 3 recent weekdays, 0 unexplained diffs)
  5. rollback_drill_receipt    : Raw `p5_rollback_to_d1` apply receipt (PASS, diff == 0, < 1800s, realistic volume)
  6. prior_trading_day_clean   : Raw prior trading day pipeline receipt (recent weekday, 0 failures)
  7. premarket_latency_budget  : Raw pre-market latency receipt (projected finish <= 08:45 TW)
  8. db_routing_strict_precheck: Raw `preseed` strict-enableable receipt + Controller strict + Hyperdrive + grants + migrations
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as ddl_builder  # noqa: E402
import load_pg_domain as pg_loader  # noqa: E402
import p5_common as common  # noqa: E402
import schema_logical  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-verify-cutover-v1"
PREMARKET_DEADLINE_HHMM = "08:45"

# Raw receipt schema versions (SA #12: tool reads raw receipts directly!)
EXPORT_IMPORT_SCHEMA_VERSION = "stockvision-p5-export-import-receipt-v1"
ROLLBACK_SCHEMA_VERSION = "stockvision-p5-rollback-receipt-v1"
STRICT_PRECHECK_SCHEMA_VERSION = "stockvision-p5-strict-precheck-v1"
SCOPE_AUDIT_SCHEMA_VERSION = "stockvision-p5-scope-audit-v1"
REGISTRY_AUDIT_SCHEMA_VERSION = "stockvision-p5-registry-audit-v1"
W5_PARITY_SCHEMA_VERSION = "stockvision-w5-e2e-parity-3day-v1"
W5_PREV_DAY_SCHEMA_VERSION = "stockvision-w5-e2e-parity-prev-day-v1"
PRIOR_DAY_SCHEMA_VERSION = "stockvision-p5-prior-day-health-v1"
PREMARKET_LATENCY_SCHEMA_VERSION = "stockvision-p5-premarket-latency-v1"
D1_COMPARE_PAGE_ROWS = 2000  # p5_pg_to_d1_backfill.STREAM_CHUNK_SIZE
PREREQ_CHECKS_SCHEMA_VERSION = "stockvision-p5-infra-prereqs-v1"

RECEIPT_SCHEMAS_PATH: Path = SCRIPT_DIR / "p5_receipt_schemas.json"
_SHA256_RE = re.compile(r"^(?:sha256:)?[0-9a-f]{64}$")
_TRIAL_DB_RE = re.compile(r"sv_trial_[a-z0-9_]+")
_GIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")

# SPEC §8.2 #7: Default max-age windows (hours) for each of the 6 external receipts.
EXTERNAL_RECEIPT_MAX_AGE_HOURS: dict[str, int] = {
    "scope_audit_receipt": 48,
    "registry_receipt": 48,
    "w5_parity_receipt": 14 * 24,
    "prior_day_receipt": 48,
    "w5_prev_day_receipt": 48,
    "premarket_latency_receipt": 14 * 24,
    "infra_prereqs_receipt": 24,
}

# CR r3 SA #2: Paths whose modification between receipt `git_sha` and cutover HEAD invalidates
# prior external receipts (PG SQL registry, DB adapters/routing, SQL inventories, sv_compat/,
# and all write-path code across Worker / Controller / Gateway / Cloud SQL tools).
RECEIPT_SENSITIVE_PATH_PREFIXES: tuple[str, ...] = (
    # Whole trees on purpose: a hand-kept file list missed `worker/src/generated/pgSqlRegistry.ts`, the SQL
    # the Worker actually runs on PG. A file that is wrongly counted costs one re-run; a missed one costs data.
    "worker/src/",
    "worker/package",
    "worker/domain-schemas/",
    "worker/domain-migrations/",
    "worker/wrangler",
    "ml-controller/",
    "shioaji-proxy/",
    "scripts/cloudsql/",
    "Dockerfile",
)


def is_receipt_sensitive_path(rel_path: str) -> bool:
    """Return True if a repo-relative path affects PG SQL registry, adapters, SQL inventory, sv_compat, or writers."""
    norm = str(rel_path or "").strip().replace("\\", "/").lstrip("./")
    if not norm:
        return True
    # Ignore pure test files under worker/src/ so adding tests does not needlessly invalidate receipts.
    if norm.startswith("worker/src/") and (norm.endswith(".test.ts") or norm.endswith(".spec.ts")):
        return False
    if norm.startswith("ml-controller/tests/") or norm.startswith("scripts/cloudsql/tests/") or norm.endswith(".md"):
        return False
    return norm.startswith(RECEIPT_SENSITIVE_PATH_PREFIXES)


def _git_diff_changed_files(base_sha: str, head_sha: str) -> list[str]:
    """Return changed repo-relative paths between `base_sha` and `head_sha`; raise on any git failure."""
    verify = subprocess.run(
        ["git", "cat-file", "-e", f"{base_sha}^{{commit}}"],
        cwd=str(common.REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if verify.returncode != 0:
        raise RuntimeError(f"git_commit_unknown:{base_sha}")
    res = subprocess.run(
        # --no-renames: a sensitive file moved elsewhere must still be listed under its old path.
        ["git", "diff", "--name-only", "--no-renames", "-z", f"{base_sha}..{head_sha}"],
        cwd=str(common.REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"git_diff_failed:{res.returncode}")
    return [name for name in res.stdout.split("\0") if name]


def check_receipt_git_sha_freshness(
    receipt_sha: str,
    head_sha: str,
    *,
    diff_files_fn: Callable[[str, str], Sequence[str]] | None = None,
) -> tuple[bool, list[str], str | None]:
    """CR r3 SA #2: Semantic git_sha validation.

    - Exact match (`receipt_sha == head_sha`): valid immediately.
    - Different valid 40-hex SHA: compare changed files via `git diff receipt_sha..head_sha`.
      - If diff fails / commit unavailable -> FAIL CLOSED (`git_sha_diff_unavailable`).
      - If zero sensitive files changed -> valid (receipt does not need re-run!).
      - If any sensitive file changed -> invalid (`git_sha_relevant_files_changed`) + exact changed file list.
    """
    clean_sha = str(receipt_sha or "").strip()
    if not clean_sha or clean_sha == "unknown" or not _GIT_SHA_RE.fullmatch(clean_sha):
        return False, [], "git_sha"
    if not head_sha or head_sha == "unknown" or not _GIT_SHA_RE.fullmatch(head_sha):
        return False, [], "git_sha"
    if clean_sha == head_sha:
        return True, [], None
    fn = diff_files_fn or _git_diff_changed_files
    try:
        changed = list(fn(clean_sha, head_sha))
    except Exception:
        return False, [], "git_sha_diff_unavailable"
    relevant = sorted({p for p in changed if is_receipt_sensitive_path(p)})
    if relevant:
        return False, relevant, "git_sha_relevant_files_changed"
    return True, [], None


def load_external_receipt_schemas(path: Path | None = None) -> dict[str, Any]:
    """Load machine-checkable SPEC §8.2 #7 schema contract for the 6 external receipts."""
    schema_path = path or RECEIPT_SCHEMAS_PATH
    data = json.loads(schema_path.read_text(encoding="utf-8"))
    if data.get("schema_version") != "stockvision-p5-external-receipt-contracts-v1":
        raise ValueError(f"Invalid p5_receipt_schemas.json schema_version: {data.get('schema_version')!r}")
    return data


def validate_external_receipt_envelope(
    receipt: Mapping[str, Any],
    *,
    receipt_name: str,
    expected_schema_version: str,
    max_age_hours: int | None = None,
    require_formal_target: bool | None = None,
    now_utc: dt.datetime | None = None,
    raw_file_sha256: str | None = None,
    raw_payload: Any = None,
    check_raw_file: bool = False,
    diff_files_fn: Callable[[str, str], Sequence[str]] | None = None,
    changed_files_out: list[str] | None = None,
) -> list[str]:
    """SPEC §8.2 #7 + CR r3 SA #1 & SA #2 strict validator for the 6 external gate receipts.

    Enforces:
      - exact `schema_version`
      - `git_sha` matches HEAD OR git diff `receipt_sha..HEAD` touches zero sensitive PG/adapter/
        inventory/sv_compat/writer paths (fail-closed if diff unavailable; SA #2)
      - `started_at` and `finished_at` valid UTC ISO-8601, `started_at <= finished_at`,
        and `finished_at` is neither stale (> max_age_hours) nor in the future
      - `target` allowed per `p5_receipt_schemas.json` (`allowed_targets` for this receipt_name;
        SA #1: `w5_parity_receipt` & `premarket_latency_receipt` allow `trial` WITH `database_name`,
        the other 4 require `formal`)
      - `raw_output_sha256` valid 64-hex SHA-256 digest matching `<name>_raw.json`
    Returns a list of machine-readable problem codes (empty list == valid).
    """
    problems: list[str] = []
    if receipt.get("schema_version") != expected_schema_version:
        problems.append("schema_version")

    git_sha = str(receipt.get("git_sha") or "").strip()
    head_sha = common.git_head_sha()
    sha_ok, rel_changed, sha_err = check_receipt_git_sha_freshness(
        git_sha, head_sha, diff_files_fn=diff_files_fn
    )
    if not sha_ok:
        problems.append(sha_err or "git_sha")
        if changed_files_out is not None and rel_changed:
            changed_files_out.extend(rel_changed)

    started_raw = receipt.get("started_at")
    finished_raw = receipt.get("finished_at")
    started_dt: dt.datetime | None = None
    finished_dt: dt.datetime | None = None
    if not started_raw:
        problems.append("missing_started_at")
    else:
        try:
            started_dt = common.parse_utc_iso(str(started_raw))
        except ValueError:
            problems.append("invalid_started_at")
    if not finished_raw:
        problems.append("missing_finished_at")
    else:
        try:
            finished_dt = common.parse_utc_iso(str(finished_raw))
        except ValueError:
            problems.append("invalid_finished_at")

    if started_dt is not None and finished_dt is not None:
        if started_dt > finished_dt:
            problems.append("started_after_finished")
        ref_now = now_utc or common.parse_utc_iso(common.utc_now_iso())
        age_sec = (ref_now - finished_dt).total_seconds()
        limit_hours = (
            max_age_hours
            if max_age_hours is not None
            else EXTERNAL_RECEIPT_MAX_AGE_HOURS.get(receipt_name, 48)
        )
        if age_sec < -60.0 or age_sec > limit_hours * 3600:
            problems.append("stale")

    # SA #1: Enforce per-receipt `allowed_targets` and `require_database_name_when_trial` from p5_receipt_schemas.json.
    schemas = load_external_receipt_schemas()
    rec_schema = (schemas.get("receipts") or {}).get(receipt_name) or {}
    if require_formal_target is True:
        allowed_targets = ("formal",)
        require_db_when_trial = False
    elif require_formal_target is False:
        allowed_targets = ("formal", "trial")
        require_db_when_trial = bool(rec_schema.get("require_database_name_when_trial", False))
    else:
        allowed_targets = tuple(str(t).strip().lower() for t in (rec_schema.get("allowed_targets") or ("formal",)))
        require_db_when_trial = bool(rec_schema.get("require_database_name_when_trial", False))

    target_val = str(receipt.get("target") or "").strip().lower()
    if target_val not in ("formal", "trial", "local_replay"):
        problems.append("missing_or_invalid_target")
    elif target_val not in allowed_targets:
        problems.append("non_formal_target")
    elif target_val == "trial" and require_db_when_trial:
        db_name = str(receipt.get("database_name") or "").strip()
        if not db_name:
            problems.append("missing_database_name")
        elif not _TRIAL_DB_RE.fullmatch(db_name):
            problems.append("database_name_not_trial")

    raw_sha = str(receipt.get("raw_output_sha256") or "").strip().lower()
    if not raw_sha or not _SHA256_RE.fullmatch(raw_sha):
        problems.append("raw_output_sha256")
    elif check_raw_file and raw_sha.removeprefix("sha256:") != raw_file_sha256:
        problems.append("raw_output_file_missing" if raw_file_sha256 is None else "raw_output_file_sha256")

    problems.extend(raw_conflict_problems(raw_payload, receipt, rec_schema.get("required_fields") or {}))
    return problems


def raw_conflict_problems(raw_payload: Any, receipt: Mapping[str, Any], fields: Iterable[str]) -> list[str]:
    """The receipt may add what the raw output does not state, never contradict what it does state."""
    if not isinstance(raw_payload, Mapping):
        return []
    return [
        f"raw_conflict:{k}"
        for k in ("git_sha", *fields)
        if k in raw_payload and json.dumps(raw_payload[k], sort_keys=True) != json.dumps(receipt.get(k), sort_keys=True)
    ]


def _parse_hhmm_minutes(hhmm: str) -> int:
    parts = str(hhmm or "").strip().split(":")
    if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
        raise ValueError(f"Invalid HH:MM time: {hhmm!r}")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"Out-of-range HH:MM time: {hhmm!r}")
    return h * 60 + m


def _is_int_zero(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value == 0


def _today_tw() -> dt.date:
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()


def _past_weekday(raw: Any, max_age_days: int) -> dt.date | None:
    """Parse YYYY-MM-DD; None unless it is a recent past weekday (holidays are the operator's check)."""
    try:
        day = dt.date.fromisoformat(str(raw).strip())
    except ValueError:
        return None
    return day if day.weekday() < 5 and 0 <= (_today_tw() - day).days <= max_age_days else None


def _raw_provenance_problems(
    receipt: Mapping[str, Any],
    *,
    time_field: str,
    max_age_hours: int,
    diff_files_fn: Callable[[str, str], Sequence[str]] | None = None,
    changed_files_out: list[str] | None = None,
) -> list[str]:
    """A gate receipt must come from this checkout (or a version with no sensitive PG/writer diffs), recently."""
    problems: list[str] = []
    sha_ok, rel_changed, sha_err = check_receipt_git_sha_freshness(
        str(receipt.get("git_sha") or ""), common.git_head_sha(), diff_files_fn=diff_files_fn
    )
    if not sha_ok:
        problems.append(sha_err or "git_sha")
        if changed_files_out is not None and rel_changed:
            changed_files_out.extend(rel_changed)
    try:
        ts = common.parse_utc_iso(str(receipt.get(time_field)))
        age = (common.parse_utc_iso(common.utc_now_iso()) - ts).total_seconds()
        if not 0 <= age <= max_age_hours * 3600:
            problems.append("stale")
    except ValueError:
        problems.append(time_field)
    return problems


def load_evidence_from_raw_receipts(
    *,
    export_import_receipt_path: Path | None = None,
    scope_audit_receipt_path: Path | None = None,
    registry_receipt_path: Path | None = None,
    w5_parity_receipt_path: Path | None = None,
    rollback_drill_receipt_path: Path | None = None,
    prior_day_receipt_path: Path | None = None,
    w5_prev_day_receipt_path: Path | None = None,
    premarket_latency_receipt_path: Path | None = None,
    strict_precheck_receipt_path: Path | None = None,
    infra_prereqs_receipt_path: Path | None = None,
) -> dict[str, Any]:
    """SA #12: Assemble gate evidence by reading each raw tool receipt directly from disk (never hand-filled)."""

    def _read_json(path: Path | None) -> Any:
        if path is None or not path.is_file():
            return None
        return json.loads(path.read_text(encoding="utf-8"))

    # SPEC §8.2 #7: `<x>_receipt.json` ships with the tool output it was made from, `<x>_raw.json`.
    raw_shas: dict[str, str | None] = {}
    raw_payloads: dict[str, Any] = {}
    for name, path in (
        ("scope_audit_receipt", scope_audit_receipt_path),
        ("registry_receipt", registry_receipt_path),
        ("w5_parity_receipt", w5_parity_receipt_path),
        ("prior_day_receipt", prior_day_receipt_path),
        ("w5_prev_day_receipt", w5_prev_day_receipt_path),
        ("premarket_latency_receipt", premarket_latency_receipt_path),
        ("infra_prereqs_receipt", infra_prereqs_receipt_path),
    ):
        raw = path.with_name(path.name.replace("_receipt.json", "_raw.json")) if path is not None else None
        usable = raw is not None and raw != path and raw.is_file()
        raw_bytes = raw.read_bytes() if usable else None
        raw_shas[name] = hashlib.sha256(raw_bytes).hexdigest() if raw_bytes is not None else None
        try:
            raw_payloads[name] = json.loads(raw_bytes) if raw_bytes is not None else None
        except ValueError:  # plain-text tool output
            raw_payloads[name] = None

    return {
        "raw_receipts_mode": True,
        "raw_file_sha256": raw_shas,
        "raw_payloads": raw_payloads,
        "export_import_receipt": _read_json(export_import_receipt_path),
        "scope_audit_receipt": _read_json(scope_audit_receipt_path),
        "registry_receipt": _read_json(registry_receipt_path),
        "w5_e2e_parity_3day": _read_json(w5_parity_receipt_path),
        "rollback_drill_receipt": _read_json(rollback_drill_receipt_path),
        "prior_trading_day": _read_json(prior_day_receipt_path),
        "w5_prev_day": _read_json(w5_prev_day_receipt_path),
        "premarket_latency": _read_json(premarket_latency_receipt_path),
        "strict_precheck_receipt": _read_json(strict_precheck_receipt_path),
        "infra_prereqs_receipt": _read_json(infra_prereqs_receipt_path),
    }


def check_live_table_parity(
    *,
    domains: Sequence[str],
    sqlite_dir: Path,
    pg_dsn: str,
    rev: str = "HEAD",
) -> dict[str, Any]:
    if psycopg is None:
        raise RuntimeError("psycopg is required for live table parity check")
    pg_loader.assert_safe_test_dsn(pg_dsn)
    exclusions = ddl_builder.load_exclusions()

    total_tables = 0
    total_rows = 0
    diffs: list[dict[str, Any]] = []
    per_domain: dict[str, dict[str, int]] = {}

    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as cur:
            for domain in domains:
                logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                sqlite_path = sqlite_dir / f"{domain}.sqlite"
                if not sqlite_path.exists():
                    diffs.append({"domain": domain, "table": "*", "reason": "sqlite_db_missing"})
                    continue
                s_conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
                dom_tables = 0
                dom_rows = 0
                try:
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        s_cnt, s_sha = common.compute_sqlite_table_checksum(s_conn, tname, cols)
                        p_cnt, p_sha = common.compute_pg_table_checksum(cur, domain, tname, cols)
                        dom_tables += 1
                        dom_rows += s_cnt
                        total_tables += 1
                        total_rows += s_cnt
                        if s_cnt != p_cnt or s_sha != p_sha:
                            diffs.append(
                                {
                                    "domain": domain,
                                    "table": tname,
                                    "sqlite_rows": s_cnt,
                                    "pg_rows": p_cnt,
                                    "checksum_match": s_sha == p_sha,
                                    "financial_redacted": common.is_financial_table(tname),
                                }
                            )
                finally:
                    s_conn.close()
                per_domain[domain] = {"tables": dom_tables, "rows": dom_rows}

    return {
        "ok": len(diffs) == 0 and total_tables > 0,
        "total_tables": total_tables,
        "total_rows": total_rows,
        "diff_count": len(diffs),
        "diffs": diffs,
        "per_domain": per_domain,
    }


def _extract_stmt_key_and_sha(rec: Mapping[str, Any]) -> tuple[str | None, str | None]:
    key = rec.get("statement_key") or rec.get("statement_id") or rec.get("id")
    sha = rec.get("sql_sha256") or rec.get("sql_sha") or rec.get("d1_sha256") or rec.get("sha256")
    clean_key = str(key).strip() if key is not None and str(key).strip() else None
    clean_sha = str(sha).strip().lower().removeprefix("sha256:") if sha is not None and str(sha).strip() else None
    if clean_sha and not re.fullmatch(r"[0-9a-f]{64}", clean_sha):
        clean_sha = None
    return clean_key, clean_sha


def _index_unreachable_proof(proof: Mapping[str, Any] | None) -> dict[tuple[str, str], Mapping[str, Any]]:
    """Index Card #1060 unreachable-statement proofs by exact `(statement_key, 64-hex sql_sha256)`."""
    if not isinstance(proof, Mapping):
        return {}
    items = proof.get("statements") if isinstance(proof.get("statements"), list) else proof.get("proofs")
    if not isinstance(items, list):
        return {}
    out: dict[tuple[str, str], Mapping[str, Any]] = {}
    for item in items:
        if not isinstance(item, Mapping):
            continue
        k, s = _extract_stmt_key_and_sha(item)
        if k and s:
            out[(k, s)] = item
    return out


def evaluate_registry_check_raw(
    raw_check: Mapping[str, Any] | None,
    target_domains: Sequence[str],
    *,
    unreachable_proof: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """CR r7 A3: Evaluate raw `build_pg_sql_registry.py --check` JSON directly (NO hand-filled overrides).

    Requires:
      - `ok is True` and `errors == []`
      - `inventory.by_domain.<domain>` present for every target domain with integer `effective_missing` & `locked_writes`
      - Optional Card #1060 proof file may deduct ONLY statements whose BOTH `statement_key`/`id` AND 64-hex `sql_sha` match
      - Every target domain has `effective_missing_after_proof == 0` and `locked_writes == 0`.
    """
    if not isinstance(raw_check, Mapping):
        return {
            "ok": False,
            "reason": "missing_raw_registry_check_json",
            "failing_domains": {"*": "missing_raw_registry_check_json"},
            "per_domain": {},
        }
    top_ok = raw_check.get("ok") is True
    errors_val = raw_check.get("errors")
    errors_empty = isinstance(errors_val, list) and len(errors_val) == 0
    inv = raw_check.get("inventory")
    by_dom = inv.get("by_domain") if isinstance(inv, Mapping) else None
    if not isinstance(by_dom, Mapping):
        return {
            "ok": False,
            "reason": "missing_inventory_by_domain",
            "top_ok": top_ok,
            "errors_count": len(errors_val) if isinstance(errors_val, list) else None,
            "failing_domains": {"*": "missing_inventory_by_domain"},
            "per_domain": {},
        }

    proof_index = _index_unreachable_proof(unreachable_proof)
    failing: dict[str, Any] = {}
    per_domain: dict[str, Any] = {}
    for d in target_domains:
        bucket = by_dom.get(d)
        if not isinstance(bucket, Mapping):
            failing[d] = "domain_bucket_missing"
            continue
        eff_missing = bucket.get("effective_missing")
        locked_writes = bucket.get("locked_writes")
        if type(eff_missing) is not int or eff_missing < 0:
            failing[d] = {"effective_missing": eff_missing, "reason": "missing_or_invalid_effective_missing"}
            continue
        if type(locked_writes) is not int or locked_writes < 0:
            failing[d] = {"locked_writes": locked_writes, "reason": "missing_or_invalid_locked_writes"}
            continue

        deducted = 0
        if eff_missing > 0 and proof_index:
            seen_deducted: set[tuple[str, str]] = set()
            stmts = [
                *(bucket.get("missing_statements") or ()),
                *(bucket.get("shared_missing_statements") or ()),
            ]
            for st in stmts:
                if not isinstance(st, Mapping):
                    continue
                k, s = _extract_stmt_key_and_sha(st)
                if k and s and (k, s) in proof_index and (k, s) not in seen_deducted:
                    proof_entry = proof_index[(k, s)]
                    p_dom = proof_entry.get("domain")
                    if p_dom is None or str(p_dom).strip().lower() == d:
                        seen_deducted.add((k, s))
            deducted = min(eff_missing, len(seen_deducted))

        net_missing = eff_missing - deducted
        per_domain[d] = {
            "effective_missing": eff_missing,
            "proof_deducted": deducted,
            "effective_missing_after_proof": net_missing,
            "locked_writes": locked_writes,
        }
        if net_missing != 0 or locked_writes != 0:
            failing[d] = per_domain[d]

    ok = top_ok and errors_empty and len(failing) == 0
    reason = "ok"
    if not top_ok:
        reason = "registry_check_ok_not_true"
    elif not errors_empty:
        reason = f"registry_check_errors_nonempty:{len(errors_val) if isinstance(errors_val, list) else 'invalid'}"
    elif failing:
        reason = "domain_effective_missing_or_locked_writes_nonzero"
    return {
        "ok": ok,
        "reason": reason,
        "top_ok": top_ok,
        "errors_count": len(errors_val) if isinstance(errors_val, list) else None,
        "failing_domains": failing,
        "per_domain": per_domain,
    }


def evaluate_paper_cutover_readiness(
    *,
    registry_raw: Mapping[str, Any] | None = None,
    w5_receipt: Mapping[str, Any],
    unreachable_proof: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """SA supplement (12/29) + CR r7 A3 (12/31): Shared paper cutover gate (single standard shared with PR #919 / Card #965).

    Consumes the EXACT raw `build_pg_sql_registry.py --check` JSON (NEVER hand-filled `registry_missing_by_domain`):
      1. `ok is True`, `errors == []`, `inventory.by_domain.paper.effective_missing == 0` (after optional verified
         `(id, sql_sha)` proof deduction) AND `inventory.by_domain.paper.locked_writes == 0`, AND
      2. `w5_receipt` `cutover_verdict == "GO"`, `domain_verdicts["paper"] == "GO"`, and
         `unexplained_diffs_by_domain["paper"] == 0`.
    """
    reg_eval = evaluate_registry_check_raw(
        registry_raw,
        ["paper"],
        unreachable_proof=unreachable_proof,
    )
    paper_reg = reg_eval.get("per_domain", {}).get("paper") or {}
    w5_verdict = w5_receipt.get("cutover_verdict")
    dom_verdicts = w5_receipt.get("domain_verdicts") if isinstance(w5_receipt.get("domain_verdicts"), Mapping) else {}
    paper_dom_verdict = dom_verdicts.get("paper")
    dom_diffs = (
        w5_receipt.get("unexplained_diffs_by_domain")
        if isinstance(w5_receipt.get("unexplained_diffs_by_domain"), Mapping)
        else {}
    )
    paper_diffs = dom_diffs.get("paper")
    w5_ok = w5_verdict == "GO" and paper_dom_verdict == "GO" and _is_int_zero(paper_diffs)
    reasons: list[str] = []
    if not reg_eval["ok"]:
        reasons.append(f"paper_registry_not_ready:{reg_eval.get('reason')}:{reg_eval.get('failing_domains')}")
    if not w5_ok:
        reasons.append(
            f"paper_w5_not_go:verdict={w5_verdict!r}:paper_verdict={paper_dom_verdict!r}:paper_diffs={paper_diffs!r}"
        )
    return {
        "domain": "paper",
        "ready": not reasons,
        "verdict": "GO" if not reasons else "NO_GO",
        "effective_missing": paper_reg.get("effective_missing_after_proof"),
        "locked_writes": paper_reg.get("locked_writes"),
        "registry_ok": reg_eval["ok"],
        "w5_paper_go": w5_ok,
        "reasons": reasons,
    }


def validate_jan09_cutover_prereqs(prereqs: Mapping[str, Any] | None) -> dict[str, Any]:
    """SPEC §8.6 v3 #6: Validate the 3 mandatory 1/8 20:00 pre-1/9 cutover prerequisites."""
    if not isinstance(prereqs, Mapping):
        return {
            "ok": False,
            "missing": ["monthly_training_archived", "release_0108_readback", "mid_cutover_abort_drill"],
        }
    missing: list[str] = []
    mt = prereqs.get("monthly_training_archived")
    mt_ok = (mt is True) or (isinstance(mt, Mapping) and mt.get("ok") is True and mt.get("bundle_readback_ok", True) is True)
    if not mt_ok:
        missing.append("monthly_training_archived")

    rel = prereqs.get("release_0108_readback")
    rel_ok = (rel is True) or (isinstance(rel, Mapping) and rel.get("ok") is True)
    if not rel_ok:
        missing.append("release_0108_readback")

    drill = prereqs.get("mid_cutover_abort_drill")
    drill_ok = (drill is True) or (
        isinstance(drill, Mapping)
        and drill.get("ok") is True
        and bool(drill.get("receipt_sha256") or drill.get("receipt_path") or drill.get("recorded"))
    )
    if not drill_ok:
        missing.append("mid_cutover_abort_drill")

    return {"ok": len(missing) == 0, "missing": missing}


def evaluate_cutover_gates(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    evidence: Mapping[str, Any],
    sqlite_dir: Path | None = None,
    pg_dsn: str | None = None,
    rev: str = "HEAD",
    require_raw_receipts: bool = False,
    diff_files_fn: Callable[[str, str], Sequence[str]] | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Evaluate all 8 mandatory cutover gates fail-closed and return GO or NO_GO report."""
    t0 = time.monotonic()
    target_domains = [d.strip().lower() for d in domains]
    gates: dict[str, dict[str, Any]] = {}
    failing_gates: list[str] = []
    raw_mode = bool(require_raw_receipts or evidence.get("raw_receipts_mode") is True)
    raw_shas: Mapping[str, Any] = evidence.get("raw_file_sha256") or {}
    raw_payloads: Mapping[str, Any] = evidence.get("raw_payloads") or {}

    def _record(gate_id: str, ok: bool, detail: dict[str, Any]) -> None:
        gates[gate_id] = {"ok": bool(ok), **detail}
        if not ok:
            failing_gates.append(gate_id)

    # Gate 1: Table parity — live SQLite vs PG16 OR raw p5_export_import receipt (SA #12)
    if sqlite_dir is not None and pg_dsn:
        tp = check_live_table_parity(
            domains=target_domains, sqlite_dir=sqlite_dir, pg_dsn=pg_dsn, rev=rev
        )
        _record(
            "table_parity",
            tp["ok"],
            {
                "source": "live_sqlite_vs_pg16",
                "total_tables": tp["total_tables"],
                "total_rows": tp["total_rows"],
                "diff_count": tp["diff_count"],
                "diffs": tp["diffs"],
            },
        )
    elif isinstance(evidence.get("export_import_receipt"), Mapping):
        ei = evidence["export_import_receipt"]
        timings = ei.get("domain_timings") if isinstance(ei.get("domain_timings"), list) else []
        by_dom = {str(t.get("domain")): t for t in timings if isinstance(t, Mapping)}
        missing_doms = [d for d in target_domains if d not in by_dom]
        bad_doms = [
            d
            for d in target_domains
            if d in by_dom
            and not (
                by_dom[d].get("verify_ok") is True
                and _is_int_zero(by_dom[d].get("catalog_diff_count"))
                and _is_int_zero(by_dom[d].get("data_mismatch_count"))
                and not (by_dom[d].get("sequences_behind") or [])
            )
        ]
        provenance: list[str] = []
        ei_changed_files: list[str] = []
        if raw_mode:
            provenance = _raw_provenance_problems(
                ei,
                time_field="completed_at_utc",
                max_age_hours=24,
                diff_files_fn=diff_files_fn,
                changed_files_out=ei_changed_files,
            )
            if ei.get("mode") != "prod" or ei.get("formal_db") != "stockvision":
                provenance.append("not_formal_import")
            if (ei.get("changelog_triggers") or {}).get("ok") is not True:
                provenance.append("changelog_triggers")
        ok = (
            not provenance
            and ei.get("schema_version") == EXPORT_IMPORT_SCHEMA_VERSION
            and ei.get("action") == "apply"
            and ei.get("status") == "EXPORT_IMPORT_OK"
            and ei.get("is_trial") is not True
            and not missing_doms
            and not bad_doms
            and isinstance(ei.get("working_set"), Mapping)
            and int(ei["working_set"].get("total_bytes") or 0) > 0
        )
        _record(
            "table_parity",
            ok,
            {
                "source": "raw_export_import_receipt",
                "status": ei.get("status"),
                "provenance_problems": provenance,
                "changed_relevant_files": ei_changed_files,
                "missing_domains": missing_doms,
                "failing_domains": bad_doms,
            },
        )
    else:
        tp_ev = evidence.get("table_parity")
        if raw_mode or not isinstance(tp_ev, Mapping):
            _record("table_parity", False, {"reason": "missing_raw_export_import_receipt"})
        else:
            diff_cnt = tp_ev.get("diff_count")
            checked_domains = set(tp_ev.get("domains") or ())
            missing_doms = [d for d in target_domains if d not in checked_domains]
            ok = (
                _is_int_zero(diff_cnt)
                and tp_ev.get("checksum_verified") is True
                and len(missing_doms) == 0
            )
            _record(
                "table_parity",
                ok,
                {
                    "source": "evidence_json",
                    "diff_count": diff_cnt,
                    "checksum_verified": bool(tp_ev.get("checksum_verified", False)),
                    "missing_domains": missing_doms,
                },
            )

    # Gate 2: db_routing_scope_missing == 0 (raw receipt or scalar; SPEC §8.2 #7)
    scope_rec = evidence.get("scope_audit_receipt")
    if isinstance(scope_rec, Mapping):
        scope_missing = scope_rec.get("db_routing_scope_missing")
        scope_changed_files: list[str] = []
        scope_problems = (
            validate_external_receipt_envelope(
                scope_rec,
                receipt_name="scope_audit_receipt",
                raw_file_sha256=raw_shas.get("scope_audit_receipt"),
                raw_payload=raw_payloads.get("scope_audit_receipt"),
                check_raw_file=True,
                expected_schema_version=SCOPE_AUDIT_SCHEMA_VERSION,
                diff_files_fn=diff_files_fn,
                changed_files_out=scope_changed_files,
            )
            if raw_mode
            else ([] if scope_rec.get("schema_version") == SCOPE_AUDIT_SCHEMA_VERSION else ["schema_version"])
        )
        scope_ok = not scope_problems and _is_int_zero(scope_missing)
        _record(
            "db_routing_scope_missing",
            scope_ok,
            {
                "source": "raw_scope_audit_receipt",
                "value": scope_missing,
                "required": 0,
                "provenance_problems": scope_problems,
                "changed_relevant_files": scope_changed_files,
            },
        )
    elif raw_mode:
        _record("db_routing_scope_missing", False, {"reason": "missing_raw_scope_audit_receipt"})
    else:
        scope_missing = evidence.get("db_routing_scope_missing")
        scope_ok = _is_int_zero(scope_missing)
        _record(
            "db_routing_scope_missing",
            scope_ok,
            {
                "source": "evidence_json",
                "value": scope_missing,
                "required": 0,
                "reason": "ok" if scope_ok else "missing_or_nonzero_db_routing_scope_missing",
            },
        )

    # Gate 3 (SPEC §8.2 #7 + CR r7 A3): Raw `build_pg_sql_registry.py --check` JSON gate!
    # NEVER accepts hand-filled `registry_missing_by_domain`. Requires `ok is True`, `errors == []`,
    # and per-domain `effective_missing == 0` (after optional verified `(id, sql_sha)` proof deduction)
    # AND `locked_writes == 0`. Calls `evaluate_paper_cutover_readiness` directly for paper.
    reg_rec = evidence.get("registry_receipt")
    unreachable_proof = evidence.get("registry_unreachable_proof")
    if isinstance(reg_rec, Mapping):
        raw_reg_payload = raw_payloads.get("registry_receipt") if raw_mode else (raw_payloads.get("registry_receipt") or reg_rec)
        reg_eval = evaluate_registry_check_raw(
            raw_reg_payload if isinstance(raw_reg_payload, Mapping) else None,
            target_domains,
            unreachable_proof=unreachable_proof if isinstance(unreachable_proof, Mapping) else None,
        )
        reg_changed_files: list[str] = []
        reg_problems = (
            validate_external_receipt_envelope(
                reg_rec,
                receipt_name="registry_receipt",
                raw_file_sha256=raw_shas.get("registry_receipt"),
                raw_payload=raw_payloads.get("registry_receipt"),
                check_raw_file=True,
                expected_schema_version=REGISTRY_AUDIT_SCHEMA_VERSION,
                diff_files_fn=diff_files_fn,
                changed_files_out=reg_changed_files,
            )
            if raw_mode
            else ([] if reg_rec.get("schema_version") == REGISTRY_AUDIT_SCHEMA_VERSION else ["schema_version"])
        )
        paper_readiness: dict[str, Any] | None = None
        if "paper" in target_domains and isinstance(evidence.get("w5_e2e_parity_3day"), Mapping):
            paper_readiness = evaluate_paper_cutover_readiness(
                registry_raw=raw_reg_payload if isinstance(raw_reg_payload, Mapping) else None,
                w5_receipt=evidence["w5_e2e_parity_3day"],
                unreachable_proof=unreachable_proof if isinstance(unreachable_proof, Mapping) else None,
            )
        ok = not reg_problems and reg_eval["ok"] and (paper_readiness is None or paper_readiness["registry_ok"] is True)
        _record(
            "registry_missing",
            ok,
            {
                "source": "raw_registry_receipt",
                "reason": reg_eval.get("reason"),
                "per_domain": reg_eval.get("per_domain"),
                "failing_domains": reg_eval.get("failing_domains"),
                "checked_domains": target_domains,
                "paper_cutover_readiness": paper_readiness,
                "provenance_problems": reg_problems,
                "changed_relevant_files": reg_changed_files,
            },
        )
    elif raw_mode:
        _record("registry_missing", False, {"reason": "missing_raw_registry_receipt"})
    else:
        raw_reg = evidence.get("registry_check_raw")
        if not isinstance(raw_reg, Mapping):
            _record(
                "registry_missing",
                False,
                {"reason": "missing_raw_registry_check_json_hand_filled_refused"},
            )
        else:
            reg_eval = evaluate_registry_check_raw(
                raw_reg,
                target_domains,
                unreachable_proof=unreachable_proof if isinstance(unreachable_proof, Mapping) else None,
            )
            paper_readiness = None
            if "paper" in target_domains and isinstance(evidence.get("w5_e2e_parity_3day"), Mapping):
                paper_readiness = evaluate_paper_cutover_readiness(
                    registry_raw=raw_reg,
                    w5_receipt=evidence["w5_e2e_parity_3day"],
                    unreachable_proof=unreachable_proof if isinstance(unreachable_proof, Mapping) else None,
                )
            ok = reg_eval["ok"] and (paper_readiness is None or paper_readiness["registry_ok"] is True)
            _record(
                "registry_missing",
                ok,
                {
                    "source": "registry_check_raw",
                    "reason": reg_eval.get("reason"),
                    "per_domain": reg_eval.get("per_domain"),
                    "failing_domains": reg_eval.get("failing_domains"),
                    "checked_domains": target_domains,
                    "paper_cutover_readiness": paper_readiness,
                },
            )

    # Gate 4: 3-day W5 E2E parity receipt clean (unexplained_diffs == 0, >= 3 recent trading days; SPEC §8.2 #7)
    w5 = evidence.get("w5_e2e_parity_3day")
    if not isinstance(w5, Mapping):
        _record("w5_e2e_parity_3day", False, {"reason": "missing_w5_3day_parity_receipt"})
    else:
        w5_changed_files: list[str] = []
        w5_problems = (
            validate_external_receipt_envelope(
                w5,
                receipt_name="w5_parity_receipt",
                raw_file_sha256=raw_shas.get("w5_parity_receipt"),
                raw_payload=raw_payloads.get("w5_parity_receipt"),
                check_raw_file=True,
                expected_schema_version=W5_PARITY_SCHEMA_VERSION,
                diff_files_fn=diff_files_fn,
                changed_files_out=w5_changed_files,
            )
            if raw_mode
            else []
        )
        days = list(w5.get("trading_days") or ())
        distinct_days = sorted({d.isoformat() for d in (_past_weekday(x, 21) for x in days) if d})
        unexplained = w5.get("unexplained_diffs")
        dom_diffs = w5.get("unexplained_diffs_by_domain")
        if not isinstance(dom_diffs, Mapping):
            dom_diffs = {}
        bad_w5_doms = {
            d: dom_diffs.get(d)
            for d in target_domains
            if not _is_int_zero(dom_diffs.get(d))
        }
        # Zero diffs is also what "nothing was compared" looks like, so the tool's own verdict must be GO as well.
        dom_verdicts = w5.get("domain_verdicts")
        if not isinstance(dom_verdicts, Mapping):
            dom_verdicts = {}
        not_go = {d: dom_verdicts.get(d) for d in target_domains if dom_verdicts.get(d) != "GO"}
        w5_ok = (
            not w5_problems
            and w5.get("cutover_verdict") == "GO"
            and not not_go
            and len(distinct_days) >= 3
            and _is_int_zero(unexplained)
            and len(bad_w5_doms) == 0
        )
        _record(
            "w5_e2e_parity_3day",
            w5_ok,
            {
                "distinct_trading_day_count": len(distinct_days),
                "trading_days": distinct_days,
                "unexplained_diffs": unexplained,
                "failing_domains": bad_w5_doms,
                "cutover_verdict": w5.get("cutover_verdict"),
                "domains_without_go_verdict": not_go,
                "provenance_problems": w5_problems,
                "changed_relevant_files": w5_changed_files,
                "target": w5.get("target"),
                "database_name": w5.get("database_name"),
            },
        )

    # Gate 5: Rollback drill receipt present, PASS, reconciliation diff == 0, and < 30 min (1800s)
    rb = evidence.get("rollback_drill_receipt")
    if not isinstance(rb, Mapping):
        _record("rollback_drill_receipt", False, {"reason": "missing_rollback_drill_receipt"})
    else:
        rb_status = str(rb.get("status") or "").upper()
        rb_elapsed = rb.get("rollback_wall_clock_sec")
        rb_missing_domains = [d for d in target_domains if d not in set(rb.get("domains") or ())]
        rb_reconcile_diff = rb.get("reconciliation_diff_count")
        # SA #4: If drill reports extrapolated_full_day_sec, that must ALSO be < 1800s!
        extrapolated = rb.get("extrapolated_full_day_sec")
        # A drill of a few rows proves nothing about a trading day, so raw mode requires the full-day number.
        drill_changed_files: list[str] = []
        drill_problems = (
            _raw_provenance_problems(
                rb,
                time_field="completed_at_utc",
                max_age_hours=14 * 24,
                diff_files_fn=diff_files_fn,
                changed_files_out=drill_changed_files,
            )
            if raw_mode
            else []
        )
        if raw_mode:
            if rb.get("d1_batch_latency_source") != "measured":
                drill_problems.append("d1_batch_latency_not_measured")
            day_rows = rb.get("extrapolated_from_rows")
            drill_rows = rb.get("mutated_rows")
            if not (type(day_rows) is int and type(drill_rows) is int and day_rows >= max(drill_rows, 1)):
                drill_problems.append("extrapolated_from_rows")
            # execution and paper are read in full before the flip; a drill on a small copy sends far fewer requests.
            loaded = {
                str(t.get("domain")): t.get("rows_loaded")
                for t in ((evidence.get("export_import_receipt") or {}).get("domain_timings") or ())
                if isinstance(t, Mapping)
            }
            formal_rows = sum(int(loaded.get(d) or 0) for d in ("execution", "paper"))
            need = -(-formal_rows // D1_COMPARE_PAGE_ROWS)
            sent = rb.get("pre_flip_compare_requests")
            if not (type(sent) is int and sent >= max(need, 1)):
                drill_problems.append("pre_flip_compare_requests_below_formal_size")
        extrap_ok = not raw_mode
        if extrapolated is not None:
            extrap_ok = (
                isinstance(extrapolated, (int, float))
                and not isinstance(extrapolated, bool)
                and 0.0 < float(extrapolated) < common.ROLLBACK_SLA_MAX_SECONDS
            )
        rb_ok = (
            rb.get("schema_version") == ROLLBACK_SCHEMA_VERSION
            and rb.get("action") == "apply"
            and not rb_missing_domains
            and rb_status == "PASS"
            and isinstance(rb_elapsed, (int, float))
            and not isinstance(rb_elapsed, bool)
            and 0.0 < float(rb_elapsed) < common.ROLLBACK_SLA_MAX_SECONDS
            and extrap_ok
            and not drill_problems
            and _is_int_zero(rb_reconcile_diff)
        )
        _record(
            "rollback_drill_receipt",
            rb_ok,
            {
                "status": rb_status,
                "missing_domains": rb_missing_domains,
                "rollback_wall_clock_sec": rb_elapsed,
                "extrapolated_full_day_sec": extrapolated,
                "provenance_problems": drill_problems,
                "changed_relevant_files": drill_changed_files,
                "sla_max_sec": common.ROLLBACK_SLA_MAX_SECONDS,
                "reconciliation_diff_count": rb_reconcile_diff,
            },
        )

    # Gate 6: Prior trading day clean (0 failures; SPEC §8.2 #7)
    prior = evidence.get("prior_trading_day")
    if not isinstance(prior, Mapping):
        _record("prior_trading_day_clean", False, {"reason": "missing_prior_trading_day_receipt"})
    else:
        prior_changed_files: list[str] = []
        prior_problems = (
            validate_external_receipt_envelope(
                prior,
                receipt_name="prior_day_receipt",
                raw_file_sha256=raw_shas.get("prior_day_receipt"),
                raw_payload=raw_payloads.get("prior_day_receipt"),
                check_raw_file=True,
                expected_schema_version=PRIOR_DAY_SCHEMA_VERSION,
                diff_files_fn=diff_files_fn,
                changed_files_out=prior_changed_files,
            )
            if raw_mode
            else []
        )
        failures = prior.get("failures")
        trading_date = str(prior.get("trading_date") or "").strip()
        if raw_mode:
            from p5_prior_day_health_check import REQUIRED_HEALTH_CHECKS

            if prior.get("verdict") != "GO":
                prior_problems.append("prior_day_verdict_not_go")
            if set(prior.get("domains") or ()) != set(common.CUTOVER_DOMAIN_ORDER):
                prior_problems.append("prior_day_domains_incomplete")
            checks_map = prior.get("checks")
            if not isinstance(checks_map, Mapping):
                prior_problems.append("prior_day_checks_missing")
            else:
                for chk in REQUIRED_HEALTH_CHECKS:
                    entry = checks_map.get(chk)
                    if not isinstance(entry, Mapping) or entry.get("ok") is not True:
                        prior_problems.append(f"prior_day_check_failed:{chk}")
        # SPEC 6.3 #2: the formal health check and the W5 replay of the same day are both needed.
        w5_prev_problems: list[str] = []
        if raw_mode:
            prev = evidence.get("w5_prev_day")
            if not isinstance(prev, Mapping):
                w5_prev_problems = ["missing_w5_prev_day_receipt"]
            else:
                w5_prev_problems = validate_external_receipt_envelope(
                    prev,
                    receipt_name="w5_prev_day_receipt",
                    raw_file_sha256=raw_shas.get("w5_prev_day_receipt"),
                    raw_payload=raw_payloads.get("w5_prev_day_receipt"),
                    check_raw_file=True,
                    expected_schema_version=W5_PREV_DAY_SCHEMA_VERSION,
                    diff_files_fn=diff_files_fn,
                    changed_files_out=prior_changed_files,
                )
                verdicts, by_dom = prev.get("domain_verdicts") or {}, prev.get("unexplained_diffs_by_domain") or {}
                if prev.get("trading_days") != [trading_date]:
                    w5_prev_problems.append("trading_days")
                if prev.get("cutover_verdict") != "GO" or not _is_int_zero(prev.get("unexplained_diffs")):
                    w5_prev_problems.append("cutover_verdict")
                w5_prev_problems += [
                    f"domain:{d}" for d in target_domains if verdicts.get(d) != "GO" or not _is_int_zero(by_dom.get(d))
                ]
        prior_ok = (
            not prior_problems
            and not w5_prev_problems
            and _past_weekday(trading_date, 14) is not None
            and _is_int_zero(failures)
        )
        _record(
            "prior_trading_day_clean",
            prior_ok,
            {
                "trading_date": trading_date,
                "failures": failures,
                "provenance_problems": prior_problems,
                "w5_prev_day_problems": w5_prev_problems,
                "changed_relevant_files": prior_changed_files,
            },
        )

    # Gate 7: Pre-market PG latency within 08:45 TW deadline budget (SPEC §8.2 #7)
    pm = evidence.get("premarket_latency")
    if not isinstance(pm, Mapping):
        _record("premarket_latency_budget", False, {"reason": "missing_premarket_latency_evidence"})
    else:
        pm_changed_files: list[str] = []
        pm_problems = (
            validate_external_receipt_envelope(
                pm,
                receipt_name="premarket_latency_receipt",
                raw_file_sha256=raw_shas.get("premarket_latency_receipt"),
                raw_payload=raw_payloads.get("premarket_latency_receipt"),
                check_raw_file=True,
                expected_schema_version=PREMARKET_LATENCY_SCHEMA_VERSION,
                diff_files_fn=diff_files_fn,
                changed_files_out=pm_changed_files,
            )
            if raw_mode
            else []
        )
        proj_tw = str(pm.get("projected_finish_tw") or "").strip()
        deadline_tw = str(pm.get("deadline_tw") or PREMARKET_DEADLINE_HHMM).strip()
        deadline_met_flag = pm.get("deadline_met") is True
        try:
            proj_min = _parse_hhmm_minutes(proj_tw)
            limit_min = _parse_hhmm_minutes(PREMARKET_DEADLINE_HHMM)
            time_ok = proj_min <= limit_min
        except Exception:
            time_ok = False
        pm_ok = not pm_problems and deadline_met_flag and time_ok and deadline_tw == PREMARKET_DEADLINE_HHMM
        _record(
            "premarket_latency_budget",
            pm_ok,
            {
                "projected_finish_tw": proj_tw,
                "deadline_tw": PREMARKET_DEADLINE_HHMM,
                "deadline_met": deadline_met_flag,
                "provenance_problems": pm_problems,
                "changed_relevant_files": pm_changed_files,
                "target": pm.get("target"),
                "database_name": pm.get("database_name"),
            },
        )

    # Gate 8 (SA #11 + CR §3 + SPEC §8.2 #7): `db:routing:strict` ENABLEABLE pre-check + infra prereqs
    # (role grants, Controller DB_ROUTING_STRICT=true, both Workers Hyperdrive bindings, PG migrations, runtime KV registry)
    strict_pre = evidence.get("strict_precheck_receipt") or evidence.get("db_routing_strict_precheck")
    infra_pre = evidence.get("infra_prereqs_receipt") or evidence.get("infra_prereqs")
    registry_valid = False
    try:
        common.load_kv_routing_runtime_registry()
        registry_valid = True
    except Exception:
        registry_valid = False

    if isinstance(strict_pre, Mapping):
        pre_domains = set(strict_pre.get("domains") or ())
        missing_pre_doms = [d for d in target_domains if d not in pre_domains]
        pre_schema_ok = (not raw_mode) or (strict_pre.get("schema_version") == STRICT_PRECHECK_SCHEMA_VERSION)
        pre_problems: list[str] = []
        pre_changed_files: list[str] = []
        if raw_mode:
            pre_problems = _raw_provenance_problems(
                strict_pre,
                time_field="evaluated_at_utc",
                max_age_hours=24,
                diff_files_fn=diff_files_fn,
                changed_files_out=pre_changed_files,
            )
            if strict_pre.get("target") != "prod" or strict_pre.get("action") != "apply":
                pre_problems.append("not_prod_apply")
        pre_ok = (
            pre_schema_ok
            and not pre_problems
            and strict_pre.get("all_domain_keys_present") is True
            and strict_pre.get("strict_enableable") is True
            and not missing_pre_doms
        )
        infra_missing: list[str] = []
        infra_provenance: list[str] = []
        infra_changed_files: list[str] = []
        if isinstance(infra_pre, Mapping):
            if raw_mode:
                infra_provenance = validate_external_receipt_envelope(
                    infra_pre,
                    receipt_name="infra_prereqs_receipt",
                    raw_file_sha256=raw_shas.get("infra_prereqs_receipt"),
                    raw_payload=raw_payloads.get("infra_prereqs_receipt"),
                    check_raw_file=True,
                    expected_schema_version=PREREQ_CHECKS_SCHEMA_VERSION,
                    diff_files_fn=diff_files_fn,
                    changed_files_out=infra_changed_files,
                )
                for p_err in infra_provenance:
                    infra_missing.append(f"infra_provenance:{p_err}")
            required_infra_flags: tuple[str, ...] = (
                "role_grants_verified",
                "controller_strict_env_enabled",
                "main_worker_hyperdrive_bound",
                "monitoring_worker_hyperdrive_bound",
                "pg_migrations_clean",
            )
            if raw_mode:
                required_infra_flags = required_infra_flags + (
                    "cloudsql_instance_ready",
                    "cloudsql_deny_period_ok",
                )
            for req_flag in required_infra_flags:
                if infra_pre.get(req_flag) is not True:
                    infra_missing.append(req_flag)
        else:
            infra_missing.append("missing_infra_prereqs_receipt")
        # SPEC §8.6 v3 #6: When jan09_prereqs is supplied in evidence or infra_prereqs_receipt, validate all 3 items.
        jan09_prereqs_obj = evidence.get("jan09_prereqs") or (
            infra_pre.get("jan09_prereqs") if isinstance(infra_pre, Mapping) else None
        )
        jan09_check: dict[str, Any] | None = None
        if jan09_prereqs_obj is not None:
            jan09_check = validate_jan09_cutover_prereqs(jan09_prereqs_obj)
            if not jan09_check["ok"]:
                for m in jan09_check["missing"]:
                    infra_missing.append(f"jan09_prereq:{m}")
        gate8_ok = pre_ok and not infra_missing and registry_valid
        _record(
            "db_routing_strict_precheck",
            gate8_ok,
            {
                "source": "strict_precheck_and_infra_prereqs",
                "all_domain_keys_present": strict_pre.get("all_domain_keys_present") is True,
                "strict_enableable": strict_pre.get("strict_enableable") is True,
                "missing_domains": missing_pre_doms,
                "provenance_problems": pre_problems,
                "changed_relevant_files": sorted(set(pre_changed_files) | set(infra_changed_files)),
                "infra_provenance_problems": infra_provenance,
                "infra_prereq_failures": infra_missing,
                "jan09_prereqs_check": jan09_check,
                "kv_runtime_registry_valid": registry_valid,
            },
        )
    else:
        _record(
            "db_routing_strict_precheck",
            False,
            {
                "reason": "missing_strict_precheck_receipt",
                "kv_runtime_registry_valid": registry_valid,
            },
        )

    verdict = "GO" if len(failing_gates) == 0 else "NO_GO"
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "evaluated_at_utc": common.utc_now_iso(),
        "git_sha": common.git_head_sha(),
        "domains": target_domains,
        "raw_receipts_mode": raw_mode,
        "verdict": verdict,
        "failing_gate_count": len(failing_gates),
        "failing_gates": failing_gates,
        "gates": gates,
        "elapsed_sec": round(time.monotonic() - t0, 4),
    }
    common.assert_receipt_clean(report)
    if out_path is not None:
        common.atomic_write_json(out_path, report)
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 3: Raw-receipt-driven pre-cutover Go/No-Go verifier enforcing all 8 gates (SA #11 & #12)."
    )
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--receipts-dir", type=Path, default=None, help="Directory of raw receipts (SA #12)")
    p.add_argument("--export-import-receipt", type=Path, default=None)
    p.add_argument("--scope-audit-receipt", type=Path, default=None)
    p.add_argument("--registry-receipt", type=Path, default=None)
    p.add_argument("--w5-parity-receipt", type=Path, default=None)
    p.add_argument("--rollback-drill-receipt", type=Path, default=None)
    p.add_argument("--prior-day-receipt", type=Path, default=None)
    p.add_argument("--w5-prev-day-receipt", type=Path, default=None)
    p.add_argument("--premarket-latency-receipt", type=Path, default=None)
    p.add_argument("--strict-precheck-receipt", type=Path, default=None)
    p.add_argument("--infra-prereqs-receipt", type=Path, default=None)
    p.add_argument("--evidence-json", type=Path, default=None, help="Optional pre-assembled evidence JSON (testing only)")
    p.add_argument("--sqlite-dir", type=Path, default=None, help="Optional live local SQLite dir for Gate 1")
    p.add_argument("--pg-dsn", default=None, help="Optional local PG16 DSN for Gate 1 (or CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    pg_dsn = args.pg_dsn or (os.environ.get("CLOUDSQL_TEST_PG_DSN") if args.sqlite_dir else None)
    try:
        if args.receipts_dir is not None or any(
            x is not None
            for x in (
                args.export_import_receipt,
                args.scope_audit_receipt,
                args.registry_receipt,
                args.w5_parity_receipt,
                args.rollback_drill_receipt,
                args.prior_day_receipt,
                args.w5_prev_day_receipt,
                args.premarket_latency_receipt,
                args.strict_precheck_receipt,
                args.infra_prereqs_receipt,
            )
        ):
            rdir = args.receipts_dir
            evidence = load_evidence_from_raw_receipts(
                export_import_receipt_path=args.export_import_receipt or (rdir / "export_import_receipt.json" if rdir else None),
                scope_audit_receipt_path=args.scope_audit_receipt or (rdir / "scope_audit_receipt.json" if rdir else None),
                registry_receipt_path=args.registry_receipt or (rdir / "registry_receipt.json" if rdir else None),
                w5_parity_receipt_path=args.w5_parity_receipt or (rdir / "w5_parity_receipt.json" if rdir else None),
                rollback_drill_receipt_path=args.rollback_drill_receipt or (rdir / "rollback_drill_receipt.json" if rdir else None),
                prior_day_receipt_path=args.prior_day_receipt or (rdir / "prior_day_receipt.json" if rdir else None),
                w5_prev_day_receipt_path=args.w5_prev_day_receipt or (rdir / "w5_prev_day_receipt.json" if rdir else None),
                premarket_latency_receipt_path=args.premarket_latency_receipt or (rdir / "premarket_latency_receipt.json" if rdir else None),
                strict_precheck_receipt_path=args.strict_precheck_receipt or (rdir / "strict_precheck_receipt.json" if rdir else None),
                infra_prereqs_receipt_path=args.infra_prereqs_receipt or (rdir / "infra_prereqs_receipt.json" if rdir else None),
            )
            require_raw = True
        elif args.evidence_json is not None:
            evidence = json.loads(args.evidence_json.read_text(encoding="utf-8"))
            require_raw = False
        else:
            raise ValueError("Provide --receipts-dir (or individual --*-receipt paths) or --evidence-json")

        report = evaluate_cutover_gates(
            domains=domains,
            evidence=evidence,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            rev=args.rev,
            require_raw_receipts=require_raw,
            out_path=args.out,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["verdict"] == "GO" else 2
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
