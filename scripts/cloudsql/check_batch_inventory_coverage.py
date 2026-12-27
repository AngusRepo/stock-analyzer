#!/usr/bin/env python3
"""Card #955 Closure Item C: 6-Domain Batch vs SQL Inventory Auto-Coverage Ratchet.

Cross-checks EVERY statement in `scripts/cloudsql/all_sql_inventory.json` (or live repo scan
via `--live-scan`) across ALL Cloud SQL domains (`learning`, `market`, `core`, `ops`, `paper`,
`research`, `execution`, plus `multi_domain` and `system_meta`) against:
  1. `scripts/cloudsql/batches.json` — EVERY statement's file MUST belong to a named batch
     (zero orphan files, zero duplicate batch ownership).
  2. Verified PG-native coverage on the current branch — auto-discovered from:
       - `inventory_all_sql.json` `pg_native_status in ('migrated_verified', 'offline_tool_exempt')`
       - ALL `scripts/cloudsql/*_sql_catalog.py` modules (`load_*dual_sql` / `load_*sql_pairs` records keyed by
         `inventory_key` or `statement_key`, plus their exempt lists); a catalog with no key fails the check
       - `batches.json` entries' `non_pg_statements: {statement_key: reason}` (D1-only or retired statements)
       - `batches.json` entries marked `non_pg_rationale == 'exempt_non_d1_local_sqlite'`
         (verified statically via Python AST: zero D1/PG imports, zero `_PG_SQL` symbols, uses `sqlite3`).
  3. Monotonic known-incomplete allowlist (`scripts/cloudsql/batch_inventory_known_incomplete.json`):
       - Unfinished/unmerged batches may temporarily appear ONLY in `batch_inventory_known_incomplete.json`
         keyed by exact `statement_key` (never file-level wildcards), with `zero_by: "2027-01-08"`.
       - Monotonicity: allowlist counts MUST stay `<= baseline_max_incomplete_statements` and
         `<= baseline_max_incomplete_batches`; `--shrink-allowlist` can ONLY remove newly-covered
         keys and lower baselines (refuses to add any key).
       - ANY statement missing from `batches.json` OR uncovered and absent from the allowlist
         FAILS RED with exact `file:line`, `domain`, `function`, and `statement_key`.

Usage:
  python3 scripts/cloudsql/check_batch_inventory_coverage.py --check
  python3 scripts/cloudsql/check_batch_inventory_coverage.py --check --live-scan
  python3 scripts/cloudsql/check_batch_inventory_coverage.py --shrink-allowlist
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import importlib.util
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

CLOUDSQL_DIR = Path(__file__).resolve().parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import inventory_all_sql as inv  # noqa: E402

INCOMPLETE_SCHEMA_VERSION = "stockvision-cloudsql-batch-coverage-incomplete-v1"
REQUIRED_ZERO_BY = "2027-01-08"
# Ceiling fixed when the ratchet landed. The allowlist file carries its own (lower) caps, but those sit next
# to the list and could be raised in the same edit; lower these too when shrinking.
CEILING_INCOMPLETE_STATEMENTS = 3265
CEILING_INCOMPLETE_BATCHES = 30
ALL_TRACKED_DOMAINS = (
    "learning",
    "market",
    "core",
    "ops",
    "paper",
    "research",
    "execution",
    "multi_domain",
    "system_meta",
)

_FORBIDDEN_LOCAL_SQLITE_IMPORTS = frozenset(
    {
        "d1_domain_client",
        "d1_client",
        "pg_native_routing",
        "psycopg",
        "psycopg2",
        "asyncpg",
        "cloudsql",
    }
)
_PG_SQL_SYMBOL_RE = re.compile(r"\b[A-Z][A-Z0-9_]*_PG_SQL\b|\bdef\s+[a-z0-9_]*_pg_sql\b")


def _resolve_statement_lines_in_file(repo_root: Path, rel_path: str) -> dict[str, int]:
    """Compute exact 1-based line numbers for every extracted inventory `statement_key` in `rel_path`."""
    full = repo_root / rel_path
    if not full.is_file():
        return {}
    text = full.read_text(encoding="utf-8-sig")
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    extracted = (
        inv._extract_ts_sql_literals(text, rel_path)
        if rel_path.endswith(".ts")
        else inv._extract_python_sql_literals(text, rel_path)
    )

    # Precompute exact line positions of Python string constants when scanning .py files
    py_line_candidates: list[tuple[int, str]] = []
    if rel_path.endswith(".py"):
        try:
            tree = ast.parse(text, filename=rel_path)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and hasattr(node, "lineno"):
                    py_line_candidates.append((int(node.lineno), inv._normalize_sql_whitespace(node.value)))
                elif isinstance(node, ast.JoinedStr) and hasattr(node, "lineno"):
                    parts = [
                        v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else "{EXPR}"
                        for v in node.values
                    ]
                    py_line_candidates.append((int(node.lineno), inv._normalize_sql_whitespace("".join(parts))))
        except SyntaxError:
            pass

    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    line_map: dict[str, int] = {}
    search_cursor = 0
    for fn_name, raw_sql in extracted:
        norm = inv._normalize_sql_whitespace(raw_sql)
        if inv._is_pg_native_sql(norm):
            continue
        direction, verb = inv._determine_direction_and_verb(norm)
        dom, _, _, _ = inv._extract_tables_and_domains(rel_path, norm, tbd, dbt)
        if dom == "non_domain":
            continue
        sig_base = (rel_path, fn_name, direction, norm)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{dom}:{direction}:{digest}"

        # Locate best 1-based line number in source text
        lineno = 1
        needle_raw = raw_sql.strip().splitlines()[0].strip() if raw_sql.strip() else ""
        if needle_raw:
            pos = text.find(needle_raw, search_cursor)
            if pos < 0:
                pos = text.find(needle_raw)
            if pos >= 0:
                lineno = text.count("\n", 0, pos) + 1
                search_cursor = pos + len(needle_raw)
            elif py_line_candidates:
                head = norm[:32]
                for cand_ln, cand_norm in py_line_candidates:
                    if head and head in cand_norm:
                        lineno = cand_ln
                        break
        elif py_line_candidates:
            head = norm[:32]
            for cand_ln, cand_norm in py_line_candidates:
                if head and head in cand_norm:
                    lineno = cand_ln
                    break
        line_map[stmt_key] = lineno
    return line_map


def verify_local_sqlite_exempt_file(repo_root: Path, rel_path: str) -> list[str]:
    """Statically prove an `exempt_non_d1_local_sqlite` file never connects to D1/PG and has zero PG SQL."""
    errors: list[str] = []
    full = repo_root / rel_path
    if not full.is_file():
        return [f"exempt_local_sqlite_file_missing:{rel_path}"]
    text = full.read_text(encoding="utf-8-sig")
    if _PG_SQL_SYMBOL_RE.search(text):
        errors.append(f"exempt_local_sqlite_has_pg_sql_symbol:{rel_path}")
    if not rel_path.endswith(".py"):
        errors.append(f"exempt_local_sqlite_must_be_python:{rel_path}")
        return errors
    try:
        tree = ast.parse(text, filename=rel_path)
    except SyntaxError as exc:
        return [f"exempt_local_sqlite_syntax_error:{rel_path}:{exc.lineno}"]

    imports_sqlite3 = False
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root_mod = alias.name.split(".")[0]
                if root_mod == "sqlite3":
                    imports_sqlite3 = True
                if root_mod in _FORBIDDEN_LOCAL_SQLITE_IMPORTS or any(
                    bad in alias.name for bad in _FORBIDDEN_LOCAL_SQLITE_IMPORTS
                ):
                    errors.append(f"exempt_local_sqlite_forbidden_import:{rel_path}:{node.lineno}:{alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod.split(".")[0] == "sqlite3":
                imports_sqlite3 = True
            if any(bad in mod for bad in _FORBIDDEN_LOCAL_SQLITE_IMPORTS):
                errors.append(f"exempt_local_sqlite_forbidden_import:{rel_path}:{node.lineno}:{mod}")
    if not imports_sqlite3:
        errors.append(f"exempt_local_sqlite_missing_sqlite3_import:{rel_path}")
    return errors


_STATEMENT_KEY_RE = re.compile(r"^[a-z_]+:(?:read|write):[0-9a-f]{16}")
_PAIR_LOADER_RE = re.compile(r"^load_\w*(?:dual_sql|sql_pairs)$")
_NON_PG_LOADER_RE = re.compile(r"^load_\w*(?:exempt_sql|non_pg_sql)$")
_EXEMPT_ATTR_RE = re.compile(r"^(?:\w*EXEMPT\w*_STATEMENTS|LOCAL_SQLITE_EXEMPT_KEYS)$")
_EXEMPT_STATUSES = frozenset({"legacy_d1_only_exempt", "exempt_non_d1_local_sqlite"})


def _record_statement_key(record: Any) -> str | None:
    """Inventory key of a catalog record. Batches name it `inventory_key` or `statement_key`,
    and append `::variant` / `:table` / `#n` when one statement has several PG forms."""
    for attr in ("inventory_key", "statement_key"):
        m = _STATEMENT_KEY_RE.match(str(getattr(record, attr, "") or ""))
        if m:
            return m.group(0)
    return None


def discover_catalog_covered_keys(repo_root: Path) -> tuple[set[str], set[str], list[str]]:
    """Auto-discover verified inventory keys and exempt keys across `scripts/cloudsql/*_sql_catalog.py`.

    Fails closed: a catalog that yields no key at all raises, because its batch would otherwise stay
    "known incomplete" forever without anyone noticing.
    """
    cs_dir = repo_root / "scripts" / "cloudsql"
    covered_keys: set[str] = set()
    exempt_keys: set[str] = set()
    loaded_catalogs: list[str] = []

    if not cs_dir.is_dir():
        return covered_keys, exempt_keys, loaded_catalogs

    # Ensure repo_root's scripts/cloudsql is on sys.path for catalog imports
    cs_str = str(cs_dir)
    if cs_str not in sys.path:
        sys.path.insert(0, cs_str)

    for cat_path in sorted(cs_dir.glob("*_sql_catalog.py")):
        mod_name = f"_sv_cov_cat_{cat_path.stem}"
        spec = importlib.util.spec_from_file_location(mod_name, cat_path)
        if spec is None or spec.loader is None:
            continue
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        loaded_catalogs.append(cat_path.name)

        found: set[str] = set()
        for attr_name in sorted(vars(mod)):
            value = getattr(mod, attr_name)
            if _EXEMPT_ATTR_RE.match(attr_name) and isinstance(value, (dict, set, frozenset)):
                exempt_keys.update(str(k) for k in value)
                continue
            is_pair_loader = bool(_PAIR_LOADER_RE.match(attr_name))
            if not (is_pair_loader or _NON_PG_LOADER_RE.match(attr_name)):
                continue
            if getattr(value, "__module__", None) != mod_name:
                continue  # imported from another catalog, which is scanned on its own
            res = value(repo_root)
            for item in res.values() if isinstance(res, dict) else res:
                key = _record_statement_key(item)
                if key is None:
                    continue
                if is_pair_loader:
                    if str(getattr(item, "d1_sql", "")).strip() and str(getattr(item, "pg_sql", "")).strip():
                        found.add(key)
                elif str(getattr(item, "reason", "")).strip() and (
                    getattr(item, "exemption", None) or getattr(item, "status", None) in _EXEMPT_STATUSES
                ):
                    exempt_keys.add(key)
        # The P0 pilot has no inventory keys: `inventory_all_sql.py` matches it by SQL text instead.
        if not found and cat_path.name != "p0_pilot_sql_catalog.py":
            raise RuntimeError(f"catalog_without_inventory_keys:{cat_path.name}")
        covered_keys |= found

    return covered_keys, exempt_keys, loaded_catalogs


def _load_batches(batches_path: Path) -> tuple[dict[str, str], dict[str, dict[str, Any]], list[str]]:
    """Return (file_to_batch, file_meta, errors)."""
    errors: list[str] = []
    if not batches_path.is_file():
        return {}, {}, [f"batches_manifest_missing:{batches_path}"]
    data = json.loads(batches_path.read_text(encoding="utf-8-sig"))
    raw_batches = data.get("batches")
    if not isinstance(raw_batches, dict) or not raw_batches:
        return {}, {}, [f"batches_manifest_invalid:{batches_path}"]

    file_to_batch: dict[str, str] = {}
    file_meta: dict[str, dict[str, Any]] = {}
    for batch_name, entries in raw_batches.items():
        if not isinstance(entries, list):
            errors.append(f"batch_entries_not_list:{batch_name}")
            continue
        for entry in entries:
            fpath = entry.get("file") if isinstance(entry, dict) else None
            if not isinstance(fpath, str) or not fpath:
                errors.append(f"batch_entry_missing_file:{batch_name}")
                continue
            if fpath in file_to_batch:
                errors.append(f"duplicate_file_in_batches:{fpath}:{file_to_batch[fpath]}:{batch_name}")
                continue
            file_to_batch[fpath] = batch_name
            file_meta[fpath] = dict(entry)
    return file_to_batch, file_meta, errors


def _reasoned_non_pg_keys(file_meta: dict[str, dict[str, Any]], errors: list[str]) -> set[str]:
    """Keys from `batches.json` entries' `non_pg_statements: {statement_key: reason}`."""
    keys: set[str] = set()
    for fpath, meta in sorted(file_meta.items()):
        for key, reason in (meta.get("non_pg_statements") or {}).items():
            if not isinstance(reason, str) or not reason.strip():
                errors.append(f"non_pg_statement_without_reason:{fpath}:{key}")
                continue
            keys.add(key)
    return keys


def check_batch_inventory_coverage(
    repo_root: Path = REPO_ROOT,
    *,
    inventory_path: Path | None = None,
    batches_path: Path | None = None,
    incomplete_path: Path | None = None,
    live_scan: bool = False,
) -> dict[str, Any]:
    """Run the full 6-domain batch-vs-inventory coverage ratchet."""
    cs_dir = repo_root / "scripts" / "cloudsql"
    inv_path = inventory_path or (cs_dir / "all_sql_inventory.json")
    b_path = batches_path or (cs_dir / "batches.json")
    inc_path = incomplete_path or (cs_dir / "batch_inventory_known_incomplete.json")

    errors: list[str] = []

    # 1. Load inventory (committed or live scan)
    if live_scan:
        inventory = inv.build_inventory(repo_root)
    else:
        if not inv_path.is_file():
            return {"ok": False, "errors": [f"inventory_missing:{inv_path}"]}
        inventory = json.loads(inv_path.read_text(encoding="utf-8-sig"))

    statements: list[dict[str, Any]] = list(inventory.get("statements") or [])
    if not statements:
        return {"ok": False, "errors": ["inventory_empty"]}

    # Fail closed on any unclassified statement
    unclassified = [s for s in statements if s.get("domain") == "unclassified"]
    if unclassified:
        for s in unclassified[:20]:
            errors.append(f"unclassified_statement:{s['file']}::{s['function']}::{s['statement_key']}")

    # 2. Load batches.json
    file_to_batch, file_meta, batch_errors = _load_batches(b_path)
    errors.extend(batch_errors)
    all_batch_names = set(file_to_batch.values())

    # 3. Auto-discover verified PG-native coverage & local-SQLite exemptions
    catalog_covered_keys, catalog_exempt_keys, loaded_catalogs = discover_catalog_covered_keys(repo_root)

    # Verify every file marked `exempt_non_d1_local_sqlite` in batches.json
    exempt_local_files: set[str] = set()
    for fpath, meta in sorted(file_meta.items()):
        if meta.get("non_pg_rationale") == "exempt_non_d1_local_sqlite":
            exempt_local_files.add(fpath)
            errors.extend(verify_local_sqlite_exempt_file(repo_root, fpath))

    # Statements that stay D1-only or retire at cut-over: one written reason per statement (never per file,
    # so a new statement in the same file still fails).
    reasoned_keys = _reasoned_non_pg_keys(file_meta, errors)

    # 4. Load monotonic known-incomplete allowlist
    if not inc_path.is_file():
        return {"ok": False, "errors": [*errors, f"known_incomplete_missing:{inc_path}"]}
    inc_data = json.loads(inc_path.read_text(encoding="utf-8-sig"))

    if inc_data.get("schema_version") != INCOMPLETE_SCHEMA_VERSION:
        errors.append(f"known_incomplete_schema_mismatch:{inc_data.get('schema_version')}")
    if inc_data.get("zero_by") != REQUIRED_ZERO_BY:
        errors.append(f"known_incomplete_zero_by_invalid:{inc_data.get('zero_by')!r} (expected {REQUIRED_ZERO_BY!r})")

    max_stmts = inc_data.get("baseline_max_incomplete_statements")
    max_batches = inc_data.get("baseline_max_incomplete_batches")
    if not isinstance(max_stmts, int) or isinstance(max_stmts, bool) or max_stmts < 0:
        errors.append(f"known_incomplete_invalid_max_statements:{max_stmts!r}")
        max_stmts = 0
    if not isinstance(max_batches, int) or isinstance(max_batches, bool) or max_batches < 0:
        errors.append(f"known_incomplete_invalid_max_batches:{max_batches!r}")
        max_batches = 0

    inc_batches = inc_data.get("incomplete_batches")
    if not isinstance(inc_batches, dict):
        errors.append("known_incomplete_batches_not_dict")
        inc_batches = {}

    allowed_key_to_batch: dict[str, str] = {}
    for bname, binfo in sorted(inc_batches.items()):
        if bname not in all_batch_names:
            errors.append(f"known_incomplete_unknown_batch:{bname}")
            continue
        if not isinstance(binfo, dict) or not isinstance(binfo.get("allowed_statement_keys"), list):
            errors.append(f"known_incomplete_invalid_batch_entry:{bname}")
            continue
        keys = binfo["allowed_statement_keys"]
        if len(keys) != len(set(keys)):
            errors.append(f"known_incomplete_duplicate_keys_in_batch:{bname}")
        for k in keys:
            if not isinstance(k, str) or not k:
                errors.append(f"known_incomplete_invalid_key:{bname}:{k!r}")
                continue
            if k in allowed_key_to_batch:
                errors.append(f"known_incomplete_key_in_multiple_batches:{k}:{allowed_key_to_batch[k]}:{bname}")
                continue
            allowed_key_to_batch[k] = bname

    # Monotonicity ratchet: allowlist can NEVER exceed its declared baseline caps
    if len(allowed_key_to_batch) > max_stmts:
        errors.append(
            f"known_incomplete_monotonicity_violation:statements={len(allowed_key_to_batch)}>{max_stmts}"
        )
    if max_stmts > CEILING_INCOMPLETE_STATEMENTS or max_batches > CEILING_INCOMPLETE_BATCHES:
        errors.append(
            "known_incomplete_ceiling_violation:"
            f"{max_stmts}/{max_batches}>{CEILING_INCOMPLETE_STATEMENTS}/{CEILING_INCOMPLETE_BATCHES}"
        )
    if len(inc_batches) > max_batches:
        errors.append(
            f"known_incomplete_monotonicity_violation:batches={len(inc_batches)}>{max_batches}"
        )

    # 5. Evaluate EVERY statement in all_sql_inventory.json across ALL domains
    line_cache: dict[str, dict[str, int]] = {}

    def _line_for(rel_path: str, stmt_key: str) -> int:
        if rel_path not in line_cache:
            line_cache[rel_path] = _resolve_statement_lines_in_file(repo_root, rel_path)
        return line_cache[rel_path].get(stmt_key, 1)

    unbatched: list[dict[str, Any]] = []
    uncovered: list[dict[str, Any]] = []
    can_shrink_keys: list[str] = []
    by_domain_stats: dict[str, Counter[str]] = defaultdict(Counter)
    seen_stmt_keys: set[str] = set()

    for st in statements:
        stmt_key = st["statement_key"]
        rel_path = st["file"]
        dom = st["domain"]
        fn_name = st.get("function", "<unknown>")
        seen_stmt_keys.add(stmt_key)
        by_domain_stats[dom]["total"] += 1

        batch_name = file_to_batch.get(rel_path)
        if not batch_name:
            ln = _line_for(rel_path, stmt_key)
            unbatched.append(
                {
                    "file": rel_path,
                    "line": ln,
                    "domain": dom,
                    "function": fn_name,
                    "statement_key": stmt_key,
                    "reason": "file_missing_from_batches_json",
                }
            )
            by_domain_stats[dom]["unbatched"] += 1
            errors.append(f"UNBATCHED {rel_path}:{ln} [{dom}] {fn_name} ({stmt_key}) — missing from batches.json")
            continue

        is_covered = (
            st.get("pg_native_status") in ("migrated_verified", "offline_tool_exempt")
            or stmt_key in catalog_covered_keys
            or stmt_key in catalog_exempt_keys
            or rel_path in exempt_local_files
            or stmt_key in reasoned_keys
        )
        if is_covered:
            by_domain_stats[dom]["covered"] += 1
            if stmt_key in allowed_key_to_batch:
                can_shrink_keys.append(stmt_key)
            continue

        # Not covered yet -> MUST be explicitly allowlisted under THIS exact batch
        allow_batch = allowed_key_to_batch.get(stmt_key)
        if allow_batch is None:
            ln = _line_for(rel_path, stmt_key)
            uncovered.append(
                {
                    "file": rel_path,
                    "line": ln,
                    "batch": batch_name,
                    "domain": dom,
                    "function": fn_name,
                    "statement_key": stmt_key,
                    "reason": "missing_pg_sql_and_not_in_known_incomplete",
                }
            )
            by_domain_stats[dom]["uncovered"] += 1
            errors.append(
                f"UNCOVERED {rel_path}:{ln} [batch={batch_name} domain={dom}] {fn_name} ({stmt_key}) "
                "— no verified PG SQL / exemption and not in known-incomplete allowlist"
            )
        elif allow_batch != batch_name:
            ln = _line_for(rel_path, stmt_key)
            errors.append(
                f"BATCH_MISMATCH {rel_path}:{ln} ({stmt_key}): batches.json={batch_name} vs allowlist={allow_batch}"
            )
        else:
            by_domain_stats[dom]["known_incomplete"] += 1

    # Flag any bogus allowlist key that does not exist in inventory at all
    stale_missing_keys = sorted(set(allowed_key_to_batch) - seen_stmt_keys)
    if stale_missing_keys and not live_scan:
        # In normal check against committed inventory, nonexistent keys should not linger
        # (unless cleaned via --shrink-allowlist). Still report them cleanly.
        pass

    # Ensure completed batches on this branch have 0 entries in known-incomplete
    for completed_batch in ("p0-pilot", "955-closure-a", "local-sqlite-exempt"):
        if completed_batch in inc_batches:
            errors.append(f"completed_batch_must_not_be_in_known_incomplete:{completed_batch}")

    return {
        "ok": len(errors) == 0,
        "live_scan": live_scan,
        "total_statements": len(statements),
        "loaded_catalogs": loaded_catalogs,
        "covered_statements": sum(c["covered"] for c in by_domain_stats.values()),
        "known_incomplete_statements": sum(c["known_incomplete"] for c in by_domain_stats.values()),
        "known_incomplete_batches": len(inc_batches),
        "baseline_max_incomplete_statements": max_stmts,
        "baseline_max_incomplete_batches": max_batches,
        "zero_by": inc_data.get("zero_by"),
        "can_shrink_count": len(can_shrink_keys),
        "stale_nonexistent_allowlist_keys": stale_missing_keys,
        "unbatched_count": len(unbatched),
        "uncovered_count": len(uncovered),
        "unbatched": unbatched,
        "uncovered": uncovered,
        "by_domain": {d: dict(by_domain_stats[d]) for d in ALL_TRACKED_DOMAINS if d in by_domain_stats},
        "errors": errors,
    }


def shrink_known_incomplete_allowlist(
    repo_root: Path = REPO_ROOT,
    *,
    inventory_path: Path | None = None,
    batches_path: Path | None = None,
    incomplete_path: Path | None = None,
) -> dict[str, Any]:
    """Monotonically shrink `batch_inventory_known_incomplete.json` by removing newly-covered keys.

    REFUSES to run (raises RuntimeError) if any new uncovered or unbatched statement exists.
    """
    cs_dir = repo_root / "scripts" / "cloudsql"
    inc_path = incomplete_path or (cs_dir / "batch_inventory_known_incomplete.json")

    res = check_batch_inventory_coverage(
        repo_root,
        inventory_path=inventory_path,
        batches_path=batches_path,
        incomplete_path=inc_path,
        live_scan=False,
    )
    if not res["ok"]:
        raise RuntimeError(
            "shrink_refused_uncovered_or_invalid: cannot shrink while check has errors: "
            + "; ".join(res["errors"][:10])
        )

    inc_data = json.loads(inc_path.read_text(encoding="utf-8-sig"))
    inv_path = inventory_path or (cs_dir / "all_sql_inventory.json")
    inventory = json.loads(inv_path.read_text(encoding="utf-8-sig"))
    stmts_by_key = {s["statement_key"]: s for s in inventory["statements"]}

    catalog_covered, catalog_exempt, _ = discover_catalog_covered_keys(repo_root)
    _, file_meta, _ = _load_batches(batches_path or (cs_dir / "batches.json"))
    exempt_local_files = {
        f for f, m in file_meta.items() if m.get("non_pg_rationale") == "exempt_non_d1_local_sqlite"
    }
    reasoned_keys = _reasoned_non_pg_keys(file_meta, [])

    removed_count = 0
    new_batches: dict[str, Any] = {}
    for bname, binfo in sorted(inc_data["incomplete_batches"].items()):
        kept: list[str] = []
        for k in binfo["allowed_statement_keys"]:
            st = stmts_by_key.get(k)
            if st is None:
                removed_count += 1
                continue
            is_covered = (
                st.get("pg_native_status") in ("migrated_verified", "offline_tool_exempt")
                or k in catalog_covered
                or k in catalog_exempt
                or st["file"] in exempt_local_files
                or k in reasoned_keys
            )
            if is_covered:
                removed_count += 1
            else:
                kept.append(k)
        if kept:
            new_batches[bname] = {**binfo, "allowed_statement_keys": sorted(kept)}

    new_total_stmts = sum(len(v["allowed_statement_keys"]) for v in new_batches.values())
    new_total_batches = len(new_batches)
    old_max_stmts = int(inc_data["baseline_max_incomplete_statements"])
    old_max_batches = int(inc_data["baseline_max_incomplete_batches"])
    if new_total_stmts > old_max_stmts or new_total_batches > old_max_batches:
        raise RuntimeError("monotonicity_guard_refused_increase")

    inc_data["baseline_max_incomplete_statements"] = min(old_max_stmts, new_total_stmts)
    inc_data["baseline_max_incomplete_batches"] = min(old_max_batches, new_total_batches)
    inc_data["incomplete_batches"] = new_batches
    inc_path.write_text(json.dumps(inc_data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return {
        "ok": True,
        "removed_keys": removed_count,
        "remaining_statements": new_total_stmts,
        "remaining_batches": new_total_batches,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="6-Domain Batch vs SQL Inventory Auto-Coverage Ratchet")
    parser.add_argument("--check", action="store_true", help="Verify coverage ratchet (default)")
    parser.add_argument("--live-scan", action="store_true", help="Scan live repo files instead of committed inventory")
    parser.add_argument("--shrink-allowlist", action="store_true", help="Monotonically shrink known-incomplete allowlist")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    args = parser.parse_args(argv)

    if args.shrink_allowlist:
        out = shrink_known_incomplete_allowlist(args.repo_root)
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    res = check_batch_inventory_coverage(args.repo_root, live_scan=args.live_scan)
    print(
        json.dumps(
            {
                "ok": res["ok"],
                "total_statements": res["total_statements"],
                "covered_statements": res["covered_statements"],
                "known_incomplete_statements": res["known_incomplete_statements"],
                "known_incomplete_batches": res["known_incomplete_batches"],
                "baseline_max_incomplete_statements": res["baseline_max_incomplete_statements"],
                "baseline_max_incomplete_batches": res["baseline_max_incomplete_batches"],
                "zero_by": res["zero_by"],
                "unbatched_count": res["unbatched_count"],
                "uncovered_count": res["uncovered_count"],
                "can_shrink_count": res["can_shrink_count"],
                "by_domain": res["by_domain"],
                "errors": res["errors"][:30],
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
