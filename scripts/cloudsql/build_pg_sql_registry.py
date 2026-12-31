#!/usr/bin/env python3
"""Card #988 W2: PG SQL Registry Generator, Dynamic Arity Template Compiler & Bidirectional CI Gate.

SPEC: output/cloudsql-wiring-20261227/SPEC.md §1, §2, §3

Responsibilities:
  1. Auto-discovers ALL `scripts/cloudsql/*_sql_catalog.py` modules across P0 and P1-P4 batch
     conventions (`load_*dual_sql`, `load_*sql_pairs`, `load_*secondary_variants`, `CATALOG`,
     `SQL_PAIRS`, plus exempt/non-PG loaders and `LOCAL_SQLITE_EXEMPT_KEYS` / `*EXEMPT*`).
  2. Canonicalizes lookup keys deterministically (unifying leading/trailing & outside-literal
     whitespace per PR #955 CR note) while preserving verbatim `d1_sql` from production constants
     and failing closed on conflicting `(domain, canonical_d1_sql) -> pg_sql` mappings.
  3. Compiles runtime-built dynamic SQL templates (`IN (?,?,...)`, multi-row `VALUES (...), (...)`,
     and `optional_where` clauses) into deterministic PG placeholder-renumbering template specs
     verified against their catalog sample arities.
  4. Generates:
       - `worker/src/generated/pgSqlRegistry.ts` (single-file OR per-domain lazy-split mode when
         gzipped size >= 1 MB or `--split-by-domain` is passed)
       - `ml-controller/services/generated/pg_sql_registry.json`
  5. Enforces bidirectional CI checks (`--check`):
       - Direction 1: Generated TS + JSON freshness (byte-for-byte match).
       - Direction 2: Production-constant fidelity (every registry D1 SQL exists in its live
         production file; zero ghost entries; zero conflicting D1 -> PG mappings).
       - Direction 3: Inventory accounting against `scripts/cloudsql/all_sql_inventory.json`
         (`registered`, `exempt` with rationale, `missing`), plus `--report-missing` and
         cutover gate `--require-zero-missing <domain>`.
"""
from __future__ import annotations

import argparse
import ast
from collections import defaultdict
from dataclasses import dataclass, field
import functools
import gzip
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import re
import sys
from typing import Any, Iterable, Mapping

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv  # noqa: E402

SCHEMA_VERSION = "stockvision-cloudsql-pg-sql-registry-v1"
SPEC_REF = "output/cloudsql-wiring-20261227/SPEC.md"
DEFAULT_SPLIT_THRESHOLD_BYTES = 1_048_576  # 1 MiB gzipped (SPEC §3 #5)
DEFAULT_MAX_ARITY = 500

VALID_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "learning",
    "ops",
    "execution",
    "paper",
    "research",
)
VALID_DOMAIN_SET: frozenset[str] = frozenset(VALID_DOMAINS)

_STATEMENT_KEY_RE = re.compile(r"^[a-z_]+:(?:read|write):[0-9a-f]{16}")
_PAIR_LOADER_RE = re.compile(r"^load_\w*(?:dual_sql|sql_pairs)$")
_SECONDARY_LOADER_RE = re.compile(r"^load_\w*secondary_variants$")
_EXEMPT_LOADER_RE = re.compile(r"^load_\w*(?:exempt_sql|non_pg_sql)$")
_EXEMPT_ATTR_RE = re.compile(r"^(?:\w*EXEMPT\w*(?:STATEMENTS|KEYS)|LOCAL_SQLITE_EXEMPT_KEYS)$")
_EXEMPT_STATUSES = frozenset({"legacy_d1_only_exempt", "exempt_non_d1_local_sqlite", "offline_tool_exempt"})
_DYN_TEMPLATE_ATTR_RE = re.compile(r"^(?:DYNAMIC_SQL_TEMPLATES|OPTIONAL_WHERE_TEMPLATES)$")

_PG_CAST_RE = r"(?:::[A-Za-z_][A-Za-z0-9_]*(?:\s+[A-Za-z_][A-Za-z0-9_]*)*)?"
_IN_Q_RE = re.compile(r"\bIN\s*\(\s*\?(?:\s*,\s*\?)*\s*\)", re.IGNORECASE)
_IN_PG_RE = re.compile(rf"\bIN\s*\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\)", re.IGNORECASE)
_VALUES_Q_RE = re.compile(
    r"\bVALUES\s*(\(\s*\?(?:\s*,\s*\?)*\s*\))(?:\s*,\s*(\(\s*\?(?:\s*,\s*\?)*\s*\)))*",
    re.IGNORECASE,
)
_VALUES_PG_RE = re.compile(
    rf"\bVALUES\s*(\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\))"
    rf"(?:\s*,\s*(\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\)))*",
    re.IGNORECASE,
)
_PG_PARAM_RE = re.compile(r"\$(\d+)")
_PG_PARAM_WITH_CAST_RE = re.compile(rf"\$(\d+)({_PG_CAST_RE})")


# ---------------------------------------------------------------------------
# Canonicalization & SHA-256 (100% identical to TS and Python runtime loader)
# ---------------------------------------------------------------------------


def canonicalize_d1_sql(sql: str) -> str:
    """Trim leading/trailing whitespace and collapse ASCII whitespace outside quotes."""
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


def sha8_of_canonical(canonical_sql: str) -> str:
    return hashlib.sha256(canonical_sql.encode("utf-8")).hexdigest()[:8]


def _split_outside_quotes(sql: str) -> list[tuple[bool, str]]:
    """Split SQL into segments: `(is_quoted, text)` preserving exact text."""
    segs: list[tuple[bool, str]] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    in_quote: str | None = None

    while i < n:
        ch = sql[i]
        if in_quote is not None:
            buf.append(ch)
            if ch == in_quote:
                if i + 1 < n and sql[i + 1] == in_quote:
                    buf.append(sql[i + 1])
                    i += 2
                    continue
                segs.append((True, "".join(buf)))
                buf = []
                in_quote = None
            i += 1
            continue

        if ch in ("'", '"'):
            if buf:
                segs.append((False, "".join(buf)))
                buf = []
            in_quote = ch
            buf.append(ch)
            i += 1
            continue

        buf.append(ch)
        i += 1

    if buf:
        segs.append((in_quote is not None, "".join(buf)))
    return segs


_NUMBERED_PLACEHOLDER_RE = re.compile(r"\?\d")
_PLACEHOLDER_TOKEN_RE = re.compile(r"\?(\d*)")
_SQLITE_SYSTEM_D1_RE = re.compile(r"(?:\bsqlite_(?:master|schema)\b|^\s*PRAGMA\s+)", re.IGNORECASE)
_PG_SYSTEM_CATALOG_RE = re.compile(r"\b(?:pg_catalog|information_schema)\.", re.IGNORECASE)
_ON_CONFLICT_DO_NOTHING_RE = re.compile(
    r"^(INSERT\s+INTO\s+.+?)\s+ON\s+CONFLICT\s*(?:\(([^)]+)\)\s*)?DO\s+NOTHING\s*;?$",
    re.IGNORECASE,
)


def has_numbered_placeholders(sql: str) -> bool:
    """`?1` may repeat, so counting `?` gives the wrong parameter count."""
    return any(not is_q and _NUMBERED_PLACEHOLDER_RE.search(seg) for is_q, seg in _split_outside_quotes(sql))


def has_sql_line_comment(sql: str) -> bool:
    """True when SQL contains a `--` line comment outside quotes (unsafe under whitespace collapsing)."""
    return any(not is_q and "--" in seg for is_q, seg in _split_outside_quotes(sql))


def analyze_d1_placeholders(sql: str) -> tuple[int, bool]:
    """Return `(expected_param_count, is_numbered)` for D1 SQL outside quotes.

    Supports repeatable SQLite numbered placeholders (`?1`, `?2`, ...) with strict validation:
      - Rejects mixing bare `?` with numbered `?N` in the same statement.
      - Rejects `?0` and leading-zero tokens (e.g. `?01`).
      - Rejects non-contiguous numbered indices (must cover `1..max_n`).
    """
    bare_count = 0
    numbered_raw: list[str] = []
    for is_q, seg in _split_outside_quotes(sql):
        if is_q:
            continue
        for m in _PLACEHOLDER_TOKEN_RE.finditer(seg):
            digits = m.group(1)
            if digits:
                numbered_raw.append(digits)
            else:
                bare_count += 1
    if not numbered_raw:
        return bare_count, False
    if bare_count > 0:
        raise ValueError("mixed_bare_and_numbered_placeholders")
    nums: list[int] = []
    for raw in numbered_raw:
        if raw.startswith("0"):
            raise ValueError(f"invalid_numbered_placeholder:?{raw}")
        val = int(raw)
        if val < 1:
            raise ValueError(f"invalid_numbered_placeholder:?{raw}")
        nums.append(val)
    max_n = max(nums)
    if set(nums) != set(range(1, max_n + 1)):
        raise ValueError(f"non_contiguous_numbered_placeholders:max={max_n}")
    return max_n, True


def count_d1_placeholders(sql: str) -> int:
    count, _is_numbered = analyze_d1_placeholders(sql)
    return count


def _is_sqlite_system_introspection_pair(
    pair: RawCatalogPair,
    canonical_d1: str,
    canonical_pg: str,
) -> bool:
    """True for read-only SQLite `sqlite_master` / `PRAGMA` introspection mapped to `pg_catalog` / `information_schema`."""
    if pair.direction != "read":
        return False
    d1_unquoted = " ".join(seg for is_q, seg in _split_outside_quotes(canonical_d1) if not is_q)
    pg_unquoted = " ".join(seg for is_q, seg in _split_outside_quotes(canonical_pg) if not is_q)
    return bool(_SQLITE_SYSTEM_D1_RE.search(d1_unquoted) and _PG_SYSTEM_CATALOG_RE.search(pg_unquoted))


# Tables whose ONLY unique key a writer can hit is the named conflict target, so bare `ON CONFLICT DO NOTHING`
# and `ON CONFLICT (<cols>) DO NOTHING` skip exactly the same rows. With a second unique key the explicit form
# raises 23505 where D1 `INSERT OR IGNORE` skips, so any other table stays a hard conflict.
_ON_CONFLICT_RECONCILABLE: dict[str, str] = {"market.news": "stock_id, url"}


def _reconcile_on_conflict_do_nothing(pg_a: str, pg_b: str) -> str | None:
    """Deterministically reconcile bare `ON CONFLICT DO NOTHING` with explicit `ON CONFLICT (<cols>) DO NOTHING`.

    Only reconciles when the entire `INSERT INTO ... VALUES (...)` prefix is byte-for-byte identical
    and exactly one side specifies an explicit conflict target. Any other difference returns None
    so real PG SQL conflicts continue to fail closed.
    """
    ca = canonicalize_d1_sql(pg_a)
    cb = canonicalize_d1_sql(pg_b)
    ma = _ON_CONFLICT_DO_NOTHING_RE.fullmatch(ca)
    mb = _ON_CONFLICT_DO_NOTHING_RE.fullmatch(cb)
    if not ma or not mb:
        return None
    if ma.group(1) != mb.group(1):
        return None
    has_a = bool(ma.group(2) and ma.group(2).strip())
    has_b = bool(mb.group(2) and mb.group(2).strip())
    if has_a == has_b:
        return None
    table = re.match(r"INSERT\s+INTO\s+([\w.]+)", ma.group(1), re.IGNORECASE)
    target = (ma if has_a else mb).group(2)
    if not table or _ON_CONFLICT_RECONCILABLE.get(table.group(1)) != re.sub(r"\s*,\s*", ", ", target.strip()):
        return None
    return pg_a if has_a else pg_b


def extract_pg_param_indices(pg_sql: str) -> list[int]:
    out: list[int] = []
    for is_q, seg in _split_outside_quotes(pg_sql):
        if not is_q:
            out.extend(int(m.group(1)) for m in _PG_PARAM_RE.finditer(seg))
    return out


def normalize_dynamic_d1_sql(canonical_sql: str) -> tuple[str, list[int], list[dict[str, Any]]]:
    """Collapse repeated `?` lists (`IN (?,...)` and multi-row `VALUES (...),(...)`) outside quotes.

    Returns `(pattern_sql, arities, slot_specs)`:
      - `pattern_sql`: canonical pattern key (`IN (?*)`, `VALUES (?tuple:<cols>*)`)
      - `arities`: list of extracted runtime arities for each dynamic slot
      - `slot_specs`: list of `{"kind": "in"|"values", "cols": C, "base_start": 1-based D1 param index}`
    """
    arities: list[int] = []
    slots: list[dict[str, Any]] = []
    out_parts: list[str] = []
    d1_param_cursor = 1

    combined_re = re.compile(
        r"(?P<values>\bVALUES\s*(?:\(\s*\?(?:\s*,\s*\?)*\s*\))(?:\s*,\s*(?:\(\s*\?(?:\s*,\s*\?)*\s*\)))*)"
        r"|(?P<in>\bIN\s*\(\s*\?(?:\s*,\s*\?)*\s*\))"
        r"|(?P<q>\?)",
        re.IGNORECASE,
    )

    for is_q, seg in _split_outside_quotes(canonical_sql):
        if is_q:
            out_parts.append(seg)
            continue

        def _dispatch(m: re.Match[str]) -> str:
            nonlocal d1_param_cursor
            if m.group("q") is not None:
                d1_param_cursor += 1
                return "?"
            if m.group("values") is not None:
                text = m.group(0)
                tuples = re.findall(r"\(\s*\?(?:\s*,\s*\?)*\s*\)", text)
                if not tuples:
                    return text
                widths = [t.count("?") for t in tuples]
                if len(set(widths)) != 1:
                    d1_param_cursor += sum(widths)
                    return text
                cols = widths[0]
                rows = len(tuples)
                arities.append(rows)
                slots.append({"kind": "values", "cols": cols, "base_start": d1_param_cursor})
                d1_param_cursor += rows * cols
                return f"VALUES (?tuple:{cols}*)"
            k = m.group(0).count("?")
            arities.append(k)
            slots.append({"kind": "in", "cols": 1, "base_start": d1_param_cursor})
            d1_param_cursor += k
            return "IN (?*)"

        out_parts.append(combined_re.sub(_dispatch, seg))

    return "".join(out_parts), arities, slots


def _detect_catalog_dynamic_slots(canonical_d1: str) -> tuple[str, list[int], list[dict[str, Any]]]:
    """Detect whether a catalog D1 SQL represents a multi-arity dynamic template.

    A catalog entry is auto-promoted to a dynamic template if it contains:
      - `IN (?, ? ...)` with arity >= 2, OR
      - `VALUES (...), (...)` with >= 2 tuples.
    Single-row `VALUES (?, ?)` and single-item `IN (?)` stay static unless explicitly declared dynamic.
    """
    pattern, arities, slots = normalize_dynamic_d1_sql(canonical_d1)
    if any(a >= 2 for a in arities):
        return pattern, arities, slots
    return canonical_d1, [], []


def _norm_pg_comma_ws(pg_sql: str) -> str:
    return re.sub(r",\s*(?=\$\d+|\(\s*\$\d+)", ", ", canonicalize_d1_sql(pg_sql))


def compile_pg_template(
    canonical_d1: str,
    canonical_pg: str,
    sample_arities: list[int],
    d1_slots: list[dict[str, Any]],
) -> tuple[list[Any], int, list[int]]:
    """Compile a canonical PG SQL statement into deterministic offset-tracked template segments.

    Handles:
      - `IN ($a, $b, ...)` and `IN ($a::type, $b::type, ...)`
      - Multi-row `VALUES ($a::type, ...), ($b::type, ...)`
      - Reordered / CTE-hoisted / reused PG `$N` placeholders (e.g. `$2, $3` before `$1`)

    Segment encoding (compact JSON/TS array):
      - `str`: literal SQL chunk
      - `int` (> 0): fixed PG param referencing original 1-based D1 sample index `orig_idx`
      - `["in", slotIndex, castSuffix]`: expands `arities[slotIndex]` placeholders with optional cast
      - `["values", slotIndex, cols, colCasts]`: expands `arities[slotIndex]` tuples of `cols` with casts

    Self-verifies that rendering with `sample_arities` reproduces `canonical_pg`!
    Returns `(segments, sample_total_d1_params, slot_base_starts)`.
    """
    if has_sql_line_comment(canonical_pg):
        raise ValueError("pg_template_line_comment_forbidden")
    combined_pg_re = re.compile(
        rf"(?P<values>\bVALUES\s*(?:\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\))"
        rf"(?:\s*,\s*(?:\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\)))*)"
        rf"|(?P<in>\bIN\s*\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\))"
        r"|(?P<param>\$\d+)",
        re.IGNORECASE,
    )

    slot_base_starts = [int(s["base_start"]) for s in d1_slots]
    slot_cols = [int(s["cols"]) for s in d1_slots]
    sample_total_d1 = count_d1_placeholders(canonical_d1)

    def _find_matching_slot(kind: str, first_idx: int, count: int, cols: int) -> int | None:
        for idx, s in enumerate(d1_slots):
            if (
                s["kind"] == kind
                and int(s["base_start"]) == first_idx
                and int(s["cols"]) == cols
                and sample_arities[idx] == count
            ):
                return idx
        return None

    segments: list[Any] = []
    matched_slots: set[int] = set()

    def _append_lit(text: str) -> None:
        if not text:
            return
        if segments and isinstance(segments[-1], str):
            segments[-1] += text
        else:
            segments.append(text)

    def _emit_fixed_params_from_text(inner: str) -> None:
        c2 = 0
        for pm in _PG_PARAM_RE.finditer(inner):
            _append_lit(inner[c2 : pm.start()])
            segments.append(int(pm.group(1)))
            c2 = pm.end()
        _append_lit(inner[c2:])

    for is_q, seg in _split_outside_quotes(canonical_pg):
        if is_q:
            _append_lit(seg)
            continue
        cursor = 0
        for m in combined_pg_re.finditer(seg):
            _append_lit(seg[cursor : m.start()])
            cursor = m.end()
            if m.group("values") is not None:
                tuples = re.findall(
                    rf"\(\s*\$\d+{_PG_CAST_RE}(?:\s*,\s*\$\d+{_PG_CAST_RE})*\s*\)",
                    m.group("values"),
                )
                first_matches = _PG_PARAM_WITH_CAST_RE.findall(tuples[0])
                cols = len(first_matches)
                first_idx = int(first_matches[0][0])
                col_casts = [c for _n, c in first_matches]
                all_nums = [int(n) for t in tuples for n, _c in _PG_PARAM_WITH_CAST_RE.findall(t)]
                expected_seq = list(range(first_idx, first_idx + len(tuples) * cols))
                all_casts_uniform = all(
                    [c for _n, c in _PG_PARAM_WITH_CAST_RE.findall(t)] == col_casts for t in tuples
                )
                s_idx = (
                    _find_matching_slot("values", first_idx, len(tuples), cols)
                    if all_nums == expected_seq and all_casts_uniform
                    else None
                )
                if s_idx is not None:
                    _append_lit("VALUES ")
                    segments.append(["values", s_idx, cols, col_casts])
                    matched_slots.add(s_idx)
                else:
                    _emit_fixed_params_from_text(m.group("values"))
            elif m.group("in") is not None:
                pairs = _PG_PARAM_WITH_CAST_RE.findall(m.group("in"))
                nums = [int(n) for n, _c in pairs]
                casts = [c for _n, c in pairs]
                expected_seq = list(range(nums[0], nums[0] + len(nums))) if nums else []
                s_idx = (
                    _find_matching_slot("in", nums[0], len(nums), 1)
                    if nums and nums == expected_seq and len(set(casts)) == 1
                    else None
                )
                if s_idx is not None:
                    _append_lit("IN (")
                    segments.append(["in", s_idx, casts[0]])
                    _append_lit(")")
                    matched_slots.add(s_idx)
                else:
                    _emit_fixed_params_from_text(m.group("in"))
            else:
                segments.append(int(m.group("param")[1:]))
        _append_lit(seg[cursor:])

    if len(matched_slots) != len(d1_slots):
        raise ValueError(
            f"pg_template_slot_mismatch: expected {len(d1_slots)} dynamic slots, matched {len(matched_slots)} "
            f"for d1={canonical_d1[:80]!r}"
        )

    rendered, _total = render_pg_template(
        segments,
        sample_arities,
        sample_arities=sample_arities,
        slot_base_starts=slot_base_starts,
        slot_cols=slot_cols,
        sample_total_d1=sample_total_d1,
    )
    if _norm_pg_comma_ws(rendered) != _norm_pg_comma_ws(canonical_pg):
        raise ValueError(
            f"pg_template_roundtrip_mismatch:\n  expected: {canonical_pg}\n  rendered: {rendered}"
        )
    return segments, sample_total_d1, slot_base_starts


def render_pg_template(
    segments: list[Any],
    arities: list[int],
    *,
    sample_arities: list[int],
    slot_base_starts: list[int],
    slot_cols: list[int],
    sample_total_d1: int,
) -> tuple[str, int]:
    """Render compiled offset-tracked PG template segments with concrete runtime `arities`."""
    deltas = [(int(arities[i]) - int(sample_arities[i])) * int(slot_cols[i]) for i in range(len(arities))]

    def _shift(orig_idx: int) -> int:
        shift = 0
        for i, base_start in enumerate(slot_base_starts):
            if base_start < orig_idx:
                shift += deltas[i]
        return orig_idx + shift

    out: list[str] = []
    for seg in segments:
        if isinstance(seg, str):
            out.append(seg)
        elif isinstance(seg, int):
            out.append(f"${_shift(seg)}")
        elif isinstance(seg, list):
            kind = seg[0]
            slot = int(seg[1])
            arity = int(arities[slot])
            start_idx = _shift(slot_base_starts[slot])
            if kind == "in":
                cast_suffix = str(seg[2]) if len(seg) > 2 else ""
                out.append(", ".join(f"${start_idx + i}{cast_suffix}" for i in range(arity)))
            elif kind == "values":
                cols = int(seg[2])
                col_casts = list(seg[3]) if len(seg) > 3 else [""] * cols
                rows_sql: list[str] = []
                cur = start_idx
                for _ in range(arity):
                    row_placeholders = ", ".join(f"${cur + c}{col_casts[c]}" for c in range(cols))
                    cur += cols
                    rows_sql.append(f"({row_placeholders})")
                out.append(", ".join(rows_sql))
            else:
                raise ValueError(f"Unknown template segment kind: {kind!r}")
        else:
            raise ValueError(f"Unsupported template segment: {seg!r}")
    return "".join(out), sample_total_d1 + sum(deltas)


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RawCatalogPair:
    catalog_module: str
    statement_id: str
    inventory_key: str | None
    domain: str
    domains: tuple[str, ...]
    direction: str
    file: str
    symbol: str
    d1_sql: str
    pg_sql: str
    param_map: tuple[int, ...] | None = None
    explicit_dynamic: bool = False
    max_arity: int = DEFAULT_MAX_ARITY


@dataclass(frozen=True)
class OptionalWhereClauseSpec:
    clause_id: str
    d1_fragment: str
    pg_fragment: str


@dataclass(frozen=True)
class OptionalWhereTemplateSpec:
    template_id: str
    domain: str
    direction: str
    file: str
    base_d1: str
    base_pg: str
    optional_clauses: tuple[OptionalWhereClauseSpec, ...]
    suffix_d1: str = ""
    suffix_pg: str = ""
    lock: str | None = None
    max_arity: int = DEFAULT_MAX_ARITY


@dataclass
class RegistryBuildResult:
    static_entries: list[dict[str, Any]]
    template_entries: list[dict[str, Any]]
    optional_where_templates: list[dict[str, Any]]
    loaded_catalogs: list[str]
    exempt_keys: dict[str, str]
    raw_pairs: list[RawCatalogPair]
    errors: list[str] = field(default_factory=list)
    unservable: list[dict[str, Any]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Catalog auto-discovery across P0 + P1-P4 batch conventions
# ---------------------------------------------------------------------------


def _infer_direction(sql: str) -> str:
    s = sql.lstrip().upper()
    while s.startswith("--"):
        nl = s.find("\n")
        if nl < 0:
            break
        s = s[nl + 1 :].lstrip()
    if s.startswith(("SELECT", "WITH", "PRAGMA", "EXPLAIN")):
        return "read"
    return "write"


def _extract_inventory_key(item: Any) -> str | None:
    for attr in ("inventory_key", "statement_key"):
        val = item.get(attr) if isinstance(item, dict) else getattr(item, attr, None)
        if val is not None:
            m = _STATEMENT_KEY_RE.match(str(val))
            if m:
                return m.group(0)
    return None


def _coerce_pair(item: Any, dict_key: str | None, catalog_name: str) -> RawCatalogPair | None:
    def _get(attr: str, default: Any = None) -> Any:
        if isinstance(item, dict):
            return item.get(attr, default)
        return getattr(item, attr, default)

    d1_sql = _get("d1_sql")
    pg_sql = _get("pg_sql")
    if not isinstance(d1_sql, str) or not isinstance(pg_sql, str):
        return None
    if not d1_sql.strip() or not pg_sql.strip():
        return None

    # Skip pure non-SQL fragments flagged explicitly by catalogs (e.g. PaperB2DualSql.is_fragment)
    if bool(_get("is_fragment", False)):
        return None

    stmt_id = str(
        _get("statement_id")
        or _get("case_key")
        or _get("statement_key")
        or dict_key
        or ""
    ).strip()
    domain = str(_get("domain") or "").strip()
    raw_domains = _get("domains")
    domains_tuple: tuple[str, ...]
    if isinstance(raw_domains, (list, tuple)) and raw_domains:
        domains_tuple = tuple(str(d).strip() for d in raw_domains if str(d).strip() in VALID_DOMAIN_SET)
    elif domain in VALID_DOMAIN_SET:
        domains_tuple = (domain,)
    else:
        domains_tuple = ()

    if domain not in VALID_DOMAIN_SET and not domains_tuple:
        return None

    direction = str(_get("direction") or "").strip().lower()
    if direction not in ("read", "write"):
        direction = _infer_direction(d1_sql)

    rel_file = str(_get("file") or "").strip()
    symbol = str(
        _get("symbol")
        or _get("pg_symbol")
        or _get("export_const")
        or _get("entry_name")
        or ""
    ).strip()

    raw_pm = _get("param_map")
    param_map: tuple[int, ...] | None = None
    if raw_pm is not None:
        param_map = tuple(int(x) for x in raw_pm)

    max_arity = int(_get("max_arity", DEFAULT_MAX_ARITY) or DEFAULT_MAX_ARITY)
    explicit_dynamic = bool(_get("dynamic", False) or _get("is_dynamic", False))

    return RawCatalogPair(
        catalog_module=catalog_name,
        statement_id=stmt_id,
        inventory_key=_extract_inventory_key(item),
        domain=domain if domain in VALID_DOMAIN_SET else domains_tuple[0],
        domains=domains_tuple if domains_tuple else (domain,),
        direction=direction,
        file=rel_file,
        symbol=symbol,
        d1_sql=d1_sql,
        pg_sql=pg_sql,
        param_map=param_map,
        explicit_dynamic=explicit_dynamic,
        max_arity=max_arity,
    )


def _call_loader(fn: Any, repo_root: Path) -> Any:
    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    if not params:
        return fn()
    if any(p.name == "repo_root" for p in params):
        return fn(repo_root=repo_root)
    return fn(repo_root)


def discover_catalog_modules(
    repo_root: Path,
    catalog_dir: Path | None = None,
    extra_catalogs: Iterable[Path] = (),
) -> list[Path]:
    cs_dir = catalog_dir or (repo_root / "scripts" / "cloudsql")
    paths: list[Path] = []
    if cs_dir.is_dir():
        paths.extend(sorted(cs_dir.glob("*_sql_catalog.py")))
    for extra in extra_catalogs:
        p = Path(extra)
        if p.is_file() and p not in paths:
            paths.append(p)
    return paths


def load_all_catalogs(
    repo_root: Path,
    catalog_dir: Path | None = None,
    extra_catalogs: Iterable[Path] = (),
) -> tuple[list[RawCatalogPair], list[OptionalWhereTemplateSpec], dict[str, str], list[str]]:
    """Auto-discover and load all SQL catalog modules under `scripts/cloudsql/*_sql_catalog.py`."""
    cs_dir = catalog_dir or (repo_root / "scripts" / "cloudsql")
    if str(cs_dir) not in sys.path:
        sys.path.insert(0, str(cs_dir))

    pairs: list[RawCatalogPair] = []
    opt_templates: list[OptionalWhereTemplateSpec] = []
    exempt_keys: dict[str, str] = {}
    loaded_names: list[str] = []

    for cat_path in discover_catalog_modules(repo_root, catalog_dir=catalog_dir, extra_catalogs=extra_catalogs):
        mod_name = f"_sv_w2_cat_{cat_path.stem}_{hashlib.sha256(str(cat_path.resolve()).encode()).hexdigest()[:8]}"
        spec = importlib.util.spec_from_file_location(mod_name, cat_path)
        if spec is None or spec.loader is None:
            continue
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        loaded_names.append(cat_path.name)

        def _record_verified_fragment(item: Any) -> None:
            is_frag = bool(item.get("is_fragment", False) if isinstance(item, dict) else getattr(item, "is_fragment", False))
            if not is_frag:
                return
            d1_s = item.get("d1_sql") if isinstance(item, dict) else getattr(item, "d1_sql", None)
            pg_s = item.get("pg_sql") if isinstance(item, dict) else getattr(item, "pg_sql", None)
            inv_k = _extract_inventory_key(item)
            if inv_k and isinstance(d1_s, str) and d1_s.strip() and isinstance(pg_s, str) and pg_s.strip():
                sym = (
                    (item.get("symbol") or item.get("pg_symbol") or item.get("export_const") or "")
                    if isinstance(item, dict)
                    else (getattr(item, "symbol", None) or getattr(item, "pg_symbol", None) or getattr(item, "export_const", None) or "")
                )
                exempt_keys.setdefault(
                    inv_k,
                    f"sql_predicate_fragment_covered_in_parent_statements:{cat_path.name}:{sym}",
                )

        def _ingest_collection(res: Any) -> None:
            if isinstance(res, dict):
                for dk, val in res.items():
                    _record_verified_fragment(val)
                    coerced = _coerce_pair(val, str(dk), cat_path.name)
                    if coerced is not None:
                        pairs.append(coerced)
            elif isinstance(res, (list, tuple)):
                for idx, val in enumerate(res):
                    _record_verified_fragment(val)
                    coerced = _coerce_pair(val, f"{cat_path.stem}#{idx}", cat_path.name)
                    if coerced is not None:
                        pairs.append(coerced)

        for attr_name in sorted(vars(mod)):
            val = getattr(mod, attr_name)
            # 1. Exempt key sets/dicts
            if _EXEMPT_ATTR_RE.match(attr_name) and isinstance(val, (dict, set, frozenset, list, tuple)):
                if isinstance(val, dict):
                    for k, v in val.items():
                        reason = v if isinstance(v, str) else getattr(v, "reason", None) or attr_name
                        exempt_keys[str(k)] = str(reason).strip() or attr_name
                else:
                    for k in val:
                        exempt_keys[str(k)] = f"{cat_path.name}:{attr_name}"
                continue

            # 2. Module-level CATALOG / SQL_PAIRS constants
            if attr_name in ("CATALOG", "SQL_PAIRS") and isinstance(val, (dict, list, tuple)):
                _ingest_collection(val)
                continue

            # 3. Module-level optional-WHERE / dynamic template specs
            if _DYN_TEMPLATE_ATTR_RE.match(attr_name) and isinstance(val, (list, tuple)):
                for raw_t in val:
                    if isinstance(raw_t, OptionalWhereTemplateSpec):
                        opt_templates.append(raw_t)
                    elif isinstance(raw_t, dict) and raw_t.get("kind") == "optional_where":
                        clauses = tuple(
                            OptionalWhereClauseSpec(
                                clause_id=str(c["clause_id"]),
                                d1_fragment=str(c["d1_fragment"]),
                                pg_fragment=str(c["pg_fragment"]),
                            )
                            for c in raw_t.get("optional_clauses", ())
                        )
                        opt_templates.append(
                            OptionalWhereTemplateSpec(
                                template_id=str(raw_t["template_id"]),
                                domain=str(raw_t["domain"]),
                                direction=str(raw_t.get("direction") or _infer_direction(str(raw_t["base_d1"]))),
                                file=str(raw_t.get("file") or ""),
                                base_d1=str(raw_t["base_d1"]),
                                base_pg=str(raw_t["base_pg"]),
                                optional_clauses=clauses,
                                suffix_d1=str(raw_t.get("suffix_d1") or ""),
                                suffix_pg=str(raw_t.get("suffix_pg") or ""),
                                lock=raw_t.get("lock"),
                                max_arity=int(raw_t.get("max_arity", DEFAULT_MAX_ARITY)),
                            )
                        )
                continue

            # 4. Loader functions defined in this module
            if not callable(val) or getattr(val, "__module__", None) != mod_name:
                continue

            if _PAIR_LOADER_RE.match(attr_name) or _SECONDARY_LOADER_RE.match(attr_name):
                res = _call_loader(val, repo_root)
                _ingest_collection(res)
            elif _EXEMPT_LOADER_RE.match(attr_name):
                res = _call_loader(val, repo_root)
                items = res.values() if isinstance(res, dict) else (res or ())
                for item in items:
                    key = _extract_inventory_key(item)
                    reason = (
                        item.get("reason")
                        if isinstance(item, dict)
                        else getattr(item, "reason", None)
                    )
                    status = (
                        item.get("status") or item.get("exemption")
                        if isinstance(item, dict)
                        else getattr(item, "status", None) or getattr(item, "exemption", None)
                    )
                    if key and str(reason or "").strip() and (status in _EXEMPT_STATUSES or bool(status)):
                        exempt_keys[key] = str(reason).strip()

    return pairs, opt_templates, exempt_keys, loaded_names


# ---------------------------------------------------------------------------
# Lock & param_map resolution + conflict rejection
# ---------------------------------------------------------------------------


def _resolve_lock_for_pair(
    pair: RawCatalogPair,
    canonical_d1: str,
    lock_rules: list[dict[str, str]],
) -> tuple[str | None, str | None]:
    """Resolve PG write lock & optional lock_timeout from `sql_write_locks.json`."""
    if pair.direction != "write":
        return None, None
    norm = inv._normalize_sql_whitespace(canonical_d1)
    for rule in lock_rules:
        if rule.get("file") == pair.file and rule.get("sql_contains", "") in norm:
            lock_val = str(rule.get("lock") or "").strip() or None
            timeout_val = str(rule.get("lock_timeout") or "").strip() or None
            return lock_val, timeout_val
    _, lock_val, _ = inv._resolve_write_lock(pair.file, pair.direction, norm, lock_rules)
    return (lock_val or None), None


# One sampled text is not coverage: at run time these statements are built with other dates / table names, and every
# other text ends in `pg_sql_missing`. They stay out of the registry (and block the cutover gate) until the caller
# binds the value as a parameter or every run-time variant has its own catalog entry.
RUNTIME_SAMPLED_STATEMENTS: dict[str, str] = {
    "learning:read:a717de750dfb1630:explicit_dates": "optuna.py writes start/end dates into the SQL text",
    "learning:read:5ecf216e445c217d": "oof_storage_archive.py runs it for 3 tables, only l4_oof_predictions is registered",
    "learning:read:1860cf2f13550348": "oof_storage_archive.py runs it for 3 tables, only l4_oof_predictions is registered",
    "paper.native_bootstrap.integer_page_initial": "native_paper_bootstrap.py reads every paper table of the live schema",
    "paper.native_bootstrap.integer_page_cursor": "native_paper_bootstrap.py reads every paper table of the live schema",
    "paper.native_bootstrap.offset_page": "native_paper_bootstrap.py reads every paper table of the live schema",
    "market:read:acae36d77bdf2022": "entryModelReplay.ts writes startDate/endDate into date('YYYY-MM-DD', ...) SQL text",
}

# Runtime table-swapping statements whose callers dispatch directly to PG-native builders
# (`pgExecutorForDatabase(...)` + dedicated PG builder) instead of the D1->PG adapter lookup table.
# Dynamically verified against `repo_root` on every `build_registry()` run:
# - When the caller file in `repo_root` contains `pgExecutorForDatabase(` AND the PG builder symbol
#   AND the live PG16 proof test file exists, the statement is marked `pg_native_direct` (exempt from
#   D1->PG adapter lookup, NOT `adapter_unservable`).
# - Otherwise (before the PG-native caller PR merges, or if PG wiring regresses), it fails closed
#   into `result.unservable` and blocks `--require-zero-missing`.
PG_NATIVE_DIRECT_CALLER_PROOFS: dict[str, dict[str, Any]] = {
    "multi_domain:read:72219b82333d7394": {
        "caller_file": "worker/src/lib/retentionHotWindowDrain.ts",
        "required_markers": ("pgExecutorForDatabase(", "buildBoundedRetentionSelectPg("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionExactRows.ts runs across 6 domains/tables, only paper_execution_events is sampled",
    },
    "multi_domain:read:ee2228931b5d584c": {
        "caller_file": "worker/src/lib/retentionHotWindowDrain.ts",
        "required_markers": ("pgExecutorForDatabase(", "buildBoundedRetentionSelectPg("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionExactRows.ts runs across 6 domains/tables, only paper_execution_events is sampled",
    },
    "multi_domain:write:37ecd834b9e17495": {
        "caller_file": "worker/src/lib/retentionSourceRelease.ts",
        "required_markers": ("pgExecutorForDatabase(", "releaseArchivedRowsPg("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionExactRows.ts runs across 6 domains/tables, only paper_execution_events is sampled",
    },
    "multi_domain:read:77c0d8996c54cf83": {
        "caller_file": "worker/src/lib/retentionHotWindowDrain.ts",
        "required_markers": ("pgExecutorForDatabase(", "buildRetentionBacklogProbePg("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionExactRows.ts runs across 6 domains/tables, only paper_execution_events is sampled",
    },
    "multi_domain:read:7e660e637a6eaf9a": {
        "caller_file": "worker/src/lib/retentionHotWindowDrain.ts",
        "required_markers": ("pgExecutorForDatabase(", "buildRetentionBacklogProbePg("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionExactRows.ts runs across 6 domains/tables, only paper_execution_events is sampled",
    },
    "multi_domain:read:ffe4146265d50cba": {
        "caller_file": "worker/src/lib/retentionReleaseReconciliation.ts",
        "required_markers": ("pgExecutorForDatabase(", "buildReadSourceReleaseReceiptsPgSql("),
        "live_test_file": "worker/src/lib/retentionPgWiringLivePg16.test.ts",
        "reason": "retentionReleaseReconciliation.ts runs across all 7 domain release tables, only ops_retention_releases_v1 is sampled",
    },
}


def _verify_pg_native_direct_caller_proof(repo_root: Path, proof: Mapping[str, Any]) -> bool:
    caller_path = repo_root / str(proof["caller_file"])
    test_path = repo_root / str(proof["live_test_file"])
    if not caller_path.is_file() or not test_path.is_file():
        return False
    src = caller_path.read_text(encoding="utf-8", errors="ignore")
    return all(str(marker) in src for marker in proof["required_markers"])

_PG_READ_ROW_LOCK_RE = re.compile(
    r"\bFOR\s+(?:NO\s+KEY\s+UPDATE|KEY\s+SHARE|UPDATE|SHARE)\b",
    re.IGNORECASE,
)

# Card #1044 CR r1 Suggestion #3: explicit allowlist for intentional arity-1 ASC/DESC overrides
# (worker/src/monitoring/chain.ts `dates === 1 ? 'ASC' : 'DESC'`), so accidental reversed sorts fail closed.
_INTENTIONAL_ARITY1_ORDER_OVERRIDES: frozenset[tuple[str, str]] = frozenset({
    ("ops", "49fbee8f"),
    ("ops", "cade14bb"),
})

# PG-native multi-step query variants tested directly by live PG16 parity harnesses whose monolithic
# D1 query is already registered 1:1 under its own primary statement key (so they are not D1->PG
# adapter lookup entries and take PG-specific bind parameters).
NON_ADAPTER_PG_NATIVE_VARIANTS: frozenset[str] = frozenset({
    "variant:p7_r33_cohort_dates_pg",
    "variant:p7_r33_cohort_by_date_pg",
    # Synthetic PG16 parity test-harness variants (`status = 'keep_anchor'`) that never execute in production;
    # real `retentionExactRows` queries without synthetic `archiveScan` are registered under their base keys.
    "multi_domain:read:7e660e637a6eaf9a:archive_scan",
    "multi_domain:read:72219b82333d7394:archive_scan",
})

# Catalog entries that wrap an exported CTE fragment in a synthetic parity-test `SELECT` query.
# The CTE fragment itself is never executed standalone; its real production callers are registered separately.
CTE_FRAGMENT_HARNESS_STATEMENTS: dict[str, str] = {
    "learning:read:754dbebd44a504e0": "cte_fragment_covered_in_caller_statements:strategyMetricSnapshots.ts(METRIC_ROWS_BEFORE_CUTOFF_SQL)",
    "b5_variant:strategyMetricSnapshots:before_publication": "cte_fragment_covered_in_caller_statements:strategyMetricSnapshots.ts(METRIC_ROWS_BEFORE_PUBLICATION_SQL)",
}

# Reviewed pairs whose PG text spells a D1 constant differently: {statement_id: {token: why}}.
PG_LITERAL_EXEMPT: dict[str, dict[str, str]] = {
    "market.news_evidence.select": {"72": "'-72 hours' is written as `- 3.0` julian days"},
    "research.trial_ledger.assert_immutable_triggers": {"trigger": "sqlite_master type filter; PG reads pg_trigger"},
    "halted.market_close_sample_core_universe": {"1": "in_current_universe is not in core.stocks; D1 falls through"},
    "learning:read:4e752ba830e9a10e": {
        "integer": "SQLite json_type() 'integer'/'real' map to PG jsonb_typeof() 'number'",
        "real": "SQLite json_type() 'integer'/'real' map to PG jsonb_typeof() 'number'",
        "text": "SQLite json_type() 'text' maps to PG jsonb_typeof() 'string'",
    },
    "extra:learning:read:owner_calibration_metric_rows": {
        "alpha_bucket": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "date_end": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "date_start": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "evidence_json": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "mature_dates": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "sample_count": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
        "strategy_status": "unused CTE projection pruned in PG; outer SELECT returns identical 8 columns",
    },
    "market.news_buzz.detect_recent": {"day": "SQLite julianday(?, '-1 day') is written as sv_compat.julianday($2) - 1"},
    "learning.audit_json.cas.strategy_decision_log_ref_v2": {
        "ord": "SQLite-only mutable rowid rewrite (`SET rowid = ... $.ord`) omitted in PG",
    },
    "market.screener_overlay.news_sentiment_2": {
        "days": "SQLite julianday(?, '-7 days') is written as sv_compat.julianday($3) - 7",
    },
    "ops:read:0f9a054eec845a89": {
        "0": "SQLite `json_valid(...) = 0` is written as PG `NOT COALESCE(sv_compat.json_valid(...), FALSE)`",
    },
    "ops:write:cedd9e1888b04ae4": {
        "Y": "SQLite strftime('%Y-%m-%dT%H:%M:%fZ', ...) maps to PG to_char(..., 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')",
        "m": "SQLite strftime format specifier mapped to PG to_char format",
        "dT": "SQLite strftime format specifier mapped to PG to_char format",
        "H": "SQLite strftime format specifier mapped to PG to_char format",
        "M": "SQLite strftime format specifier mapped to PG to_char format",
        "fZ": "SQLite strftime format specifier mapped to PG to_char format",
        "seconds": "SQLite '+N seconds' modifier maps to PG make_interval(secs => ...)",
    },
    "ops:write:ffa005fad73082e1": {"minutes": "SQLite '+N minutes' modifier maps to PG make_interval(mins => ...)"},
    "ops:write:176e993de1b7a29a": {"minutes": "SQLite '+N minutes' modifier maps to PG make_interval(mins => ...)"},
    "paper:read:9cca251c7e7bcbe2": {
        "true": "SQLite json_type() IN ('true','false') maps to PG jsonb_typeof() = 'boolean'",
        "false": "SQLite json_type() IN ('true','false') maps to PG jsonb_typeof() = 'boolean'",
    },
}
_SQL_STRING_RE = re.compile(r"'((?:[^']|'')*)'")
_SQL_NUMBER_RE = re.compile(r"(?<![\w.$?:])\d+(?:\.\d+)?(?![\w.])")


def _strip_sql_comments_outside_quotes(sql: str) -> str:
    """Strip SQL `-- ...` line comments and `/* ... */` block comments outside single/double quotes."""
    out: list[str] = []
    i = 0
    n = len(sql)
    in_quote: str | None = None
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
        if ch in ("'", '"'):
            in_quote = ch
            out.append(ch)
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            out.append(" ")
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(" ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def pg_missing_literals(pair: RawCatalogPair, canonical_d1: str, canonical_pg: str) -> list[str]:
    """Constants of the D1 text (numbers, words inside quotes) that the PG text lost.

    Catalogs read the D1 text live from the source while many PG texts are typed by hand: after `LIMIT 60` becomes
    `LIMIT 90`, regenerating would otherwise pair the new D1 text with the old PG text, which then runs silently.
    """
    if _is_sqlite_system_introspection_pair(pair, canonical_d1, canonical_pg):
        return []
    d1_no_comments = canonicalize_d1_sql(_strip_sql_comments_outside_quotes(pair.d1_sql))
    words = {w for q in _SQL_STRING_RE.findall(d1_no_comments) for w in re.findall(r"\w+", q)}
    words |= set(_SQL_NUMBER_RE.findall(_SQL_STRING_RE.sub(" ", d1_no_comments)))
    have = set(re.findall(r"\w+", canonical_pg)) | set(re.findall(r"\d+\.\d+", canonical_pg))
    missing = words - have - {"now", "hours"} - set(PG_LITERAL_EXEMPT.get(pair.statement_id, {}))
    pg_limits = set(re.findall(r"\bLIMIT\s+(\d+)\b", canonical_pg, re.IGNORECASE))
    missing |= {f"LIMIT {n}" for n in re.findall(r"\bLIMIT\s+(\d+)\b", d1_no_comments, re.IGNORECASE)} - {
        f"LIMIT {n}" for n in pg_limits
    }
    return sorted(missing)


# Files whose f-strings contain numbers computed from other text (not a constant a reader could change).
COMPUTED_NUMBER_FILES: dict[str, str] = {
    "ml-controller/services/oof_storage_archive.py": "row-size estimate: len(column name) + 4 per column",
}


class AdapterUnservablePair(ValueError):
    """The PG text needs parameters the D1 caller never binds, so a registry hit could only fail."""


def _validate_param_map(pair: RawCatalogPair, canonical_d1: str, canonical_pg: str) -> tuple[list[int] | None, int]:
    d1_q, _is_numbered = analyze_d1_placeholders(canonical_d1)
    pg_indices = extract_pg_param_indices(canonical_pg)
    pg_max = max(pg_indices) if pg_indices else 0

    if pair.param_map is not None:
        pm = list(pair.param_map)
        if any(idx < 0 or idx >= d1_q for idx in pm):
            raise ValueError(
                f"invalid_param_map_index:{pair.statement_id}:param_map={pm}:d1_placeholders={d1_q}"
            )
        if len(pm) != pg_max:
            raise ValueError(
                f"invalid_param_map_length:{pair.statement_id}:len(param_map)={len(pm)}:pg_max={pg_max}"
            )
        if pm == list(range(d1_q)) and d1_q == pg_max:
            return None, d1_q  # identity mapping omitted per SPEC §3 #1
        return pm, d1_q

    if d1_q != pg_max:
        if _is_sqlite_system_introspection_pair(pair, canonical_d1, canonical_pg) and pg_max > d1_q:
            # The PG `pg_catalog` text takes schema/table parameters (`$1`, `$2`) that a `sqlite_master` /
            # `PRAGMA` caller does not bind: through the adapter it always ends in
            # `pg_sql_param_count_mismatch`. The caller has to be changed, so this is not "registered".
            raise AdapterUnservablePair(f"d1_q={d1_q}:pg_max={pg_max}")
        raise ValueError(
            f"param_count_mismatch_without_param_map:{pair.statement_id}:d1_q={d1_q}:pg_max={pg_max}"
        )
    return None, d1_q


def build_registry(
    repo_root: Path = REPO_ROOT,
    *,
    catalog_dir: Path | None = None,
    extra_catalogs: Iterable[Path] = (),
    extra_pairs: Iterable[RawCatalogPair] = (),
    extra_optional_where: Iterable[OptionalWhereTemplateSpec] = (),
) -> RegistryBuildResult:
    """Discover all catalogs, compile static + dynamic template entries, and detect conflicts."""
    lock_rules = inv._load_write_lock_rules(repo_root / "scripts" / "cloudsql" / "sql_write_locks.json")
    pairs, opt_specs, exempt_keys, loaded_catalogs = load_all_catalogs(
        repo_root,
        catalog_dir=catalog_dir,
        extra_catalogs=extra_catalogs,
    )
    pairs.extend(extra_pairs)
    opt_specs.extend(extra_optional_where)

    static_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    template_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    errors: list[str] = []
    unservable: list[dict[str, Any]] = []

    for pair in pairs:
        canonical_d1 = canonicalize_d1_sql(pair.d1_sql)
        canonical_pg = canonicalize_d1_sql(pair.pg_sql)
        if not canonical_d1 or not canonical_pg:
            errors.append(f"empty_sql:{pair.catalog_module}:{pair.statement_id}")
            continue

        if pair.statement_id in NON_ADAPTER_PG_NATIVE_VARIANTS:
            continue

        if pair.statement_id in CTE_FRAGMENT_HARNESS_STATEMENTS:
            if pair.inventory_key:
                exempt_keys.setdefault(pair.inventory_key, CTE_FRAGMENT_HARNESS_STATEMENTS[pair.statement_id])
            continue

        if pair.statement_id in PG_NATIVE_DIRECT_CALLER_PROOFS:
            proof = PG_NATIVE_DIRECT_CALLER_PROOFS[pair.statement_id]
            if _verify_pg_native_direct_caller_proof(repo_root, proof):
                if pair.inventory_key:
                    exempt_keys.setdefault(
                        pair.inventory_key,
                        f"pg_native_direct:{proof['caller_file']}",
                    )
                continue
            unservable.append({
                "statement_id": pair.statement_id,
                "inventory_key": pair.inventory_key,
                "domains": list(pair.domains or (pair.domain,)),
                "file": pair.file,
                "reason": f"text_built_at_run_time:{proof['reason']}",
            })
            continue

        if pair.statement_id in RUNTIME_SAMPLED_STATEMENTS:
            unservable.append({
                "statement_id": pair.statement_id,
                "inventory_key": pair.inventory_key,
                "domains": list(pair.domains or (pair.domain,)),
                "file": pair.file,
                "reason": f"text_built_at_run_time:{RUNTIME_SAMPLED_STATEMENTS[pair.statement_id]}",
            })
            continue

        if pair.direction == "read" and any(
            not is_q and _PG_READ_ROW_LOCK_RE.search(seg)
            for is_q, seg in _split_outside_quotes(canonical_pg)
        ):
            # Card #1044 CR r1 SQL Mandatory #1: registry read entries must NEVER carry FOR SHARE / FOR UPDATE
            # (FOR SHARE requires UPDATE privilege on PG and breaks sv_trade read-only / non-tx callers).
            errors.append(f"read_entry_forbids_row_lock:{pair.domain}:{pair.statement_id}")
            continue

        lost = pg_missing_literals(pair, canonical_d1, canonical_pg)
        if lost:
            errors.append(f"pg_literal_missing:{pair.domain}:{pair.statement_id}:{','.join(lost)}")
            continue

        pattern_d1, sample_arities, d1_slots = _detect_catalog_dynamic_slots(canonical_d1)
        is_dynamic_tpl = bool(d1_slots)

        lock_val, lock_timeout = _resolve_lock_for_pair(pair, canonical_d1, lock_rules)
        target_domains = pair.domains if pair.domains else (pair.domain,)

        if is_dynamic_tpl:
            if has_numbered_placeholders(canonical_d1):
                errors.append(f"numbered_placeholder_in_dynamic_template:{pair.statement_id}")
                continue
            if has_sql_line_comment(pair.pg_sql):
                errors.append(f"pg_template_line_comment_forbidden:{pair.statement_id}")
                continue
            try:
                pg_segments, sample_total_d1, slot_base_starts = compile_pg_template(
                    canonical_d1, canonical_pg, sample_arities, d1_slots
                )
            except ValueError as exc:
                errors.append(f"template_compile_error:{pair.statement_id}:{exc}")
                continue
            pat_sha8 = sha8_of_canonical(pattern_d1)
            slot_kinds = [s["kind"] for s in d1_slots]
            slot_cols = [int(s["cols"]) for s in d1_slots]
            tpl_kind = (
                "in_list"
                if all(k == "in" for k in slot_kinds)
                else ("multi_row_values" if all(k == "values" for k in slot_kinds) else "mixed_dynamic")
            )

            for dom in target_domains:
                tkey = (dom, pattern_d1)
                existing = template_by_key.get(tkey)
                if existing is not None:
                    # Compare normalized rendered output at arity=1 to detect semantic conflicts even if sample arities differ!
                    ones = [1] * len(slot_kinds)
                    new_at_1, new_p_1 = render_pg_template(
                        pg_segments,
                        ones,
                        sample_arities=sample_arities,
                        slot_base_starts=slot_base_starts,
                        slot_cols=slot_cols,
                        sample_total_d1=sample_total_d1,
                    )
                    old_at_1, old_p_1 = render_pg_template(
                        existing["pg_segments"],
                        ones,
                        sample_arities=existing["sample_arities"],
                        slot_base_starts=existing["slot_base_starts"],
                        slot_cols=existing["slot_cols"],
                        sample_total_d1=existing["sample_total_d1"],
                    )
                    if (
                        _norm_pg_comma_ws(old_at_1) != _norm_pg_comma_ws(new_at_1)
                        or old_p_1 != new_p_1
                        or existing.get("lock") != lock_val
                        or existing["slot_kinds"] != slot_kinds
                        or existing["slot_cols"] != slot_cols
                    ):
                        errors.append(
                            f"conflicting_pg_template_mapping:{dom}:{pat_sha8}:"
                            f"{existing['statement_ids'][0]} vs {pair.statement_id}"
                        )
                        continue
                    if pair.statement_id and pair.statement_id not in existing["statement_ids"]:
                        existing["statement_ids"].append(pair.statement_id)
                    if pair.file and pair.file not in existing["source_files"]:
                        existing["source_files"].append(pair.file)
                    if pair.inventory_key and pair.inventory_key not in existing["inventory_keys"]:
                        existing["inventory_keys"].append(pair.inventory_key)
                    continue

                entry: dict[str, Any] = {
                    "template_id": f"{dom}:tpl:{pat_sha8}",
                    "kind": tpl_kind,
                    "domain": dom,
                    "direction": pair.direction,
                    "d1_pattern": pattern_d1,
                    "d1_sha8": pat_sha8,
                    "sample_d1_sql": pair.d1_sql,
                    "sample_pg_sql": pair.pg_sql,
                    "sample_arities": sample_arities,
                    "slot_base_starts": slot_base_starts,
                    "sample_total_d1": sample_total_d1,
                    "slot_kinds": slot_kinds,
                    "slot_cols": slot_cols,
                    "min_arity": 1,
                    "max_arity": pair.max_arity,
                    "pg_segments": pg_segments,
                    "statement_ids": [pair.statement_id] if pair.statement_id else [],
                    "inventory_keys": [pair.inventory_key] if pair.inventory_key else [],
                    "source_files": [pair.file] if pair.file else [],
                }
                if lock_val is not None:
                    entry["lock"] = lock_val
                if lock_timeout is not None:
                    entry["lock_timeout"] = lock_timeout
                template_by_key[tkey] = entry
            continue

        # Static entry (supports repeatable `?1`, `?2`, ... and SQLite system-introspection catalog rules)
        try:
            param_map, expected_params = _validate_param_map(pair, canonical_d1, canonical_pg)
        except AdapterUnservablePair as exc:
            unservable.append({
                "statement_id": pair.statement_id,
                "inventory_key": pair.inventory_key,
                "domains": list(target_domains),
                "file": pair.file,
                "reason": f"caller_must_bind_pg_params:{exc}",
            })
            continue
        except ValueError as exc:
            msg = str(exc)
            if "numbered_placeholder" in msg:
                errors.append(f"numbered_placeholder_invalid:{pair.statement_id}:{msg}")
            else:
                errors.append(msg)
            continue

        d1_sha8 = sha8_of_canonical(canonical_d1)

        for dom in target_domains:
            skey = (dom, canonical_d1)
            existing = static_by_key.get(skey)
            if existing is not None:
                existing_pg_canon = canonicalize_d1_sql(existing["pg_sql"])
                if existing_pg_canon != canonical_pg:
                    reconciled_pg = (
                        _reconcile_on_conflict_do_nothing(existing["pg_sql"], pair.pg_sql)
                        if existing.get("param_map") == param_map and existing.get("lock") == lock_val
                        else None
                    )
                    if reconciled_pg is not None:
                        existing["pg_sql"] = reconciled_pg
                    else:
                        errors.append(
                            f"conflicting_pg_sql_mapping:{dom}:{d1_sha8}:"
                            f"{existing['statement_ids'][0]} vs {pair.statement_id}"
                        )
                        continue
                elif (
                    existing.get("param_map") != param_map
                    or existing.get("lock") != lock_val
                ):
                    errors.append(
                        f"conflicting_pg_sql_mapping:{dom}:{d1_sha8}:"
                        f"{existing['statement_ids'][0]} vs {pair.statement_id}"
                    )
                    continue
                if pair.statement_id and pair.statement_id not in existing["statement_ids"]:
                    existing["statement_ids"].append(pair.statement_id)
                if pair.file and pair.file not in existing["source_files"]:
                    existing["source_files"].append(pair.file)
                if pair.inventory_key and pair.inventory_key not in existing["inventory_keys"]:
                    existing["inventory_keys"].append(pair.inventory_key)
                continue

            entry = {
                "d1_sql": pair.d1_sql,
                "canonical_d1_sql": canonical_d1,
                "d1_sha8": d1_sha8,
                "pg_sql": pair.pg_sql,
                "domain": dom,
                "direction": pair.direction,
                "expected_params": expected_params,
                "statement_ids": [pair.statement_id] if pair.statement_id else [],
                "inventory_keys": [pair.inventory_key] if pair.inventory_key else [],
                "source_files": [pair.file] if pair.file else [],
            }
            if lock_val is not None:
                entry["lock"] = lock_val
            if lock_timeout is not None:
                entry["lock_timeout"] = lock_timeout
            if param_map is not None:
                entry["param_map"] = param_map
            static_by_key[skey] = entry

    # Deduplicate arity-1 static entries that are already covered identically by a compiled dynamic template
    # (e.g. `::in1`, `::d1`, `::dates1`, `::statuses1`, `::stages1`, 1-row `VALUES` samples).
    for skey, sentry in list(static_by_key.items()):
        dom, canonical_d1 = skey
        pat, arities, slots = normalize_dynamic_d1_sql(canonical_d1)
        if not slots:
            continue
        tpl = template_by_key.get((dom, pat))
        if tpl is None:
            continue
        try:
            rendered_pg, rendered_expected = render_pg_template(
                tpl["pg_segments"],
                arities,
                sample_arities=tpl["sample_arities"],
                slot_base_starts=tpl["slot_base_starts"],
                slot_cols=tpl["slot_cols"],
                sample_total_d1=tpl["sample_total_d1"],
            )
        except ValueError:
            continue
        if (
            _norm_pg_comma_ws(rendered_pg) == _norm_pg_comma_ws(sentry["pg_sql"])
            and rendered_expected == sentry["expected_params"]
            and sentry.get("param_map") is None
            and tpl.get("lock") == sentry.get("lock")
        ):
            for sid in sentry.get("statement_ids") or ():
                if sid not in tpl["statement_ids"]:
                    tpl["statement_ids"].append(sid)
            for ik in sentry.get("inventory_keys") or ():
                if ik not in tpl["inventory_keys"]:
                    tpl["inventory_keys"].append(ik)
            for sf in sentry.get("source_files") or ():
                if sf not in tpl["source_files"]:
                    tpl["source_files"].append(sf)
            del static_by_key[skey]
        elif (
            (dom, tpl["d1_sha8"]) in _INTENTIONAL_ARITY1_ORDER_OVERRIDES
            and all(a == 1 for a in arities)
            and rendered_expected == sentry["expected_params"]
            and sentry.get("param_map") is None
            and tpl.get("lock") == sentry.get("lock")
            and re.sub(r"\b(?:ASC|DESC)\b", "DIR", _norm_pg_comma_ws(rendered_pg), flags=re.IGNORECASE)
            == re.sub(r"\b(?:ASC|DESC)\b", "DIR", _norm_pg_comma_ws(sentry["pg_sql"]), flags=re.IGNORECASE)
        ):
            # Intentional arity-1 tiebreaker override (allowlisted monitoring/chain.ts `dates === 1 ? 'ASC' : 'DESC'`):
            # keep static entry for arity=1 and narrow dynamic template to `min_arity=2`.
            tpl["min_arity"] = max(int(tpl.get("min_arity", 1)), 2)
        else:
            errors.append(
                f"conflicting_pg_static_vs_template:{dom}:{sentry['d1_sha8']}:"
                f"{sentry['statement_ids'][0] if sentry.get('statement_ids') else '?'} vs "
                f"{tpl['statement_ids'][0] if tpl.get('statement_ids') else '?'}"
            )

    # Compile explicit optional_where template specs
    compiled_opt_where: list[dict[str, Any]] = []
    seen_opt_ids: set[str] = set()
    for spec in opt_specs:
        if spec.template_id in seen_opt_ids:
            errors.append(f"duplicate_optional_where_template_id:{spec.template_id}")
            continue
        seen_opt_ids.add(spec.template_id)
        if (
            has_sql_line_comment(spec.base_pg)
            or has_sql_line_comment(spec.suffix_pg)
            or any(has_sql_line_comment(cl.pg_fragment) for cl in spec.optional_clauses)
        ):
            errors.append(f"pg_template_line_comment_forbidden:{spec.template_id}")
            continue
        base_d1 = canonicalize_d1_sql(spec.base_d1)
        base_pg = canonicalize_d1_sql(spec.base_pg)
        suffix_d1 = canonicalize_d1_sql(spec.suffix_d1)
        suffix_pg = canonicalize_d1_sql(spec.suffix_pg)
        clauses_out: list[dict[str, Any]] = []
        for cl in spec.optional_clauses:
            cd1 = canonicalize_d1_sql(cl.d1_fragment)
            cpg = canonicalize_d1_sql(cl.pg_fragment)
            clauses_out.append(
                {
                    "clause_id": cl.clause_id,
                    "d1_fragment": cd1,
                    "pg_fragment": cpg,
                }
            )
        ow_entry: dict[str, Any] = {
            "template_id": spec.template_id,
            "kind": "optional_where",
            "domain": spec.domain,
            "direction": spec.direction,
            "file": spec.file,
            "base_d1": base_d1,
            "base_pg": base_pg,
            "optional_clauses": clauses_out,
            "suffix_d1": suffix_d1,
            "suffix_pg": suffix_pg,
            "max_arity": spec.max_arity,
        }
        if spec.lock is not None:
            ow_entry["lock"] = spec.lock
        compiled_opt_where.append(ow_entry)

    static_list = sorted(static_by_key.values(), key=lambda e: (e["domain"], e["d1_sha8"], e["canonical_d1_sql"]))
    template_list = sorted(template_by_key.values(), key=lambda e: (e["domain"], e["d1_sha8"], e["d1_pattern"]))
    compiled_opt_where.sort(key=lambda e: (e["domain"], e["template_id"]))

    return RegistryBuildResult(
        static_entries=static_list,
        template_entries=template_list,
        optional_where_templates=compiled_opt_where,
        loaded_catalogs=loaded_catalogs,
        exempt_keys=exempt_keys,
        raw_pairs=pairs,
        errors=errors,
        unservable=unservable,
    )


# ---------------------------------------------------------------------------
# Direction 2: Production-constant fidelity verification
# ---------------------------------------------------------------------------


_JS_UNESCAPE_MAP = {
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "'": "'",
    '"': '"',
    "`": "`",
    "\\": "\\",
}


def _unescape_js_string(raw: str) -> str:
    if "\\" not in raw:
        return raw
    out: list[str] = []
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch == "\\" and i + 1 < n:
            nxt = raw[i + 1]
            if nxt in _JS_UNESCAPE_MAP:
                out.append(_JS_UNESCAPE_MAP[nxt])
                i += 2
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def _extract_ts_strings(text: str) -> list[str]:
    """Balanced TS/JS scanner that extracts quoted strings, template literals, and strings inside `${...}`."""
    out: list[str] = []
    n = len(text)

    def _scan(pos: int, stop_at_brace: bool = False) -> int:
        brace_depth = 0
        while pos < n:
            ch = text[pos]
            # Line comment
            if ch == "/" and pos + 1 < n and text[pos + 1] == "/":
                nl = text.find("\n", pos + 2)
                pos = n if nl < 0 else nl + 1
                continue
            # Block comment
            if ch == "/" and pos + 1 < n and text[pos + 1] == "*":
                end = text.find("*/", pos + 2)
                pos = n if end < 0 else end + 2
                continue
            # Skip simple JS regex literals (e.g. `/'/g`, `/[^a-z]/gi`) so quotes inside regexes
            # do not open bogus string literals and swallow the rest of the TS file.
            if ch == "/" and pos + 1 < n and text[pos + 1] not in ("/", "*", " ", "\t", "\n"):
                prev_non_ws = pos - 1
                while prev_non_ws >= 0 and text[prev_non_ws] in (" ", "\t", "\n", "\r"):
                    prev_non_ws -= 1
                if prev_non_ws < 0 or text[prev_non_ws] in ("(", ",", "=", ":", "[", "!", "&", "|", "?", ";", "{", "}"):
                    rpos = pos + 1
                    in_class = False
                    found_end = False
                    while rpos < n:
                        rc = text[rpos]
                        if rc == "\\" and rpos + 1 < n:
                            rpos += 2
                            continue
                        if rc == "\n":
                            break
                        if rc == "[":
                            in_class = True
                        elif rc == "]":
                            in_class = False
                        elif rc == "/" and not in_class:
                            rpos += 1
                            while rpos < n and text[rpos].isalpha():
                                rpos += 1
                            found_end = True
                            break
                        rpos += 1
                    if found_end:
                        pos = rpos
                        continue
            if stop_at_brace:
                if ch == "{":
                    brace_depth += 1
                    pos += 1
                    continue
                if ch == "}":
                    if brace_depth == 0:
                        return pos + 1
                    brace_depth -= 1
                    pos += 1
                    continue
            if ch in ("'", '"'):
                quote = ch
                start = pos + 1
                pos += 1
                while pos < n:
                    c2 = text[pos]
                    if c2 == "\\" and pos + 1 < n:
                        pos += 2
                        continue
                    if c2 == quote:
                        out.append(_unescape_js_string(text[start:pos]))
                        pos += 1
                        break
                    if c2 == "\n":
                        pos += 1
                        break
                    pos += 1
                continue
            if ch == "`":
                start = pos + 1
                pos += 1
                while pos < n:
                    c2 = text[pos]
                    if c2 == "\\" and pos + 1 < n:
                        pos += 2
                        continue
                    if c2 == "$" and pos + 1 < n and text[pos + 1] == "{":
                        pos = _scan(pos + 2, stop_at_brace=True)
                        continue
                    if c2 == "`":
                        out.append(_unescape_js_string(text[start:pos]))
                        pos += 1
                        break
                    pos += 1
                continue
            pos += 1
        return pos

    _scan(0, stop_at_brace=False)
    return out


_PY_WITH_NAME_JSON_RE = re.compile(r"with_name\(\s*['\"]([^'\"]+\.json)['\"]\s*\)")
_TS_REL_IMPORT_RE = re.compile(r"""from\s+['"](\.[^'"]+)['"]""")
_PY_LOCAL_IMPORT_RE = re.compile(r"from\s+(services\.[A-Za-z0-9_.]+)\s+import\b")
_REPLACE_ALL_RE = re.compile(r"""\.replace(?:All)?\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]\s*,\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]\s*\)""")
_FIDELITY_SQL_VERB_RE = re.compile(
    r"^(?:\$?\{[^}]+\}\s+)*(?:SELECT|WITH|INSERT|UPDATE|DELETE|REPLACE|PRAGMA)\b",
    re.IGNORECASE,
)


def _matches_fidelity_sql_start(raw_or_canon: str) -> bool:
    """Linear-time SQL start check (strips leading SQL comments without nested regex quantifiers)."""
    cleaned = _strip_sql_comments_outside_quotes(raw_or_canon).lstrip()
    return bool(_FIDELITY_SQL_VERB_RE.match(cleaned))
_STRING_REPLACE_CALL_RE = re.compile(
    r"""\.replace\(\s*(?:'([^'\\\n]{4,})'|"([^"\\\n]{4,})")\s*,\s*(?:'([^'\\\n]{4,})'|"([^"\\\n]{4,})")(?:\s*,\s*\d+)?\s*,?\s*\)"""
)


def _extract_file_production_sql_norms(repo_root: Path, rel_path: str) -> list[str]:
    """Extract normalized D1 SQL literals directly from a live production source file."""
    full = repo_root / rel_path
    if not full.is_file():
        return []
    text = full.read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_ts_sql_literals(text, rel_path)
        if rel_path.endswith((".ts", ".tsx", ".js", ".mjs"))
        else inv._extract_python_sql_literals(text, rel_path)
    )
    norms: list[str] = []
    seen: set[str] = set()

    def _add(raw_sql: str) -> None:
        if inv._is_pg_native_sql(raw_sql):
            return
        c = canonicalize_d1_sql(raw_sql)
        if c and c not in seen:
            seen.add(c)
            norms.append(c)

    for _fn, raw_sql in extracted:
        _add(raw_sql)

    # Also capture individual TS SQL strings, inline same-file & direct-import `const X = ...` SQL constants, & `DualSqlSpec.d1Sql`
    if rel_path.endswith((".ts", ".tsx", ".js", ".mjs")):
        ts_local_consts: dict[str, list[str]] = defaultdict(list)
        ts_const_sources = [text]
        for imp_rel in _resolve_direct_local_imports(repo_root, rel_path):
            imp_full = repo_root / imp_rel
            if imp_full.is_file():
                ts_const_sources.append(imp_full.read_text(encoding="utf-8-sig"))
        for src_txt in ts_const_sources:
            for cm in re.finditer(
                r"\b(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?::[^=\n]+)?=\s*(?:`([^`]*)`|'([^'\\\n]*)'|\"([^\"\\\n]*)\")",
                src_txt,
            ):
                val = cm.group(2) if cm.group(2) is not None else (cm.group(3) if cm.group(3) is not None else cm.group(4))
                if val is not None and not inv._is_pg_native_sql(val) and val not in ts_local_consts[cm.group(1)]:
                    ts_local_consts[cm.group(1)].append(val)
        # Also resolve simple 1-arg arrow SQL helpers like `const SLICE_COLUMNS = (sym: string) => \`...\``
        ts_local_helpers: dict[str, str] = {}
        for hm in re.finditer(
            r"\b(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*\([^)]*\)\s*=>\s*`([^`]*)`",
            text,
        ):
            if not inv._is_pg_native_sql(hm.group(2)):
                body = hm.group(2)
                for k, vals in ts_local_consts.items():
                    if f"${{{k}}}" in body and vals:
                        body = body.replace(f"${{{k}}}", vals[0])
                ts_local_helpers[hm.group(1)] = body

        def _expand_ts_consts(raw_s: str) -> list[str]:
            cands = [raw_s]
            # Expand helper calls first
            for hname, hbody in ts_local_helpers.items():
                if f"${{{hname}(" in raw_s:
                    cands = [
                        re.sub(rf"\$\{{\s*{re.escape(hname)}\([^}}]*\)\s*\}}", lambda _m, b=hbody: b, c)
                        for c in cands
                    ]
            # Expand variable references (supporting multiple same-named local consts like `const base` in 2 functions)
            var_names = [m.group(1) for m in re.finditer(r"\$\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}", cands[0])]
            for nm in dict.fromkeys(var_names):
                vals = ts_local_consts.get(nm)
                if not vals:
                    continue
                next_cands: list[str] = []
                for c in cands:
                    for v in vals[:4]:
                        next_cands.append(re.sub(rf"\$\{{\s*{re.escape(nm)}\s*\}}", lambda _m, val=v: val, c))
                cands = next_cands[:16]
            return cands

        for s in _extract_ts_strings(text):
            for cand in _expand_ts_consts(s):
                cs = canonicalize_d1_sql(cand)
                if len(cs) >= 12 and not inv._NON_SQL_PROSE_RE.match(cs) and (
                    inv._looks_like_sql(cand) or _matches_fidelity_sql_start(cand)
                ):
                    _add(cand)
        for hbody in ts_local_helpers.values():
            for cand in _expand_ts_consts(hbody):
                cs = canonicalize_d1_sql(cand)
                if len(cs) >= 12 and not inv._NON_SQL_PROSE_RE.match(cs) and _matches_fidelity_sql_start(cand):
                    _add(cand)
        if rel_path.endswith(".ts"):
            try:
                for spec in inv.pilot_cat.extract_ts_dual_sql_specs(rel_path, "execution", repo_root=repo_root):
                    _add(spec.d1_sql)
            except Exception:
                pass
    elif rel_path.endswith(".py"):
        # Capture sibling JSON SQL resources explicitly loaded via `Path(__file__).with_name('*.json')`
        for jm in _PY_WITH_NAME_JSON_RE.finditer(text):
            jpath = full.with_name(jm.group(1))
            if jpath.is_file():
                try:
                    jdata = json.loads(jpath.read_text(encoding="utf-8-sig"))
                except Exception:
                    jdata = None
                if isinstance(jdata, dict):
                    str_vals = {k: v for k, v in jdata.items() if isinstance(v, str)}
                    for val in str_vals.values():
                        _add(val)
                        # Resolve placeholder token substitutions like `.replace('__EV_FENCE__', _SQL['ev_fence_sql'])`
                        if "__" in val:
                            for rep_m in re.finditer(r"\.replace\(\s*['\"](__[A-Z0-9_]+__)['\"]\s*,\s*[^[]+\[\s*['\"]([^'\"]+)['\"]\s*\]\s*\)", text):
                                tok, key = rep_m.group(1), rep_m.group(2)
                                if tok in val and key in str_vals:
                                    _add(val.replace(tok, str_vals[key]))
        # Capture Python AST module-level string constants, f-strings, & DualSql(d1_sql=...) expressions
        try:
            tree = ast.parse(text, filename=rel_path)
            py_env: dict[str, str] = {}
            for stmt in tree.body:
                if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                    ev = inv.pilot_cat._eval_py_ast_str(stmt.value, py_env)
                    if ev is not None:
                        py_env[stmt.targets[0].id] = ev
                        _add(ev)
                elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
                    ev = inv.pilot_cat._eval_py_ast_str(stmt.value, py_env)
                    if ev is not None:
                        py_env[stmt.target.id] = ev
                        _add(ev)
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id == "DualSql"
                ):
                    for kw in node.keywords:
                        if kw.arg == "d1_sql":
                            ev = inv.pilot_cat._eval_py_ast_str(kw.value, py_env)
                            if ev is not None:
                                _add(ev)
                elif isinstance(node, ast.JoinedStr):
                    rendered = "".join(
                        v.value
                        if isinstance(v, ast.Constant) and isinstance(v.value, str)
                        else (
                            f"{{{v.value.id}}}"
                            if isinstance(v, ast.FormattedValue) and isinstance(v.value, ast.Name)
                            else "{EXPR}"
                        )
                        for v in node.values
                    )
                    cs = canonicalize_d1_sql(rendered)
                    parts_j = _split_template_markers(cs)
                    lit_len = sum(len(t.strip()) for is_m, t in parts_j if not is_m)
                    max_adj_m = 0
                    cur_adj_m = 0
                    for is_m, _t in parts_j:
                        if is_m:
                            cur_adj_m += 1
                            max_adj_m = max(max_adj_m, cur_adj_m)
                        else:
                            cur_adj_m = 0
                    if len(cs) >= 12 and lit_len >= 12 and max_adj_m < 3 and _matches_fidelity_sql_start(rendered):
                        _add(rendered)
        except SyntaxError:
            pass

    # Apply explicit same-file `.replace('old', 'new')` SQL derivations (e.g. windowed queries)
    rep_pairs = [
        (canonicalize_d1_sql(m.group(1) or m.group(2) or ""), canonicalize_d1_sql(m.group(3) or m.group(4) or ""))
        for m in _STRING_REPLACE_CALL_RE.finditer(text)
    ]
    if rep_pairs:
        for base_norm in list(norms):
            for old_s, new_s in rep_pairs:
                if old_s and old_s in base_norm:
                    _add(base_norm.replace(old_s, new_s, 1))

    return norms


# What one `{...}` / `${...}` may stand for directly without fragment composition:
#   - a single SQL identifier (optionally quoted or dotted), or comma-separated identifiers (`col1,col2`)
#   - a numeric constant (`36`, `4096`) or ISO date literal (`2026-10-01`)
#   - a runtime `?` or `(?, ?)` placeholder list (which triggers F2 when registered as static!)
_MARKER_IDENT_RE = re.compile(r'"?[A-Za-z_][A-Za-z0-9_.]*"?')
_MARKER_SCALAR_RE = re.compile(
    r'"?[A-Za-z_][A-Za-z0-9_.]*"?(?:\s*,\s*"?[A-Za-z_][A-Za-z0-9_.]*"?)*'
    r"|'[^']+'(?:\s*,\s*'[^']+')*"
    r"|\(\s*\d+(?:\.\d+)?\s*\)(?:\s*,\s*\(\s*\d+(?:\.\d+)?\s*\))*"
    r"|\d+(?:\.\d+)?"
    r"|\d{4}-\d{2}-\d{2}"
    r"|[A-Za-z0-9_-]{8,}"
)
_SINGLE_ROW_INSERT_RE = re.compile(
    r"^INSERT(?:\s+OR\s+\w+)?\s+INTO\s+\S+\s*\(([^()]+)\)\s*VALUES\s*\(([^()]+)\)",
    re.IGNORECASE,
)
_MARKER_PLACEHOLDERS_RE = re.compile(
    r"\?(?:\s*,\s*\?)*|\(\s*\?(?:\s*,\s*\?)*\s*\)(?:\s*,\s*\(\s*\?(?:\s*,\s*\?)*\s*\))*"
)


_TS_SCALAR_CONST_RE = re.compile(
    r"""\bconst\s+([A-Za-z_]\w*)\s*(?::[^=\n]+)?=\s*(?:(\d[\d_]*(?:\.\d+)?)|'([^'\\\n]*)'|"([^"\\\n]*)")\s*(?:as\s+const\s*)?(?=[;\n]|$)"""
)
_MARKER_NAME_RE = re.compile(r"\$?\{\s*([A-Za-z_]\w*)\s*\}")


class SourceScalars:
    """What `${NAME}` may stand for: the literal bound to NAME, else only tokens written in the production source."""

    def __init__(
        self,
        repo_root: Path,
        rel_path: str,
        *,
        text_cache: dict[str, str] | None = None,
        consts_cache: dict[str, dict[str, set[str]]] | None = None,
        imports_cache: dict[str, list[str]] | None = None,
    ) -> None:
        self.consts: dict[str, set[str]] = {}
        texts: list[str] = []
        if imports_cache is not None and rel_path in imports_cache:
            direct_imports = imports_cache[rel_path]
        else:
            direct_imports = _resolve_direct_local_imports(repo_root, rel_path)
            if imports_cache is not None:
                imports_cache[rel_path] = direct_imports
        for rel in [rel_path, *direct_imports]:
            if text_cache is not None and rel in text_cache:
                text = text_cache[rel]
            else:
                text = (repo_root / rel).read_text(encoding="utf-8-sig")
                if text_cache is not None:
                    text_cache[rel] = text
            texts.append(text)
            if consts_cache is not None and rel in consts_cache:
                f_consts = consts_cache[rel]
            else:
                f_consts = self._file_consts(rel, text)
                if consts_cache is not None:
                    consts_cache[rel] = f_consts
            for name, values in f_consts.items():
                self.consts.setdefault(name, values)  # the file itself wins over its imports
        self.text = "\n".join(texts)
        self.computed_numbers = rel_path in COMPUTED_NUMBER_FILES
        # `{NAME + 2}` / `${NAME * 2}`: arithmetic of one plain constant and one number
        self.derived: set[str] = set()
        for name, op, num in re.findall(r"\{\s*([A-Za-z_]\w*)\s*([+\-*])\s*(\d+)\s*\}", self.text):
            for value in self.consts.get(name, ()):
                if value.isdigit():
                    a, b = int(value), int(num)
                    self.derived.add(str(a + b if op == "+" else a - b if op == "-" else a * b))
        self.joiners = {j for j in ("AND", "OR") if re.search(rf"""['"`]\s*{j}\s*['"`]""", self.text)}

    @staticmethod
    def _file_consts(rel: str, text: str) -> dict[str, set[str]]:
        out: dict[str, set[str]] = defaultdict(set)
        if rel.endswith(".py"):
            unknown: set[str] = set()
            for node in ast.walk(ast.parse(text, filename=rel)):
                if isinstance(node, (ast.Assign, ast.AnnAssign)):
                    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                    for tgt in targets:
                        if not isinstance(tgt, ast.Name):
                            continue
                        val = node.value
                        if isinstance(val, ast.Constant) and type(val.value) in (str, int, float):
                            out[tgt.id].add(canonicalize_d1_sql(str(val.value)))
                        else:
                            unknown.add(tgt.id)
                elif isinstance(node, ast.arg):
                    unknown.add(node.arg)
                elif isinstance(node, (ast.For, ast.comprehension)) and isinstance(node.target, ast.Name):
                    unknown.add(node.target.id)
                elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
                    unknown.add(node.target.id)
            return {k: v for k, v in out.items() if k not in unknown}
        for m in _TS_SCALAR_CONST_RE.finditer(text):
            num, sq, dq = m.group(2), m.group(3), m.group(4)
            out[m.group(1)].add(num.replace("_", "") if num else canonicalize_d1_sql(sq if sq is not None else dq or ""))
        # A name that is also bound to something else (ternary, parameter, ...) is not a plain constant.
        return {
            k: v for k, v in out.items()
            if len(re.findall(rf"\b(?:const|let|var)\s+{k}\b", text)) == len(
                [1 for m in _TS_SCALAR_CONST_RE.finditer(text) if m.group(1) == k]
            ) and not re.search(rf"[(,]\s*{k}\s*\??\s*:", text)
        }

    def const_ok(self, marker: str, value: str) -> bool | None:
        """True/False when `marker` names a plain constant, None when it does not."""
        m = _MARKER_NAME_RE.fullmatch(marker)
        allowed = self.consts.get(m.group(1)) if m else None
        return None if allowed is None else value in allowed

    def tokens_in_source(self, value: str) -> bool:
        if value in self.derived or (self.computed_numbers and value.isdigit()):
            return True
        has_json_quote = "json_quote(" in self.text
        for raw_tok in value.split(","):
            tok = raw_tok.strip().strip('"').strip("'").strip("()").strip()
            if not tok:
                continue
            if has_json_quote and tok.isdigit():
                continue
            if re.fullmatch(r"__o\d+", tok) and "__o" in self.text:
                continue
            # Split compound tokens like `t."col"` or `catboost::challenger`
            sub_parts = [
                p.strip('"').strip("'")
                for seg in tok.split("::")
                for p in seg.split(".")
                if p.strip('"').strip("'")
            ]
            for part in sub_parts:
                if len(part) == 1 and part.isalpha():
                    continue
                if not re.search(rf"(?<![\w.]){re.escape(part)}(?!\w)", self.text):
                    return False
        return True


@functools.lru_cache(maxsize=65536)
def _marker_texts(literal: str) -> tuple[str, ...]:
    return tuple(txt for is_m, txt in _split_template_markers(literal) if is_m)


@functools.lru_cache(maxsize=65536)
def _split_template_markers(literal: str) -> tuple[tuple[bool, str], ...]:
    """Split `literal` into `(is_marker, text)` chunks, supporting nested braces inside `${...}`."""
    parts: list[tuple[bool, str]] = []
    buf: list[str] = []
    i = 0
    n = len(literal)
    while i < n:
        if literal[i] == "$" and i + 1 < n and literal[i + 1] == "{":
            # Scan balanced `${...}`
            j = i + 2
            depth = 1
            in_q: str | None = None
            while j < n and depth > 0:
                ch = literal[j]
                if in_q is not None:
                    if ch == "\\" and j + 1 < n:
                        j += 2
                        continue
                    if ch == in_q:
                        in_q = None
                    j += 1
                    continue
                if ch in ("'", '"', "`"):
                    in_q = ch
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                j += 1
            if depth == 0:
                if buf:
                    parts.append((False, "".join(buf)))
                    buf = []
                parts.append((True, literal[i:j]))
                i = j
                continue
        if literal[i] == "{" and i + 1 < n and (literal[i + 1].isalpha() or literal[i + 1] == "_"):
            end = literal.find("}", i + 2)
            if end > i + 1 and "\n" not in literal[i:end]:
                if buf:
                    parts.append((False, "".join(buf)))
                    buf = []
                parts.append((True, literal[i : end + 1]))
                i = end + 1
                continue
        buf.append(literal[i])
        i += 1
    if buf:
        parts.append((False, "".join(buf)))
    return tuple(parts)


@functools.lru_cache(maxsize=65536)
def _has_template_marker(literal: str) -> bool:
    return any(is_m for is_m, _ in _split_template_markers(literal))


def _extract_file_string_fragments(repo_root: Path, rel_path: str) -> list[str]:
    """Every string literal of a production file (canonicalized), longest first: the only text it can compose."""
    full = repo_root / rel_path
    if not full.is_file():
        return []
    text = full.read_text(encoding="utf-8-sig")
    raw: list[str] = []
    if rel_path.endswith(".py"):
        for node in ast.walk(ast.parse(text, filename=rel_path)):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                raw.append(node.value)
            elif isinstance(node, ast.JoinedStr):
                raw.append("".join(v.value if isinstance(v, ast.Constant) else "{EXPR}" for v in node.values))
    else:
        raw.extend(_extract_ts_strings(text))
        # Capture `.replace('?', `'${...}'`)` inlined-predicate helpers (e.g. matrixRunSummaryUsableInline)
        if re.search(r"""\.replace\(\s*['"]\?['"]\s*,\s*`'\$\{[^}]+\}'`\s*\)""", text):
            raw.extend(s.replace("?", "'${EXPR}'") for s in list(raw) if "?" in s and "${" in s)
    out = {canonicalize_d1_sql(r) for r in raw if not inv._is_pg_native_sql(r)}
    return sorted((f for f in out if len(f) >= 2), key=len, reverse=True)


def _resolve_direct_local_imports(repo_root: Path, rel_path: str) -> list[str]:
    """Resolve direct relative TS imports (`./...`) or local Python `services.*` imports for a file."""
    full = repo_root / rel_path
    if not full.is_file():
        return []
    text = full.read_text(encoding="utf-8-sig")
    imports: list[str] = []
    if rel_path.endswith((".ts", ".tsx", ".js", ".mjs")):
        for m in _TS_REL_IMPORT_RE.finditer(text):
            base = (full.parent / m.group(1)).resolve()
            for cand in (base, base.with_suffix(".ts"), base.with_suffix(".tsx"), base / "index.ts"):
                if cand.is_file():
                    try:
                        rel = cand.relative_to(repo_root.resolve()).as_posix()
                    except ValueError:
                        continue
                    if rel not in imports:
                        imports.append(rel)
                    break
    elif rel_path.endswith(".py"):
        for m in _PY_LOCAL_IMPORT_RE.finditer(text):
            mod_rel = "ml-controller/" + m.group(1).replace(".", "/") + ".py"
            if (repo_root / mod_rel).is_file() and mod_rel not in imports:
                imports.append(mod_rel)
    return imports


@functools.lru_cache(maxsize=65536)
def _template_regex(literal: str, *, greedy: bool = False) -> str:
    """Compile a template literal into a regex whose markers allow optional empty clauses cleanly."""
    parts = _split_template_markers(literal)
    if not any(is_m for is_m, _ in parts):
        return re.escape(literal)

    cap = ".*" if greedy else ".*?"
    # Work on mutable copies of literal chunks so adjacent spaces around optional markers collapse cleanly
    chunks: list[list[Any]] = [[is_m, txt] for is_m, txt in parts]
    regex_parts: list[str] = []
    for idx, (is_m, txt) in enumerate(chunks):
        if not is_m:
            continue
        prev_is_lit = idx > 0 and not chunks[idx - 1][0]
        next_is_lit = idx + 1 < len(chunks) and not chunks[idx + 1][0]
        prev_space = prev_is_lit and chunks[idx - 1][1].endswith(" ")
        next_space = next_is_lit and chunks[idx + 1][1].startswith(" ")
        at_end = idx == len(chunks) - 1

        if prev_space and next_space:
            chunks[idx - 1][1] = chunks[idx - 1][1][:-1]
            chunks[idx + 1][1] = chunks[idx + 1][1][1:]
            chunks[idx][1] = rf"\s+(?:({cap})\s+)?"
        elif prev_space and at_end:
            chunks[idx - 1][1] = chunks[idx - 1][1][:-1]
            chunks[idx][1] = rf"(?:\s+({cap}))?"
        elif prev_space and not next_space:
            chunks[idx - 1][1] = chunks[idx - 1][1][:-1]
            chunks[idx][1] = rf"(?:\s+({cap})\s*|\s+)"
        elif not prev_space and next_space:
            chunks[idx + 1][1] = chunks[idx + 1][1][1:]
            chunks[idx][1] = rf"(?:\s*({cap}))?\s+"
        else:
            chunks[idx][1] = rf"({cap})"

    for is_m, txt in chunks:
        regex_parts.append(txt if is_m else re.escape(txt))
    # Collapse adjacent optional whitespace groups emitted when two markers are separated only by whitespace
    # (e.g. `?{EXPR} {upper_filter} AND` when both are empty must match a single space, not two).
    out_rx = "".join(regex_parts)
    out_rx = out_rx.replace(r"\s+(?:\s*(", r"(?:\s+(")
    out_rx = re.sub(r"\\s\+\\s\+", r"\\s+", out_rx)
    return out_rx


def _strip_fragment_joiner(rest: str, prev_frag_end: str, joiners: Iterable[str] = ("AND", "OR")) -> list[str]:
    """Return candidate next remainders after consuming a fragment (whitespace, `,`, `+`, `AND`/`OR`, or punctuation)."""
    if not rest:
        return [""]
    out: list[str] = []
    if rest[0] == " ":
        s = rest.lstrip(" ")
        out.append(s)
        su = s.upper()
        if "AND" in joiners and su.startswith("AND ") and len(s) > 4:
            out.append(s[4:].lstrip(" "))
        if "OR" in joiners and su.startswith("OR ") and len(s) > 3:
            out.append(s[3:].lstrip(" "))
        if s.startswith(","):
            out.append(s[1:].lstrip(" "))
        if s.startswith("+"):
            out.append(s[1:].lstrip(" "))
    elif rest[0] in (",", "+", "|"):
        out.append(rest[1:].lstrip(" "))
        if rest[0] == "," and len(rest) > 1:
            out.append(rest)
    elif rest[0] in ("(", ")", "=", ">", "<", ".", "'") or prev_frag_end in ("(", ")", ",", "=", ">", "<", ".", "'", "+"):
        out.append(rest.lstrip(" "))
    return out


def _built_from_fragments(
    text: str,
    fragments: list[str],
    *,
    depth: int = 0,
    max_depth: int = 3,
    allow_leading_and: bool = False,
    scalars: SourceScalars | None = None,
) -> bool:
    """True when `text` is composed strictly from string literals of the production file(s)."""
    start = text.strip()
    if not start:
        return True
    if depth > max_depth:
        return False

    todo: list[str] = [start]
    if allow_leading_and and start.upper().startswith("AND ") and len(start) > 4:
        todo.append(start[4:].lstrip(" "))
    if allow_leading_and and start.upper().endswith(" AND") and len(start) > 4:
        todo.append(start[:-4].rstrip(" "))
    if start.upper().startswith("WHERE ") and len(start) > 6:
        todo.append(start[6:].lstrip(" "))
    if start.startswith(","):
        todo.append(start[1:].lstrip(" "))
    seen: set[str] = set()
    budget = 2500
    joiners = ("AND", "OR") if scalars is None else scalars.joiners

    while todo and budget > 0:
        budget -= 1
        rest = todo.pop()
        if not rest:
            return True
        if rest in seen:
            continue
        seen.add(rest)

        # Strip wrapping parens around a valid fragment expression (e.g. `(${options.where})`)
        if rest.startswith("(") and len(rest) > 2:
            todo.append(rest[1:].lstrip(" "))
        if rest.startswith(")"):
            for nxt in _strip_fragment_joiner(rest[1:], ")", joiners):
                if len(nxt) < len(rest):
                    todo.append(nxt)

        for frag in fragments:
            if not frag:
                continue
            if _has_template_marker(frag):
                frag_parts = _split_template_markers(frag)
                # Reject degenerate wildcard template fragments (e.g. `{EXPR}{EXPR}`, `{EXPR}:{EXPR}`)
                # while keeping genuine SQL operator templates like `${key} IS ?` or `t.${identifier(c)}`.
                non_marker_lit = "".join(t for is_m, t in frag_parts if not is_m).strip()
                is_sql_op_frag = bool(
                    re.search(r"\b(?:IS|AS|IN|LIKE|AND|OR|NOT)\b|[=<>?]|json_extract\(", non_marker_lit, re.IGNORECASE)
                    and len(non_marker_lit) >= 3
                ) or non_marker_lit == "t."
                if not is_sql_op_frag and (
                    len(non_marker_lit) < 6 or len(re.findall(r"[A-Za-z0-9=<>?]", non_marker_lit)) < 2
                ):
                    continue
                # Anchor trailing markers to the next token delimiter so `... AS ${c}` consumes `id` before `,`
                if frag_parts and frag_parts[-1][0]:
                    base_rx = _template_regex(frag)
                    if base_rx.endswith(r"(?:\s+(.*?))?"):
                        rx = base_rx[: -len(r"(?:\s+(.*?))?")] + r"\s+([^\s,+)']+)"
                    elif base_rx.endswith("(.*?)"):
                        rx = base_rx[: -len("(.*?)")] + r"([^\s,+)']+)"
                    else:
                        rx = base_rx + r"(?=\s|,|\+|\)|$)"
                else:
                    rx = _template_regex(frag)
                try:
                    m = re.match(rx, rest, re.IGNORECASE)
                except re.error:
                    continue
                if m is None or m.end() == 0:
                    continue
                tail_after = rest[m.end() :]
                candidates = _strip_fragment_joiner(tail_after, rest[m.end() - 1], joiners)
                if not candidates:
                    continue
                # Ensure all inner markers are strictly empty, scalar, placeholders, or composed of fragments
                ok = True
                for marker, g in zip(_marker_texts(frag), m.groups()):
                    gv = (g or "").strip()
                    known = scalars.const_ok(marker, gv) if scalars else None
                    if known is False:
                        ok = False
                        break
                    if known or not gv or _MARKER_PLACEHOLDERS_RE.fullmatch(gv):
                        continue
                    if _MARKER_SCALAR_RE.fullmatch(gv) and (scalars is None or scalars.tokens_in_source(gv)):
                        continue
                    if len(gv) >= len(rest):
                        ok = False
                        break
                    if not _built_from_fragments(
                        gv, fragments, depth=depth + 1, max_depth=max_depth, allow_leading_and=True, scalars=scalars
                    ):
                        ok = False
                        break
                if ok:
                    for nxt in candidates:
                        if len(nxt) < len(rest):
                            todo.append(nxt)
            elif rest.startswith(frag):
                tail_after = rest[len(frag) :]
                for nxt in _strip_fragment_joiner(tail_after, frag[-1], joiners):
                    if len(nxt) < len(rest):
                        todo.append(nxt)
    return False


def _literal_chunks_appear_in_order(template_literal: str, target_canon: str) -> bool:
    """Fast O(N) pre-filter before running regex matching on multi-marker SQL templates."""
    hay = target_canon.lower()
    pos = 0
    for is_m, txt in _split_template_markers(template_literal):
        if is_m:
            continue
        needle = txt.strip().lower()
        if len(needle) < 2:
            continue
        idx = hay.find(needle, pos)
        if idx < 0:
            return False
        pos = idx + len(needle)
    return True


def _find_lit_at_depth(hay_l: str, needle: str, start: int, target_depth: int, cur_depth: int) -> int:
    """Find `needle` in `hay_l` starting at `start` at matching paren depth and word boundaries."""
    need_left_wb = needle[0].isalnum() or needle[0] == "_"
    need_right_wb = needle[-1].isalnum() or needle[-1] == "_"
    depth = cur_depth
    in_q: str | None = None
    n = len(hay_l)
    m = len(needle)
    i = start
    while i <= n - m:
        if in_q is None and depth == target_depth and hay_l.startswith(needle, i):
            left_ok = not need_left_wb or i == 0 or not (hay_l[i - 1].isalnum() or hay_l[i - 1] == "_")
            right_ok = not need_right_wb or (i + m) >= n or not (hay_l[i + m].isalnum() or hay_l[i + m] == "_")
            if left_ok and right_ok:
                return i
        ch = hay_l[i]
        if in_q is not None:
            if ch == in_q:
                if i + 1 < n and hay_l[i + 1] == in_q:
                    i += 2
                    continue
                in_q = None
        elif ch in ("'", '"'):
            in_q = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        i += 1
    return -1


def _paren_delta(s: str) -> int:
    d = 0
    in_q: str | None = None
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        if in_q is not None:
            if ch == in_q:
                if i + 1 < n and s[i + 1] == in_q:
                    i += 2
                    continue
                in_q = None
        elif ch in ("'", '"'):
            in_q = ch
        elif ch == "(":
            d += 1
        elif ch == ")":
            d -= 1
        i += 1
    return d


def _linear_template_match(template_literal: str, target_canon: str) -> list[str] | None:
    """O(N) non-backtracking, paren-depth & word-boundary aware template matcher for high-marker templates."""
    parts = _split_template_markers(template_literal)
    hay_l = target_canon.lower()
    captures: list[str] = []
    pos = 0
    depth = 0
    i = 0
    n_parts = len(parts)
    while i < n_parts:
        is_m, txt = parts[i]
        if not is_m:
            needle = txt.strip().lower()
            if needle:
                while pos < len(hay_l) and hay_l[pos] == " ":
                    pos += 1
                if not hay_l.startswith(needle, pos):
                    return None
                depth += _paren_delta(hay_l[pos : pos + len(needle)])
                pos += len(needle)
            i += 1
            continue
        # Marker: find next non-empty literal chunk (if any)
        j = i + 1
        next_lit = ""
        while j < n_parts:
            if not parts[j][0] and parts[j][1].strip():
                next_lit = parts[j][1].strip().lower()
                break
            j += 1
        if not next_lit:
            captures.append(target_canon[pos:].strip())
            pos = len(target_canon)
            i += 1
            while i < n_parts:
                if parts[i][0]:
                    captures.append("")
                i += 1
            break
        idx = _find_lit_at_depth(hay_l, next_lit, pos, depth, depth)
        if idx < 0:
            # Fallback for templates where a marker intentionally changes paren balance
            idx = hay_l.find(next_lit, pos)
            if idx < 0:
                return None
        captures.append(target_canon[pos:idx].strip())
        depth += _paren_delta(hay_l[pos:idx])
        pos = idx
        i += 1
        while i < j:
            if parts[i][0]:
                captures.append("")
            i += 1
    if target_canon[pos:].strip():
        return None
    return captures


_SQL_KEYWORDS_FOR_SOURCE_CHECK: frozenset[str] = frozenset({
    "select", "from", "where", "and", "or", "as", "is", "not", "null", "case", "when", "then",
    "else", "end", "in", "like", "coalesce", "length", "cast", "blob", "exists", "by", "order",
    "group", "having", "asc", "desc", "limit", "offset", "union", "all", "distinct", "join",
    "left", "right", "inner", "outer", "cross", "on", "set", "values", "into", "update", "delete",
    "insert", "with", "materialized", "recursive", "over", "partition", "sum", "count", "min",
    "max", "avg", "json", "json_extract", "json_valid", "json_type", "json_quote", "json_each",
    "json_set", "json_patch", "datetime", "date", "substr", "abs", "nullif", "real", "text",
    "integer", "bigint", "true", "false", "between", "indexed", "rowid", "value", "excluded",
    "current_timestamp", "returning", "conflict", "do", "nothing", "ignore", "replace",
})


def _marker_built_from_source_sql(
    marker_name: str,
    marker_val: str,
    scalars: SourceScalars | None,
    *,
    allow_composite: bool = False,
) -> bool:
    """Verify a programmatic `.map(...)` / helper SQL marker strictly against `scalars.text`.

    Every non-keyword SQL identifier, quoted string token, and numeric literal (except computed
    `json_quote` byte-length offsets) MUST appear in the production file or its direct imports,
    and boolean joiners (`AND`/`OR`) must match `scalars.joiners` when present.
    """
    if scalars is None or not marker_val:
        return False
    if not allow_composite:
        # Only allow for genuinely programmatic marker expressions (calls, `.map`, `.join`, property
        # accesses, or Python `{EXPR}` / helper vars) — never plain scalar constants.
        if not any(ch in marker_name for ch in ("(", ".", "[", "?", ":")) and marker_name not in (
            "{EXPR}", "{applied}", "{accepted}", "{predicate}", "{forecast_columns}", "${seek}",
        ):
            return False
    # Check boolean joiners strictly against source
    if re.search(r"\bOR\b", marker_val) and "OR" not in scalars.joiners and " OR " not in scalars.text:
        return False
    if re.search(r"\bAND\b", marker_val) and "AND" not in scalars.joiners and " AND " not in scalars.text:
        return False
    # Check every identifier token (splitting compound `__` aliases like `col__is_target`)
    has_json_quote = "json_quote(" in scalars.text
    for raw_tok in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", marker_val):
        parts = [p for p in raw_tok.split("__") if p] if "__" in raw_tok and not raw_tok.startswith("__") else [raw_tok]
        for tok in parts:
            tl = tok.lower()
            if tl in _SQL_KEYWORDS_FOR_SOURCE_CHECK or len(tok) <= 1:
                continue
            if re.fullmatch(r"__o\d+", tok) and "__o" in scalars.text:
                continue
            if not re.search(rf"(?<![\w.]){re.escape(tok)}(?!\w)", scalars.text):
                return False
    # Check every numeric literal (outside quoted JSON paths)
    no_quotes = _SQL_STRING_RE.sub(" ", marker_val)
    for num in _SQL_NUMBER_RE.findall(no_quotes):
        if has_json_quote and num.isdigit():
            continue
        if num in ("0", "1") and ("1=1" in scalars.text or "THEN 1" in scalars.text or "ELSE 0" in scalars.text):
            continue
        if not re.search(rf"(?<![\w.]){re.escape(num)}(?!\w)", scalars.text):
            return False
    return True


def _match_prod_literal(
    prod_norms: list[str],
    fragments: list[str],
    target_canon: str,
    *,
    extra_fragments: list[str] = (),  # type: ignore[assignment]
    scalars: SourceScalars | None = None,
) -> str | None:
    """How production spells `target_canon`: "exact", "placeholders" (a runtime `?` list), "composed", or None."""
    if target_canon in prod_norms:
        return "exact"

    combined_fragments = (
        sorted(set(fragments) | set(extra_fragments), key=len, reverse=True)
        if extra_fragments
        else fragments
    )

    def _check_markers(literal: str, markers: list[str | None], *, is_linear: bool = False) -> str | None:
        names = _marker_texts(literal)
        if scalars is not None:
            known = [scalars.const_ok(n, (g or "").strip()) for n, g in zip(names, markers)]
            if False in known:
                return None
            markers = [None if k else g for k, g in zip(known, markers)]
        placeholders = [
            g for g in markers if g is not None and g.strip() and _MARKER_PLACEHOLDERS_RE.fullmatch(g.strip())
        ]
        others = [
            (nm, g.strip())
            for nm, g in zip(names, markers)
            if g is not None
            and g.strip()
            and not _MARKER_PLACEHOLDERS_RE.fullmatch(g.strip())
            and not (
                _MARKER_SCALAR_RE.fullmatch(g.strip()) and (scalars is None or scalars.tokens_in_source(g.strip()))
            )
        ]
        for nm, text in others:
            if not _built_from_fragments(text, fragments, allow_leading_and=True, scalars=scalars):
                if not extra_fragments or not _built_from_fragments(
                    text, combined_fragments, allow_leading_and=True, scalars=scalars
                ):
                    if not _marker_built_from_source_sql(nm, text, scalars, allow_composite=is_linear):
                        return None
        if placeholders:
            # A single scalar `?` outside `IN (?)` / `VALUES (...)` (e.g. `< ${scan.upperBound}` where
            # `upperBound` is `'?'` vs `'min(?, ...)'`) is a single bind parameter, not a dynamic list.
            if (
                all(g.strip() == "?" for g in placeholders)
                and not _IN_Q_RE.search(target_canon)
                and not _VALUES_Q_RE.search(target_canon)
            ):
                return "composed"
            # A fixed-column single-row `INSERT INTO tbl (c1..cN) VALUES (v1..vN)` whose value count
            # matches the fixed column list is NOT a variable-arity dynamic query.
            m_ins = _SINGLE_ROW_INSERT_RE.match(target_canon)
            if m_ins is not None:
                n_cols = len([c for c in m_ins.group(1).split(",") if c.strip()])
                n_vals = len([v for v in m_ins.group(2).split(",") if v.strip()])
                if n_cols == n_vals and not _IN_Q_RE.search(target_canon):
                    return "composed"
            return "placeholders"
        return "composed"

    # Pass 1: exact template match (no appended tail) so trailing markers capture their full value
    for p in prod_norms:
        if not _has_template_marker(p):
            continue
        if not _literal_chunks_appear_in_order(p, target_canon):
            continue
        n_markers = len(_marker_texts(p))
        if n_markers > 6:
            caps = _linear_template_match(p, target_canon)
            if caps is not None:
                how = _check_markers(p, caps, is_linear=True)
                if how is not None:
                    return how
            continue
        for greedy in ((False, True) if n_markers <= 5 else (False,)):
            try:
                m = re.fullmatch(_template_regex(p, greedy=greedy), target_canon, re.IGNORECASE)
            except re.error:
                break
            if m is None:
                break
            how = _check_markers(p, list(m.groups()))
            if how is not None:
                return how

    # Pass 2: prefix + appended tail (`sql += ' WHERE ...'`); tail MUST come from same-file `fragments` ONLY!
    for p in prod_norms:
        has_marker = _has_template_marker(p)
        if not has_marker and not (len(p) >= 24 and target_canon.startswith(p)):
            continue
        if len(p) < 24:
            continue
        if has_marker and (len(_marker_texts(p)) > 5 or not _literal_chunks_appear_in_order(p, target_canon)):
            continue
        try:
            m = re.fullmatch(_template_regex(p) + r"((?:\s.*)?)", target_canon, re.IGNORECASE)
        except re.error:
            continue
        if m is None:
            continue
        *markers, tail = m.groups()
        if not _built_from_fragments(tail or "", fragments, scalars=scalars):
            if not extra_fragments or not _built_from_fragments(tail or "", combined_fragments, scalars=scalars):
                continue
        how = _check_markers(p, list(markers))
        if how is not None:
            return how

    return None


def _match_cte_wrapper_sql(
    repo_root: Path,
    rel_path: str,
    target_canon: str,
    norms: list[str],
    fragments: list[str],
    extra_fragments: list[str],
    scalars: SourceScalars | None = None,
) -> str | None:
    """Verify CTE wrapper SQL (`const query = cte + sql.replaceAll('src_tbl', 'cte_name')`) strictly."""
    full = repo_root / rel_path
    if not full.is_file():
        return None
    text = full.read_text(encoding="utf-8-sig")
    repls = _REPLACE_ALL_RE.findall(text)
    if not repls:
        return None
    combined_frags = sorted(set(fragments) | set(extra_fragments), key=len, reverse=True)
    stem = full.stem
    for src_tbl, dst_tbl in repls:
        cte_norms = [p for p in norms if p.upper().startswith(f"WITH {dst_tbl.upper()} AS")]
        if not cte_norms:
            continue
        for cte_p in cte_norms:
            try:
                m = re.match(_template_regex(cte_p) + r"\s+(SELECT\b.*)$", target_canon, re.IGNORECASE)
            except re.error:
                continue
            if m is None:
                continue
            *markers, body_sql = m.groups()
            ok = True
            for marker, g in zip(_marker_texts(cte_p), markers):
                gv = (g or "").strip()
                known = scalars.const_ok(marker, gv) if scalars else None
                if known is False:
                    ok = False
                    break
                if known or not gv or _MARKER_PLACEHOLDERS_RE.fullmatch(gv):
                    continue
                if _MARKER_SCALAR_RE.fullmatch(gv) and (scalars is None or scalars.tokens_in_source(gv)):
                    continue
                if not _built_from_fragments(gv, combined_frags, allow_leading_and=True, scalars=scalars):
                    ok = False
                    break
            if not ok:
                continue
            restored_body = re.sub(rf"\b{re.escape(dst_tbl)}\b", src_tbl, body_sql)
            # Body MUST exist in a live sibling module that imports this wrapper
            for sib in sorted(full.parent.glob(f"*{full.suffix}")):
                if sib == full:
                    continue
                sib_text = sib.read_text(encoding="utf-8-sig")
                if stem not in sib_text:
                    continue
                sib_rel = sib.relative_to(repo_root).as_posix()
                sib_norms = _extract_file_production_sql_norms(repo_root, sib_rel)
                if restored_body in sib_norms:
                    return "composed"
    return None


def verify_production_fidelity(
    repo_root: Path,
    result: RegistryBuildResult,
) -> list[str]:
    """Direction 2: Verify EVERY registry D1 SQL still exists in its live production file."""
    errors: list[str] = []
    file_cache: dict[str, tuple[list[str], list[str], list[str], SourceScalars]] = {}
    raw_frag_cache: dict[str, list[str]] = {}
    raw_imports_cache: dict[str, list[str]] = {}
    raw_text_cache: dict[str, str] = {}
    raw_consts_cache: dict[str, dict[str, set[str]]] = {}

    def _get_frags(rel: str) -> list[str]:
        if rel not in raw_frag_cache:
            raw_frag_cache[rel] = _extract_file_string_fragments(repo_root, rel)
        return raw_frag_cache[rel]

    def _get_imports(rel: str) -> list[str]:
        if rel not in raw_imports_cache:
            raw_imports_cache[rel] = _resolve_direct_local_imports(repo_root, rel)
        return raw_imports_cache[rel]

    def _get_file_data(rel_path: str) -> tuple[list[str], list[str], list[str], SourceScalars]:
        if rel_path not in file_cache:
            norms = _extract_file_production_sql_norms(repo_root, rel_path)
            frags = _get_frags(rel_path)
            imp_frags_set: set[str] = set()
            for imp_rel in _get_imports(rel_path):
                imp_frags_set.update(_get_frags(imp_rel))
            file_cache[rel_path] = (
                norms,
                frags,
                sorted(imp_frags_set, key=len, reverse=True),
                SourceScalars(
                    repo_root,
                    rel_path,
                    text_cache=raw_text_cache,
                    consts_cache=raw_consts_cache,
                    imports_cache=raw_imports_cache,
                ),
            )
        return file_cache[rel_path]

    sibling_caller_cache: dict[str, tuple[list[str], str]] = {}

    def _get_sibling_caller_data(rel_path: str) -> tuple[list[str], str]:
        if rel_path not in sibling_caller_cache:
            frags_set: set[str] = set()
            texts: list[str] = []
            full = repo_root / rel_path
            if full.is_file() and rel_path.endswith(".ts"):
                stem = full.stem
                for sib in sorted(full.parent.glob("*.ts")):
                    if sib == full or ".test." in sib.name:
                        continue
                    sib_rel = sib.relative_to(repo_root).as_posix()
                    if sib_rel in raw_text_cache:
                        stxt = raw_text_cache[sib_rel]
                    else:
                        stxt = sib.read_text(encoding="utf-8-sig")
                        raw_text_cache[sib_rel] = stxt
                    if stem in stxt:
                        texts.append(stxt)
                        frags_set.update(_get_frags(sib_rel))
                # For generic retention row helpers (`retentionExactRows.ts`), column/index names
                # come from `worker/domain-schemas/*.sql` via `PRAGMA table_info` / retention configs.
                if stem == "retentionExactRows":
                    schema_dir = repo_root / "worker" / "domain-schemas"
                    if schema_dir.is_dir():
                        for sp in sorted(schema_dir.glob("*.sql")):
                            texts.append(sp.read_text(encoding="utf-8-sig"))
            sibling_caller_cache[rel_path] = (sorted(frags_set, key=len, reverse=True), "\n".join(texts))
        return sibling_caller_cache[rel_path]

    def _match(rel_path: str, target_canon: str) -> str | None:
        norms, frags, imp_frags, scalars = _get_file_data(rel_path)
        how = _match_prod_literal(norms, frags, target_canon, extra_fragments=imp_frags, scalars=scalars)
        if how is not None:
            return how
        how = _match_cte_wrapper_sql(repo_root, rel_path, target_canon, norms, frags, imp_frags, scalars)
        if how is not None:
            return how
        sib_frags, sib_text = _get_sibling_caller_data(rel_path)
        if sib_frags or sib_text:
            sib_scalars = scalars
            if sib_text:
                sib_scalars = object.__new__(SourceScalars)
                sib_scalars.consts = scalars.consts
                sib_scalars.text = scalars.text + "\n" + sib_text
                sib_scalars.computed_numbers = scalars.computed_numbers
                sib_scalars.derived = scalars.derived
                sib_scalars.joiners = scalars.joiners | {
                    j for j in ("AND", "OR") if re.search(rf"""['"`]\s*{j}\s*['"`]""", sib_text)
                }
            return _match_prod_literal(
                norms,
                frags,
                target_canon,
                extra_fragments=sorted(set(imp_frags) | set(sib_frags), key=len, reverse=True),
                scalars=sib_scalars,
            )
        return None

    template_patterns_by_dom: set[tuple[str, str]] = {
        (t["domain"], t["d1_pattern"]) for t in result.template_entries
    }

    for entry in result.static_entries:
        files = entry.get("source_files") or []
        if not files:
            errors.append(f"registry_entry_missing_source_file:{entry['domain']}:{entry['d1_sha8']}")
            continue
        matched_any = False
        for rel in files:
            if not (repo_root / rel).is_file():
                errors.append(f"registry_source_file_missing:{rel}:{entry['d1_sha8']}")
                continue
            how = _match(rel, entry["canonical_d1_sql"])
            if how is not None:
                matched_any = True
                if how == "placeholders":
                    # An arity-1 static override paired with a compiled `min_arity>=2` dynamic template
                    # covers all runtime arities cleanly; flag only standalone static placeholder entries.
                    pat, _arities, _slots = normalize_dynamic_d1_sql(entry["canonical_d1_sql"])
                    if (entry["domain"], pat) not in template_patterns_by_dom:
                        errors.append(f"dynamic_sql_registered_as_static:{entry['domain']}:{entry['d1_sha8']}:{rel}")
                break
        if not matched_any:
            errors.append(
                f"ghost_registry_entry_not_in_production:{entry['domain']}:{entry['d1_sha8']}:{files[0]}"
            )

    for entry in result.template_entries:
        files = entry.get("source_files") or []
        if not files:
            errors.append(f"registry_template_missing_source_file:{entry['domain']}:{entry['d1_sha8']}")
            continue
        sample_canon = canonicalize_d1_sql(entry["sample_d1_sql"])
        matched_any = False
        for rel in files:
            if not (repo_root / rel).is_file():
                errors.append(f"registry_source_file_missing:{rel}:{entry['d1_sha8']}")
                continue
            if _match(rel, sample_canon) is not None:
                matched_any = True
                break
        if not matched_any:
            errors.append(
                f"ghost_registry_template_not_in_production:{entry['domain']}:{entry['d1_sha8']}:{files[0]}"
            )

    return errors


# ---------------------------------------------------------------------------
# Direction 3: Inventory Accounting & `missing` Report / Cutover Gate
# ---------------------------------------------------------------------------


# Offline CLI / backfill / audit / build scripts never executed by live Worker/Controller/ML-service runtime
# (Card #1044 Req #4: documented exemptions only; live production SQL is NEVER added here).
OFFLINE_TOOL_PREFIXES: tuple[str, ...] = (
    "tools/",
    "scripts/",
    "worker/scripts/",
    "ml-controller/scripts/",
    "ml-service/scripts/",
)

# Live runtime directory prefixes that MUST NEVER appear in OFFLINE_TOOL_PREFIXES (Card #1044 CR r1 M4).
_FORBIDDEN_LIVE_EXEMPT_PREFIXES: tuple[str, ...] = (
    "worker/src/",
    "ml-controller/services/",
    "ml-controller/routers/",
    "ml-controller/pg_mirror/",
    "ml-service/app/",
    "ml-service/modal_app.py",
    "frontend/",
    "shioaji-proxy/",
    "shioaji-research/",
)

# Structural markers proving a file in D1_ONLY_EXEMPT_FILES is a D1-only migration/control-plane/outbox file
# rather than a live business store (Card #1044 CR r1 M5).
_D1_ONLY_EXEMPT_SOURCE_MARKERS: tuple[str, ...] = (
    "d1MirrorOutboxDatabase",
    "monitoringPgMirrorOutboxDb",
    "data_domain_control_revisions",
    "data_domain_shadow",
    "data_domain_writer_epoch",
    "legacy_hot_data_retirement",
    "LEGACY_CONTROL_PLANE_TABLES",
    "shadow_backfill",
    "writer_epoch",
    "shadowManifest",
    "shadow_manifest",
    "data-domain-shadow-manifest",
)

_BUSINESS_PG_DOMAINS: frozenset[str] = frozenset({"core", "market", "execution", "paper", "research"})

# D1-only migration, shadow-backfill, writer-epoch, legacy-hot-retirement, and D1-pinned monitoring
# files that intentionally target D1 rather than Cloud SQL PG (pg-gap-1229.md §1(b), Card #1044 Req #4 & #5).
D1_ONLY_EXEMPT_FILES: dict[str, str] = {
    "worker/src/lib/dataDomainShadowBackfill.ts": "d1_only_migration_shadow_backfill: D1-to-PG shadow backfill source reader & D1 manifest",
    "worker/src/lib/dataDomainShadowBackfillDrain.ts": "d1_only_migration_shadow_backfill: D1-to-PG shadow backfill drain coordinator",
    "worker/src/lib/dataDomainControlTableParity.ts": "d1_only_migration_control_parity: D1-side control-table parity checker",
    "worker/src/lib/dataDomainShadowManifest.ts": "d1_only_migration_shadow_manifest: D1-side shadow manifest metadata",
    "worker/src/lib/dataDomainControlRevision.ts": "d1_only_migration_control_revision: D1 SQLite control-table revision trigger installer",
    "worker/src/lib/dataDomainWriterEpoch.ts": "d1_only_migration_writer_epoch: D1 SQLite writer-epoch trigger & quiescence control",
    "worker/src/lib/legacyHotDataRetirement.ts": "d1_only_legacy_hot_retirement: Post-cutover legacy D1 hot data retirement cleanup",
    "worker/src/monitoring/pgMirror.ts": "d1_pinned_monitoring_pg_mirror_outbox: Permanently pinned to OPS D1 outbox via monitoringPgMirrorOutboxDb() (Card #1044 Req #5)",
}


def _collect_live_deployed_tool_files(repo_root: Path) -> frozenset[str]:
    """Discover files under OFFLINE_TOOL_PREFIXES that are deployed or imported by live runtime services.

    Card #1044 CR r1 Mandatory #1: any file COPY'd/checked in Dockerfile*, imported by
    `ml-service/modal_app.py`, or imported by `ml-controller/services|routers` MUST NEVER
    be silently exempted by `OFFLINE_TOOL_PREFIXES`.
    """
    live: set[str] = set()

    def _add_if_exists(rel: str) -> None:
        norm = rel.strip().lstrip("./")
        if norm.startswith("app/"):
            norm = norm[4:]
        if norm and (repo_root / norm).is_file():
            live.add(norm)

    # 1. Top-level Dockerfiles (COPY sources, `test -f /app/...`, `from scripts.<m>`, `from tools.<m>`)
    for df in sorted(repo_root.glob("Dockerfile*")):
        if not df.is_file():
            continue
        text = df.read_text(encoding="utf-8", errors="ignore")
        for line in text.splitlines():
            tokens = line.strip().split()
            if tokens and tokens[0].upper() == "COPY":
                rest = [t for t in tokens[1:] if not t.startswith("--")]
                if len(rest) >= 2:
                    for src_tok in rest[:-1]:
                        _add_if_exists(src_tok)
            for m in re.finditer(r"test\s+-f\s+/app/([A-Za-z0-9_./-]+)", line):
                _add_if_exists(m.group(1))
            for m in re.finditer(r"\bfrom\s+(scripts|tools)\.([A-Za-z0-9_]+)\s+import\b", line):
                pkg, mod = m.group(1), m.group(2)
                _add_if_exists(f"{pkg}/{mod}.py")
                if pkg == "scripts":
                    _add_if_exists(f"ml-controller/scripts/{mod}.py")

    # 2. Python AST imports from ml-service/modal_app.py and ml-controller/services|routers
    py_roots: list[Path] = []
    modal_app = repo_root / "ml-service" / "modal_app.py"
    if modal_app.is_file():
        py_roots.append(modal_app)
    for sub in ("ml-controller/services", "ml-controller/routers"):
        sub_dir = repo_root / sub
        if sub_dir.is_dir():
            py_roots.extend(sorted(sub_dir.glob("*.py")))

    for py_path in py_roots:
        try:
            tree = ast.parse(py_path.read_text(encoding="utf-8-sig"))
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                mod = node.module
                if mod == "tools":
                    for alias in node.names:
                        _add_if_exists(f"tools/{alias.name}.py")
                elif mod.startswith("tools."):
                    _add_if_exists(f"tools/{mod.split('.', 1)[1].replace('.', '/')}.py")
                elif mod == "scripts":
                    for alias in node.names:
                        _add_if_exists(f"scripts/{alias.name}.py")
                        _add_if_exists(f"ml-controller/scripts/{alias.name}.py")
                        _add_if_exists(f"ml-service/scripts/{alias.name}.py")
                elif mod.startswith("scripts."):
                    tail = mod.split(".", 1)[1].replace(".", "/")
                    _add_if_exists(f"scripts/{tail}.py")
                    _add_if_exists(f"ml-controller/scripts/{tail}.py")
                    _add_if_exists(f"ml-service/scripts/{tail}.py")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.name
                    if name.startswith("tools."):
                        _add_if_exists(f"tools/{name.split('.', 1)[1].replace('.', '/')}.py")
                    elif name.startswith("scripts."):
                        tail = name.split(".", 1)[1].replace(".", "/")
                        _add_if_exists(f"scripts/{tail}.py")
                        _add_if_exists(f"ml-controller/scripts/{tail}.py")

    return frozenset(live)


def validate_exempt_configuration(
    repo_root: Path,
    result: RegistryBuildResult,
) -> list[str]:
    """Fail-closed guard against accidentally exempting live production code (Card #1044 CR r1 M4/M5)."""
    errors: list[str] = []
    for pref in OFFLINE_TOOL_PREFIXES:
        norm = pref.strip().lstrip("./")
        for forbidden in _FORBIDDEN_LIVE_EXEMPT_PREFIXES:
            if norm == forbidden or norm.startswith(forbidden) or forbidden.startswith(norm):
                errors.append(f"exempt_live_runtime_prefix:{pref}")
                break

    business_pg_files: set[str] = set()
    for entry in (*result.static_entries, *result.template_entries):
        if entry.get("domain") in _BUSINESS_PG_DOMAINS:
            for sf in entry.get("source_files") or ():
                business_pg_files.add(str(sf))

    for rel in sorted(D1_ONLY_EXEMPT_FILES):
        full = repo_root / rel
        if not full.is_file():
            errors.append(f"exempt_d1_only_file_missing:{rel}")
            continue
        if rel in business_pg_files:
            errors.append(f"exempt_d1_only_has_business_pg_entries:{rel}")
        text = full.read_text(encoding="utf-8-sig", errors="ignore")
        if not any(marker in text for marker in _D1_ONLY_EXEMPT_SOURCE_MARKERS):
            errors.append(f"exempt_d1_only_live_business_file:{rel}")

    return errors


# Explicit affected-domain overrides for `system_meta` statements whose file has no other concrete
# domain table references (or whose introspection targets a narrower domain than the file's other queries).
# Any `system_meta` / `multi_domain` statement not resolved here or via `stmt["domains"]` / same-file
# concrete domains fails closed to ALL `VALID_DOMAINS`.
SYSTEM_META_FILE_DOMAINS: dict[str, tuple[str, ...]] = {
    "ml-controller/services/native_paper_sandbox.py": ("paper",),
    "ml-controller/services/paired_nav_schema.py": ("learning",),
    "ml-controller/services/retention_history_keys.py": (
        "execution",
        "learning",
        "market",
        "ops",
        "paper",
        "research",
    ),
    "worker/src/lib/opsRunbook.ts": ("ops",),
    "worker/src/lib/pendingBuyStore.ts": ("paper",),
    "worker/src/lib/storageReadiness.ts": VALID_DOMAINS,
}


def _resolve_affected_domains(
    stmt: Mapping[str, Any],
    file_domains: Mapping[str, set[str]],
) -> tuple[str, ...]:
    """Return every concrete domain (`VALID_DOMAINS`) affected by an inventory statement.

    For `multi_domain` and `system_meta` statements, uses `stmt["domains"]` when present, then
    `SYSTEM_META_FILE_DOMAINS`, then concrete domains observed in the same file, failing closed
    to all `VALID_DOMAINS` if none can be narrowed.
    """
    dom = str(stmt.get("domain") or "unclassified")
    if dom in VALID_DOMAIN_SET:
        return (dom,)
    explicit = sorted({str(d) for d in (stmt.get("domains") or ()) if str(d) in VALID_DOMAIN_SET})
    if explicit:
        return tuple(explicit)
    rel = str(stmt.get("file") or "")
    if rel in SYSTEM_META_FILE_DOMAINS:
        return SYSTEM_META_FILE_DOMAINS[rel]
    inferred = sorted(d for d in file_domains.get(rel, ()) if d in VALID_DOMAIN_SET)
    if inferred:
        return tuple(inferred)
    return VALID_DOMAINS


def compute_inventory_accounting(
    repo_root: Path,
    result: RegistryBuildResult,
    *,
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Cross-check `all_sql_inventory.json` against the generated registry.

    Classifies every production statement as `registered`, `exempt` (with rationale), or `missing`.
    """
    inv_file = inventory_path or (repo_root / "scripts" / "cloudsql" / "all_sql_inventory.json")
    inventory = json.loads(inv_file.read_text(encoding="utf-8-sig"))
    statements: list[dict[str, Any]] = list(inventory.get("statements") or [])

    file_domains: dict[str, set[str]] = defaultdict(set)
    for stmt in statements:
        rel = str(stmt.get("file") or "")
        dom = str(stmt.get("domain") or "")
        if dom in VALID_DOMAIN_SET:
            file_domains[rel].add(dom)
        for d in stmt.get("domains") or ():
            if str(d) in VALID_DOMAIN_SET:
                file_domains[rel].add(str(d))

    # Build fast per-domain lookup maps from registry entries (Card #1044 CR r1 Mandatory #3:
    # multi-domain statements MUST be tracked per domain, never marking all domains covered from 1 domain).
    registered_domains_by_ik: dict[str, set[str]] = defaultdict(set)
    unservable_keys = {u["inventory_key"] for u in result.unservable if u["inventory_key"]}
    by_domain_file_d1: dict[tuple[str, str], list[str]] = defaultdict(list)
    exact_domain_file_d1: set[tuple[str, str, str]] = set()
    covered_files: set[str] = set()

    for entry in result.static_entries:
        edom = str(entry["domain"])
        for ik in entry.get("inventory_keys") or ():
            registered_domains_by_ik[ik].add(edom)
        c = entry["canonical_d1_sql"]
        for f in entry.get("source_files") or ():
            exact_domain_file_d1.add((edom, f, c))
            by_domain_file_d1[(edom, f)].append(c)
            covered_files.add(f)

    for entry in result.template_entries:
        edom = str(entry["domain"])
        for ik in entry.get("inventory_keys") or ():
            registered_domains_by_ik[ik].add(edom)
        c = canonicalize_d1_sql(entry["sample_d1_sql"])
        for f in entry.get("source_files") or ():
            exact_domain_file_d1.add((edom, f, c))
            by_domain_file_d1[(edom, f)].append(c)
            covered_files.add(f)

    # Pre-index per-domain lookup helpers for O(1) P0 fallback checks
    exact_by_dom: dict[str, set[tuple[str, str]]] = defaultdict(set)
    by_file_by_dom: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for edom, f, c in exact_domain_file_d1:
        exact_by_dom[edom].add((f, c))
    for (edom, f), c_list in by_domain_file_d1.items():
        by_file_by_dom[edom][f] = c_list

    live_deployed_tool_files = _collect_live_deployed_tool_files(repo_root)

    # Also build live-extracted SQL map per file only for files that have catalog coverage
    # so P0 entries (which have no explicit `inventory_key`) match 1:1 by exact statement_key -> raw SQL!
    stmt_key_to_canon: dict[str, str] = {}
    if covered_files:
        tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
        for rel in sorted(covered_files):
            full = repo_root / rel
            if not full.is_file():
                continue
            txt = full.read_text(encoding="utf-8-sig")
            extracted = (
                inv._extract_ts_sql_literals(txt, rel)
                if rel.endswith((".ts", ".tsx", ".js", ".mjs"))
                else inv._extract_python_sql_literals(txt, rel)
            )
            occ: dict[tuple[str, str, str, str], int] = defaultdict(int)
            for fn_name, raw_sql in extracted:
                if inv._is_pg_native_sql(raw_sql):
                    continue
                norm = inv._normalize_sql_whitespace(raw_sql)
                if len(norm) < 12:
                    continue
                direction, verb = inv._determine_direction_and_verb(norm)
                dom, _, _, _ = inv._extract_tables_and_domains(rel, norm, tables_by_domain, domains_by_table)
                if dom in ("non_domain_allowlisted", "unclassified"):
                    continue
                sig_base = (rel, fn_name, direction, norm)
                idx = occ[sig_base]
                occ[sig_base] += 1
                digest = hashlib.sha256(
                    f"{rel}|{fn_name}|{direction}|{verb}|{norm}|{idx}".encode("utf-8")
                ).hexdigest()[:16]
                stmt_key_to_canon[f"{dom}:{direction}:{digest}"] = canonicalize_d1_sql(raw_sql)

    def _new_bucket() -> dict[str, Any]:
        return {
            "total": 0,
            "registered": 0,
            "exempt": 0,
            "missing": 0,
            "shared_missing": 0,
            "effective_missing": 0,
            "locked_writes": 0,
            "missing_statements": [],
            "shared_missing_statements": [],
            "exempt_statements": [],
            "locked_write_statements": [],
        }

    def _is_covered_for_domain(target_dom: str, skey: str, rel: str) -> bool:
        if skey in unservable_keys:
            return False
        if target_dom in registered_domains_by_ik.get(skey, ()):
            return True
        if skey in stmt_key_to_canon:
            canon = stmt_key_to_canon[skey]
            dom_exact = exact_by_dom.get(target_dom, set())
            dom_by_file = by_file_by_dom.get(target_dom, {})
            if (rel, canon) in dom_exact or inv._is_in_verified_catalog(rel, canon, dom_exact, dom_by_file):
                return True
        return False

    by_domain: dict[str, dict[str, Any]] = {}
    total_registered = 0
    total_exempt = 0
    total_missing = 0
    migrated_regressions: list[str] = []

    for stmt in statements:
        dom = str(stmt.get("domain") or "unclassified")
        skey = str(stmt["statement_key"])
        rel = str(stmt["file"])
        pg_status = str(stmt.get("pg_native_status") or "pending")

        bucket = by_domain.setdefault(dom, _new_bucket())
        bucket["total"] += 1

        affected_domains = _resolve_affected_domains(stmt, file_domains)
        if skey in unservable_keys:
            pg_status = "adapter_unservable"

        if dom in VALID_DOMAIN_SET:
            is_fully_registered = _is_covered_for_domain(dom, skey, rel)
            missing_domains = [] if is_fully_registered else [dom]
        else:
            covered_domains = [d for d in affected_domains if _is_covered_for_domain(d, skey, rel)]
            missing_domains = [d for d in affected_domains if d not in covered_domains]
            is_fully_registered = bool(affected_domains) and len(missing_domains) == 0

        if is_fully_registered:
            bucket["registered"] += 1
            total_registered += 1
            continue

        exempt_reason: str | None = None
        if skey in result.exempt_keys:
            exempt_reason = result.exempt_keys[skey]
        elif pg_status == "offline_tool_exempt" and rel not in live_deployed_tool_files:
            exempt_reason = str(stmt.get("lock_rationale") or "offline_tool_exempt")
        elif rel in D1_ONLY_EXEMPT_FILES:
            exempt_reason = D1_ONLY_EXEMPT_FILES[rel]
        elif rel.startswith(OFFLINE_TOOL_PREFIXES) and rel not in live_deployed_tool_files:
            exempt_reason = f"offline_tool_script_exempt:{rel.split('/', 1)[0]}"

        if exempt_reason:
            bucket["exempt"] += 1
            bucket["exempt_statements"].append(
                {
                    "statement_key": skey,
                    "file": rel,
                    "function": stmt.get("function"),
                    "reason": exempt_reason,
                }
            )
            total_exempt += 1
            continue

        missing_rec = {
            "statement_key": skey,
            "source_domain": dom,
            "affected_domains": list(affected_domains),
            "missing_domains": list(missing_domains),
            "file": rel,
            "function": stmt.get("function"),
            "direction": stmt.get("direction"),
            "dynamic": bool(stmt.get("dynamic")),
        }
        bucket["missing"] += 1
        bucket["missing_statements"].append(missing_rec)
        if dom in ("multi_domain", "system_meta"):
            for target_dom in missing_domains:
                target_bucket = by_domain.setdefault(target_dom, _new_bucket())
                target_bucket["shared_missing"] += 1
                target_bucket["shared_missing_statements"].append(missing_rec)
        total_missing += 1
        if pg_status == "migrated_verified":
            migrated_regressions.append(f"migrated_statement_missing_from_registry:{skey}:{rel}")

    # Card #1044 SA #2: count advisory-locked writes (rejected at runtime with `pg_lock_required`
    # until wrapped in Card #1009 / PR #983 transaction wrappers) separately per domain.
    total_locked_writes = 0
    for entry in (*result.static_entries, *result.template_entries):
        lock_str = str(entry.get("lock") or "")
        if entry.get("direction") == "write" and "advisory" in lock_str.lower():
            edom = str(entry["domain"])
            target_bucket = by_domain.setdefault(edom, _new_bucket())
            target_bucket["locked_writes"] += 1
            target_bucket["locked_write_statements"].append(
                {
                    "statement_id": (entry.get("statement_ids") or ["?"])[0],
                    "d1_sha8": entry.get("d1_sha8"),
                    "source_files": list(entry.get("source_files") or ()),
                    "lock": lock_str,
                }
            )
            total_locked_writes += 1

    for dom_bucket in by_domain.values():
        dom_bucket["effective_missing"] = dom_bucket["missing"] + dom_bucket["shared_missing"]

    return {
        "schema_version": SCHEMA_VERSION,
        "total_statements": len(statements),
        "registered": total_registered,
        "exempt": total_exempt,
        "missing": total_missing,
        "locked_writes": total_locked_writes,
        "live_deployed_tool_files": sorted(live_deployed_tool_files),
        "migrated_regressions": migrated_regressions,
        "unservable": result.unservable,
        "by_domain": {k: by_domain[k] for k in sorted(by_domain)},
    }


# ---------------------------------------------------------------------------
# Code Generation: JSON + TypeScript (Single-File and Per-Domain Split Mode)
# ---------------------------------------------------------------------------


def build_json_payload(result: RegistryBuildResult) -> dict[str, Any]:
    """Build deterministic JSON payload for `ml-controller/services/generated/pg_sql_registry.json`."""
    static_out: list[dict[str, Any]] = []
    for e in result.static_entries:
        row: dict[str, Any] = {
            "d1_sql": e["d1_sql"],
            "d1_sha8": e["d1_sha8"],
            "pg_sql": e["pg_sql"],
            "domain": e["domain"],
            "direction": e["direction"],
            "expected_params": e["expected_params"],
            "source_files": e["source_files"],
            "statement_ids": e["statement_ids"],
        }
        if e.get("lock") is not None:
            row["lock"] = e["lock"]
        if e.get("lock_timeout") is not None:
            row["lock_timeout"] = e["lock_timeout"]
        if e.get("param_map") is not None:
            row["param_map"] = e["param_map"]
        static_out.append(row)

    templates_out: list[dict[str, Any]] = []
    for t in result.template_entries:
        row = {
            "template_id": t["template_id"],
            "kind": t["kind"],
            "domain": t["domain"],
            "direction": t["direction"],
            "d1_pattern": t["d1_pattern"],
            "d1_sha8": t["d1_sha8"],
            "sample_d1_sql": t["sample_d1_sql"],
            "sample_arities": t["sample_arities"],
            "slot_base_starts": t["slot_base_starts"],
            "sample_total_d1": t["sample_total_d1"],
            "slot_kinds": t["slot_kinds"],
            "slot_cols": t["slot_cols"],
            "min_arity": t["min_arity"],
            "max_arity": t["max_arity"],
            "pg_segments": t["pg_segments"],
            "source_files": t["source_files"],
            "statement_ids": t["statement_ids"],
        }
        if t.get("lock") is not None:
            row["lock"] = t["lock"]
        if t.get("lock_timeout") is not None:
            row["lock_timeout"] = t["lock_timeout"]
        templates_out.append(row)

    return {
        "schema_version": SCHEMA_VERSION,
        "spec_ref": SPEC_REF,
        "loaded_catalogs": result.loaded_catalogs,
        "counts": {
            "static": len(static_out),
            "templates": len(templates_out),
            "optional_where_templates": len(result.optional_where_templates),
        },
        "static": static_out,
        "templates": templates_out,
        "optional_where_templates": result.optional_where_templates,
    }


def render_json_text(result: RegistryBuildResult) -> str:
    return json.dumps(build_json_payload(result), indent=2, ensure_ascii=False) + "\n"


_TS_RUNTIME_HEADER = """/* eslint-disable */
// AUTO-GENERATED by scripts/cloudsql/build_pg_sql_registry.py — DO NOT EDIT BY HAND.
// SPEC: output/cloudsql-wiring-20261227/SPEC.md §1, §2, §3 (Card #988 W2).

import type { DataDomain } from '../lib/dataDomainRegistry'

export type SqlDirection = 'read' | 'write'

export type PgTemplateSegment =
  | string
  | number
  | readonly ['in', number, string]
  | readonly ['values', number, number, readonly string[]]

export interface PgSqlStaticEntry {
  readonly d1_sql: string
  readonly d1_sha8: string
  readonly pg_sql: string
  readonly domain: DataDomain
  readonly direction: SqlDirection
  readonly expected_params: number
  readonly lock?: string
  readonly lock_timeout?: string
  readonly param_map?: readonly number[]
}

export interface PgSqlTemplateEntry {
  readonly template_id: string
  readonly kind: 'in_list' | 'multi_row_values' | 'mixed_dynamic'
  readonly domain: DataDomain
  readonly direction: SqlDirection
  readonly d1_pattern: string
  readonly d1_sha8: string
  readonly sample_arities: readonly number[]
  readonly slot_base_starts: readonly number[]
  readonly sample_total_d1: number
  readonly slot_kinds: readonly ('in' | 'values')[]
  readonly slot_cols: readonly number[]
  readonly min_arity: number
  readonly max_arity: number
  readonly pg_segments: readonly PgTemplateSegment[]
  readonly lock?: string
  readonly lock_timeout?: string
}

export interface OptionalWhereClauseEntry {
  readonly clause_id: string
  readonly d1_fragment: string
  readonly pg_fragment: string
}

export interface PgSqlOptionalWhereTemplateEntry {
  readonly template_id: string
  readonly kind: 'optional_where'
  readonly domain: DataDomain
  readonly direction: SqlDirection
  readonly base_d1: string
  readonly base_pg: string
  readonly optional_clauses: readonly OptionalWhereClauseEntry[]
  readonly suffix_d1: string
  readonly suffix_pg: string
  readonly max_arity: number
  readonly lock?: string
}

export interface DomainRegistryChunk {
  readonly domain: DataDomain
  readonly staticEntries: Readonly<Record<string, PgSqlStaticEntry>>
  readonly templates: Readonly<Record<string, PgSqlTemplateEntry>>
  readonly optionalWhere: readonly PgSqlOptionalWhereTemplateEntry[]
}

export interface PgSqlLookupResult {
  readonly kind: 'static' | 'template' | 'optional_where'
  readonly domain: DataDomain
  readonly direction: SqlDirection
  readonly d1Sha8: string
  readonly pgSql: string
  readonly expectedParams: number
  readonly params?: readonly unknown[]
  readonly paramMap?: readonly number[]
  readonly lock?: string
  readonly lockTimeout?: string
  readonly templateId?: string
  readonly arities?: readonly number[]
}

export type PgSqlRegistryErrorCode =
  | 'pg_sql_missing'
  | 'pg_sql_template_arity_out_of_range'
  | 'pg_sql_param_count_mismatch'
  | 'pg_sql_domain_not_loaded'

/**
 * Sanitized fail-closed error (SPEC §1, §2):
 * NEVER contains raw SQL, bound parameter values, or connection strings.
 *
 * Caller guard note (empty `IN ()`):
 *   Dynamic `IN (?*)` templates enforce `min_arity = 1`. Passing an empty `IN ()`
 *   fails closed with `pg_sql_missing:<sha8>` (unlike SQLite/D1 returning empty rows).
 *   Callers MUST short-circuit empty arrays before calling `prepare(...).bind(...)`.
 */
export class PgSqlRegistryError extends Error {
  readonly code: PgSqlRegistryErrorCode
  readonly domain: DataDomain
  readonly d1Sha8: string

  constructor(code: PgSqlRegistryErrorCode, domain: DataDomain, d1Sha8: string) {
    super(`${code}:${d1Sha8}`)
    this.name = 'PgSqlRegistryError'
    this.code = code
    this.domain = domain
    this.d1Sha8 = d1Sha8
  }
}

// ---------------------------------------------------------------------------
// Pure-JS synchronous FIPS 180-4 SHA-256 (works in Workers without node:crypto)
// ---------------------------------------------------------------------------

const _SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
])
const _UTF8_ENCODER = new TextEncoder()

export function sha256HexSync(input: string): string {
  const bytes = _UTF8_ENCODER.encode(input)
  const bitLen = bytes.length * 8
  const paddedLen = (((bytes.length + 9 + 63) >> 6) << 6)
  const padded = new Uint8Array(paddedLen)
  padded.set(bytes)
  padded[bytes.length] = 0x80
  const view = new DataView(padded.buffer)
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false)
  view.setUint32(paddedLen - 4, bitLen >>> 0, false)

  let h0 = 0x6a09e667
  let h1 = 0xbb67ae85
  let h2 = 0x3c6ef372
  let h3 = 0xa54ff53a
  let h4 = 0x510e527f
  let h5 = 0x9b05688c
  let h6 = 0x1f83d9ab
  let h7 = 0x5be0cd19

  const w = new Uint32Array(64)
  for (let off = 0; off < paddedLen; off += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(off + i * 4, false)
    }
    for (let i = 16; i < 64; i++) {
      const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3)
      const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10)
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0
    }
    let a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7
    for (let i = 0; i < 64; i++) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7))
      const ch = (e & f) ^ (~e & g)
      const temp1 = (h + S1 + ch + _SHA256_K[i] + w[i]) >>> 0
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10))
      const maj = (a & b) ^ (a & c) ^ (b & c)
      const temp2 = (S0 + maj) >>> 0
      h = g; g = f; f = e; e = (d + temp1) >>> 0
      d = c; c = b; b = a; a = (temp1 + temp2) >>> 0
    }
    h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0
    h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0
  }
  const hs = [h0, h1, h2, h3, h4, h5, h6, h7]
  let hex = ''
  for (let i = 0; i < 8; i++) {
    hex += hs[i].toString(16).padStart(8, '0')
  }
  return hex
}

export function d1SqlSha8(d1Sql: string): string {
  return sha256HexSync(canonicalizeD1Sql(d1Sql)).slice(0, 8)
}

// ---------------------------------------------------------------------------
// Canonicalization & Dynamic Pattern Normalization (matches Python 1:1)
// ---------------------------------------------------------------------------

export function canonicalizeD1Sql(sql: string): string {
  let out = ''
  let inQuote: string | null = null
  let prevWs = false
  const n = sql.length
  for (let i = 0; i < n; i++) {
    const ch = sql[i]
    if (inQuote !== null) {
      out += ch
      if (ch === inQuote) {
        if (i + 1 < n && sql[i + 1] === inQuote) {
          out += sql[i + 1]
          i += 1
          continue
        }
        inQuote = null
      }
      continue
    }
    if (ch === "'" || ch === '"') {
      inQuote = ch
      prevWs = false
      out += ch
      continue
    }
    if (ch === ' ' || ch === '\\t' || ch === '\\r' || ch === '\\n' || ch === '\\f' || ch === '\\v') {
      if (out.length > 0 && !prevWs) {
        out += ' '
        prevWs = true
      }
      continue
    }
    prevWs = false
    out += ch
  }
  if (out.endsWith(' ')) {
    out = out.slice(0, -1)
  }
  return out
}

function splitOutsideQuotes(sql: string): Array<readonly [boolean, string]> {
  const segs: Array<readonly [boolean, string]> = []
  let buf = ''
  let inQuote: string | null = null
  const n = sql.length
  for (let i = 0; i < n; i++) {
    const ch = sql[i]
    if (inQuote !== null) {
      buf += ch
      if (ch === inQuote) {
        if (i + 1 < n && sql[i + 1] === inQuote) {
          buf += sql[i + 1]
          i += 1
          continue
        }
        segs.push([true, buf])
        buf = ''
        inQuote = null
      }
      continue
    }
    if (ch === "'" || ch === '"') {
      if (buf.length > 0) {
        segs.push([false, buf])
        buf = ''
      }
      inQuote = ch
      buf += ch
      continue
    }
    buf += ch
  }
  if (buf.length > 0) {
    segs.push([inQuote !== null, buf])
  }
  return segs
}

const _DYNAMIC_SLOT_RE =
  /(\\bVALUES\\s*(?:\\(\\s*\\?(?:\\s*,\\s*\\?)*\\s*\\))(?:\\s*,\\s*(?:\\(\\s*\\?(?:\\s*,\\s*\\?)*\\s*\\)))*)|(\\bIN\\s*\\(\\s*\\?(?:\\s*,\\s*\\?)*\\s*\\))/gi
const _TUPLE_Q_RE = /\\(\\s*\\?(?:\\s*,\\s*\\?)*\\s*\\)/g

export function normalizeDynamicD1Sql(canonicalSql: string): {
  readonly pattern: string
  readonly arities: readonly number[]
} {
  const arities: number[] = []
  let pattern = ''
  for (const [isQuoted, seg] of splitOutsideQuotes(canonicalSql)) {
    if (isQuoted) {
      pattern += seg
      continue
    }
    pattern += seg.replace(_DYNAMIC_SLOT_RE, (match, valuesGroup) => {
      if (valuesGroup !== undefined) {
        const tuples = match.match(_TUPLE_Q_RE)
        if (!tuples || tuples.length === 0) return match
        const firstCols = (tuples[0].match(/\\?/g) ?? []).length
        for (let i = 1; i < tuples.length; i++) {
          if ((tuples[i].match(/\\?/g) ?? []).length !== firstCols) return match
        }
        arities.push(tuples.length)
        return `VALUES (?tuple:${firstCols}*)`
      }
      const k = (match.match(/\\?/g) ?? []).length
      arities.push(k)
      return 'IN (?*)'
    })
  }
  return { pattern, arities }
}

export function renderPgTemplate(
  tpl: Pick<
    PgSqlTemplateEntry,
    'pg_segments' | 'sample_arities' | 'slot_base_starts' | 'slot_cols' | 'sample_total_d1'
  >,
  arities: readonly number[],
): { readonly sql: string; readonly paramCount: number } {
  const deltas: number[] = new Array(arities.length)
  let totalDelta = 0
  for (let i = 0; i < arities.length; i++) {
    const d = (arities[i] - tpl.sample_arities[i]) * tpl.slot_cols[i]
    deltas[i] = d
    totalDelta += d
  }
  const shift = (origIdx: number): number => {
    let s = 0
    for (let i = 0; i < tpl.slot_base_starts.length; i++) {
      if (tpl.slot_base_starts[i] < origIdx) s += deltas[i]
    }
    return origIdx + s
  }

  let out = ''
  const segments = tpl.pg_segments
  for (let i = 0; i < segments.length; i++) {
    const seg = segments[i]
    if (typeof seg === 'string') {
      out += seg
    } else if (typeof seg === 'number') {
      out += '$' + shift(seg)
    } else if (seg[0] === 'in') {
      const slot = seg[1]
      const castSuffix = seg[2] ?? ''
      const k = arities[slot]
      const start = shift(tpl.slot_base_starts[slot])
      const marks: string[] = new Array(k)
      for (let j = 0; j < k; j++) marks[j] = '$' + (start + j) + castSuffix
      out += marks.join(', ')
    } else {
      const slot = seg[1]
      const cols = seg[2]
      const colCasts = seg[3]
      const rows = arities[slot]
      let cur = shift(tpl.slot_base_starts[slot])
      const rowSqls: string[] = new Array(rows)
      for (let r = 0; r < rows; r++) {
        const colsSql: string[] = new Array(cols)
        for (let c = 0; c < cols; c++) colsSql[c] = '$' + cur++ + (colCasts[c] ?? '')
        rowSqls[r] = '(' + colsSql.join(', ') + ')'
      }
      out += rowSqls.join(', ')
    }
  }
  return { sql: out, paramCount: tpl.sample_total_d1 + totalDelta }
}

function renderOptionalWherePg(
  tpl: PgSqlOptionalWhereTemplateEntry,
  canonicalSql: string,
  d1Sha8: string,
): PgSqlLookupResult | null {
  const { pattern, arities } = normalizeDynamicD1Sql(canonicalSql)
  const baseNorm = normalizeDynamicD1Sql(tpl.base_d1).pattern
  const suffixNorm = tpl.suffix_d1 ? normalizeDynamicD1Sql(tpl.suffix_d1).pattern : ''
  if (!pattern.startsWith(baseNorm)) return null
  let rest = pattern.slice(baseNorm.length).trim()
  if (suffixNorm) {
    if (!rest.endsWith(suffixNorm)) return null
    rest = rest.slice(0, rest.length - suffixNorm.length).trim()
  }

  const matchedPgClauses: string[] = []
  for (const cl of tpl.optional_clauses) {
    if (!rest) break
    const clNorm = normalizeDynamicD1Sql(cl.d1_fragment).pattern
    if (rest === clNorm) {
      matchedPgClauses.push(cl.pg_fragment)
      rest = ''
    } else if (rest.startsWith(clNorm + ' ')) {
      matchedPgClauses.push(cl.pg_fragment)
      rest = rest.slice(clNorm.length).trim()
    }
  }
  if (rest.length > 0) return null

  const parts = [tpl.base_pg, ...matchedPgClauses]
  if (tpl.suffix_pg) parts.push(tpl.suffix_pg)
  const combinedPg = parts.join(' ')

  let nextParam = 1
  let slotIdx = 0
  let pgSql = ''
  for (const [isQuoted, seg] of splitOutsideQuotes(combinedPg)) {
    if (isQuoted) {
      pgSql += seg
      continue
    }
    pgSql += seg.replace(/\\$\\?|\\$\\*/g, (tok) => {
      if (tok === '$*') {
        const k = arities[slotIdx++]
        if (k === undefined || k < 1 || k > tpl.max_arity) {
          throw new PgSqlRegistryError('pg_sql_template_arity_out_of_range', tpl.domain, d1Sha8)
        }
        const marks: string[] = new Array(k)
        for (let j = 0; j < k; j++) marks[j] = '$' + nextParam++
        return marks.join(', ')
      }
      return '$' + nextParam++
    })
  }
  return {
    kind: 'optional_where',
    domain: tpl.domain,
    direction: tpl.direction,
    d1Sha8,
    pgSql,
    expectedParams: nextParam - 1,
    ...(tpl.lock ? { lock: tpl.lock } : {}),
    templateId: tpl.template_id,
    ...(arities.length > 0 ? { arities } : {}),
  }
}

function applyParams(
  domain: DataDomain,
  d1Sha8: string,
  expectedParams: number,
  params: readonly unknown[] | undefined,
  paramMap: readonly number[] | undefined,
): readonly unknown[] | undefined {
  if (params === undefined) return undefined
  if (params.length !== expectedParams) {
    throw new PgSqlRegistryError('pg_sql_param_count_mismatch', domain, d1Sha8)
  }
  if (!paramMap) return params
  const remapped: unknown[] = new Array(paramMap.length)
  for (let i = 0; i < paramMap.length; i++) {
    const srcIdx = paramMap[i]
    if (srcIdx < 0 || srcIdx >= params.length) {
      throw new PgSqlRegistryError('pg_sql_param_count_mismatch', domain, d1Sha8)
    }
    remapped[i] = params[srcIdx]
  }
  return remapped
}

function lookupInChunk(
  chunk: DomainRegistryChunk,
  domain: DataDomain,
  d1Sql: string,
  params?: readonly unknown[],
): PgSqlLookupResult {
  const canonical = canonicalizeD1Sql(d1Sql)
  const sha8 = sha256HexSync(canonical).slice(0, 8)

  const exact = chunk.staticEntries[canonical]
  if (exact !== undefined) {
    const mappedParams = applyParams(domain, sha8, exact.expected_params, params, exact.param_map)
    return {
      kind: 'static',
      domain,
      direction: exact.direction,
      d1Sha8: exact.d1_sha8,
      pgSql: exact.pg_sql,
      expectedParams: exact.expected_params,
      ...(mappedParams !== undefined ? { params: mappedParams } : {}),
      ...(exact.param_map ? { paramMap: exact.param_map } : {}),
      ...(exact.lock ? { lock: exact.lock } : {}),
      ...(exact.lock_timeout ? { lockTimeout: exact.lock_timeout } : {}),
    }
  }

  const { pattern, arities } = normalizeDynamicD1Sql(canonical)
  if (arities.length > 0) {
    const tpl = chunk.templates[pattern]
    if (tpl !== undefined && arities.length === tpl.slot_kinds.length) {
      for (let i = 0; i < arities.length; i++) {
        if (arities[i] < tpl.min_arity || arities[i] > tpl.max_arity) {
          throw new PgSqlRegistryError('pg_sql_template_arity_out_of_range', domain, sha8)
        }
      }
      const rendered = renderPgTemplate(tpl, arities)
      const mappedParams = applyParams(domain, sha8, rendered.paramCount, params, undefined)
      return {
        kind: 'template',
        domain,
        direction: tpl.direction,
        d1Sha8: tpl.d1_sha8,
        pgSql: rendered.sql,
        expectedParams: rendered.paramCount,
        ...(mappedParams !== undefined ? { params: mappedParams } : {}),
        ...(tpl.lock ? { lock: tpl.lock } : {}),
        ...(tpl.lock_timeout ? { lockTimeout: tpl.lock_timeout } : {}),
        templateId: tpl.template_id,
        arities,
      }
    }
  }

  for (let i = 0; i < chunk.optionalWhere.length; i++) {
    const owHit = renderOptionalWherePg(chunk.optionalWhere[i], canonical, sha8)
    if (owHit !== null) {
      const mappedParams = applyParams(domain, sha8, owHit.expectedParams, params, undefined)
      return mappedParams !== undefined ? { ...owHit, params: mappedParams } : owHit
    }
  }

  throw new PgSqlRegistryError('pg_sql_missing', domain, sha8)
}
"""


def _build_domain_chunk_payload(result: RegistryBuildResult, domain: str) -> dict[str, Any]:
    static_map: dict[str, Any] = {}
    for e in result.static_entries:
        if e["domain"] != domain:
            continue
        item: dict[str, Any] = {
            "d1_sql": e["d1_sql"],
            "d1_sha8": e["d1_sha8"],
            "pg_sql": e["pg_sql"],
            "domain": e["domain"],
            "direction": e["direction"],
            "expected_params": e["expected_params"],
        }
        if e.get("lock") is not None:
            item["lock"] = e["lock"]
        if e.get("lock_timeout") is not None:
            item["lock_timeout"] = e["lock_timeout"]
        if e.get("param_map") is not None:
            item["param_map"] = e["param_map"]
        static_map[e["canonical_d1_sql"]] = item

    tpl_map: dict[str, Any] = {}
    for t in result.template_entries:
        if t["domain"] != domain:
            continue
        item = {
            "template_id": t["template_id"],
            "kind": t["kind"],
            "domain": t["domain"],
            "direction": t["direction"],
            "d1_pattern": t["d1_pattern"],
            "d1_sha8": t["d1_sha8"],
            "sample_arities": t["sample_arities"],
            "slot_base_starts": t["slot_base_starts"],
            "sample_total_d1": t["sample_total_d1"],
            "slot_kinds": t["slot_kinds"],
            "slot_cols": t["slot_cols"],
            "min_arity": t["min_arity"],
            "max_arity": t["max_arity"],
            "pg_segments": t["pg_segments"],
        }
        if t.get("lock") is not None:
            item["lock"] = t["lock"]
        if t.get("lock_timeout") is not None:
            item["lock_timeout"] = t["lock_timeout"]
        tpl_map[t["d1_pattern"]] = item

    ow_list = [
        {k: v for k, v in ow.items() if k != "file"}
        for ow in result.optional_where_templates
        if ow["domain"] == domain
    ]

    return {
        "domain": domain,
        "staticEntries": static_map,
        "templates": tpl_map,
        "optionalWhere": ow_list,
    }


def render_ts_single_file(result: RegistryBuildResult) -> str:
    chunks = {dom: _build_domain_chunk_payload(result, dom) for dom in VALID_DOMAINS}
    meta = {
        "schemaVersion": SCHEMA_VERSION,
        "mode": "single-file",
        "staticCount": len(result.static_entries),
        "templateCount": len(result.template_entries),
        "optionalWhereCount": len(result.optional_where_templates),
        "loadedCatalogs": result.loaded_catalogs,
    }
    chunks_json = json.dumps(chunks, indent=2, ensure_ascii=False)
    meta_json = json.dumps(meta, indent=2, ensure_ascii=False)

    body = f"""
export const PG_SQL_REGISTRY_META = {meta_json} as const

export const PG_SQL_REGISTRY_CHUNKS: Readonly<Record<DataDomain, DomainRegistryChunk>> = {chunks_json} as unknown as Readonly<Record<DataDomain, DomainRegistryChunk>>

export function getRegistryMeta() {{
  return PG_SQL_REGISTRY_META
}}

export async function loadDomainRegistry(domain: DataDomain): Promise<DomainRegistryChunk> {{
  return PG_SQL_REGISTRY_CHUNKS[domain]
}}

export function lookupPgSql(
  domain: DataDomain,
  d1Sql: string,
  params?: readonly unknown[],
): PgSqlLookupResult {{
  const chunk = PG_SQL_REGISTRY_CHUNKS[domain]
  if (!chunk) {{
    throw new PgSqlRegistryError('pg_sql_missing', domain, d1SqlSha8(d1Sql))
  }}
  return lookupInChunk(chunk, domain, d1Sql, params)
}}

export async function lookupPgSqlAsync(
  domain: DataDomain,
  d1Sql: string,
  params?: readonly unknown[],
): Promise<PgSqlLookupResult> {{
  return lookupPgSql(domain, d1Sql, params)
}}
"""
    return _TS_RUNTIME_HEADER + body


def render_ts_split_files(result: RegistryBuildResult) -> dict[str, str]:
    """Render per-domain lazy-loaded TS chunks + main router `pgSqlRegistry.ts`."""
    files: dict[str, str] = {}
    for dom in VALID_DOMAINS:
        chunk_json = json.dumps(_build_domain_chunk_payload(result, dom), indent=2, ensure_ascii=False)
        files[f"pgSqlRegistry.{dom}.ts"] = (
            "/* eslint-disable */\n"
            "// AUTO-GENERATED per-domain PG SQL registry chunk — DO NOT EDIT BY HAND.\n"
            "import type { DomainRegistryChunk } from './pgSqlRegistry'\n\n"
            f"export const DOMAIN_REGISTRY_CHUNK: DomainRegistryChunk = {chunk_json} as unknown as DomainRegistryChunk\n"
        )

    meta = {
        "schemaVersion": SCHEMA_VERSION,
        "mode": "split-by-domain",
        "staticCount": len(result.static_entries),
        "templateCount": len(result.template_entries),
        "optionalWhereCount": len(result.optional_where_templates),
        "loadedCatalogs": result.loaded_catalogs,
    }
    meta_json = json.dumps(meta, indent=2, ensure_ascii=False)
    loaders_lines = "\n".join(
        f"  {dom}: () => import('./pgSqlRegistry.{dom}').then((m) => m.DOMAIN_REGISTRY_CHUNK),"
        for dom in VALID_DOMAINS
    )

    router_body = f"""
export const PG_SQL_REGISTRY_META = {meta_json} as const

const _DOMAIN_LOADERS: Readonly<Record<DataDomain, () => Promise<DomainRegistryChunk>>> = {{
{loaders_lines}
}}

const _LOADED_CHUNKS = new Map<DataDomain, DomainRegistryChunk>()

export function getRegistryMeta() {{
  return PG_SQL_REGISTRY_META
}}

export async function loadDomainRegistry(domain: DataDomain): Promise<DomainRegistryChunk> {{
  const cached = _LOADED_CHUNKS.get(domain)
  if (cached) return cached
  const loader = _DOMAIN_LOADERS[domain]
  if (!loader) {{
    throw new PgSqlRegistryError('pg_sql_domain_not_loaded', domain, '00000000')
  }}
  const chunk = await loader()
  _LOADED_CHUNKS.set(domain, chunk)
  return chunk
}}

export function lookupPgSql(
  domain: DataDomain,
  d1Sql: string,
  params?: readonly unknown[],
): PgSqlLookupResult {{
  const chunk = _LOADED_CHUNKS.get(domain)
  if (!chunk) {{
    throw new PgSqlRegistryError('pg_sql_domain_not_loaded', domain, d1SqlSha8(d1Sql))
  }}
  return lookupInChunk(chunk, domain, d1Sql, params)
}}

export async function lookupPgSqlAsync(
  domain: DataDomain,
  d1Sql: string,
  params?: readonly unknown[],
): Promise<PgSqlLookupResult> {{
  const chunk = await loadDomainRegistry(domain)
  return lookupInChunk(chunk, domain, d1Sql, params)
}}
"""
    files["pgSqlRegistry.ts"] = _TS_RUNTIME_HEADER + router_body
    return files


def render_all_ts_files(
    result: RegistryBuildResult,
    *,
    split_by_domain: bool = False,
    split_threshold_bytes: int = DEFAULT_SPLIT_THRESHOLD_BYTES,
) -> tuple[dict[str, str], str, int]:
    """Choose single-file or split-by-domain mode automatically when gzipped size >= threshold.

    Returns `(filename_to_content, active_mode, single_file_gzip_bytes)`.
    """
    single = render_ts_single_file(result)
    single_gzip_bytes = len(gzip.compress(single.encode("utf-8"), compresslevel=9))
    if split_by_domain or single_gzip_bytes >= split_threshold_bytes:
        return render_ts_split_files(result), "split-by-domain", single_gzip_bytes
    return {"pgSqlRegistry.ts": single}, "single-file", single_gzip_bytes


# ---------------------------------------------------------------------------
# Write / Check CLI
# ---------------------------------------------------------------------------


def write_generated_files(
    repo_root: Path,
    result: RegistryBuildResult,
    *,
    ts_dir: Path | None = None,
    json_path: Path | None = None,
    split_by_domain: bool = False,
    split_threshold_bytes: int = DEFAULT_SPLIT_THRESHOLD_BYTES,
) -> dict[str, Any]:
    out_ts_dir = ts_dir or (repo_root / "worker" / "src" / "generated")
    out_json_path = json_path or (repo_root / "ml-controller" / "services" / "generated" / "pg_sql_registry.json")

    ts_files, mode, single_gzip_bytes = render_all_ts_files(
        result,
        split_by_domain=split_by_domain,
        split_threshold_bytes=split_threshold_bytes,
    )
    json_text = render_json_text(result)

    out_ts_dir.mkdir(parents=True, exist_ok=True)
    out_json_path.parent.mkdir(parents=True, exist_ok=True)

    # Remove stale per-domain split chunks if switching back to single-file mode
    for dom in VALID_DOMAINS:
        chunk_name = f"pgSqlRegistry.{dom}.ts"
        chunk_path = out_ts_dir / chunk_name
        if chunk_name not in ts_files and chunk_path.is_file():
            chunk_path.unlink()

    for fname, content in sorted(ts_files.items()):
        (out_ts_dir / fname).write_text(content, encoding="utf-8")
    out_json_path.write_text(json_text, encoding="utf-8")

    return {
        "mode": mode,
        "single_file_gzip_bytes": single_gzip_bytes,
        "ts_files": sorted(ts_files.keys()),
        "json_path": str(out_json_path),
    }


def _rel_display(path: Path, repo_root: Path) -> str:
    try:
        return path.relative_to(repo_root).as_posix()
    except ValueError:
        return path.as_posix()


def check_generated_freshness(
    repo_root: Path,
    result: RegistryBuildResult,
    *,
    ts_dir: Path | None = None,
    json_path: Path | None = None,
    split_by_domain: bool = False,
    split_threshold_bytes: int = DEFAULT_SPLIT_THRESHOLD_BYTES,
) -> list[str]:
    """Direction 1: Verify generated TS and JSON files on disk match fresh codegen byte-for-byte."""
    out_ts_dir = ts_dir or (repo_root / "worker" / "src" / "generated")
    out_json_path = json_path or (repo_root / "ml-controller" / "services" / "generated" / "pg_sql_registry.json")
    errors: list[str] = []

    expected_ts, _mode, _gz = render_all_ts_files(
        result,
        split_by_domain=split_by_domain,
        split_threshold_bytes=split_threshold_bytes,
    )
    expected_json = render_json_text(result)

    for fname, expected_content in sorted(expected_ts.items()):
        target = out_ts_dir / fname
        if not target.is_file():
            errors.append(f"stale_generated_file_missing:{_rel_display(target, repo_root)}")
            continue
        actual = target.read_text(encoding="utf-8")
        if actual != expected_content:
            errors.append(f"stale_generated_file:{_rel_display(target, repo_root)}")

    # Also ensure no stale per-domain split files linger in single-file mode
    for dom in VALID_DOMAINS:
        chunk_name = f"pgSqlRegistry.{dom}.ts"
        chunk_path = out_ts_dir / chunk_name
        if chunk_name not in expected_ts and chunk_path.is_file():
            errors.append(f"stale_extra_split_file:{_rel_display(chunk_path, repo_root)}")

    if not out_json_path.is_file():
        errors.append(f"stale_generated_file_missing:{_rel_display(out_json_path, repo_root)}")
    elif out_json_path.read_text(encoding="utf-8") != expected_json:
        errors.append(f"stale_generated_file:{_rel_display(out_json_path, repo_root)}")

    return errors


def cutover_gate_errors(accounting: Mapping[str, Any], domains: Iterable[str]) -> list[str]:
    """A domain can be switched only with 0 direct missing, 0 shared (`multi_domain`/`system_meta`)
    missing statements that affect the domain, 0 advisory-locked writes awaiting tx-wrapper cutover
    (Card #1044 SA #2 / Card #1009), and 0 statements the adapter cannot serve."""
    errors: list[str] = []
    for dom in domains:
        d = dom.strip()
        if not d:
            continue
        dom_info = accounting["by_domain"].get(d)
        if dom_info is None:
            errors.append(f"cutover_gate_unknown_domain:{d}")
        else:
            if dom_info["missing"] > 0:
                sample_keys = ",".join(s["statement_key"] for s in dom_info["missing_statements"][:5])
                errors.append(f"cutover_gate_missing_nonzero:{d}:missing={dom_info['missing']}:sample={sample_keys}")
            if dom_info.get("shared_missing", 0) > 0:
                sample_shared = ",".join(
                    s["statement_key"] for s in dom_info.get("shared_missing_statements", [])[:5]
                )
                errors.append(
                    f"cutover_gate_shared_missing_nonzero:{d}:missing={dom_info['shared_missing']}:sample={sample_shared}"
                )
            if dom_info.get("locked_writes", 0) > 0:
                sample_locked = ",".join(
                    str(s["statement_id"]) for s in dom_info.get("locked_write_statements", [])[:5]
                )
                errors.append(
                    f"cutover_gate_locked_writes_nonzero:{d}:locked={dom_info['locked_writes']}:sample={sample_locked}"
                )
        errors.extend(
            f"cutover_gate_adapter_unservable:{d}:{u['statement_id']}:{u['file']}"
            for u in accounting["unservable"]
            if d in u["domains"]
        )
    return errors


def run_bidirectional_check(
    repo_root: Path = REPO_ROOT,
    *,
    catalog_dir: Path | None = None,
    extra_catalogs: Iterable[Path] = (),
    ts_dir: Path | None = None,
    json_path: Path | None = None,
    inventory_path: Path | None = None,
    split_by_domain: bool = False,
    split_threshold_bytes: int = DEFAULT_SPLIT_THRESHOLD_BYTES,
    require_zero_missing: Iterable[str] = (),
) -> tuple[bool, dict[str, Any]]:
    result = build_registry(repo_root, catalog_dir=catalog_dir, extra_catalogs=extra_catalogs)
    errors: list[str] = list(result.errors)

    # Direction 1: Generated freshness
    errors.extend(
        check_generated_freshness(
            repo_root,
            result,
            ts_dir=ts_dir,
            json_path=json_path,
            split_by_domain=split_by_domain,
            split_threshold_bytes=split_threshold_bytes,
        )
    )

    # Direction 2: Production-constant fidelity
    errors.extend(verify_production_fidelity(repo_root, result))

    # Direction 3: Exempt config guard + Inventory accounting + cutover gate
    errors.extend(validate_exempt_configuration(repo_root, result))
    accounting = compute_inventory_accounting(repo_root, result, inventory_path=inventory_path)
    errors.extend(accounting["migrated_regressions"])

    errors.extend(cutover_gate_errors(accounting, require_zero_missing))

    summary = {
        "ok": len(errors) == 0,
        "loaded_catalogs": result.loaded_catalogs,
        "static_entries": len(result.static_entries),
        "template_entries": len(result.template_entries),
        "optional_where_templates": len(result.optional_where_templates),
        "adapter_unservable": result.unservable,
        "inventory": {
            "total_statements": accounting["total_statements"],
            "registered": accounting["registered"],
            "exempt": accounting["exempt"],
            "missing": accounting["missing"],
            "locked_writes": accounting.get("locked_writes", 0),
            "by_domain": {
                k: {
                    "total": v["total"],
                    "registered": v["registered"],
                    "exempt": v["exempt"],
                    "missing": v["missing"],
                    "shared_missing": v.get("shared_missing", 0),
                    "effective_missing": v.get("effective_missing", v["missing"]),
                    "locked_writes": v.get("locked_writes", 0),
                }
                for k, v in accounting["by_domain"].items()
            },
        },
        "errors": errors,
    }
    return len(errors) == 0, summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #988 W2 PG SQL Registry Generator & Bidirectional CI Check")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--check", action="store_true", help="Run 3-direction CI check without writing files")
    parser.add_argument("--report-missing", action="store_true", help="Emit detailed per-domain missing SQL report JSON")
    parser.add_argument(
        "--require-zero-missing",
        action="append",
        default=[],
        help="Cutover gate: fail if missing > 0 for this domain (repeatable or comma-separated)",
    )
    parser.add_argument("--split-by-domain", action="store_true", help="Force per-domain lazy-split TS codegen")
    parser.add_argument(
        "--split-threshold-bytes",
        type=int,
        default=DEFAULT_SPLIT_THRESHOLD_BYTES,
        help="Auto-switch to per-domain split when single-file gzipped bytes >= threshold (default 1 MiB)",
    )
    args = parser.parse_args(argv)

    repo_root = args.repo_root.resolve()
    req_domains: list[str] = []
    for raw in args.require_zero_missing:
        req_domains.extend(d.strip() for d in raw.split(",") if d.strip())

    if args.check:
        ok, summary = run_bidirectional_check(
            repo_root,
            split_by_domain=args.split_by_domain,
            split_threshold_bytes=args.split_threshold_bytes,
            require_zero_missing=req_domains,
        )
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0 if ok else 1

    result = build_registry(repo_root)
    if result.errors:
        print(json.dumps({"ok": False, "errors": result.errors}, indent=2, ensure_ascii=False), file=sys.stderr)
        return 1

    fidelity_errors = verify_production_fidelity(repo_root, result)
    if fidelity_errors:
        print(json.dumps({"ok": False, "errors": fidelity_errors}, indent=2, ensure_ascii=False), file=sys.stderr)
        return 1

    accounting = compute_inventory_accounting(repo_root, result)
    if args.report_missing:
        print(json.dumps(accounting, indent=2, ensure_ascii=False))
        return 1 if cutover_gate_errors(accounting, req_domains) else 0

    written = write_generated_files(
        repo_root,
        result,
        split_by_domain=args.split_by_domain,
        split_threshold_bytes=args.split_threshold_bytes,
    )
    gate_errors = cutover_gate_errors(accounting, req_domains)

    out = {
        "ok": len(gate_errors) == 0,
        "written": written,
        "static_entries": len(result.static_entries),
        "template_entries": len(result.template_entries),
        "optional_where_templates": len(result.optional_where_templates),
        "inventory_summary": {
            "total": accounting["total_statements"],
            "registered": accounting["registered"],
            "exempt": accounting["exempt"],
            "missing": accounting["missing"],
        },
        "gate_errors": gate_errors,
    }
    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0 if not gate_errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
