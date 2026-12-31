"""Card #988 W2: Pure-stdlib Python PG SQL Registry Loader & Dynamic Arity Dispatcher.

SPEC: output/cloudsql-wiring-20261227/SPEC.md §1, §2, §3

Consumed by W1 `ml-controller/services/d1_client.py` (and tests) when a domain is routed to
PostgreSQL:
  - Loads `ml-controller/services/generated/pg_sql_registry.json` once and indexes entries by
    `(domain, canonical_d1_sql)` and `(domain, d1_pattern)`.
  - Guarantees 100% identical canonicalization, SHA-256 `d1_sha8`, dynamic arity template
    rendering (`IN (?*)`, multi-row `VALUES (?tuple:C*)`, `optional_where`), `param_map`
    remapping, and fail-closed sanitized errors as `worker/src/generated/pgSqlRegistry.ts`.
  - NEVER prints raw SQL, bound parameter values, or connection strings in any error.
  - Empty `IN ()` caller guard: dynamic `IN (?*)` templates enforce `min_arity = 1`, so an
    empty `IN ()` fails closed with `pg_sql_missing:<sha8>` (unlike SQLite/D1 returning empty
    rows). Callers MUST short-circuit empty lists before calling the DB adapter.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

DEFAULT_REGISTRY_JSON = Path(__file__).resolve().parent / "generated" / "pg_sql_registry.json"

_DYNAMIC_SLOT_RE = re.compile(
    r"(?P<values>\bVALUES\s*(?:\(\s*\?(?:\s*,\s*\?)*\s*\))(?:\s*,\s*(?:\(\s*\?(?:\s*,\s*\?)*\s*\)))*)"
    r"|(?P<in>\bIN\s*\(\s*\?(?:\s*,\s*\?)*\s*\))",
    re.IGNORECASE,
)
_TUPLE_Q_RE = re.compile(r"\(\s*\?(?:\s*,\s*\?)*\s*\)")
_OPT_PG_PLACEHOLDER_RE = re.compile(r"\$\?|\$\*")


class PgSqlRegistryError(RuntimeError):
    """Sanitized fail-closed error (SPEC §1, §2): zero SQL, param, or DSN leakage."""

    def __init__(self, code: str, domain: str, d1_sha8: str) -> None:
        super().__init__(f"{code}:{d1_sha8}")
        self.code = code
        self.domain = domain
        self.d1_sha8 = d1_sha8


class PgSqlMissingError(PgSqlRegistryError):
    """Raised with exact `pg_sql_missing:<sha8>` when no PG entry or template matches."""

    def __init__(self, domain: str, d1_sha8: str) -> None:
        super().__init__("pg_sql_missing", domain, d1_sha8)


@dataclass(frozen=True)
class PgSqlLookupResult:
    kind: str  # "static" | "template" | "optional_where"
    domain: str
    direction: str  # "read" | "write"
    d1_sha8: str
    pg_sql: str
    expected_params: int
    params: tuple[Any, ...] | None = None
    param_map: tuple[int, ...] | None = None
    lock: str | None = None
    lock_timeout: str | None = None
    template_id: str | None = None
    arities: tuple[int, ...] | None = None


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


def d1_sql_sha8(d1_sql: str) -> str:
    return hashlib.sha256(canonicalize_d1_sql(d1_sql).encode("utf-8")).hexdigest()[:8]


def _split_outside_quotes(sql: str) -> list[tuple[bool, str]]:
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


def normalize_dynamic_d1_sql(canonical_sql: str) -> tuple[str, tuple[int, ...]]:
    arities: list[int] = []
    out_parts: list[str] = []

    for is_q, seg in _split_outside_quotes(canonical_sql):
        if is_q:
            out_parts.append(seg)
            continue

        def _dispatch(m: re.Match[str]) -> str:
            if m.group("values") is not None:
                tuples = _TUPLE_Q_RE.findall(m.group("values"))
                if not tuples:
                    return m.group(0)
                widths = [t.count("?") for t in tuples]
                if len(set(widths)) != 1:
                    return m.group(0)
                arities.append(len(tuples))
                return f"VALUES (?tuple:{widths[0]}*)"
            k = m.group(0).count("?")
            arities.append(k)
            return "IN (?*)"

        out_parts.append(_DYNAMIC_SLOT_RE.sub(_dispatch, seg))

    return "".join(out_parts), tuple(arities)


def render_pg_template(
    segments: Sequence[Any],
    arities: Sequence[int],
    *,
    sample_arities: Sequence[int],
    slot_base_starts: Sequence[int],
    slot_cols: Sequence[int],
    sample_total_d1: int,
) -> tuple[str, int]:
    deltas = [(int(arities[i]) - int(sample_arities[i])) * int(slot_cols[i]) for i in range(len(arities))]

    def _shift(orig_idx: int) -> int:
        shift = 0
        for i, base_start in enumerate(slot_base_starts):
            if int(base_start) < orig_idx:
                shift += deltas[i]
        return orig_idx + shift

    out: list[str] = []
    for seg in segments:
        if isinstance(seg, str):
            out.append(seg)
        elif isinstance(seg, int):
            out.append(f"${_shift(seg)}")
        elif isinstance(seg, (list, tuple)):
            kind = seg[0]
            slot = int(seg[1])
            arity = int(arities[slot])
            start_idx = _shift(int(slot_base_starts[slot]))
            if kind == "in":
                cast_suffix = str(seg[2]) if len(seg) > 2 else ""
                out.append(", ".join(f"${start_idx + i}{cast_suffix}" for i in range(arity)))
            elif kind == "values":
                cols = int(seg[2])
                col_casts = list(seg[3]) if len(seg) > 3 else [""] * cols
                rows_sql: list[str] = []
                cur = start_idx
                for _ in range(arity):
                    row = ", ".join(f"${cur + c}{col_casts[c]}" for c in range(cols))
                    cur += cols
                    rows_sql.append(f"({row})")
                out.append(", ".join(rows_sql))
            else:
                raise ValueError(f"Unsupported template segment kind: {kind!r}")
        else:
            raise ValueError(f"Unsupported template segment: {seg!r}")
    return "".join(out), int(sample_total_d1) + sum(deltas)


def _apply_params(
    domain: str,
    d1_sha8: str,
    expected_params: int,
    params: Sequence[Any] | None,
    param_map: Sequence[int] | None,
) -> tuple[Any, ...] | None:
    if params is None:
        return None
    if len(params) != expected_params:
        raise PgSqlRegistryError("pg_sql_param_count_mismatch", domain, d1_sha8)
    if not param_map:
        return tuple(params)
    remapped: list[Any] = []
    for src_idx in param_map:
        if src_idx < 0 or src_idx >= len(params):
            raise PgSqlRegistryError("pg_sql_param_count_mismatch", domain, d1_sha8)
        remapped.append(params[src_idx])
    return tuple(remapped)


def _match_optional_where(
    tpl: Mapping[str, Any],
    canonical_sql: str,
    d1_sha8: str,
) -> PgSqlLookupResult | None:
    pattern, arities = normalize_dynamic_d1_sql(canonical_sql)
    base_norm, _ = normalize_dynamic_d1_sql(str(tpl["base_d1"]))
    suffix_d1 = str(tpl.get("suffix_d1") or "")
    suffix_norm = normalize_dynamic_d1_sql(suffix_d1)[0] if suffix_d1 else ""

    if not pattern.startswith(base_norm):
        return None
    rest = pattern[len(base_norm) :].strip()
    if suffix_norm:
        if not rest.endswith(suffix_norm):
            return None
        rest = rest[: len(rest) - len(suffix_norm)].strip()

    matched_pg: list[str] = []
    for cl in tpl.get("optional_clauses", ()):
        if not rest:
            break
        cl_norm, _ = normalize_dynamic_d1_sql(str(cl["d1_fragment"]))
        if rest == cl_norm:
            matched_pg.append(str(cl["pg_fragment"]))
            rest = ""
        elif rest.startswith(cl_norm + " "):
            matched_pg.append(str(cl["pg_fragment"]))
            rest = rest[len(cl_norm) :].strip()
    if rest:
        return None

    parts = [str(tpl["base_pg"]), *matched_pg]
    suffix_pg = str(tpl.get("suffix_pg") or "")
    if suffix_pg:
        parts.append(suffix_pg)
    combined_pg = " ".join(parts)

    next_param = 1
    slot_idx = 0
    max_arity = int(tpl.get("max_arity", 500))
    domain = str(tpl["domain"])
    out_parts: list[str] = []

    for is_q, seg in _split_outside_quotes(combined_pg):
        if is_q:
            out_parts.append(seg)
            continue

        def _repl(m: re.Match[str]) -> str:
            nonlocal next_param, slot_idx
            if m.group(0) == "$*":
                if slot_idx >= len(arities):
                    raise PgSqlRegistryError("pg_sql_template_arity_out_of_range", domain, d1_sha8)
                k = arities[slot_idx]
                slot_idx += 1
                if k < 1 or k > max_arity:
                    raise PgSqlRegistryError("pg_sql_template_arity_out_of_range", domain, d1_sha8)
                marks = ", ".join(f"${next_param + j}" for j in range(k))
                next_param += k
                return marks
            tok = f"${next_param}"
            next_param += 1
            return tok

        out_parts.append(_OPT_PG_PLACEHOLDER_RE.sub(_repl, seg))

    return PgSqlLookupResult(
        kind="optional_where",
        domain=domain,
        direction=str(tpl["direction"]),
        d1_sha8=d1_sha8,
        pg_sql="".join(out_parts),
        expected_params=next_param - 1,
        lock=tpl.get("lock"),
        template_id=str(tpl["template_id"]),
        arities=arities if arities else None,
    )


class PgSqlRegistry:
    """In-memory indexed PG SQL registry loaded from `pg_sql_registry.json`."""

    def __init__(self, payload: Mapping[str, Any]) -> None:
        self.schema_version = str(payload.get("schema_version") or "")
        self.loaded_catalogs: tuple[str, ...] = tuple(payload.get("loaded_catalogs") or ())
        self._static: dict[tuple[str, str], Mapping[str, Any]] = {}
        self._templates: dict[tuple[str, str], Mapping[str, Any]] = {}
        self._optional_where: dict[str, list[Mapping[str, Any]]] = {}

        for entry in payload.get("static", ()):
            dom = str(entry["domain"])
            canon = canonicalize_d1_sql(str(entry["d1_sql"]))
            self._static[(dom, canon)] = entry

        for tpl in payload.get("templates", ()):
            dom = str(tpl["domain"])
            pat = str(tpl["d1_pattern"])
            self._templates[(dom, pat)] = tpl

        for ow in payload.get("optional_where_templates", ()):
            dom = str(ow["domain"])
            self._optional_where.setdefault(dom, []).append(ow)

    @classmethod
    def from_file(cls, path: Path = DEFAULT_REGISTRY_JSON) -> "PgSqlRegistry":
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls(data)

    @property
    def static_count(self) -> int:
        return len(self._static)

    @property
    def template_count(self) -> int:
        return len(self._templates)

    @property
    def optional_where_count(self) -> int:
        return sum(len(v) for v in self._optional_where.values())

    def lookup(
        self,
        domain: str,
        d1_sql: str,
        params: Sequence[Any] | None = None,
    ) -> PgSqlLookupResult:
        canonical = canonicalize_d1_sql(d1_sql)
        sha8 = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:8]

        exact = self._static.get((domain, canonical))
        if exact is not None:
            raw_pm = exact.get("param_map")
            pm = tuple(int(i) for i in raw_pm) if raw_pm is not None else None
            exp = int(exact["expected_params"])
            mapped = _apply_params(domain, sha8, exp, params, pm)
            return PgSqlLookupResult(
                kind="static",
                domain=domain,
                direction=str(exact["direction"]),
                d1_sha8=str(exact["d1_sha8"]),
                pg_sql=str(exact["pg_sql"]),
                expected_params=exp,
                params=mapped,
                param_map=pm,
                lock=exact.get("lock"),
                lock_timeout=exact.get("lock_timeout"),
            )

        pattern, arities = normalize_dynamic_d1_sql(canonical)
        if arities:
            tpl = self._templates.get((domain, pattern))
            if tpl is not None and len(arities) == len(tpl["slot_kinds"]):
                min_a = int(tpl["min_arity"])
                max_a = int(tpl["max_arity"])
                for a in arities:
                    if a < min_a or a > max_a:
                        raise PgSqlRegistryError("pg_sql_template_arity_out_of_range", domain, sha8)
                pg_sql, param_count = render_pg_template(
                    tpl["pg_segments"],
                    arities,
                    sample_arities=tpl["sample_arities"],
                    slot_base_starts=tpl["slot_base_starts"],
                    slot_cols=tpl["slot_cols"],
                    sample_total_d1=tpl["sample_total_d1"],
                )
                mapped = _apply_params(domain, sha8, param_count, params, None)
                return PgSqlLookupResult(
                    kind="template",
                    domain=domain,
                    direction=str(tpl["direction"]),
                    d1_sha8=str(tpl["d1_sha8"]),
                    pg_sql=pg_sql,
                    expected_params=param_count,
                    params=mapped,
                    lock=tpl.get("lock"),
                    lock_timeout=tpl.get("lock_timeout"),
                    template_id=str(tpl["template_id"]),
                    arities=arities,
                )

        for ow in self._optional_where.get(domain, ()):
            hit = _match_optional_where(ow, canonical, sha8)
            if hit is not None:
                mapped = _apply_params(domain, sha8, hit.expected_params, params, None)
                if mapped is not None:
                    return PgSqlLookupResult(
                        kind=hit.kind,
                        domain=hit.domain,
                        direction=hit.direction,
                        d1_sha8=hit.d1_sha8,
                        pg_sql=hit.pg_sql,
                        expected_params=hit.expected_params,
                        params=mapped,
                        lock=hit.lock,
                        template_id=hit.template_id,
                        arities=hit.arities,
                    )
                return hit

        raise PgSqlMissingError(domain, sha8)


_DEFAULT_REGISTRY: PgSqlRegistry | None = None


def get_default_registry(path: Path = DEFAULT_REGISTRY_JSON) -> PgSqlRegistry:
    global _DEFAULT_REGISTRY
    if path != DEFAULT_REGISTRY_JSON:
        return PgSqlRegistry.from_file(path)
    if _DEFAULT_REGISTRY is None:
        _DEFAULT_REGISTRY = PgSqlRegistry.from_file(path)
    return _DEFAULT_REGISTRY


def reset_default_registry_cache() -> None:
    global _DEFAULT_REGISTRY
    _DEFAULT_REGISTRY = None


def lookup_pg_sql(
    domain: str,
    d1_sql: str,
    params: Sequence[Any] | None = None,
) -> PgSqlLookupResult:
    """Module-level convenience entrypoint matching TS `lookupPgSql(domain, d1Sql, params)`."""
    return get_default_registry().lookup(domain, d1_sql, params)
