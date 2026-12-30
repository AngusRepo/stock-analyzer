#!/usr/bin/env python3
"""Card #991 (W5, F11 + SA #2/#5/#7/#8): M1-c JSONL -> SQLite Baseline Converter,
Date-Filter Precision Classifier, and 1-Minute Bar Quote Reconstructor.

Responsibilities:
  1. F11 & SA #8 (JSONL -> SQLite Converter with SHA-256 & Row-Count Verification):
     - Reads M1-c's D1 JSONL export directory (5-DB baseline from 12/27 night:
       `paper`, `execution`, `core`, `ops`, `research`, plus 1/1 export of `market`,
       `learning`), validates `SHA256SUMS` and/or `watermarks.json` / `export_state.json`
       checksums and completion flags (fail-closed RED on any mismatch or missing manifest).
     - Builds `<domain>.sqlite` directly from `worker/domain-schemas/<domain>.sql`.
     - Streams JSONL line-by-line via parameterized `INSERT` (5,000-row commit batches;
       never buffers full tables in RAM), decodes `export_d1_domain.py` F7 sentinels
       (`__SV_BIGINT__:`, `__SV_HEX__:`, `__SV_POS_INF__`, `__SV_NEG_INF__`), and restores
       `sqlite_sequence` from `live_sqlite_sequence`.
     - Verifies exact `SELECT COUNT(*)` per table against BOTH streamed JSONL line count
       AND receipt `rows` (`row_count_mismatch` -> deletes staging DB and fails RED).
  2. SA #2 (Baseline Cutoff Filter & Imprecise-Table Classifier):
     - Filters `market`/`learning` baselines exported on `2027-01-01` by removing rows
       with date >= `cutoff_date` (default `2026-12-28`).
     - Explicitly flags every in-place-updated or non-date-keyed table as
       `baseline_imprecise=True` in `baseline_precision.json` so W5 parity NEVER
       counts an imprecise baseline table as PASS.
  3. SA #5 (1-Minute Bar Quote Reconstructor for 12/28-12/30):
     - Reconstructs deterministic intraday & EOD quote feeds from `market.sqlite`
       (`intraday_minute_bars` + `stock_prices`) and stamps mandatory disclosure
       (`quote_source = "reconstructed_from_intraday_minute_bars"`).
  4. SA #7 (Storage & Privacy Hygiene):
     - Enforces `chmod 0o700` on snapshot/output directories and `0o600` on SQLite and
       receipt files; NEVER prints or writes raw financial cell text in errors/receipts.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
DOMAIN_SCHEMAS_DIR = REPO_ROOT / "worker" / "domain-schemas"
EXCLUSIONS_PATH = SCRIPT_DIR / "s1_exclusions.json"

ALL_DOMAINS: tuple[str, ...] = (
    "core",
    "market",
    "learning",
    "ops",
    "execution",
    "paper",
    "research",
)

POS_INF_SENTINEL = "__SV_POS_INF__"
NEG_INF_SENTINEL = "__SV_NEG_INF__"
BIGINT_PREFIX = "__SV_BIGINT__:"
HEX_BLOB_PREFIX = "__SV_HEX__:"
_HEX_RE = re.compile(r"^[0-9A-Fa-f]*$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SHA256_LINE_RE = re.compile(r"^([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")

DEFAULT_BATCH_SIZE = 5_000
CONVERSION_RECEIPT_SCHEMA = "stockvision-cloudsql-w5-jsonl-to-sqlite-v1"
BASELINE_PRECISION_SCHEMA = "stockvision-cloudsql-w5-baseline-precision-v1"
QUOTE_RECONSTRUCTION_DISCLOSURE = (
    "12/28-12/30 盤中報價未錄製，由 market.intraday_minute_bars 1 分 K 重組；"
    "本測試比對 D1 與 PG 雙引擎在相同輸入下的執行結果是否一致，非重現當天實際成交。"
)

# Ordered preference for date-partition columns on append-only tables.
_DATE_PARTITION_CANDIDATES: tuple[str, ...] = (
    "trade_date",
    "date",
    "signal_date",
    "as_of_date",
    "snapshot_date",
    "session_date",
    "run_date",
    "prediction_date",
    "eval_date",
    "bar_date",
    "report_date",
    "period_end_date",
    "effective_date",
)

# Columns indicating in-place mutation where deleting date >= cutoff cannot restore pre-cutoff state.
_IN_PLACE_MUTATION_COLUMNS: frozenset[str] = frozenset(
    {
        "updated_at",
        "last_updated",
        "modified_at",
        "last_synced_at",
        "verified_at",
    }
)


class JsonlConversionError(RuntimeError):
    """Fail-closed error raised on SHA-256, schema, sentinel, or row-count failure."""

    def __init__(self, code: str, message: str = "") -> None:
        self.code = code
        super().__init__(f"{code}:{message}" if message else code)


def _q(ident: str) -> str:
    if not _IDENT_RE.fullmatch(ident):
        raise JsonlConversionError("unsafe_sql_identifier", ident[:64])
    return f'"{ident}"'


def ensure_private_dir(path: Path) -> Path:
    """SA #7: Ensure directory exists with strict 0o700 permissions."""
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)
    return path


def _chmod_private_file(path: Path) -> None:
    if path.exists():
        os.chmod(path, 0o600)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_exclusions() -> tuple[set[tuple[str, str]], set[str]]:
    if not EXCLUSIONS_PATH.is_file():
        return {("core", "stock_analysis_reports")}, {"_cf_KV", "d1_migrations", "sqlite_sequence"}
    raw = json.loads(EXCLUSIONS_PATH.read_text(encoding="utf-8"))
    excluded = {
        (str(e["domain"]), str(e["table"]))
        for e in (raw.get("excluded_tables") or [])
        if isinstance(e, Mapping)
    }
    sys_tables = {str(t) for t in (raw.get("allowed_system_tables") or [])}
    return excluded, sys_tables


def parse_sha256sums(path: Path) -> dict[str, str]:
    """Parse standard `sha256sum` / `shasum -a 256` file into {normalized_relpath: sha256_lower}."""
    entries: dict[str, str] = {}
    for lineno, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        m = _SHA256_LINE_RE.match(line)
        if not m:
            raise JsonlConversionError("sha256sums_parse_error", f"line={lineno}")
        digest = m.group(1).lower()
        rel = m.group(2).strip().lstrip("./")
        entries[rel] = digest
    return entries


def _decode_jsonl_cell(val: Any, col_type: str, *, table: str, col: str, lineno: int) -> Any:
    """Decode export_d1_domain.py F7 sentinels cleanly without leaking cell values in errors."""
    if val is None:
        return None
    if isinstance(val, str):
        if val == POS_INF_SENTINEL:
            return float("inf")
        if val == NEG_INF_SENTINEL:
            return float("-inf")
        if val.startswith(BIGINT_PREFIX):
            raw_digits = val[len(BIGINT_PREFIX) :]
            try:
                return int(raw_digits)
            except ValueError:
                raise JsonlConversionError(
                    "invalid_bigint_sentinel", f"table={table}:col={col}:line={lineno}"
                ) from None
        if val.startswith(HEX_BLOB_PREFIX):
            hex_body = val[len(HEX_BLOB_PREFIX) :]
            if len(hex_body) % 2 != 0 or not _HEX_RE.fullmatch(hex_body):
                raise JsonlConversionError(
                    "invalid_hex_blob_sentinel", f"table={table}:col={col}:line={lineno}"
                )
            return bytes.fromhex(hex_body)
        return val
    if isinstance(val, bool):
        return 1 if val else 0
    if isinstance(val, list) and "BLOB" in (col_type or "").upper():
        if all(isinstance(b, int) and 0 <= b <= 255 for b in val):
            return bytes(val)
        raise JsonlConversionError("invalid_blob_array", f"table={table}:col={col}:line={lineno}")
    if isinstance(val, (dict, list)):
        return json.dumps(val, ensure_ascii=False, separators=(",", ":"))
    return val


def _load_export_manifest(jsonl_dir: Path) -> tuple[str | None, dict[str, Any] | None]:
    for name in ("watermarks.json", "export_state.json"):
        cand = jsonl_dir / name
        if cand.is_file():
            try:
                return name, json.loads(cand.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                raise JsonlConversionError("invalid_export_manifest_json", f"file={name}") from None
    return None, None


def _lookup_sha256sum(
    sha_map: Mapping[str, str],
    file_path: Path,
    *,
    jsonl_dir: Path,
    sha_root: Path | None,
) -> str | None:
    candidates: list[str] = []
    if sha_root is not None:
        try:
            candidates.append(file_path.resolve().relative_to(sha_root.resolve()).as_posix())
        except ValueError:
            pass
    try:
        candidates.append(file_path.resolve().relative_to(jsonl_dir.resolve()).as_posix())
    except ValueError:
        pass
    candidates.append(file_path.name)
    for cand in candidates:
        norm = cand.lstrip("./")
        if norm in sha_map:
            return sha_map[norm]
    return None


def convert_domain_jsonl_to_sqlite(
    domain: str,
    jsonl_dir: str | Path,
    out_sqlite: str | Path,
    *,
    sha256sums_path: str | Path | None = None,
    schema_sql_path: str | Path | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    allow_unverified_for_test: bool = False,
    allow_missing_optional_tables: bool = False,
    enforce_fk_check: bool = True,
) -> dict[str, Any]:
    """Convert one domain's M1-c JSONL export into a verified `<domain>.sqlite` DB.

    Fail-closed RED checks:
      - Missing checksum manifest (neither `SHA256SUMS` nor `watermarks.json`/`export_state.json`)
      - Any table with `done != True` in manifest
      - Any SHA-256 mismatch (against `SHA256SUMS` OR `watermarks.json`/`export_state.json`)
      - Any `jsonl_bytes` mismatch against manifest
      - Any per-table `SELECT COUNT(*)` mismatch vs JSONL lines OR manifest `rows`
      - Any JSON parse error or invalid F7 sentinel
    """
    norm_domain = str(domain or "").strip().lower()
    if norm_domain not in ALL_DOMAINS:
        raise JsonlConversionError("unknown_domain", norm_domain)

    src_dir = Path(jsonl_dir)
    if not src_dir.is_dir():
        raise JsonlConversionError("missing_jsonl_dir", str(src_dir.name))

    out_path = Path(out_sqlite)
    ensure_private_dir(out_path.parent)

    schema_file = Path(schema_sql_path) if schema_sql_path else (DOMAIN_SCHEMAS_DIR / f"{norm_domain}.sql")
    if not schema_file.is_file():
        raise JsonlConversionError("missing_domain_schema_sql", f"domain={norm_domain}")

    # Load SHA256SUMS if provided or auto-discovered in jsonl_dir or parent
    sha_file: Path | None = None
    if sha256sums_path is not None:
        sha_file = Path(sha256sums_path)
        if not sha_file.is_file():
            raise JsonlConversionError("missing_sha256sums_file", sha_file.name)
    else:
        for cand in (src_dir / "SHA256SUMS", src_dir.parent / "SHA256SUMS"):
            if cand.is_file():
                sha_file = cand
                break
    sha_map: dict[str, str] = parse_sha256sums(sha_file) if sha_file is not None else {}

    manifest_name, manifest = _load_export_manifest(src_dir)
    if not sha_map and manifest is None and not allow_unverified_for_test:
        raise JsonlConversionError(
            "missing_checksum_manifest",
            f"domain={norm_domain}:requires SHA256SUMS or watermarks.json/export_state.json",
        )

    # Verify manifest file itself against SHA256SUMS when listed
    if sha_file is not None and manifest_name is not None:
        mpath = src_dir / manifest_name
        expected_msha = _lookup_sha256sum(sha_map, mpath, jsonl_dir=src_dir, sha_root=sha_file.parent)
        if expected_msha is not None:
            actual_msha = _sha256_file(mpath)
            if actual_msha != expected_msha:
                raise JsonlConversionError("sha256_mismatch", f"domain={norm_domain}:file={manifest_name}")

    manifest_tables: Mapping[str, Any] = (manifest or {}).get("tables") or {}
    if manifest is not None and not isinstance(manifest_tables, Mapping):
        raise JsonlConversionError("invalid_manifest_tables", f"domain={norm_domain}")

    excluded, sys_tables = _load_exclusions()

    # Build into staging file first; remove on ANY failure so broken DB is never left behind.
    staging_path = out_path.parent / f".{out_path.name}.staging.{os.getpid()}"
    if staging_path.exists():
        staging_path.unlink()

    table_receipts: dict[str, dict[str, Any]] = {}
    excluded_seen: list[str] = []
    fk_violations: list[dict[str, Any]] = []
    total_rows = 0

    try:
        con = sqlite3.connect(str(staging_path))
        try:
            con.execute("PRAGMA foreign_keys = OFF")
            con.execute("PRAGMA journal_mode = MEMORY")
            con.execute("PRAGMA synchronous = OFF")
            con.executescript(schema_file.read_text(encoding="utf-8"))
            # Load rows first, triggers last: an exported row must land exactly as it was exported.
            triggers = con.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'").fetchall()
            for trig_name, _sql in triggers:
                con.execute(f"DROP TRIGGER {_q(str(trig_name))}")
            con.commit()

            schema_tables = [
                str(r[0])
                for r in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                ).fetchall()
            ]
            active_tables: list[str] = []
            for tbl in schema_tables:
                if tbl in sys_tables:
                    continue
                if (norm_domain, tbl) in excluded:
                    excluded_seen.append(tbl)
                    continue
                active_tables.append(tbl)

            # Fail closed if manifest contains any incomplete table in active scope
            for tbl in active_tables:
                m_entry = manifest_tables.get(tbl)
                if m_entry is not None and isinstance(m_entry, Mapping):
                    if m_entry.get("done") is False:
                        raise JsonlConversionError("export_incomplete", f"domain={norm_domain}:table={tbl}")

            for tbl in active_tables:
                jsonl_path = src_dir / f"{tbl}.jsonl"
                m_entry = manifest_tables.get(tbl) if isinstance(manifest_tables, Mapping) else None

                if not jsonl_path.is_file():
                    if m_entry is not None and int(m_entry.get("rows") or 0) > 0:
                        raise JsonlConversionError("missing_jsonl_file", f"domain={norm_domain}:table={tbl}")
                    if not allow_missing_optional_tables and (
                        m_entry is not None or _lookup_sha256sum(sha_map, jsonl_path, jsonl_dir=src_dir, sha_root=sha_file.parent if sha_file else None) is not None
                    ):
                        raise JsonlConversionError("missing_jsonl_file", f"domain={norm_domain}:table={tbl}")
                    # Empty table with no file (allowed only if manifest/sha doesn't require it or allow_missing_optional_tables)
                    if not allow_missing_optional_tables and manifest is None and sha_file is not None:
                        raise JsonlConversionError("missing_jsonl_file", f"domain={norm_domain}:table={tbl}")
                    table_receipts[tbl] = {
                        "rows_jsonl": 0,
                        "rows_sqlite": 0,
                        "rows_manifest": int(m_entry["rows"]) if isinstance(m_entry, Mapping) and "rows" in m_entry else None,
                        "sha256": hashlib.sha256(b"").hexdigest(),
                        "verified": True,
                        "missing_empty_skipped": True,
                    }
                    continue

                # 1) Verify byte size and SHA-256 BEFORE loading any rows
                file_bytes = jsonl_path.stat().st_size
                actual_sha = _sha256_file(jsonl_path)

                sha_verified_sources: list[str] = []
                if isinstance(m_entry, Mapping):
                    if "jsonl_bytes" in m_entry and int(m_entry["jsonl_bytes"]) != file_bytes:
                        raise JsonlConversionError(
                            "jsonl_bytes_mismatch",
                            f"domain={norm_domain}:table={tbl}:expected={m_entry['jsonl_bytes']}:actual={file_bytes}",
                        )
                    if "jsonl_sha256" in m_entry and str(m_entry["jsonl_sha256"]).lower() != actual_sha:
                        raise JsonlConversionError(
                            "sha256_mismatch",
                            f"domain={norm_domain}:table={tbl}:source={manifest_name}",
                        )
                    if "jsonl_sha256" in m_entry:
                        sha_verified_sources.append(str(manifest_name))

                if sha_file is not None:
                    expected_sum = _lookup_sha256sum(sha_map, jsonl_path, jsonl_dir=src_dir, sha_root=sha_file.parent)
                    if expected_sum is None:
                        raise JsonlConversionError(
                            "sha256sums_entry_missing",
                            f"domain={norm_domain}:table={tbl}",
                        )
                    if expected_sum != actual_sha:
                        raise JsonlConversionError(
                            "sha256_mismatch",
                            f"domain={norm_domain}:table={tbl}:source=SHA256SUMS",
                        )
                    sha_verified_sources.append("SHA256SUMS")

                if not sha_verified_sources and not allow_unverified_for_test:
                    raise JsonlConversionError(
                        "unverified_jsonl_table",
                        f"domain={norm_domain}:table={tbl}",
                    )

                # 2) Inspect schema columns for parameterized INSERT
                col_info = con.execute(f"PRAGMA table_info({_q(tbl)})").fetchall()
                col_names = [str(r[1]) for r in col_info]
                col_types = {str(r[1]): str(r[2] or "") for r in col_info}
                if not col_names:
                    continue

                # 3) Stream JSONL line-by-line in batches (preserving schema DEFAULTs when a JSONL key is omitted)
                jsonl_row_count = 0
                active_cols: tuple[str, ...] | None = None
                insert_sql = ""
                batch: list[tuple[Any, ...]] = []

                def _flush_batch(cur_sql: str, cur_batch: list[tuple[Any, ...]], cur_line: int) -> None:
                    if not cur_batch:
                        return
                    try:
                        con.executemany(cur_sql, cur_batch)
                        con.commit()
                    except sqlite3.Error as exc:
                        raise JsonlConversionError(
                            "sqlite_insert_error",
                            f"domain={norm_domain}:table={tbl}:line={cur_line}:type={type(exc).__name__}",
                        ) from None
                    cur_batch.clear()

                with jsonl_path.open("r", encoding="utf-8") as fh:
                    for lineno, raw_line in enumerate(fh, start=1):
                        stripped = raw_line.strip()
                        if not stripped:
                            continue
                        try:
                            obj = json.loads(stripped)
                        except json.JSONDecodeError:
                            raise JsonlConversionError(
                                "invalid_jsonl_row", f"domain={norm_domain}:table={tbl}:line={lineno}"
                            ) from None
                        if not isinstance(obj, Mapping):
                            raise JsonlConversionError(
                                "invalid_jsonl_row_type", f"domain={norm_domain}:table={tbl}:line={lineno}"
                            )
                        unknown = sorted(k for k in set(obj) - set(col_names) if not str(k).startswith("__d1_"))
                        if unknown:  # schema in the repo is older than production: never drop a column silently
                            raise JsonlConversionError(
                                "jsonl_unknown_column", f"domain={norm_domain}:table={tbl}:columns={','.join(unknown)[:120]}"
                            )
                        row_cols = tuple(c for c in col_names if c in obj)
                        if not row_cols:
                            row_cols = tuple(col_names)
                        if row_cols != active_cols:
                            _flush_batch(insert_sql, batch, lineno)
                            active_cols = row_cols
                            col_sql = ", ".join(_q(c) for c in active_cols)
                            placeholders = ", ".join(["?"] * len(active_cols))
                            insert_sql = f"INSERT INTO {_q(tbl)} ({col_sql}) VALUES ({placeholders})"
                        row_tuple = tuple(
                            _decode_jsonl_cell(
                                obj.get(c),
                                col_types[c],
                                table=tbl,
                                col=c,
                                lineno=lineno,
                            )
                            for c in active_cols
                        )
                        batch.append(row_tuple)
                        jsonl_row_count += 1
                        if len(batch) >= batch_size:
                            _flush_batch(insert_sql, batch, lineno)
                _flush_batch(insert_sql, batch, jsonl_row_count)

                # 4) Exact row-count verification (SQLite COUNT(*) == JSONL lines == manifest rows)
                sqlite_row_count = int(con.execute(f"SELECT COUNT(*) FROM {_q(tbl)}").fetchone()[0])
                expected_manifest_rows = (
                    int(m_entry["rows"])
                    if isinstance(m_entry, Mapping) and m_entry.get("rows") is not None
                    else None
                )
                if sqlite_row_count != jsonl_row_count:
                    raise JsonlConversionError(
                        "row_count_mismatch",
                        f"domain={norm_domain}:table={tbl}:jsonl={jsonl_row_count}:sqlite={sqlite_row_count}",
                    )
                if expected_manifest_rows is not None and sqlite_row_count != expected_manifest_rows:
                    raise JsonlConversionError(
                        "row_count_mismatch",
                        f"domain={norm_domain}:table={tbl}:manifest={expected_manifest_rows}:sqlite={sqlite_row_count}",
                    )

                total_rows += sqlite_row_count
                table_receipts[tbl] = {
                    "rows_jsonl": jsonl_row_count,
                    "rows_sqlite": sqlite_row_count,
                    "rows_manifest": expected_manifest_rows,
                    "jsonl_bytes": file_bytes,
                    "sha256": actual_sha,
                    "sha_verified_by": sha_verified_sources,
                    "verified": True,
                }

            # Restore sqlite_sequence highs when exported in manifest
            live_seq = (manifest or {}).get("live_sqlite_sequence") or {}
            if isinstance(live_seq, Mapping) and live_seq:
                has_seq = con.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
                ).fetchone()
                if has_seq:
                    for seq_tbl, seq_val in live_seq.items():
                        if seq_val is None or not _IDENT_RE.fullmatch(str(seq_tbl)):
                            continue
                        cur_row = con.execute(
                            "SELECT seq FROM sqlite_sequence WHERE name = ?", (str(seq_tbl),)
                        ).fetchone()
                        target_seq = int(seq_val)
                        if cur_row is None:
                            con.execute(
                                "INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                                (str(seq_tbl), target_seq),
                            )
                        elif int(cur_row[0] or 0) < target_seq:
                            con.execute(
                                "UPDATE sqlite_sequence SET seq = ? WHERE name = ?",
                                (target_seq, str(seq_tbl)),
                            )
                    con.commit()

            for _name, trig_sql in triggers:
                con.execute(str(trig_sql))
            con.commit()

            # Check foreign keys cleanly (without leaking raw values)
            con.execute("PRAGMA foreign_keys = ON")
            fk_rows = con.execute("PRAGMA foreign_key_check").fetchall()
            if fk_rows:
                # Aggregate counts by (table, parent_table) only — zero raw cell values!
                counts: dict[tuple[str, str], int] = {}
                for row in fk_rows:
                    key = (str(row[0]), str(row[2]))
                    counts[key] = counts.get(key, 0) + 1
                fk_violations = [
                    {"table": t, "parent_table": p, "violation_count": c}
                    for (t, p), c in sorted(counts.items())
                ]
                if enforce_fk_check:
                    raise JsonlConversionError(
                        "foreign_key_check_failed",
                        f"domain={norm_domain}:violations={sum(counts.values())}",
                    )

            con.execute("PRAGMA journal_mode = DELETE")
            con.commit()
        finally:
            con.close()

        # Atomically move verified SQLite DB into place with 0o600 permissions
        os.replace(staging_path, out_path)
        _chmod_private_file(out_path)
    except Exception:
        if staging_path.exists():
            try:
                staging_path.unlink()
            except OSError:
                pass
        raise

    return {
        "schema_version": CONVERSION_RECEIPT_SCHEMA,
        "domain": norm_domain,
        "sqlite_file": out_path.name,
        "sqlite_sha256": _sha256_file(out_path),
        "manifest_source": manifest_name,
        "sha256sums_used": sha_file is not None,
        "tables_converted": len(table_receipts),
        "total_rows": total_rows,
        "excluded_tables": excluded_seen,
        "exported_tables_not_in_schema": sorted(
            {str(n) for n in manifest_tables} - set(table_receipts) - set(excluded_seen) - set(sys_tables)
        ),
        "fk_violations": fk_violations,
        "tables": table_receipts,
        "status": "OK",
    }


def convert_export_root_to_sqlite(
    export_root: str | Path,
    out_dir: str | Path,
    *,
    domains: Sequence[str] | None = None,
    sha256sums_path: str | Path | None = None,
    cutoff_date_domains: Mapping[str, str] | None = None,
    export_window_utc: tuple[str, str] | None = None,
    allow_unverified_for_test: bool = False,
    enforce_fk_check: bool = True,
) -> dict[str, Any]:
    """Convert multiple M1-c JSONL domain directories into `<out_dir>/<domain>.sqlite`.

    Enforces SA #7 (`chmod 0o700` on `out_dir`, `0o600` on every output file) and
    optionally applies SA #2 cutoff filtering (e.g. `{"market": "2026-12-28", "learning": "2026-12-28"}`).
    """
    src_root = Path(export_root)
    dst_dir = ensure_private_dir(Path(out_dir))

    target_domains: list[str]
    if domains is not None:
        target_domains = [str(d).strip().lower() for d in domains]
    else:
        target_domains = [d for d in ALL_DOMAINS if (src_root / d).is_dir()]
    if not target_domains:
        raise JsonlConversionError("no_domain_export_dirs_found", src_root.name)

    root_sha = Path(sha256sums_path) if sha256sums_path else (src_root / "SHA256SUMS")
    use_root_sha = root_sha if root_sha.is_file() else None

    domain_receipts: dict[str, Any] = {}
    precision_by_domain: dict[str, Any] = {}

    for dom in target_domains:
        dom_dir = src_root / dom
        out_sqlite = dst_dir / f"{dom}.sqlite"
        rec = convert_domain_jsonl_to_sqlite(
            dom,
            dom_dir,
            out_sqlite,
            sha256sums_path=use_root_sha,
            allow_unverified_for_test=allow_unverified_for_test,
            enforce_fk_check=enforce_fk_check,
        )
        domain_receipts[dom] = rec

        if cutoff_date_domains and dom in cutoff_date_domains:
            precision_by_domain[dom] = filter_baseline_before_date(
                out_sqlite,
                dom,
                cutoff_date=cutoff_date_domains[dom],
            )

    summary = {
        "schema_version": CONVERSION_RECEIPT_SCHEMA,
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "domains_converted": target_domains,
        "export_window_utc": (
            {"start": export_window_utc[0], "end": export_window_utc[1]}
            if export_window_utc
            else None
        ),
        "domains": domain_receipts,
        "status": "OK",
    }
    receipt_path = dst_dir / "conversion_receipt.json"
    receipt_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    _chmod_private_file(receipt_path)

    if precision_by_domain:
        write_baseline_precision_manifest(
            dst_dir,
            precision_by_domain,
            export_window_utc=export_window_utc,
        )

    return summary


# ---------------------------------------------------------------------------
# SA #2: Date-Filter Helper & Baseline-Imprecise Table Classifier
# ---------------------------------------------------------------------------

def classify_table_date_precision(
    con: sqlite3.Connection,
    table: str,
) -> dict[str, Any]:
    """Classify whether `table` can be cleanly date-filtered back to a pre-cutoff baseline.

    Rules (SA #2 — strict fail-closed):
      - A table is clean-filterable ONLY IF:
          1. It has a recognized date partition column (`trade_date`, `date`, etc.), AND
          2. It does NOT have in-place mutation columns (`updated_at`, `last_updated`,
             `modified_at`, `verified_at`, ...) unless its date column is part of the
             PRIMARY KEY / append-only per-day key.
      - Any table with NO date column OR in-place update columns without date-scoped PK
        is marked `baseline_imprecise = True` so W5 NEVER counts it as PASS!
    """
    info = con.execute(f"PRAGMA table_info({_q(table)})").fetchall()
    cols = [str(r[1]) for r in info]
    col_set = set(cols)
    pk_cols = {str(r[1]) for r in info if int(r[5]) > 0}

    date_col = next((c for c in _DATE_PARTITION_CANDIDATES if c in col_set), None)
    mut_cols = sorted(col_set & _IN_PLACE_MUTATION_COLUMNS)

    if date_col is None:
        return {
            "table": table,
            "date_column": None,
            "mutation_columns": mut_cols,
            "baseline_imprecise": True,
            "imprecise_reason": "no_date_partition_column_cannot_filter_to_cutoff",
            "filterable": False,
        }

    # Check if the table also has a UNIQUE index containing the date column (append-only daily key)
    date_in_unique = date_col in pk_cols
    if not date_in_unique:
        try:
            for idx in con.execute(f"PRAGMA index_list({_q(table)})").fetchall():
                if int(idx[2]) == 1:  # unique index
                    idx_cols = {
                        str(ic[2]) for ic in con.execute(f"PRAGMA index_info({_q(str(idx[1]))})").fetchall()
                    }
                    if date_col in idx_cols:
                        date_in_unique = True
                        break
        except sqlite3.Error:
            pass

    if mut_cols and not date_in_unique:
        return {
            "table": table,
            "date_column": date_col,
            "mutation_columns": mut_cols,
            "baseline_imprecise": True,
            "imprecise_reason": f"in_place_updated_table:{','.join(mut_cols)}",
            "filterable": True,  # Still remove >= cutoff rows, but MUST remain flagged imprecise!
        }

    return {
        "table": table,
        "date_column": date_col,
        "mutation_columns": mut_cols,
        "baseline_imprecise": False,
        "imprecise_reason": None,
        "filterable": True,
    }


def filter_baseline_before_date(
    sqlite_path: str | Path,
    domain: str,
    *,
    cutoff_date: str = "2026-12-28",
) -> dict[str, Any]:
    """SA #2: Filter a post-cutoff export (e.g. 1/1 `market`/`learning`) back to `< cutoff_date`.

    Removes rows with `<date_col> >= cutoff_date` on filterable tables, AND explicitly flags
    every in-place-updated or non-date-keyed table as `baseline_imprecise: True`.
    """
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", cutoff_date):
        raise ValueError(f"invalid_cutoff_date:{cutoff_date}")

    db_path = Path(sqlite_path)
    if not db_path.is_file():
        raise FileNotFoundError(f"missing_sqlite_for_filter:{db_path.name}")

    excluded, sys_tables = _load_exclusions()
    table_reports: dict[str, dict[str, Any]] = {}
    imprecise_tables: list[dict[str, Any]] = []

    con = sqlite3.connect(str(db_path))
    try:
        con.execute("PRAGMA foreign_keys = OFF")
        tables = [
            str(r[0])
            for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
            if str(r[0]) not in sys_tables and (domain, str(r[0])) not in excluded
        ]
        # Append-only tables refuse DELETE through triggers; the cutoff filter is not a production delete.
        triggers = con.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'").fetchall()
        for trig_name, _sql in triggers:
            con.execute(f"DROP TRIGGER {_q(str(trig_name))}")
        for tbl in tables:
            cls = classify_table_date_precision(con, tbl)
            rows_before = int(con.execute(f"SELECT COUNT(*) FROM {_q(tbl)}").fetchone()[0])
            rows_removed = 0
            if cls["filterable"] and cls["date_column"]:
                dcol = cls["date_column"]
                cur = con.execute(
                    f"DELETE FROM {_q(tbl)} WHERE substr(CAST({_q(dcol)} AS TEXT), 1, 10) >= ?",
                    (cutoff_date,),
                )
                rows_removed = max(0, int(cur.rowcount or 0))
            rows_after = int(con.execute(f"SELECT COUNT(*) FROM {_q(tbl)}").fetchone()[0])
            entry = {
                **cls,
                "cutoff_date": cutoff_date,
                "rows_before": rows_before,
                "rows_removed": rows_removed,
                "rows_after": rows_after,
            }
            table_reports[tbl] = entry
            if entry["baseline_imprecise"]:
                imprecise_tables.append(
                    {
                        "domain": domain,
                        "table": tbl,
                        "reason": entry["imprecise_reason"],
                        "rows_after": rows_after,
                    }
                )
        for _name, trig_sql in triggers:
            con.execute(str(trig_sql))
        con.commit()
    finally:
        con.close()
    _chmod_private_file(db_path)

    return {
        "domain": domain,
        "cutoff_date": cutoff_date,
        "tables_total": len(table_reports),
        "imprecise_table_count": len(imprecise_tables),
        "imprecise_tables": imprecise_tables,
        "tables": table_reports,
    }


def write_baseline_precision_manifest(
    snapshot_dir: str | Path,
    precision_by_domain: Mapping[str, Any],
    *,
    export_window_utc: tuple[str, str] | None = None,
) -> Path:
    dst = ensure_private_dir(Path(snapshot_dir))
    imprecise_all: list[dict[str, Any]] = []
    for dom, info in sorted(precision_by_domain.items()):
        for item in (info.get("imprecise_tables") or []):
            imprecise_all.append(dict(item))
    payload = {
        "schema_version": BASELINE_PRECISION_SCHEMA,
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "export_window_utc": (
            {"start": export_window_utc[0], "end": export_window_utc[1]}
            if export_window_utc
            else None
        ),
        "imprecise_table_count": len(imprecise_all),
        "imprecise_tables": imprecise_all,
        "domains": dict(precision_by_domain),
    }
    out = dst / "baseline_precision.json"
    out.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    _chmod_private_file(out)
    return out


# ---------------------------------------------------------------------------
# SA #5: 1-Minute Bar Quote Reconstructor (12/28 - 12/30)
# ---------------------------------------------------------------------------

def reconstruct_quotes_from_minute_bars(
    market_sqlite_path: str | Path,
    trade_date: str,
    *,
    symbols: Sequence[str] | None = None,
    core_sqlite_path: str | Path | None = None,
) -> dict[str, Any]:
    """SA #5: Reconstruct deterministic broker quote feed & Yahoo/Shioaji HTTP fixtures
    from `market.intraday_minute_bars` (and `market.stock_prices` for EOD closes).

    Always returns explicit `quote_source = "reconstructed_from_intraday_minute_bars"`
    and `quote_source_disclosure` so every parity report discloses the reconstruction.
    """
    mpath = Path(market_sqlite_path)
    if not mpath.is_file():
        raise FileNotFoundError(f"missing_market_sqlite:{mpath.name}")

    sym_filter = {str(s).strip() for s in symbols if str(s).strip()} if symbols else None
    bars_out: list[dict[str, Any]] = []
    latest_by_symbol: dict[str, dict[str, Any]] = {}
    eod_prices: dict[str, float] = {}
    http_fixtures: list[dict[str, Any]] = []

    con = sqlite3.connect(str(mpath))
    try:
        has_bars = con.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='intraday_minute_bars'"
        ).fetchone()
        if has_bars:
            if sym_filter:
                ph = ", ".join(["?"] * len(sym_filter))
                rows = con.execute(
                    f"SELECT symbol, minute_start, open, high, low, close, volume "
                    f"FROM intraday_minute_bars "
                    f"WHERE trade_date = ? AND symbol IN ({ph}) "
                    f"ORDER BY symbol ASC, minute_start ASC",
                    (trade_date, *sorted(sym_filter)),
                ).fetchall()
            else:
                rows = con.execute(
                    "SELECT symbol, minute_start, open, high, low, close, volume "
                    "FROM intraday_minute_bars "
                    "WHERE trade_date = ? "
                    "ORDER BY symbol ASC, minute_start ASC",
                    (trade_date,),
                ).fetchall()

            for sym, minute_start, o, h, l, c, v in rows:
                sym_s = str(sym)
                bar = {
                    "symbol": sym_s,
                    "minute_start": str(minute_start),
                    "open": float(o) if o is not None else float(c),
                    "high": float(h) if h is not None else float(c),
                    "low": float(l) if l is not None else float(c),
                    "close": float(c),
                    "volume": int(v or 0),
                }
                bars_out.append(bar)
                latest_by_symbol[sym_s] = bar
                eod_prices[sym_s] = float(c)

        # Supplement EOD closes from stock_prices when core_sqlite_path maps stock_id -> symbol
        if core_sqlite_path and Path(core_sqlite_path).is_file():
            has_sp = con.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='stock_prices'"
            ).fetchone()
            if has_sp:
                ccon = sqlite3.connect(str(core_sqlite_path))
                try:
                    id_to_sym = {
                        int(r[0]): str(r[1])
                        for r in ccon.execute("SELECT id, symbol FROM stocks").fetchall()
                    }
                finally:
                    ccon.close()
                for sid, close_val in con.execute(
                    "SELECT stock_id, close FROM stock_prices WHERE date = ?",
                    (trade_date,),
                ).fetchall():
                    sym_s = id_to_sym.get(int(sid))
                    if sym_s and close_val is not None:
                        if sym_filter is None or sym_s in sym_filter:
                            eod_prices[sym_s] = float(close_val)
    finally:
        con.close()

    # Build deterministic frozen HTTP responses matching Yahoo, Shioaji, TWSE/TPEx, and Controller endpoints
    shioaji_quotes_map: dict[str, dict[str, Any]] = {}
    bars_by_symbol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for b in bars_out:
        bars_by_symbol[str(b["symbol"])].append(b)

    for sym_s in sorted(eod_prices.keys()):
        bar = latest_by_symbol.get(sym_s)
        close_px = eod_prices[sym_s]
        open_px = bar["open"] if bar else close_px
        high_px = bar["high"] if bar else close_px
        low_px = bar["low"] if bar else close_px
        vol = bar["volume"] if bar else 1000
        quote_obj = {
            "symbol": sym_s,
            "close": close_px,
            "price": close_px,
            "open": open_px,
            "high": high_px,
            "low": low_px,
            "volume": vol,
            "total_volume": vol,
            "bid_price": close_px,
            "ask_price": close_px,
            "bid_prices": [close_px] * 5,
            "ask_prices": [close_px] * 5,
            "bid_volume": max(10, vol),
            "ask_volume": max(10, vol),
            "bid_volumes": [max(10, vol)] * 5,
            "ask_volumes": [max(10, vol)] * 5,
            "source": "reconstructed_from_intraday_minute_bars",
            "source_time": f"{trade_date}T13:25:00+08:00",
        }
        shioaji_quotes_map[sym_s] = quote_obj

        yahoo_body = {
            "chart": {
                "result": [
                    {
                        "meta": {
                            "symbol": f"{sym_s}.TW",
                            "regularMarketPrice": close_px,
                            "chartPreviousClose": open_px,
                            "regularMarketDayHigh": high_px,
                            "regularMarketDayLow": low_px,
                            "regularMarketVolume": vol,
                        },
                        "timestamp": [int(dt.datetime.fromisoformat(f"{trade_date}T05:30:00+00:00").timestamp())],
                        "indicators": {
                            "quote": [
                                {
                                    "open": [open_px],
                                    "high": [high_px],
                                    "low": [low_px],
                                    "close": [close_px],
                                    "volume": [vol],
                                }
                            ]
                        },
                    }
                ],
                "error": None,
            }
        }
        for suffix in (".TW", ".TWO"):
            http_fixtures.append(
                {
                    "method": "GET",
                    "url": f"https://query1.finance.yahoo.com/v8/finance/chart/{sym_s}{suffix}?interval=1m&range=1d",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": yahoo_body,
                }
            )
            http_fixtures.append(
                {
                    "method": "GET",
                    "url": f"https://query1.finance.yahoo.com/v8/finance/chart/{sym_s}{suffix}",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": yahoo_body,
                }
            )

        sym_kbars = [
            {
                "ts": b["minute_start"],
                "open": b["open"],
                "high": b["high"],
                "low": b["low"],
                "close": b["close"],
                "volume": b["volume"],
            }
            for b in bars_by_symbol.get(sym_s, [])
        ] or [
            {
                "ts": f"{trade_date}T13:25:00+08:00",
                "open": open_px,
                "high": high_px,
                "low": low_px,
                "close": close_px,
                "volume": vol,
            }
        ]
        for path, body_payload in (
            (f"/orderbook/{sym_s}", {"data": quote_obj}),
            (f"/snapshot/{sym_s}", {"data": quote_obj}),
            (
                f"/kbars/{sym_s}",
                {
                    "status": "ok",
                    "source": "reconstructed_from_intraday_minute_bars",
                    "completed_only": True,
                    "data": sym_kbars,
                },
            ),
        ):
            http_fixtures.append(
                {
                    "method": "GET",
                    "url": f"https://w5-frozen-shioaji.local{path}",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": body_payload,
                }
            )

    if shioaji_quotes_map:
        for method in ("GET", "POST"):
            for endpoint in ("/quotes", "/snapshots", "/orderbooks"):
                http_fixtures.append(
                    {
                        "method": method,
                        "url": f"https://w5-frozen-shioaji.local{endpoint}",
                        "status_code": 200,
                        "headers": {"Content-Type": "application/json"},
                        "body": {"data": shioaji_quotes_map},
                    }
                )
        http_fixtures.extend(
            [
                {
                    "method": "GET",
                    "url": "https://w5-frozen-shioaji.local/health",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"ok": True, "status": "ok"},
                },
                {
                    "method": "GET",
                    "url": "https://w5-frozen-controller.local/health",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {
                        "ok": True,
                        "pipelineJobConfigured": True,
                        "verifyJobConfigured": True,
                        "callbackConfigured": True,
                    },
                },
                {
                    "method": "POST",
                    "url": "https://w5-frozen-controller.local/warmup",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"ok": True, "status": "ok"},
                },
                {
                    "method": "GET",
                    "url": "https://w5-frozen-controller.local/warmup",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"ok": True, "status": "ok"},
                },
                {
                    "method": "GET",
                    "url": "https://w5-frozen-controller.local/l5-market-data",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"status": "ok", "quotes": shioaji_quotes_map},
                },
                {
                    "method": "POST",
                    "url": "https://w5-frozen-controller.local/l5-market-data",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"status": "ok", "quotes": shioaji_quotes_map},
                },
                {
                    "method": "GET",
                    "url": f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date={trade_date.replace('-', '')}&response=json",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"stat": "OK", "data": []},
                },
                {
                    "method": "GET",
                    "url": "https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"stat": "OK", "data": []},
                },
                {
                    "method": "GET",
                    "url": "https://www.twse.com.tw/rwd/zh/announcement/punish",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": {"stat": "OK", "data": []},
                },
                {
                    "method": "GET",
                    "url": "https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": [],
                },
                {
                    "method": "GET",
                    "url": "https://www.tpex.org.tw/openapi/v1/tpex_disposal_information",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": [],
                },
                {
                    "method": "GET",
                    "url": "https://www.tpex.org.tw/openapi/v1/tpex_exright_prepost",
                    "status_code": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": [],
                },
            ]
        )

    return {
        "trade_date": trade_date,
        "quote_source": "reconstructed_from_intraday_minute_bars",
        "quote_source_disclosure": QUOTE_RECONSTRUCTION_DISCLOSURE,
        "symbols_reconstructed": sorted(eod_prices.keys()),
        "minute_bar_count": len(bars_out),
        "intraday_bars": {"bars": bars_out, "quote_source": "reconstructed_from_intraday_minute_bars"},
        "eod_closes": {"prices": eod_prices, "quote_source": "reconstructed_from_intraday_minute_bars"},
        "http_fixtures": http_fixtures,
    }


def _iso_to_roc_slash(iso: str) -> str:
    y, m, d = iso[:10].split("-")
    return f"{int(y) - 1911}/{int(m):02d}/{int(d):02d}"


def _iso_to_roc_dot(iso: str) -> str:
    y, m, d = iso[:10].split("-")
    return f"{int(y) - 1911}.{int(m):02d}.{int(d):02d}"


def _iso_to_roc_compact(iso: str) -> str:
    y, m, d = iso[:10].split("-")
    return f"{int(y) - 1911:03d}{int(m):02d}{int(d):02d}"


def _iso_add_days(iso: str, days: int) -> str:
    base = dt.date.fromisoformat(iso[:10])
    return (base + dt.timedelta(days=days)).isoformat()


def _parse_lineage_json(raw: Any) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(str(raw))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _strip_restriction_title_prefix(title: Any, restriction_type: str, symbol: str) -> str:
    txt = str(title or "").strip()
    prefix = f"{restriction_type}:{symbol}:"
    if txt.startswith(prefix):
        return txt[len(prefix) :].strip()
    if txt == f"{restriction_type}:{symbol}":
        return ""
    return txt


def _synthetic_twse_holidays_for_year(year: int, *, exclude_date: str = "") -> list[tuple[str, str, str]]:
    """Generate a valid TWSE annual holiday calendar for `year` (never marking `exclude_date`)."""
    candidates = [
        (f"{year}-01-01", "中華民國開國紀念日", "放假一日。"),
        (f"{year}-01-28", "農曆除夕", "農曆除夕放假一日。"),
        (f"{year}-01-29", "農曆春節", "春節放假一日。"),
        (f"{year}-01-30", "農曆春節", "春節放假一日。"),
        (f"{year}-01-31", "農曆春節", "春節放假一日。"),
        (f"{year}-02-01", "農曆春節", "春節補假一日。"),
        (f"{year}-02-02", "農曆春節", "春節補假一日。"),
        (f"{year}-02-28", "和平紀念日", "放假一日。"),
        (f"{year}-04-04", "兒童節", "放假一日。"),
        (f"{year}-04-05", "民族掃墓節", "放假一日。"),
        (f"{year}-05-01", "勞動節", "市場無交易。"),
        (f"{year}-06-19", "端午節", "放假一日。"),
        (f"{year}-09-25", "中秋節", "放假一日。"),
        (f"{year}-10-10", "國慶日", "放假一日。"),
        (f"{year}-12-25", "行憲紀念日", "放假一日。"),
    ]
    rows = [r for r in candidates if r[0] != exclude_date]
    # Guarantee >= 10 weekday closures (validateTwseClosures MIN_WEEKDAY_CLOSURES=10)
    weekdays = sum(1 for d, _, _ in rows if dt.date.fromisoformat(d).weekday() < 5)
    probe = dt.date(year, 2, 3)
    while weekdays < 12 and probe.year == year:
        iso = probe.isoformat()
        if probe.weekday() < 5 and iso != exclude_date and all(r[0] != iso for r in rows):
            rows.append((iso, "農曆春節補假", "補假一日。"))
            weekdays += 1
        probe += dt.timedelta(days=1)
    return sorted(rows, key=lambda r: r[0])


def _extract_kv_holiday_dates(kv_snapshot: Mapping[str, Any] | None, year: int, exclude_date: str) -> list[tuple[str, str, str]]:
    if not kv_snapshot:
        return []
    key = f"market:twse_holiday_schedule:v2:{year}"
    raw = kv_snapshot.get(key)
    dates: list[str] = []
    if raw:
        try:
            obj = json.loads(raw) if isinstance(raw, str) else raw
            if isinstance(obj, Mapping) and isinstance(obj.get("dates"), list):
                dates = [str(d).strip() for d in obj["dates"] if str(d).strip().startswith(f"{year}-")]
        except Exception:
            dates = []
    if not dates:
        for k, v in kv_snapshot.items():
            if str(k).startswith(f"holiday:{year}-"):
                d = str(k)[len("holiday:") :].strip()
                if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
                    dates.append(d)
    dates = sorted({d for d in dates if d != exclude_date})
    if f"{year}-01-01" not in dates:
        return []
    weekdays = sum(1 for d in dates if dt.date.fromisoformat(d).weekday() < 5)
    has_lunar = any(re.match(r"^\d{4}-0[12]-", d) for d in dates)
    if weekdays < 10 or not has_lunar:
        return []
    out: list[tuple[str, str, str]] = []
    for d in dates:
        name = str(kv_snapshot.get(f"holiday:{d}") or ("農曆春節" if re.match(r"^\d{4}-0[12]-", d) and not d.endswith("-01-01") else "國定假日"))
        out.append((d, name, "放假一日。"))
    return out


def _run_production_ts_official_parsers(trade_date: str, payloads: Mapping[str, Any]) -> dict[str, Any]:
    """Run the REAL Worker TypeScript parsers (`officialRestrictionSources.ts`, `twseApi.ts`,
    `twseHolidayCalendar.ts`, `schedulerPolicy.ts`) via the compiled `w5_node_flow_runner.bundle.cjs`.
    """
    import shutil
    import subprocess
    import tempfile
    import w5_local_harness as w5b

    node_bin = shutil.which("node")
    if not node_bin:
        raise JsonlConversionError("official_parser_node_missing", "node binary required for parser verification")
    node_modules = w5b.find_worker_node_modules(REPO_ROOT, require_pg=False)
    cache_dir = Path(tempfile.gettempdir()) / f"w5_official_parser_cache_{os.getuid()}"
    bundle = w5b.ensure_node_flow_bundle(cache_dir, repo_root=REPO_ROOT)
    guard_cjs = SCRIPT_DIR / "w5_node_network_guard.cjs"
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": os.environ.get("HOME", ""),
        "NODE_PATH": str(node_modules),
        "W5_ALLOWED_LOOPBACK_PORTS": "",
    }
    proc = subprocess.run(
        [node_bin, "--require", str(guard_cjs), str(bundle)],
        input=json.dumps({"action": "verify_official_fixtures", "trade_date": trade_date, "payloads": payloads}, ensure_ascii=False),
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    )
    if proc.returncode != 0:
        raise JsonlConversionError("official_parser_runner_failed", (proc.stderr or proc.stdout)[:300])
    try:
        return json.loads(proc.stdout.strip().splitlines()[-1])
    except Exception as exc:
        raise JsonlConversionError("official_parser_invalid_json", str(exc)[:200]) from exc


def rebuild_official_http_fixtures(
    market_sqlite_path: str | Path,
    trade_date: str,
    *,
    kv_snapshot: Mapping[str, Any] | None = None,
    ops_sqlite_path: str | Path | None = None,
    verify_with_real_parsers: bool = True,
    payload_mutator: Any = None,
) -> dict[str, Any]:
    """12/28 12:12 SA Ruling: Rebuild ALL 13 external official/controller HTTP fixtures from
    local D1 SQLite snapshots (`canonical_trading_restrictions`, `canonical_futures_daily`,
    optional `finlab_backfill_runs`) + KV snapshot without calling TWSE/TPEx/TAIFEX live.

    Every fixture is explicitly tagged `source="rebuilt_from_d1"` or `source="synthetic"` and
    round-trip verified through the REAL production Worker TS & Controller Python parsers.
    Any mismatch between rebuilt-then-parsed rows and the original D1 rows raises
    `JsonlConversionError("official_fixture_roundtrip_mismatch", ...)` (-> NO_GO).
    """
    mpath = Path(market_sqlite_path)
    if not mpath.is_file():
        raise JsonlConversionError("missing_market_sqlite", str(mpath))

    con = sqlite3.connect(str(mpath))
    con.row_factory = sqlite3.Row
    try:
        tables = {
            str(r[0])
            for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }

        # 1) Query canonical_trading_restrictions for the 6 official.* sources on trade_date
        restrictions_by_source: dict[str, list[dict[str, Any]]] = {
            src: []
            for src in (
                "official.twse_punish",
                "official.twse_notice",
                "official.twse_halt",
                "official.tpex_punish",
                "official.tpex_notice",
                "official.tpex_halt",
            )
        }
        has_restrictions_table = "canonical_trading_restrictions" in tables
        sources_with_history: set[str] = set()  # a source the system never synced is unknown, not "empty"
        if has_restrictions_table:
            # The export is taken days after `trade_date`: later refreshes set `active=0` on every attention row and on
            # halts that have since resumed, so `active` says nothing about `trade_date`. The period columns do.
            cols = "symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, lineage_json"
            for src in restrictions_by_source:
                seen_row = con.execute(
                    "SELECT 1 FROM canonical_trading_restrictions WHERE source=? AND source_date<=? LIMIT 1", (src, trade_date)
                ).fetchone()
                if seen_row:
                    sources_with_history.add(src)
                if src in ("official.twse_notice", "official.tpex_notice"):
                    # Snapshot model: the list checked on (or last before) trade_date and not yet closed that day
                    qrows = con.execute(
                        f"SELECT {cols} FROM canonical_trading_restrictions WHERE source=? AND (end_date IS NULL OR end_date>=?) "
                        "AND source_date=(SELECT MAX(source_date) FROM canonical_trading_restrictions "
                        "WHERE source=? AND source_date<=? AND (end_date IS NULL OR end_date>=?)) ORDER BY symbol ASC",
                        (src, trade_date, src, trade_date, trade_date),
                    ).fetchall()
                else:
                    # Dispositions are published before they start, so keep announced-but-not-started rows too.
                    qrows = con.execute(
                        f"SELECT {cols} FROM canonical_trading_restrictions WHERE source=? AND source_date<=? "
                        "AND (end_date IS NULL OR end_date>=?) ORDER BY symbol ASC, start_date ASC, source_date ASC",
                        (src, trade_date, trade_date),
                    ).fetchall()
                restrictions_by_source[src] = [dict(r) for r in qrows]

        # 2) Query canonical_futures_daily for TXF/TX day (and optional night) session
        txf_day_row: dict[str, Any] | None = None
        txf_night_row: dict[str, Any] | None = None
        if "canonical_futures_daily" in tables:
            r_day = con.execute(
                "SELECT symbol, date, contract_month, session, open, high, low, close, change, change_pct "
                "FROM canonical_futures_daily WHERE date=? AND symbol IN ('TXF','TX') AND session='day' "
                "ORDER BY contract_month ASC LIMIT 1",
                (trade_date,),
            ).fetchone()
            if r_day:
                txf_day_row = dict(r_day)
            r_night = con.execute(
                "SELECT symbol, date, contract_month, session, open, high, low, close, change, change_pct "
                "FROM canonical_futures_daily WHERE date=? AND symbol IN ('TXF','TX') AND session='night' "
                "ORDER BY contract_month ASC LIMIT 1",
                (trade_date,),
            ).fetchone()
            if r_night:
                txf_night_row = dict(r_night)
    finally:
        con.close()

    fixtures: dict[str, dict[str, Any]] = {}
    provenance: list[dict[str, Any]] = []
    ts_payloads: dict[str, Any] = {}
    expected_restriction_rows: dict[str, list[tuple[Any, ...]]] = {}
    check_key_by_fixture: dict[str, str] = {}

    def _expected_rows(rows: Sequence[Mapping[str, Any]], *, start: Any, end: Any, announced: Any) -> list[tuple[Any, ...]]:
        """What the production parser must hand back, taken from the D1 columns, not from the rebuilt payload."""
        out: list[tuple[Any, ...]] = []
        for r in rows:
            lin = _parse_lineage_json(r.get("lineage_json"))
            detail = _strip_restriction_title_prefix(r.get("title"), str(r["restriction_type"]), str(r["symbol"]))
            name = str(lin.get("name") or "").strip()
            out.append((str(r["symbol"]), start(r, lin), end(r), announced(r, lin), name or None, detail or None))
        return sorted(out, key=lambda t: tuple(str(v or "") for v in t))

    def _add_fixture(
        method: str,
        url: str,
        body: Any,
        *,
        source: str,
        source_table: str,
        source_filter: str = "",
        row_count: int = 0,
        parser_name: str = "",
        headers: Mapping[str, str] | None = None,
        check_key: str = "",
        note: str = "",
    ) -> str:
        fkey = f"{method.upper()} {url}"
        check_key_by_fixture[fkey] = check_key or (source_filter if source_filter.startswith("official.") else "")
        fixtures[fkey] = {
            "status_code": 200,
            "headers": dict(headers or {"Content-Type": "application/json"}),
            "body": body,
        }
        provenance.append(
            {
                "fixture_key": fkey,
                "source": source,
                "source_table": source_table,
                "source_filter": source_filter,
                "row_count": row_count,
                "parser_verified": None,
                "parser_name": parser_name if check_key_by_fixture[fkey] else "",
                "note": note,
            }
        )
        return fkey

    # --- A) TWSE Disposition (official.twse_punish) ---
    twse_punish_rows = restrictions_by_source["official.twse_punish"]
    twse_punish_data: list[list[str]] = []
    for r in twse_punish_rows:
        lin = _parse_lineage_json(r.get("lineage_json"))
        start = str(r.get("start_date") or trade_date)
        end = str(r.get("end_date") or trade_date)
        ann = str(lin.get("announced_date") or r.get("source_date") or start)
        name = str(lin.get("name") or "")
        detail = _strip_restriction_title_prefix(r.get("title"), "disposition", str(r["symbol"]))
        twse_punish_data.append(
            [_iso_to_roc_slash(ann), str(r["symbol"]), name, f"{_iso_to_roc_slash(start)}～{_iso_to_roc_slash(end)}", detail]
        )
    twse_punish_body = {
        "stat": "OK",
        "fields": ["公布日期", "證券代號", "證券名稱", "處置起迄時間", "處置條件"],
        "data": twse_punish_data,
    }
    twse_punish_src = "rebuilt_from_d1" if "official.twse_punish" in sources_with_history else "synthetic"
    _add_fixture(
        "GET",
        "https://www.twse.com.tw/rwd/zh/announcement/punish",
        twse_punish_body,
        source=twse_punish_src,
        source_table="market.canonical_trading_restrictions",
        source_filter="official.twse_punish",
        row_count=len(twse_punish_rows),
        parser_name="worker/src/lib/officialRestrictionSources.ts::twseDispositionSnapshot",
    )
    ts_payloads["official.twse_punish"] = twse_punish_body
    expected_restriction_rows["official.twse_punish"] = _expected_rows(
        twse_punish_rows, start=lambda r, lin: str(r.get("start_date") or trade_date), end=lambda r: str(r.get("end_date") or trade_date), announced=lambda r, lin: str(lin.get("announced_date") or r.get("source_date") or r.get("start_date") or trade_date)
    )

    # --- B) TWSE Attention (official.twse_notice) ---
    twse_notice_rows = restrictions_by_source["official.twse_notice"]
    twse_notice_data: list[list[str]] = []
    twse_notice_src = "rebuilt_from_d1" if (has_restrictions_table and twse_notice_rows) else "synthetic"
    if twse_notice_rows:
        # The production parser keeps only the newest notice day, so one day is used for the whole list.
        notice_day = min(
            max(str(_parse_lineage_json(r.get("lineage_json")).get("announced_date") or r.get("source_date") or trade_date) for r in twse_notice_rows),
            trade_date,
        )
        for r in twse_notice_rows:
            lin = _parse_lineage_json(r.get("lineage_json"))
            name = str(lin.get("name") or "")
            detail = _strip_restriction_title_prefix(r.get("title"), "attention", str(r["symbol"]))
            twse_notice_data.append([str(r["symbol"]), name, _iso_to_roc_dot(notice_day), detail])
        expected_restriction_rows["official.twse_notice"] = _expected_rows(
            twse_notice_rows, start=lambda r, lin: trade_date, end=lambda r: None, announced=lambda r, lin: notice_day
        )
    else:
        # twseAttentionSnapshot throws empty_window:20d if data is empty; provide explicit synthetic placeholder
        twse_notice_data.append(["999999", "W5SyntheticNotice", _iso_to_roc_dot(trade_date), "第一款"])
        expected_restriction_rows["official.twse_notice"] = [("999999", trade_date, None, trade_date, "W5SyntheticNotice", "第一款")]
    twse_notice_body = {
        "stat": "OK",
        "fields": ["證券代號", "證券名稱", "日期", "注意交易資訊"],
        "data": twse_notice_data,
    }
    _add_fixture(
        "GET",
        "https://www.twse.com.tw/rwd/zh/announcement/notice",
        twse_notice_body,
        source=twse_notice_src,
        source_table="market.canonical_trading_restrictions",
        source_filter="official.twse_notice",
        row_count=len(twse_notice_rows),
        parser_name="worker/src/lib/officialRestrictionSources.ts::twseAttentionSnapshot",
    )
    ts_payloads["official.twse_notice"] = twse_notice_body

    # --- C) TWSE Halt (official.twse_halt) ---
    twse_halt_rows = restrictions_by_source["official.twse_halt"]
    twse_halt_data: list[list[str]] = []
    for r in twse_halt_rows:
        lin = _parse_lineage_json(r.get("lineage_json"))
        start = str(r.get("start_date") or r.get("source_date") or trade_date)
        end = r.get("end_date")
        name = str(lin.get("name") or "")
        detail = _strip_restriction_title_prefix(r.get("title"), "halted", str(r["symbol"]))
        resume_roc = _iso_to_roc_slash(_iso_add_days(str(end), 1)) if end else ""
        resume_time = "08:00" if end else ""
        twse_halt_data.append([str(r["symbol"]), name, _iso_to_roc_slash(start), detail, resume_roc, resume_time])
    twse_halt_body = {
        "stat": "OK",
        "fields": ["證券代號", "證券名稱", "暫停交易日期", "暫停交易時間", "恢復交易日期", "恢復交易時間"],
        "data": twse_halt_data,
    }
    twse_halt_src = "rebuilt_from_d1" if "official.twse_halt" in sources_with_history else "synthetic"
    _add_fixture(
        "GET",
        "https://www.twse.com.tw/rwd/zh/afterTrading/TWTAWU",
        twse_halt_body,
        source=twse_halt_src,
        source_table="market.canonical_trading_restrictions",
        source_filter="official.twse_halt",
        row_count=len(twse_halt_rows),
        parser_name="worker/src/lib/officialRestrictionSources.ts::twseHaltSnapshot",
    )
    ts_payloads["official.twse_halt"] = {"body": twse_halt_body, "window_start": _iso_add_days(trade_date, -365)}
    expected_restriction_rows["official.twse_halt"] = _expected_rows(
        twse_halt_rows, start=lambda r, lin: str(r.get("start_date") or r.get("source_date") or trade_date), end=lambda r: str(r["end_date"]) if r.get("end_date") else None, announced=lambda r, lin: str(r.get("start_date") or r.get("source_date") or trade_date)
    )

    # --- D) TPEx Disposition (official.tpex_punish) ---
    tpex_punish_rows = restrictions_by_source["official.tpex_punish"]
    tpex_punish_body: list[dict[str, str]] = []
    for r in tpex_punish_rows:
        lin = _parse_lineage_json(r.get("lineage_json"))
        start = str(r.get("start_date") or trade_date)
        end = str(r.get("end_date") or trade_date)
        ann = str(lin.get("announced_date") or r.get("source_date") or start)
        name = str(lin.get("name") or "")
        detail = _strip_restriction_title_prefix(r.get("title"), "disposition", str(r["symbol"]))
        tpex_punish_body.append(
            {
                "Date": _iso_to_roc_compact(ann),
                "SecuritiesCompanyCode": str(r["symbol"]),
                "CompanyName": name,
                "DispositionPeriod": f"{_iso_to_roc_slash(start)}～{_iso_to_roc_slash(end)}",
                "DispositionReasons": detail,
            }
        )
    tpex_punish_src = "rebuilt_from_d1" if "official.tpex_punish" in sources_with_history else "synthetic"
    for url in (
        "https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information",
        "https://www.tpex.org.tw/openapi/v1/tpex_disposal_information",
    ):
        _add_fixture(
            "GET",
            url,
            tpex_punish_body,
            source=tpex_punish_src,
            source_table="market.canonical_trading_restrictions",
            source_filter="official.tpex_punish",
            row_count=len(tpex_punish_rows),
            parser_name="worker/src/lib/officialRestrictionSources.ts::tpexDispositionSnapshot",
        )
    ts_payloads["official.tpex_punish"] = tpex_punish_body
    expected_restriction_rows["official.tpex_punish"] = _expected_rows(
        tpex_punish_rows, start=lambda r, lin: str(r.get("start_date") or trade_date), end=lambda r: str(r.get("end_date") or trade_date), announced=lambda r, lin: str(lin.get("announced_date") or r.get("source_date") or r.get("start_date") or trade_date)
    )

    # --- E) TPEx Attention (official.tpex_notice) ---
    tpex_notice_rows = restrictions_by_source["official.tpex_notice"]
    tpex_notice_body: list[dict[str, str]] = []
    for r in tpex_notice_rows:
        lin = _parse_lineage_json(r.get("lineage_json"))
        ann = str(lin.get("announced_date") or r.get("source_date") or trade_date)
        name = str(lin.get("name") or "")
        detail = _strip_restriction_title_prefix(r.get("title"), "attention", str(r["symbol"]))
        tpex_notice_body.append(
            {
                "Date": _iso_to_roc_compact(ann),
                "SecuritiesCompanyCode": str(r["symbol"]),
                "CompanyName": name,
                "TradingInformation": detail,
            }
        )
    tpex_notice_src = "rebuilt_from_d1" if "official.tpex_notice" in sources_with_history else "synthetic"
    for url in (
        "https://w5-frozen-controller.local/tpex/openapi/tpex_trading_warning_information",
        "https://www.tpex.org.tw/openapi/v1/tpex_trading_warning_information",
    ):
        _add_fixture(
            "GET",
            url,
            tpex_notice_body,
            source=tpex_notice_src,
            source_table="market.canonical_trading_restrictions",
            source_filter="official.tpex_notice",
            row_count=len(tpex_notice_rows),
            parser_name="worker/src/lib/officialRestrictionSources.ts::tpexAttentionSnapshot",
        )
    ts_payloads["official.tpex_notice"] = tpex_notice_body
    expected_restriction_rows["official.tpex_notice"] = _expected_rows(
        tpex_notice_rows, start=lambda r, lin: trade_date, end=lambda r: None, announced=lambda r, lin: str(lin.get("announced_date") or r.get("source_date") or trade_date)
    )

    # --- F) TPEx Halt (official.tpex_halt) ---
    tpex_halt_rows = restrictions_by_source["official.tpex_halt"]
    tpex_halt_body: list[dict[str, str]] = []
    roc_year = str(int(trade_date[:4]) - 1911)
    serial = 1
    for r in tpex_halt_rows:
        lin = _parse_lineage_json(r.get("lineage_json"))
        start = str(r.get("start_date") or r.get("source_date") or trade_date)
        end = r.get("end_date")
        name = str(lin.get("name") or "")
        detail = _strip_restriction_title_prefix(r.get("title"), "halted", str(r["symbol"]))
        tpex_halt_body.append(
            {
                "Serial": str(serial),
                "Date": roc_year,
                "SecuritiesCompanyCode": str(r["symbol"]),
                "CompanyName": name,
                "DateOfSuspendedTrading": _iso_to_roc_compact(start),
                "TimeOfSuspendedTrading": detail,
                "DateOfResumedTrading": _iso_to_roc_compact(_iso_add_days(str(end), 1)) if end else "",
                "TimeOfResumedTrading": "08:00" if end else "",
            }
        )
        serial += 1
    tpex_halt_src = "rebuilt_from_d1" if "official.tpex_halt" in sources_with_history else "synthetic"
    for url in (
        "https://w5-frozen-controller.local/tpex/openapi/tpex_spendi_history",
        "https://www.tpex.org.tw/openapi/v1/tpex_spendi_history",
    ):
        _add_fixture(
            "GET",
            url,
            tpex_halt_body,
            source=tpex_halt_src,
            source_table="market.canonical_trading_restrictions",
            source_filter="official.tpex_halt",
            row_count=len(tpex_halt_rows),
            parser_name="worker/src/lib/officialRestrictionSources.ts::tpexHaltSnapshot",
        )
    ts_payloads["official.tpex_halt"] = tpex_halt_body
    expected_restriction_rows["official.tpex_halt"] = _expected_rows(
        tpex_halt_rows, start=lambda r, lin: str(r.get("start_date") or r.get("source_date") or trade_date), end=lambda r: str(r["end_date"]) if r.get("end_date") else None, announced=lambda r, lin: str(r.get("start_date") or r.get("source_date") or trade_date)
    )

    # --- G) TAIFEX Futures Quote (#1 & #2) ---
    def _quote_prices(row: Mapping[str, Any] | None) -> tuple[float, float, str]:
        if row is not None and row.get("close") is not None:
            close_v = float(row["close"])
            chg = row.get("change")
            if chg is not None and close_v - float(chg) > 0:
                return round(close_v, 4), round(close_v - float(chg), 4), "rebuilt_from_d1"
            ref_v = float(row.get("open") or 0) or close_v
            return round(close_v, 4), round(ref_v, 4), "synthetic"  # no reference price in D1: this one is made up
        return 22500.0, 22450.0, "synthetic"

    day_last, day_ref, day_src = _quote_prices(txf_day_row)
    night_last, night_ref, night_src = _quote_prices(txf_night_row or txf_day_row)
    night_note = "" if txf_night_row else "no night-session row in D1: the night quote repeats the day-session price"
    compact_day = trade_date.replace("-", "")
    taifex_body = {
        "RtCode": "0",
        "RtData": {
            "QuoteList": [
                {
                    "SymbolID": "TXFA6-F",
                    "CLastPrice": f"{day_last}",
                    "CRefPrice": f"{day_ref}",
                    "CDate": compact_day,
                    "CTime": "134500",
                },
                {
                    "SymbolID": "TXFA6-M",
                    "CLastPrice": f"{night_last}",
                    "CRefPrice": f"{night_ref}",
                    "CDate": compact_day,
                    "CTime": "050000",
                },
            ]
        },
    }
    taifex_proxy_quote = {
        "lastPrice": night_last,
        "refPrice": night_ref,
        "changePoints": round(night_last - night_ref, 6),
        "changePct": round(((night_last - night_ref) / night_ref) * 100.0, 6),
        "date": compact_day,
        "time": "050000",
        "symbol": "TXFA6-M",
    }
    _add_fixture(
        "POST",
        "https://mis.taifex.com.tw/futures/api/getQuoteList",
        taifex_body,
        source=day_src,
        source_table="market.canonical_futures_daily",
        source_filter="symbol IN ('TXF','TX') AND session='day'",
        row_count=1 if day_src == "rebuilt_from_d1" else 0,
        parser_name="worker/src/lib/twseApi.ts::parseTaifexQuoteBody",
        check_key="taifex",
        note=night_note,
    )
    _add_fixture(
        "POST",
        "https://w5-frozen-controller.local/taifex-quote",
        {"quote": taifex_proxy_quote},
        source=night_src,
        source_table="market.canonical_futures_daily",
        source_filter="symbol IN ('TXF','TX') AND session IN ('night','day')",
        row_count=1 if night_src == "rebuilt_from_d1" else 0,
        parser_name="ml-controller/services/taifex_quote.py::parse_taifex_quote",
        check_key="taifex",
        note=night_note,
    )
    ts_payloads["taifex_day"] = taifex_body
    ts_payloads["taifex_night"] = taifex_body
    ts_payloads["taifex_proxy"] = taifex_proxy_quote

    # --- H) TWSE Ad-Hoc News List (#5) ---
    news_body = [
        {
            "Title": "臺灣證券交易所一般宣導公告（非休市）",
            "Url": "https://www.twse.com.tw/",
            "Date": _iso_to_roc_compact(trade_date),
        }
    ]
    _add_fixture(
        "GET",
        "https://openapi.twse.com.tw/v1/news/newsList",
        news_body,
        source="synthetic",
        source_table="",
        source_filter="no_adhoc_closure_fixed_notice",
        row_count=1,
        parser_name="worker/src/lib/schedulerPolicy.ts::parseTwseAdHocClosures",
        check_key="twse_news_list",
    )
    ts_payloads["twse_news_list"] = news_body

    # --- I) TWSE Holiday Schedules (#10 & #11) ---
    cur_year = int(trade_date[:4])
    holiday_rwd_checks: list[dict[str, Any]] = []
    expected_holidays: dict[int, list[str]] = {}
    openapi_rows_cur: list[dict[str, str]] = []
    openapi_src_cur = "synthetic"
    for yr in (cur_year, cur_year + 1):
        kv_rows = _extract_kv_holiday_dates(kv_snapshot, yr, exclude_date=trade_date)
        yr_src = "rebuilt_from_d1" if kv_rows else "synthetic"
        yr_rows = kv_rows if kv_rows else _synthetic_twse_holidays_for_year(yr, exclude_date=trade_date)
        expected_holidays[yr] = sorted({d for d, _name, _desc in yr_rows})
        rwd_body = {
            "stat": "ok",
            "data": [[d, name, desc] for d, name, desc in yr_rows],
        }
        _add_fixture(
            "GET",
            f"https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule?date={yr}0101&response=json",
            rwd_body,
            source=yr_src,
            source_table="kv.market:twse_holiday_schedule:v2" if yr_src == "rebuilt_from_d1" else "",
            source_filter=f"year={yr}",
            row_count=len(yr_rows),
            parser_name="worker/src/lib/twseHolidayCalendar.ts::rwdPayloadToTwseRows",
            check_key="twse_holiday_rwd",
        )
        if yr == cur_year:
            _add_fixture(
                "GET",
                "https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule",
                rwd_body,
                source=yr_src,
                source_table="kv.market:twse_holiday_schedule:v2" if yr_src == "rebuilt_from_d1" else "",
                source_filter=f"year={yr}",
                row_count=len(yr_rows),
                parser_name="worker/src/lib/twseHolidayCalendar.ts::rwdPayloadToTwseRows",
                check_key="twse_holiday_rwd",
            )
            openapi_rows_cur = [
                {"Date": _iso_to_roc_compact(d), "Name": name, "Description": desc}
                for d, name, desc in yr_rows
            ]
            openapi_src_cur = yr_src
        holiday_rwd_checks.append({"year": yr, "body": rwd_body})

    _add_fixture(
        "GET",
        "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule",
        openapi_rows_cur,
        source=openapi_src_cur,
        source_table="kv.market:twse_holiday_schedule:v2" if openapi_src_cur == "rebuilt_from_d1" else "",
        source_filter=f"year={cur_year}",
        row_count=len(openapi_rows_cur),
        parser_name="worker/src/lib/twseHolidayCalendar.ts::openApiRowsToTwseRows",
        check_key="twse_holiday_openapi",
    )
    ts_payloads["twse_holiday_rwd"] = holiday_rwd_checks
    ts_payloads["twse_holiday_openapi"] = {"year": cur_year, "body": openapi_rows_cur}

    # --- J) Ex-Dividend (#9) ---
    ex_div_rows: list[dict[str, Any]] = []
    ex_div_src = "synthetic"
    raw_ex_div = (kv_snapshot or {}).get("market:ex_dividend_forecast")
    if raw_ex_div:
        try:
            parsed_ex = json.loads(raw_ex_div) if isinstance(raw_ex_div, str) else raw_ex_div
            if isinstance(parsed_ex, list):
                ex_div_rows = [dict(r) for r in parsed_ex if isinstance(r, Mapping)]
                ex_div_src = "rebuilt_from_d1"
        except Exception:
            ex_div_rows = []
    twse_ex_raw: list[dict[str, str]] = []
    expected_ex: list[tuple[Any, ...]] = []
    for row in ex_div_rows:
        sym = str(row.get("symbol") or "").strip()
        ex_date = str(row.get("ex_date") or "").strip()
        if not re.fullmatch(r"\d{4,6}", sym) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", ex_date):
            continue
        et = str(row.get("type") or "cash")
        label = "權息" if et == "both" else ("權" if et == "stock" else "息")
        expected_ex.append((sym, ex_date, et, row.get("cash_dividend"), row.get("stock_dividend")))
        twse_ex_raw.append(
            {
                "Date": _iso_to_roc_compact(ex_date),
                "Code": sym,
                "Exdividend": label,
                "CashDividend": "" if row.get("cash_dividend") is None else str(row["cash_dividend"]),
                "StockDividendRatio": "" if row.get("stock_dividend") is None else str(row["stock_dividend"]),
            }
        )
    _add_fixture(
        "GET",
        "https://w5-frozen-controller.local/twse/ex-dividend",
        ex_div_rows,
        source=ex_div_src,
        source_table="kv.market:ex_dividend_forecast" if ex_div_src == "rebuilt_from_d1" else "",
        source_filter="ex_dividend_forecast",
        row_count=len(ex_div_rows),
        parser_name="ml-controller/services/official_market_events.py::parse_twse_ex_dividend",
        check_key="ex_dividend",
    )
    _add_fixture(
        "GET",
        "https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL",
        twse_ex_raw,
        source=ex_div_src,
        source_table="kv.market:ex_dividend_forecast" if ex_div_src == "rebuilt_from_d1" else "",
        source_filter="TWT48U_ALL",
        row_count=len(twse_ex_raw),
        parser_name="ml-controller/services/official_market_events.py::parse_twse_ex_dividend",
        check_key="ex_dividend",
    )
    _add_fixture(
        "GET",
        "https://www.tpex.org.tw/openapi/v1/tpex_exright_prepost",
        [],
        source="synthetic",
        source_table="",
        source_filter="tpex_exright_prepost",
        row_count=0,
        parser_name="ml-controller/services/official_market_events.py::parse_tpex_ex_dividend",
        check_key="ex_dividend",
    )

    ts_payloads["ex_dividend"] = twse_ex_raw  # Python-parsed below; listed here so a tamper test can reach it

    # --- K) FinLab Backfill (#12) ---
    backfill_body: dict[str, Any] = {
        "status": "ok",
        "run_id": f"w5-synthetic-finlab-{trade_date}",
        "function_call_id": f"w5-synthetic-{trade_date}",
        "dispatch_attempt": 1,
    }
    backfill_src = "synthetic"
    backfill_rows = 0
    if ops_sqlite_path and Path(ops_sqlite_path).is_file():
        ocon = sqlite3.connect(str(ops_sqlite_path))
        ocon.row_factory = sqlite3.Row
        try:
            otables = {str(r[0]) for r in ocon.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "finlab_backfill_runs" in otables:
                bf = ocon.execute(
                    "SELECT run_id, generated_at, dataset_count, finlab_rows, status "
                    "FROM finlab_backfill_runs WHERE substr(generated_at, 1, 10)=? OR run_id LIKE ? "
                    "ORDER BY generated_at DESC LIMIT 1",
                    (trade_date, f"%{trade_date.replace('-', '')}%"),
                ).fetchone()
                if bf:
                    backfill_body = {
                        "status": str(bf["status"] or "ok"),
                        "run_id": str(bf["run_id"]),
                        "function_call_id": f"w5-rebuilt-{bf['run_id']}",
                        "dispatch_attempt": 1,
                        "dataset_count": int(bf["dataset_count"] or 0),
                        "finlab_rows": int(bf["finlab_rows"] or 0),
                    }
                    backfill_src = "rebuilt_from_d1"
                    backfill_rows = 1
        finally:
            ocon.close()
    _add_fixture(
        "POST",
        "https://w5-frozen-controller.local/finlab/backfill/run",
        backfill_body,
        source=backfill_src,
        source_table="ops.finlab_backfill_runs" if backfill_src == "rebuilt_from_d1" else "",
        source_filter=f"date={trade_date}",
        row_count=backfill_rows,
        note="function_call_id and dispatch_attempt are invented; run_id/status/counts come from the D1 row" if backfill_rows else "",
        parser_name="worker/src/lib/controllerResearchWorkflows.ts::postFinLabRun",
    )

    # --- L) Pages Warmup (#13) ---
    _add_fixture(
        "GET",
        "https://w5-frozen-pages.local/",
        {"ok": True, "source": "synthetic_pages_warmup"},
        source="synthetic",
        source_table="",
        source_filter="pages_warmup_ping",
        row_count=0,
        parser_name="worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup",
    )

    # --- M) Round-Trip Verification via REAL Production Parsers (12/28 12:12 rule #2) ---
    if payload_mutator is not None:
        payload_mutator(ts_payloads)
    roundtrip: dict[str, Any] = {"verified": False, "checked_count": 0, "mismatches": []}
    if verify_with_real_parsers:
        ts_out = _run_production_ts_official_parsers(trade_date, ts_payloads)
        ts_results = ts_out.get("results") or {}
        ts_errors = ts_out.get("errors") or {}
        mismatches: list[dict[str, Any]] = []

        # Verify all 6 restriction sources
        for src_name, expected_tuples in expected_restriction_rows.items():
            roundtrip["checked_count"] += 1
            if src_name in ts_errors:
                mismatches.append({"source": src_name, "error": ts_errors[src_name]})
                continue
            snap = ts_results.get(src_name) or {}
            actual_tuples = sorted(
                (
                    (str(r.get("symbol") or ""), r.get("startDate"), r.get("endDate"), r.get("announcedDate"), r.get("name"), r.get("detail"))
                    for r in (snap.get("rows") or [])
                ),
                key=lambda t: tuple(str(v or "") for v in t),
            )
            if actual_tuples != expected_tuples:
                mismatches.append(
                    {
                        "source": src_name,
                        "expected_count": len(expected_tuples),
                        "actual_count": len(actual_tuples),
                        "expected_sample": expected_tuples[:5],
                        "actual_sample": actual_tuples[:5],
                    }
                )

        # Verify TAIFEX day & night via Worker TS parser AND Controller Python parser
        from services.taifex_quote import parse_taifex_quote as py_parse_taifex_quote

        for label, mtype, exp_last, exp_ref in (
            ("taifex_day", "0", day_last, day_ref),
            ("taifex_night", "1", night_last, night_ref),
        ):
            roundtrip["checked_count"] += 1
            ts_q = ts_results.get(label)
            py_q = py_parse_taifex_quote(taifex_body, mtype)
            if label in ts_errors or not ts_q or not py_q:
                mismatches.append({"source": label, "error": ts_errors.get(label, "parsed_null")})
                continue
            if (
                abs(float(ts_q["lastPrice"]) - exp_last) > 1e-6
                or abs(float(ts_q["refPrice"]) - exp_ref) > 1e-6
                or str(ts_q.get("date")) != compact_day
                or abs(float(py_q["lastPrice"]) - exp_last) > 1e-6
                or abs(float(py_q["refPrice"]) - exp_ref) > 1e-6
            ):
                mismatches.append({"source": label, "expected": [exp_last, exp_ref, compact_day], "ts": ts_q, "py": py_q})
            elif label == "taifex_night" and any(
                (abs(float(py_q[k]) - float(v)) > 1e-5) if isinstance(v, float) else py_q[k] != v for k, v in taifex_proxy_quote.items()
            ):
                mismatches.append({"source": "taifex_proxy", "expected": py_q, "actual": taifex_proxy_quote})

        # Verify TWSE newsList produces 0 ad-hoc closures
        roundtrip["checked_count"] += 1
        if "twse_news_list" in ts_errors or ts_results.get("twse_news_list") != []:
            mismatches.append({"source": "twse_news_list", "error": ts_errors.get("twse_news_list"), "actual": ts_results.get("twse_news_list")})

        # Verify TWSE holiday RWD & OpenAPI pass validateTwseClosures
        roundtrip["checked_count"] += 1
        for item in ts_results.get("twse_holiday_rwd") or []:
            if item.get("validation_error") is not None or item.get("dates") != expected_holidays.get(int(item.get("year") or 0)):
                mismatches.append({"source": f"twse_holiday_rwd:{item.get('year')}", "detail": item})
        if "twse_holiday_rwd" in ts_errors:
            mismatches.append({"source": "twse_holiday_rwd", "error": ts_errors["twse_holiday_rwd"]})
        roundtrip["checked_count"] += 1
        oa_res = ts_results.get("twse_holiday_openapi") or {}
        if "twse_holiday_openapi" in ts_errors or oa_res.get("validation_error") is not None or oa_res.get("dates") != expected_holidays[cur_year]:
            mismatches.append({"source": "twse_holiday_openapi", "error": ts_errors.get("twse_holiday_openapi"), "detail": oa_res})

        # Verify Python ex-dividend parser round-trip (uses real `services/official_market_events.py` pure parsers)
        try:
            from services.official_market_events import parse_tpex_ex_dividend, parse_twse_ex_dividend
        except ModuleNotFoundError as exc:
            if exc.name != "httpx":
                raise
            import importlib.util
            import types

            stub_httpx = types.ModuleType("httpx")
            stub_httpx.AsyncClient = object  # type: ignore[attr-defined]
            stub_httpx.RequestError = Exception  # type: ignore[attr-defined]
            prev_httpx = sys.modules.get("httpx")
            sys.modules["httpx"] = stub_httpx
            try:
                spec = importlib.util.spec_from_file_location(
                    "_w5_official_market_events_pure",
                    ML_CONTROLLER_DIR / "services" / "official_market_events.py",
                )
                assert spec is not None and spec.loader is not None
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                parse_twse_ex_dividend = mod.parse_twse_ex_dividend
                parse_tpex_ex_dividend = mod.parse_tpex_ex_dividend
            finally:
                if prev_httpx is None:
                    sys.modules.pop("httpx", None)
                else:
                    sys.modules["httpx"] = prev_httpx

        roundtrip["checked_count"] += 1
        parsed_twse_ex = parse_twse_ex_dividend(twse_ex_raw)
        parsed_tpex_ex = parse_tpex_ex_dividend([])
        actual_ex = [tuple(r[k] for k in ("symbol", "ex_date", "type", "cash_dividend", "stock_dividend")) for r in parsed_twse_ex]
        if actual_ex != expected_ex or parsed_tpex_ex != []:
            mismatches.append({"source": "ex_dividend", "expected_twse": len(twse_ex_raw), "actual_twse": len(parsed_twse_ex)})

        roundtrip["mismatches"] = mismatches
        roundtrip["verified"] = len(mismatches) == 0

        # Only a fixture a production parser really read back may say so; the others stay None (= not verified).
        for p in provenance:
            p["parser_verified"] = roundtrip["verified"] if check_key_by_fixture[p["fixture_key"]] else None

        if not roundtrip["verified"]:
            raise JsonlConversionError(
                "official_fixture_roundtrip_mismatch",
                json.dumps(mismatches[:5], ensure_ascii=False),
            )

    return {
        "trade_date": trade_date,
        "http_fixtures": fixtures,
        "fixture_provenance": provenance,
        "official_fixture_roundtrip": roundtrip,
    }


def build_day_cassette(
    market_sqlite_path: str | Path,
    core_sqlite_path: str | Path,
    kv_json_path: str | Path,
    trade_date: str,
    out_path: str | Path,
    *,
    ops_sqlite_path: str | Path | None = None,
    verify_with_real_parsers: bool = True,
) -> dict[str, Any]:
    """Write `<trade_date>.json` for `w5_e2e_flow_parity.py` from the UNFILTERED market DB and a `{key: value}` KV dump.

    Rebuilds both intraday/EOD quote fixtures AND the 13 official/controller HTTP fixtures from D1 rows
    (12/28 12:12 SA ruling), verifies every rebuilt official fixture with the real production parsers,
    and tags every fixture in `metadata.fixture_provenance` as `rebuilt_from_d1` or `synthetic`.
    """
    import w5_external_cassette as w5c

    quotes = reconstruct_quotes_from_minute_bars(market_sqlite_path, trade_date, core_sqlite_path=core_sqlite_path)
    if not quotes["http_fixtures"]:
        raise JsonlConversionError("no_quotes_for_day", trade_date)  # e.g. the DB already lost its cutoff rows
    kv = json.loads(Path(kv_json_path).read_text(encoding="utf-8"))
    if not isinstance(kv, Mapping) or not kv.get("trading:config"):
        raise JsonlConversionError("kv_dump_missing_trading_config")

    # Start with minute-bar/EOD reconstructed fixtures, then overlay rebuilt official fixtures (12/28 12:12 ruling)
    merged_fixtures: dict[str, dict[str, Any]] = {}
    quote_provenance: list[dict[str, Any]] = []
    for f in quotes["http_fixtures"]:
        fkey = f"{f['method']} {f['url']}"
        merged_fixtures[fkey] = {k: f[k] for k in ("status_code", "headers", "body")}
        is_quote = ("yahoo.com" in f["url"]) or ("w5-frozen-shioaji.local" in f["url"]) or ("l5-market-data" in f["url"])
        quote_provenance.append(
            {
                "fixture_key": fkey,
                "source": "rebuilt_from_d1" if is_quote else "synthetic",
                "source_table": "market.intraday_minute_bars,market.stock_prices" if is_quote else "",
                "source_filter": f"date={trade_date}",
                "row_count": len(quotes["symbols_reconstructed"]) if is_quote else 0,
                "parser_verified": None,  # built by this tool, never read back by a production parser
                "parser_name": "",
            }
        )

    official = rebuild_official_http_fixtures(
        market_sqlite_path,
        trade_date,
        kv_snapshot=kv,
        ops_sqlite_path=ops_sqlite_path,
        verify_with_real_parsers=verify_with_real_parsers,
    )
    merged_fixtures.update(official["http_fixtures"])
    official_keys = {p["fixture_key"] for p in official["fixture_provenance"]}
    all_provenance = [p for p in quote_provenance if p["fixture_key"] not in official_keys] + list(official["fixture_provenance"])
    all_provenance.sort(key=lambda e: e["fixture_key"])
    for p in all_provenance:
        p["body_sha256"] = w5c.fixture_sha256(merged_fixtures[p["fixture_key"]])
    sources_used = sorted({p["source"] for p in all_provenance})
    input_source = "rebuilt_from_d1" if sources_used == ["rebuilt_from_d1"] else (
        "synthetic" if sources_used == ["synthetic"] else "rebuilt_from_d1_and_synthetic"
    )

    cassette = w5c.ExternalCassette.from_dict(
        {
            "trade_date": trade_date,
            "kv_snapshot": kv,
            "http_fixtures": merged_fixtures,
            "metadata": {
                "quote_source": quotes["quote_source"],
                "quote_source_disclosure": quotes["quote_source_disclosure"],
                "input_source": input_source,
                "fixture_provenance": all_provenance,
                "official_fixture_roundtrip": official["official_fixture_roundtrip"],
            },
        }
    )
    ensure_private_dir(Path(out_path).parent)
    _chmod_private_file(cassette.save(out_path))
    return {
        "trade_date": trade_date,
        "http_fixtures": len(cassette.http_fixtures),
        "kv_keys": len(cassette.kv_snapshot),
        "input_source": input_source,
        "official_roundtrip_verified": official["official_fixture_roundtrip"]["verified"],
        "official_roundtrip_checked": official["official_fixture_roundtrip"]["checked_count"],
    }


# ---------------------------------------------------------------------------
# CLI Entry Point
# ---------------------------------------------------------------------------

def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="W5 F11: Convert M1-c D1 JSONL exports into verified SQLite baselines."
    )
    parser.add_argument("--export-root", default="", help="Root directory containing <domain>/ JSONL subdirs")
    parser.add_argument("--out-dir", default="", help="Output directory for <domain>.sqlite (enforced chmod 700)")
    parser.add_argument("--domains", default="", help="Comma-separated domains to convert (default: auto-detect)")
    parser.add_argument("--domain", default="", help="Single-domain mode: domain name")
    parser.add_argument("--jsonl-dir", default="", help="Single-domain mode: JSONL directory")
    parser.add_argument("--out-sqlite", default="", help="Single-domain mode: output .sqlite file")
    parser.add_argument("--sha256sums", default="", help="Optional path to SHA256SUMS manifest")
    parser.add_argument(
        "--cutoff-date",
        default="",
        help="Optional SA #2 cutoff date (YYYY-MM-DD) applied to --cutoff-domains (e.g. 2026-12-28)",
    )
    parser.add_argument(
        "--cutoff-domains",
        default="market,learning",
        help="Comma-separated domains to apply --cutoff-date filtering to (default: market,learning)",
    )
    parser.add_argument("--export-window-start", default="", help="Optional export window start UTC ISO")
    parser.add_argument("--export-window-end", default="", help="Optional export window end UTC ISO")
    parser.add_argument(
        "--allow-fk-skew",
        action="store_true",
        help="Record FK violations from multi-DB export window without aborting conversion",
    )
    parser.add_argument("--cassette-date", default="", help="Build one day's cassette (YYYY-MM-DD) instead of converting")
    parser.add_argument("--market-sqlite", default="", help="Cassette mode: market DB BEFORE the cutoff filter")
    parser.add_argument("--core-sqlite", default="", help="Cassette mode: core DB (stock id -> symbol)")
    parser.add_argument("--ops-sqlite", default="", help="Cassette mode (optional): ops DB for finlab_backfill_runs rebuild")
    parser.add_argument("--kv-json", default="", help="Cassette mode: KV dump as one JSON object {key: value}")
    parser.add_argument("--out-cassette", default="", help="Cassette mode: output file")
    args = parser.parse_args(argv)

    try:
        if args.cassette_date:
            rec = build_day_cassette(
                args.market_sqlite,
                args.core_sqlite,
                args.kv_json,
                args.cassette_date,
                args.out_cassette,
                ops_sqlite_path=args.ops_sqlite or None,
            )
            print(json.dumps({"status": "OK", **rec}, sort_keys=True))
            return 0
        if args.domain and args.jsonl_dir and args.out_sqlite:
            rec = convert_domain_jsonl_to_sqlite(
                args.domain,
                args.jsonl_dir,
                args.out_sqlite,
                sha256sums_path=args.sha256sums or None,
                enforce_fk_check=not args.allow_fk_skew,
            )
            if args.cutoff_date:
                prec = filter_baseline_before_date(args.out_sqlite, args.domain, cutoff_date=args.cutoff_date)
                write_baseline_precision_manifest(Path(args.out_sqlite).parent, {args.domain: prec})
                rec["baseline_precision"] = {
                    "imprecise_table_count": prec["imprecise_table_count"],
                    "cutoff_date": args.cutoff_date,
                }
            print(json.dumps({"status": "OK", "domain": rec["domain"], "total_rows": rec["total_rows"], "tables_converted": rec["tables_converted"]}))
            return 0

        if not args.export_root or not args.out_dir:
            parser.error("Provide either (--export-root and --out-dir) or (--domain, --jsonl-dir, --out-sqlite)")

        dom_list = [d.strip() for d in args.domains.split(",") if d.strip()] if args.domains else None
        cutoff_map: dict[str, str] | None = None
        if args.cutoff_date:
            cutoff_map = {
                d.strip().lower(): args.cutoff_date.strip()
                for d in args.cutoff_domains.split(",")
                if d.strip()
            }
        window = (
            (args.export_window_start.strip(), args.export_window_end.strip())
            if args.export_window_start and args.export_window_end
            else None
        )
        summary = convert_export_root_to_sqlite(
            args.export_root,
            args.out_dir,
            domains=dom_list,
            sha256sums_path=args.sha256sums or None,
            cutoff_date_domains=cutoff_map,
            export_window_utc=window,
            enforce_fk_check=not args.allow_fk_skew,
        )
        print(
            json.dumps(
                {
                    "status": "OK",
                    "domains_converted": summary["domains_converted"],
                    "total_rows": sum(d["total_rows"] for d in summary["domains"].values()),
                },
                sort_keys=True,
            )
        )
        return 0
    except JsonlConversionError as exc:
        print(json.dumps({"status": "FAILED", "error_code": exc.code, "detail": str(exc)[:240]}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
