#!/usr/bin/env python3
"""Card #1028: Opt-in Test-Only PG16 Runtime Lock-Evidence Recorder (Zero Prod Impact).

Activated ONLY when env var `SV_RECORD_PG_LOCK_EVIDENCE=<jsonl_path>` is set
during local PG16 test runs (or via explicit `record_path` argument). When unset,
installing the hook is a zero-overhead no-op and NEVER alters production code.

Each JSONL line records ONLY non-sensitive metadata (NEVER DSNs, credentials, or
bound parameter values):
  - `runtime`: `"controller"` | `"worker"`
  - `test_file`: relative repo path of the test file
  - `domain`, `direction` (`"write"` | `"read"`)
  - `sql_sha8`, `normalized_sql_sha8`, `dynamic_pattern`, `d1_sql_preview`
  - `in_tx` (`bool`), `held_locks` (list of `{kind, domain, key, hash_fn, sql, lock_tag}`)
  - `required_locks`, `lock_satisfied` (`bool`), `pg16_verified` (`bool`)
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import tempfile
import threading
from pathlib import Path
from typing import Any, Iterator

ENV_VAR = "SV_RECORD_PG_LOCK_EVIDENCE"

_WRITE_LOCK = threading.Lock()
_DYNAMIC_LIST_RE = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")
_DYNAMIC_TUPLES_RE = re.compile(r"\(\?\+\)(?:\s*,\s*\(\?\+\))+")


def sql_sha8(sql: str) -> str:
    return hashlib.sha256(str(sql or "").encode("utf-8")).hexdigest()[:8]


def normalize_sql_whitespace(sql: str) -> str:
    return " ".join(str(sql or "").strip().split())


def normalize_dynamic_sql_pattern(sql: str) -> str:
    collapsed = normalize_sql_whitespace(sql)
    collapsed = _DYNAMIC_LIST_RE.sub("(?+)", collapsed)
    return _DYNAMIC_TUPLES_RE.sub("(?+)+", collapsed)


def serialize_held_locks(active_tx: Any) -> list[dict[str, Any]]:
    if active_tx is None:
        return []
    held_raw = getattr(active_tx, "held_locks", ()) or ()
    out: list[dict[str, Any]] = []
    for h in held_raw:
        out.append(
            {
                "kind": str(getattr(h, "kind", "advisory") or "advisory"),
                "domain": str(getattr(h, "domain", "") or ""),
                "key": str(getattr(h, "key", "") or ""),
                "hash_fn": str(getattr(h, "hash_fn", "hashtextextended") or "hashtextextended"),
                "sql": str(getattr(h, "sql", "") or ""),
                "lock_tag": str(getattr(h, "lock_tag", "") or ""),
            }
        )
    return out


def append_evidence_record(
    path: str | Path,
    *,
    runtime: str,
    test_file: str,
    domain: str,
    direction: str,
    d1_sql: str,
    in_tx: bool,
    held_locks: list[dict[str, Any]],
    required_locks: list[str],
    lock_satisfied: bool,
    pg16_verified: bool = True,
) -> dict[str, Any]:
    norm_sql = normalize_sql_whitespace(d1_sql)
    record = {
        "runtime": runtime,
        "test_file": test_file,
        "domain": str(domain or "").strip().lower(),
        "direction": "write" if str(direction).lower() == "write" else "read",
        "sql_sha8": sql_sha8(d1_sql),
        "normalized_sql_sha8": sql_sha8(norm_sql),
        "dynamic_pattern": normalize_dynamic_sql_pattern(norm_sql),
        "d1_sql_preview": norm_sql[:160],
        "in_tx": bool(in_tx),
        "held_locks": held_locks,
        "required_locks": list(required_locks),
        "lock_satisfied": bool(lock_satisfied),
        "pg16_verified": bool(pg16_verified),
    }
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n"
    with _WRITE_LOCK:
        with target.open("a", encoding="utf-8") as fh:
            fh.write(line)
    return record


@contextlib.contextmanager
def install_pg_lock_evidence_hook(
    test_file: str,
    *,
    record_path: str | Path | None = None,
    pg16_verified: bool = True,
) -> Iterator[Path | None]:
    """Non-invasively wrap `pg_d1_adapter.PgSqlRegistry.resolve` during a PG16 test run.

    When neither `record_path` nor `SV_RECORD_PG_LOCK_EVIDENCE` is set, yields `None`
    with zero patching and zero overhead.
    """
    raw_target = str(record_path) if record_path is not None else os.environ.get(ENV_VAR, "").strip()
    if not raw_target:
        yield None
        return

    from services import pg_d1_adapter  # noqa: E402

    target = Path(raw_target)
    orig_resolve = pg_d1_adapter.PgSqlRegistry.resolve

    def _recording_resolve(self: Any, domain: str, d1_sql: str, params: Any = ()) -> Any:
        active_tx = pg_d1_adapter._ACTIVE_PG_TX.get()
        held = serialize_held_locks(active_tx)
        try:
            resolved = orig_resolve(self, domain, d1_sql, params)
        except Exception as exc:
            # Record failed lock check (lock_satisfied=False) so negative tests can assert on it
            if getattr(exc, "code", "") == "pg_lock_required":
                try:
                    raw_res = self._resolve(domain, d1_sql, params)
                    req = [str(x).strip() for x in raw_res.locks if str(x or "").strip()]
                    direction = raw_res.direction
                except Exception:
                    req = []
                    direction = "write"
                append_evidence_record(
                    target,
                    runtime="controller",
                    test_file=test_file,
                    domain=domain,
                    direction=direction,
                    d1_sql=d1_sql,
                    in_tx=active_tx is not None,
                    held_locks=held,
                    required_locks=req,
                    lock_satisfied=False,
                    pg16_verified=pg16_verified,
                )
            raise

        req = [str(x).strip() for x in resolved.locks if str(x or "").strip()]
        append_evidence_record(
            target,
            runtime="controller",
            test_file=test_file,
            domain=domain,
            direction=resolved.direction,
            d1_sql=d1_sql,
            in_tx=active_tx is not None,
            held_locks=held,
            required_locks=req,
            lock_satisfied=True,
            pg16_verified=pg16_verified,
        )
        return resolved

    pg_d1_adapter.PgSqlRegistry.resolve = _recording_resolve  # type: ignore[method-assign]
    try:
        yield target
    finally:
        pg_d1_adapter.PgSqlRegistry.resolve = orig_resolve  # type: ignore[method-assign]


def merge_jsonl_to_evidence_snapshot(
    jsonl_paths: list[Path],
    out_json: Path,
) -> dict[str, Any]:
    """Deterministically deduplicate & merge PG16 JSONL lock-evidence logs into a committed snapshot."""
    dedup: dict[tuple[Any, ...], dict[str, Any]] = {}
    for jp in jsonl_paths:
        if not jp.is_file():
            continue
        for line in jp.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            if not rec.get("pg16_verified") or not rec.get("lock_satisfied"):
                continue
            if rec.get("direction") != "write":
                continue
            locks_sig = tuple(
                sorted(
                    (
                        str(h.get("kind") or ""),
                        str(h.get("domain") or ""),
                        str(h.get("key") or ""),
                        str(h.get("hash_fn") or ""),
                        str(h.get("sql") or ""),
                    )
                    for h in (rec.get("held_locks") or [])
                )
            )
            key = (
                rec.get("runtime"),
                rec.get("domain"),
                rec.get("normalized_sql_sha8"),
                bool(rec.get("in_tx")),
                locks_sig,
                rec.get("test_file"),
            )
            dedup[key] = {
                "runtime": rec["runtime"],
                "test_file": rec["test_file"],
                "domain": rec["domain"],
                "direction": "write",
                "sql_sha8": rec["sql_sha8"],
                "normalized_sql_sha8": rec["normalized_sql_sha8"],
                "dynamic_pattern": rec["dynamic_pattern"],
                "d1_sql_preview": rec["d1_sql_preview"],
                "in_tx": bool(rec["in_tx"]),
                "held_locks": rec.get("held_locks") or [],
                "required_locks": rec.get("required_locks") or [],
                "lock_satisfied": True,
                "pg16_verified": True,
            }

    records = sorted(
        dedup.values(),
        key=lambda r: (r["runtime"], r["domain"], r["test_file"], r["normalized_sql_sha8"], r["sql_sha8"]),
    )
    # Bind the snapshot to the lock code it was recorded with: a later edit makes it stale, not silently valid.
    import audit_per_statement_write_locks as audit_mod  # local import: only needed when merging

    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", encoding="utf-8") as tmp:
        tmp.write("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records))
        tmp.flush()
        audit = audit_mod.audit_repository(audit_mod.REPO_ROOT, runtime_evidence_path=Path(tmp.name))
    proven_files = sorted({st["file"] for st in audit["statements"] if st["proof_source"] == "pg16_runtime"})
    payload = {
        "schema_version": "stockvision-cloudsql-pg16-runtime-lock-evidence-v1",
        "spec_ref": "stockvision-board#1028",
        "lock_code_fingerprints": {
            rel: audit_mod.lock_code_fingerprint(rel, (audit_mod.REPO_ROOT / rel).read_text(encoding="utf-8-sig"))
            for rel in proven_files
        },
        "record_count": len(records),
        "records": records,
    }
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return payload
