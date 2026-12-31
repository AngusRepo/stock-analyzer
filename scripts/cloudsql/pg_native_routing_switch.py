#!/usr/bin/env python3
"""Card #958 (P5) + Card #965 / Card #953: Single Consolidated Domain Routing Switch CLI
(`db:routing:v1:<domain>` & `db:routing:strict`).

Claude SA Decisions enforced:
  - SA #5: Single consolidated routing switch tool (`pg_native_routing_switch.py`);
    duplicate `p5_switch_routing.py` deleted.
  - SA #6: `learning` mirror outbox tables (`pg_mirror_outbox_v1`, `pg_mirror_outbox_parts_v1`)
    are hardcoded to stay on D1 in code (`HARDCODED_D1_ONLY_OPS_TABLES`); NO unused
    `db:routing:v1:ops:learning_mirror_outbox` KV key is written.
  - SA #8: Only KV keys registered as `runtime_owned` in `kv_routing_runtime_registry.json`
    (all 7 domain keys + `db:routing:strict`) may be written, always emitting an audited receipt.
  - SA #10: Partial cutover failure NEVER auto-rolls back; keeps writers paused and writes a
    `SWITCH_INCOMPLETE` receipt with exact `switched_domains` and `unknown_or_not_switched_domains`
    for M1-c decision.
  - SA #11 / CR #15: Pre-create all 6 domain keys as `d1_only`, verify readback with retry
    (> 60s in prod), and wait KV cache TTL (>= 120s in prod) BEFORE enabling `db:routing:strict=true`.
  - CR #24 / PR #919: Switching `paper` from PG back to D1 unconditionally enforces the
    `p5_paper_rollback_guard` (snapshot invalidation + Worker write privilege revocation readback)
    BEFORE any KV mutation!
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
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
from pg_mirror_activate import CloudflareRestKVStore, FileKVStore, KVStore  # noqa: E402

try:
    import p5_paper_rollback_guard as rollback_guard  # type: ignore[import-not-found]
except ImportError:
    rollback_guard = None  # type: ignore[assignment]

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-switch-routing-receipt-v1"
PRESEED_SCHEMA_VERSION = "stockvision-p5-strict-precheck-v1"
VERIFY_SCHEMA_VERSION = "stockvision-p5-verify-cutover-v1"
VERIFY_GATE_COUNT = 8
VERIFY_MAX_AGE_SECONDS = 2 * 3600

VALID_DOMAINS: frozenset[str] = frozenset(common.ALL_7_DOMAINS)
D1_MODES: frozenset[str] = frozenset({"d1", "d1_only", "dual_write_read_d1"})
PG_MODES: frozenset[str] = frozenset({"pg", "pg_native", "pg_only"})
VALID_MODES: frozenset[str] = D1_MODES | PG_MODES
ALLOWED_ATOMIC_MODES: frozenset[str] = frozenset({"pg_only", "d1_only"})

CANONICAL_PAPER_WORKER_ROLES: tuple[str, ...] = ("sv_trade", "sv_worker_bg")
PAPER_WRITE_PRIVILEGES: tuple[str, ...] = ("INSERT", "UPDATE", "DELETE", "TRUNCATE")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class SplitOwnerModeError(ValueError):
    """Raised fail-closed when a non-atomic / split D1+PG routing mode is requested."""


class CutoverGateNotGoError(RuntimeError):
    """Raised fail-closed when switching to pg_only without a valid GO verify receipt."""


class RoutingReadbackError(RuntimeError):
    """Raised fail-closed when KV readback does not match the written value."""


class StrictPreconditionError(RuntimeError):
    """Raised fail-closed (SA #11) when enabling strict before all domain keys exist as d1_only."""


class PaperRollbackGuardError(RuntimeError):
    """Raised fail-closed (CR #24 / PR #919) when paper -> D1 rollback preconditions fail."""


class UnregisteredRoutingKeyError(RuntimeError):
    """Raised fail-closed (SA #8) when attempting to mutate a KV key not in runtime registry."""


def routing_key(domain: str) -> str:
    clean = str(domain or "").strip().lower()
    if clean not in VALID_DOMAINS:
        raise ValueError(f"invalid_domain:{clean!r}")
    return f"{common.ROUTING_KEY_PREFIX}{clean}"


def _assert_registered_kv_key(key: str) -> None:
    reg = common.load_kv_routing_runtime_registry()
    if key not in reg["keys"]:
        raise UnregisteredRoutingKeyError(
            f"REFUSED (SA #8): KV key {key!r} is not registered in kv_routing_runtime_registry.json"
        )


def _parse_current_engine(raw: Any) -> str:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            return "unknown"
    if isinstance(raw, dict):
        mode = str(raw.get("mode") or "").strip()
        if mode in D1_MODES:
            return "d1"
        if mode in PG_MODES:
            return "pg"
    return "unknown"


def _parse_routing_json(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    if isinstance(raw, dict):
        return raw
    try:
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _verify_paper_rollback_payload_fallback(payload: Any) -> dict[str, Any]:
    """PR #919-compatible fallback when `p5_paper_rollback_guard.py` is not yet merged on base branch."""
    if rollback_guard is not None:
        return rollback_guard.verify_rollback_preconditions_from_payload(payload)
    errors: list[str] = []
    if not isinstance(payload, Mapping):
        return {"ok": False, "errors": ["invalid_rollback_guard_payload"]}
    for req in ("trade_date", "writes_stopped_confirmed", "snapshot_rows", "role_privileges"):
        if req not in payload:
            errors.append(f"missing_required_field:{req}")
    trade_date = str(payload.get("trade_date") or "").strip()
    if not _DATE_RE.fullmatch(trade_date):
        errors.append(f"invalid_trade_date:{trade_date!r}")
    if payload.get("writes_stopped_confirmed") is not True:
        errors.append("writes_stopped_not_confirmed")

    snap_rows = payload.get("snapshot_rows")
    if not isinstance(snap_rows, list):
        errors.append("snapshot_rows_not_list")
    else:
        for row in snap_rows:
            if not isinstance(row, Mapping):
                errors.append("invalid_snapshot_row")
                continue
            if not row.get("invalidated_at"):
                errors.append(f"snapshot_not_invalidated:{row.get('trade_date')}")

    priv_rows = payload.get("role_privileges")
    if not isinstance(priv_rows, list) or not priv_rows:
        errors.append("role_privileges_empty")
    else:
        seen_false: set[tuple[str, str]] = set()
        for pr in priv_rows:
            if not isinstance(pr, Mapping):
                errors.append("invalid_role_privilege_row")
                continue
            role = str(pr.get("role") or "").strip()
            priv = str(pr.get("privilege") or "").strip().upper()
            has_priv = pr.get("has_privilege")
            if has_priv is True:
                errors.append(f"worker_still_has_write_privilege:{role}:{priv}")
            elif has_priv is False and role in CANONICAL_PAPER_WORKER_ROLES and priv in PAPER_WRITE_PRIVILEGES:
                seen_false.add((role, priv))
        for role in CANONICAL_PAPER_WORKER_ROLES:
            for priv in PAPER_WRITE_PRIVILEGES:
                if (role, priv) not in seen_false:
                    errors.append(f"missing_revocation_proof:{role}:{priv}")

    return {"ok": len(errors) == 0, "trade_date": trade_date, "errors": errors}


def _verify_paper_rollback_live_fallback(
    pg_dsn: str,
    trade_date: str,
    *,
    writes_stopped_confirmed: Any = False,
) -> dict[str, Any]:
    if rollback_guard is not None:
        return rollback_guard.verify_rollback_preconditions_live(
            pg_dsn, trade_date, writes_stopped_confirmed=writes_stopped_confirmed
        )
    if writes_stopped_confirmed is not True:
        return {"ok": False, "trade_date": trade_date, "errors": ["writes_stopped_not_confirmed"]}
    if not _DATE_RE.fullmatch(str(trade_date or "").strip()):
        return {"ok": False, "trade_date": trade_date, "errors": ["invalid_trade_date"]}
    if psycopg is None:
        return {"ok": False, "trade_date": trade_date, "errors": ["psycopg_missing"]}

    snap_rows: list[dict[str, Any]] = []
    priv_rows: list[dict[str, Any]] = []
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('paper.paper_kv_outage_snapshots_v1') IS NOT NULL")
            has_tbl = bool(cur.fetchone()[0])
            if has_tbl:
                cur.execute(
                    "SELECT trade_date, invalidated_at, invalidated_reason "
                    "FROM paper.paper_kv_outage_snapshots_v1 WHERE trade_date = %s",
                    (trade_date,),
                )
                for td, inv_at, inv_reason in cur.fetchall():
                    snap_rows.append(
                        {"trade_date": str(td), "invalidated_at": inv_at, "invalidated_reason": inv_reason}
                    )
                for role in CANONICAL_PAPER_WORKER_ROLES:
                    cur.execute("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname = %s)", (role,))
                    role_exists = bool(cur.fetchone()[0])
                    for priv in PAPER_WRITE_PRIVILEGES:
                        if role_exists:
                            cur.execute(
                                "SELECT has_table_privilege(%s, 'paper.paper_kv_outage_snapshots_v1', %s)",
                                (role, priv),
                            )
                            has_p = bool(cur.fetchone()[0])
                        else:
                            has_p = False
                        priv_rows.append({"role": role, "privilege": priv, "has_privilege": has_p})
            else:
                for role in CANONICAL_PAPER_WORKER_ROLES:
                    for priv in PAPER_WRITE_PRIVILEGES:
                        priv_rows.append({"role": role, "privilege": priv, "has_privilege": False})

    return _verify_paper_rollback_payload_fallback(
        {
            "trade_date": trade_date,
            "writes_stopped_confirmed": True,
            "snapshot_rows": snap_rows,
            "role_privileges": priv_rows,
        }
    )


def assert_verify_receipt_is_go(
    receipt: Mapping[str, Any] | None, target_domains: Sequence[str], *, target: str = "local"
) -> None:
    """Accept only a fresh full receipt from this checkout that covers every domain being switched."""
    problems: list[str] = []
    if not isinstance(receipt, Mapping):
        problems.append("missing")
        receipt = {}
    if receipt.get("schema_version") != VERIFY_SCHEMA_VERSION:
        problems.append("schema_version")
    gates = receipt.get("gates")
    if (
        receipt.get("verdict") != "GO"
        or receipt.get("failing_gates") != []
        or not isinstance(gates, Mapping)
        or len(gates) != VERIFY_GATE_COUNT
        or not all(isinstance(g, Mapping) and g.get("ok") is True for g in gates.values())
    ):
        problems.append("not_go")
    if not set(target_domains) <= set(receipt.get("domains") or ()):
        problems.append("domains")
    if target == "prod" and receipt.get("raw_receipts_mode") is not True:
        problems.append("hand_filled_evidence")
    if receipt.get("git_sha") in (None, "unknown") or receipt.get("git_sha") != common.git_head_sha():
        problems.append("git_sha")
    try:
        age = (
            common.parse_utc_iso(common.utc_now_iso()) - common.parse_utc_iso(str(receipt.get("evaluated_at_utc")))
        ).total_seconds()
        if not 0 <= age <= VERIFY_MAX_AGE_SECONDS:
            problems.append("stale")
    except ValueError:
        problems.append("evaluated_at_utc")
    if problems:
        raise CutoverGateNotGoError(
            f"REFUSED: switching to pg_only requires a full fresh p5_verify_cutover GO receipt (bad: {problems})"
        )


_ISO_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_R4_FAILED_STATUSES = frozenset({"not_received", "failed", "error", "unreadable", "missing", "incomplete"})
_R4_OK_COLLECTION_STATUSES = frozenset({"ok", "complete", "completed", "received"})
# Card #958 CR r7 B5: Required table that MUST have > 0 rows on every trading day.
_R4_POSITIVE_COUNT_TABLES: frozenset[tuple[str, str]] = frozenset({("paper", "paper_daily_snapshots")})


def _extract_r4_day_objects(doc: Mapping[str, Any]) -> tuple[dict[str, Mapping[str, Any]], list[str]]:
    """SA #2 (12/28) + CR r7 A4 (12/31): Extract per-trading-day objects and detect duplicate dates.

    Date-only arrays (e.g. `{"trading_days": ["2026-12-24"]}`) are explicitly NOT accepted;
    duplicate dates (where a later entry could mask an earlier `failed` entry) are recorded and refused!
    """
    out: dict[str, Mapping[str, Any]] = {}
    duplicates: list[str] = []

    def _add(day: str, entry: Mapping[str, Any]) -> None:
        if day in out:
            duplicates.append(day)
        else:
            out[day] = entry

    for key in ("days", "daily_receipts", "daily_records", "by_date", "per_day", "records", "sessions", "entries"):
        val = doc.get(key)
        if isinstance(val, Mapping):
            for k, entry in val.items():
                ks = str(k).strip()
                if _ISO_DAY_RE.fullmatch(ks) and isinstance(entry, Mapping):
                    _add(ks, entry)
        elif isinstance(val, list):
            for item in val:
                if not isinstance(item, Mapping):
                    continue
                for dkey in ("trading_date", "trade_date", "date", "day", "business_date"):
                    dv = item.get(dkey)
                    if isinstance(dv, str) and _ISO_DAY_RE.fullmatch(dv.strip()):
                        _add(dv.strip(), item)
                        break
    for k, v in doc.items():
        ks = str(k).strip()
        if _ISO_DAY_RE.fullmatch(ks) and isinstance(v, Mapping):
            _add(ks, v)
    return out, duplicates


def _validate_r4_day_entry(
    day: str,
    entry: Mapping[str, Any],
    required_by_domain: Mapping[str, Sequence[str]],
    *,
    top_data_source: str = "",
) -> list[str]:
    """Return list of failure reasons for one trading day's R4 receipt entry (empty == valid)."""
    reasons: list[str] = []
    if entry.get("read_ok") is False or entry.get("ok") is False:
        reasons.append("read_failed")
    status = str(entry.get("status") or "").strip().lower()
    if status in _R4_FAILED_STATUSES:
        reasons.append(f"status:{status}")
    raw_ds = entry.get("data_source")
    eff_ds = str(raw_ds if raw_ds is not None else top_data_source).strip().lower()
    if eff_ds != "d1":
        reasons.append(f"data_source_not_d1:{eff_ds or 'missing'}")
    if entry.get("error"):
        reasons.append("error_present")
    domain_sources = entry.get("domain_sources")
    if isinstance(domain_sources, Mapping):
        for dom in required_by_domain:
            ds = str(domain_sources.get(dom) or "").strip().lower()
            if ds and ds != "d1":
                reasons.append(f"domain_source_not_d1:{dom}:{ds}")

    tables_raw = entry.get("tables")
    if not isinstance(tables_raw, Mapping):
        reasons.append("missing_tables_object")
        return reasons

    for dom, tbl_names in required_by_domain.items():
        dom_sub = tables_raw.get(dom) if isinstance(tables_raw.get(dom), Mapping) else None
        for tbl in tbl_names:
            fqn = f"{dom}.{tbl}"
            if fqn in tables_raw:
                cnt = tables_raw[fqn]
            elif dom_sub is not None and tbl in dom_sub:
                cnt = dom_sub[tbl]
            elif tbl in tables_raw:
                cnt = tables_raw[tbl]
            else:
                reasons.append(f"missing_table:{fqn}")
                continue
            if type(cnt) is not int or cnt < 0:
                reasons.append(f"non_int_count:{fqn}")
            elif (dom, tbl) in _R4_POSITIVE_COUNT_TABLES and cnt <= 0:
                reasons.append(f"zero_count_required_positive:{fqn}")
    return reasons


def check_r4_d1_receipt(
    path: Path,
    expected_sha256: str | None,
    window: Sequence[str],
    *,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    required_tables_path: Path | None = None,
) -> str:
    """Card #958 (SA #2 & #4 + CR r7 A4 & B5): verify exact sha256, top-level collection_status/data_source,
    zero duplicate dates, day-by-day Taiwan trading calendar coverage, required table counts, and
    `paper.paper_daily_snapshots > 0` for every trading day."""
    body = path.read_bytes()
    sha = hashlib.sha256(body).hexdigest()
    if sha != str(expected_sha256 or "").strip().lower().removeprefix("sha256:"):
        raise CutoverGateNotGoError("REFUSED: R4 receipt sha256 differs from the recorded one")
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise CutoverGateNotGoError(f"REFUSED: R4 receipt is not valid JSON ({type(exc).__name__})") from exc
    if not isinstance(parsed, dict):
        raise CutoverGateNotGoError("REFUSED: R4 receipt must be a JSON object")

    # CR r7 A4: Reject top-level not_received / failed / non-D1 source!
    if parsed.get("ok") is False or parsed.get("read_ok") is False or parsed.get("error"):
        raise CutoverGateNotGoError("REFUSED: R4 receipt top-level error/not_ok")
    top_coll_status = parsed.get("collection_status")
    if top_coll_status is not None:
        norm_coll = str(top_coll_status).strip().lower()
        if norm_coll not in _R4_OK_COLLECTION_STATUSES:
            raise CutoverGateNotGoError(f"REFUSED: R4 receipt collection_status={top_coll_status!r} (not received)")
    top_status = parsed.get("status")
    if top_status is not None and str(top_status).strip().lower() in _R4_FAILED_STATUSES:
        raise CutoverGateNotGoError(f"REFUSED: R4 receipt top-level status={top_status!r}")
    top_data_source = str(parsed.get("data_source") or "").strip().lower()
    if top_data_source and top_data_source != "d1":
        raise CutoverGateNotGoError(f"REFUSED: R4 receipt data_source must be 'd1', got {top_data_source!r}")

    clean_window = [str(w).strip() for w in window if str(w).strip()]
    if len(clean_window) < 2:
        raise CutoverGateNotGoError(f"REFUSED: R4 window must specify start and end dates; got {clean_window!r}")
    expected_days = common.trading_days_in_window(
        clean_window[0],
        clean_window[-1],
        official_closures=official_closures,
        read_holiday=read_holiday,
    )
    if not expected_days:
        raise CutoverGateNotGoError(f"REFUSED: R4 window {clean_window[0]}..{clean_window[-1]} has 0 trading days")
    required_by_domain = common.load_r4_required_tables(required_tables_path)
    day_objects, duplicate_days = _extract_r4_day_objects(parsed)
    if duplicate_days:
        raise CutoverGateNotGoError(
            f"REFUSED: R4 receipt contains duplicate dates {sorted(set(duplicate_days))}"
        )
    missing: list[str] = []
    invalid_days: dict[str, list[str]] = {}
    for d in expected_days:
        entry = day_objects.get(d)
        if entry is None:
            missing.append(d)
            continue
        problems = _validate_r4_day_entry(d, entry, required_by_domain, top_data_source=top_data_source)
        if problems:
            invalid_days[d] = problems
    if missing or invalid_days:
        detail_parts: list[str] = []
        if missing:
            detail_parts.append(f"missing_days={missing}")
        if invalid_days:
            detail_parts.append(f"invalid_days={invalid_days}")
        raise CutoverGateNotGoError(
            f"REFUSED: R4 receipt incomplete/not_received ({'; '.join(detail_parts)}; "
            f"expected {len(expected_days)} trading days in {clean_window[0]}..{clean_window[-1]})"
        )
    return sha


class LocalFileKvStore:
    """Deterministic local JSON KV store for rehearsal and offline/live tests."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, str]:
        if not self.path.exists():
            return {}
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return {str(k): (v if isinstance(v, str) else json.dumps(v, sort_keys=True, separators=(",", ":"))) for k, v in data.items()}

    def get(self, key: str) -> str | None:
        return self._load().get(key)

    def put(self, key: str, value: str) -> None:
        data = self._load()
        data[key] = value
        common.atomic_write_json(self.path, data)

    def get_json(self, key: str) -> Any:
        raw = self.get(key)
        return json.loads(raw) if raw is not None else None

    def put_json(self, key: str, value: Any) -> None:
        self.put(key, json.dumps(value, sort_keys=True, separators=(",", ":")))


class WranglerKvStore:
    """Prod Cloudflare KV store via wrangler CLI (only invoked under --target prod --apply --go)."""

    def __init__(self, *, binding: str = "KV", wrangler_cwd: Path | None = None) -> None:
        self.binding = binding
        self.cwd = wrangler_cwd or (common.REPO_ROOT / "worker")

    def get(self, key: str) -> str | None:
        res = subprocess.run(
            ["npx", "wrangler", "kv", "key", "get", key, f"--binding={self.binding}", "--remote"],
            cwd=str(self.cwd),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if res.returncode != 0:
            if "404" in (res.stderr or "") or "not found" in (res.stderr or "").lower():
                return None
            raise RuntimeError(f"kv_get_failed:{key}:{common.sanitize_text(res.stderr)[:180]}")
        return res.stdout.strip()

    def put(self, key: str, value: str) -> None:
        res = subprocess.run(
            ["npx", "wrangler", "kv", "key", "put", key, value, f"--binding={self.binding}", "--remote"],
            cwd=str(self.cwd),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(f"kv_put_failed:{key}:{common.sanitize_text(res.stderr)[:180]}")


def _readback_with_retry(
    kv_get: Callable[[str], str | None],
    key: str,
    predicate: Callable[[str | None], bool],
    *,
    timeout_sec: float,
    interval_sec: float,
    sleeper: Callable[[float], None] = time.sleep,
) -> tuple[str | None, int]:
    """CR #15 / SA #11: Poll KV readback past negative/edge cache TTL before failing."""
    deadline = time.monotonic() + max(0.0, timeout_sec)
    attempts = 0
    last_val: str | None = None
    while True:
        attempts += 1
        last_val = kv_get(key)
        if predicate(last_val):
            return last_val, attempts
        if time.monotonic() >= deadline:
            return last_val, attempts
        if interval_sec > 0:
            sleeper(min(interval_sec, max(0.0, deadline - time.monotonic())))


def probe_d1_outbox_durability_under_pg_disconnect(
    ops_sqlite_path: Path,
    *,
    pg_available: bool = False,
) -> dict[str, Any]:
    """SA #6 / SPEC §8 #3 proof: verify hardcoded D1-only learning mirror outbox tables accept writes
    even when PG is disconnected.
    """
    if pg_available:
        raise ValueError("Durability probe expects pg_available=False to prove PG disconnect resilience")
    conn = sqlite3.connect(str(ops_sqlite_path))
    probe_id = f"p5-durability-probe-{int(time.time() * 1000)}"
    try:
        has_outbox = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pg_mirror_outbox_v1'"
        ).fetchone()
        if not has_outbox:
            return {"probed": False, "ok": False, "reason": "pg_mirror_outbox_v1_missing"}
        cols = common.get_sqlite_table_columns(conn, "pg_mirror_outbox_v1")
        conn.execute("SAVEPOINT p5_outbox_probe")
        if {
            "flush_id",
            "domain",
            "source",
            "kind",
            "tables_json",
            "entry_count",
            "error_class",
            "state",
            "created_at",
        }.issubset(set(cols)):
            conn.execute(
                """INSERT INTO pg_mirror_outbox_v1
                   (flush_id, domain, source, kind, tables_json, entry_count, error_class, state, created_at)
                   VALUES (?, 'learning', 'p5_durability_probe', 'table_dirty', '["predictions"]', 1, 'connect', 'pending', ?)""",
                (probe_id, common.utc_now_iso()),
            )
            found = conn.execute(
                "SELECT state FROM pg_mirror_outbox_v1 WHERE flush_id = ?",
                (probe_id,),
            ).fetchone()
            ok = bool(found and found[0] == "pending")
        else:
            ok = False
        conn.execute("ROLLBACK TO SAVEPOINT p5_outbox_probe")
        conn.execute("RELEASE SAVEPOINT p5_outbox_probe")
        return {
            "probed": True,
            "pg_connected": False,
            "outbox_engine": "d1",
            "hardcoded_d1_only_tables": list(common.LEARNING_MIRROR_OUTBOX_TABLES),
            "ok": ok,
        }
    finally:
        conn.close()


def preseed_d1_only_routing_keys(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    kv_get: Callable[[str], str | None],
    kv_put: Callable[[str, str], None],
    release_ref: str | None = None,
    readback_retry_timeout_sec: float | None = None,
    readback_retry_interval_sec: float | None = None,
    kv_cache_ttl_wait_sec: float | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """SA #11 / CR #15: Pre-create all 6 `db:routing:v1:<domain>` keys as `d1_only`, read back with
    retry, and wait KV cache TTL so enabling `db:routing:strict=true` never hits negative 404 cache!
    """
    common.require_explicit_go(target, apply, go, "pg_native_routing_switch:preseed")
    rel_sha = release_ref or common.git_head_sha()
    retry_timeout = (
        readback_retry_timeout_sec
        if readback_retry_timeout_sec is not None
        else (common.PROD_KV_READBACK_RETRY_TIMEOUT_SEC if target == "prod" else 0.1)
    )
    retry_interval = (
        readback_retry_interval_sec
        if readback_retry_interval_sec is not None
        else (common.PROD_KV_READBACK_RETRY_INTERVAL_SEC if target == "prod" else 0.01)
    )
    ttl_wait = (
        kv_cache_ttl_wait_sec
        if kv_cache_ttl_wait_sec is not None
        else (common.PROD_KV_CACHE_TTL_WAIT_SEC if target == "prod" else 0.0)
    )

    seeded_keys: list[dict[str, Any]] = []
    for dom in domains:
        key = routing_key(dom)
        _assert_registered_kv_key(key)
        existing = _parse_routing_json(kv_get(key))
        existing_mode = str(existing.get("mode") or "").strip().lower()
        created = False
        attempts = 1
        if not existing_mode:
            if apply:
                payload = {
                    "mode": "d1_only",
                    "updated_at": common.utc_now_iso(),
                    "release_ref": rel_sha,
                    "routing_revision": 1,
                }
                kv_put(key, json.dumps(payload, sort_keys=True, separators=(",", ":")))
                rb_raw, attempts = _readback_with_retry(
                    kv_get,
                    key,
                    lambda r: _parse_routing_json(r).get("mode") == "d1_only",
                    timeout_sec=retry_timeout,
                    interval_sec=retry_interval,
                    sleeper=sleeper,
                )
                if _parse_routing_json(rb_raw).get("mode") != "d1_only":
                    raise RoutingReadbackError(f"preseed_readback_failed:{dom}:attempts={attempts}")
                created = True
                existing_mode = "d1_only"
        seeded_keys.append(
            {
                "domain": dom,
                "key": key,
                "mode": existing_mode or "planned_d1_only",
                "created": created,
                "readback_attempts": attempts,
                "ready_for_strict": existing_mode in ("d1_only", "pg_only"),
            }
        )

    waited_sec = 0.0
    if apply and ttl_wait > 0:
        sleeper(ttl_wait)
        waited_sec = float(ttl_wait)

    all_ready = all(item["ready_for_strict"] for item in seeded_keys)
    receipt: dict[str, Any] = {
        "schema_version": PRESEED_SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "target": target,
        "git_sha": common.git_head_sha(),
        "evaluated_at_utc": common.utc_now_iso(),
        "domains": list(domains),
        "keys": seeded_keys,
        "all_domain_keys_present": all_ready,
        "kv_cache_ttl_waited_sec": waited_sec,
        "strict_enableable": all_ready and (not apply or waited_sec >= (60.0 if target == "prod" else 0.0)),
        "status": "STRICT_PRECHECK_OK" if (apply and all_ready) else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def run_switch_routing(
    *,
    domains: Sequence[str],
    mode: str,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    kv_get: Callable[[str], str | None],
    kv_put: Callable[[str, str], None],
    freeze_check_fn: Callable[[], Any] | None = None,
    worker_pg_ready_fn: Callable[[], Any] | None = None,
    r4_d1_receipt_sha256: str | None = None,
    release_ref: str | None = None,
    set_strict: bool | None = None,
    require_strict_true: bool = False,
    verify_receipt: Mapping[str, Any] | None = None,
    require_verify_go: bool = True,
    ops_sqlite_path: Path | None = None,
    paper_rollback_readback_payload: Any = None,
    paper_rollback_pg_dsn: str | None = None,
    paper_rollback_trade_date: str | None = None,
    writes_stopped_confirmed: bool = False,
    require_paper_rollback_guard: bool = True,
    readback_retry_timeout_sec: float | None = None,
    readback_retry_interval_sec: float | None = None,
    post_switch_ttl_wait_sec: float | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    now_utc: dt.datetime | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    enforce_start_window: bool | None = None,
    abort_to_pre_freeze: bool = False,
    freeze_receipt: Mapping[str, Any] | None = None,
    jan09_prereqs: Mapping[str, Any] | None = None,
    friday_chain_verified: bool | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Atomic multi-domain cutover / rollback switcher (SA #5, #6, #8, #10, #11, CR #13-#15, #24, SPEC §8.6 v3)."""
    common.require_explicit_go(target, apply, go, "pg_native_routing_switch")

    norm_mode = str(mode or "").strip().lower()
    if norm_mode not in ALLOWED_ATOMIC_MODES:
        raise SplitOwnerModeError(
            f"REFUSED: routing mode {mode!r} is not an atomic single-owner mode (allowed: {sorted(ALLOWED_ATOMIC_MODES)})"
        )

    target_domains = [d.strip().lower() for d in domains if d.strip()]
    if not target_domains:
        raise ValueError("At least one domain is required")
    for d in target_domains:
        key = routing_key(d)
        _assert_registered_kv_key(key)
    _assert_registered_kv_key(common.ROUTING_STRICT_KEY)

    # SPEC §8.6 v3 #1/#2: Enforce start window unless this is an explicit mid-cutover abort back to pre-freeze side.
    if abort_to_pre_freeze:
        pre_routing = (
            freeze_receipt.get("pre_freeze_routing")
            if isinstance(freeze_receipt, Mapping)
            else None
        )
        if not isinstance(pre_routing, Mapping):
            raise CutoverGateNotGoError(
                "REFUSED (SPEC §8.6 v3 #2): abort_to_pre_freeze requires freeze_receipt with pre_freeze_routing"
            )
        mismatched_pre = [
            d for d in target_domains if str(pre_routing.get(d) or "").strip().lower() != norm_mode
        ]
        if mismatched_pre:
            raise CutoverGateNotGoError(
                f"REFUSED (SPEC §8.6 v3 #2): abort_to_pre_freeze target mode {norm_mode!r} does not match "
                f"freeze_receipt.pre_freeze_routing for {mismatched_pre}"
            )
    else:
        should_enforce_window = (
            enforce_start_window
            if enforce_start_window is not None
            else (target == "prod" or now_utc is not None)
        )
        if should_enforce_window:
            common.assert_operation_start_window_allowed(
                action="switch",
                now_utc=now_utc,
                official_closures=official_closures,
                read_holiday=read_holiday or kv_get,
                friday_chain_verified=friday_chain_verified,
            )

    if norm_mode == "pg_only":
        if not abort_to_pre_freeze:
            if require_verify_go:
                assert_verify_receipt_is_go(verify_receipt, target_domains, target=target)
            elif target == "prod":
                raise CutoverGateNotGoError("REFUSED: the GO receipt check cannot be skipped for --target prod")
            if jan09_prereqs is not None:
                import p5_verify_cutover as verify_mod

                prereq_res = verify_mod.validate_jan09_cutover_prereqs(jan09_prereqs)
                if not prereq_res["ok"]:
                    raise CutoverGateNotGoError(
                        f"REFUSED (SPEC §8.6 v3 #6): pre-1/9 cutover prerequisites incomplete: {prereq_res['missing']}"
                    )
        if target == "prod" and apply and freeze_check_fn is None:
            raise CutoverGateNotGoError("REFUSED: prod cutover needs the three write-freeze status endpoints")
        if target == "prod" and apply and worker_pg_ready_fn is None:
            raise CutoverGateNotGoError("REFUSED: prod cutover needs both Workers' strict/Hyperdrive status")
        if target == "prod":
            require_strict_true = True  # the Workers' `pg_routing` answer does not replace the KV strict readback
        if (
            not abort_to_pre_freeze
            and target == "prod"
            and apply
            and {"paper", "ops"} & set(target_domains)
            and r4_d1_receipt_sha256 is None
        ):
            raise CutoverGateNotGoError("REFUSED: paper/ops cutover needs the R4 receipt taken from D1 (card #958)")

    retry_timeout = (
        readback_retry_timeout_sec
        if readback_retry_timeout_sec is not None
        else (common.PROD_KV_READBACK_RETRY_TIMEOUT_SEC if target == "prod" else 0.1)
    )
    retry_interval = (
        readback_retry_interval_sec
        if readback_retry_interval_sec is not None
        else (common.PROD_KV_READBACK_RETRY_INTERVAL_SEC if target == "prod" else 0.01)
    )
    post_wait = (
        post_switch_ttl_wait_sec
        if post_switch_ttl_wait_sec is not None
        else (common.PROD_KV_CACHE_TTL_WAIT_SEC if (target == "prod" and apply) else 0.0)
    )

    t0 = time.monotonic()
    rel_sha = release_ref or common.git_head_sha()

    # CR #24 / PR #919: Enforce paper rollback guard BEFORE mutating ANY KV key when paper -> d1_only!
    paper_guard_result: dict[str, Any] | None = None
    if "paper" in target_domains and norm_mode == "d1_only":
        paper_curr = _parse_current_engine(kv_get(routing_key("paper")))
        if paper_curr != "d1" and (require_paper_rollback_guard or target == "prod"):
            if paper_rollback_pg_dsn:
                if not paper_rollback_trade_date:
                    raise PaperRollbackGuardError("p5_rollback_guard_missing_trade_date")
                paper_guard_result = _verify_paper_rollback_live_fallback(
                    paper_rollback_pg_dsn,
                    paper_rollback_trade_date,
                    writes_stopped_confirmed=writes_stopped_confirmed,
                )
            elif paper_rollback_readback_payload is not None:
                paper_guard_result = _verify_paper_rollback_payload_fallback(paper_rollback_readback_payload)
                if paper_rollback_trade_date and paper_guard_result.get("trade_date") != paper_rollback_trade_date:
                    raise PaperRollbackGuardError(
                        f"p5_rollback_guard_trade_date_mismatch:expected={paper_rollback_trade_date}:got={paper_guard_result.get('trade_date')}"
                    )
            else:
                raise PaperRollbackGuardError(
                    "REFUSED (CR #24 / PR #919): rolling back db:routing:v1:paper to d1_only requires "
                    "p5_paper_rollback_guard readback (snapshot invalidation + Worker write privilege revocation)"
                )
            if not paper_guard_result.get("ok"):
                raise PaperRollbackGuardError(
                    f"REFUSED (CR #24 / PR #919): paper rollback guard failed: {paper_guard_result.get('errors')}"
                )

    # SA #6: Learning mirror outbox tables are hardcoded to D1 in code — NO KV key written!
    learning_raw = _parse_routing_json(kv_get(routing_key("learning")))
    learning_mode = str(learning_raw.get("mode") or "d1_only").strip().lower()
    learning_is_dual_writing = learning_mode == "dual_write_read_d1"

    mirror_queue_guard: dict[str, Any] = {
        "ops_in_target": "ops" in target_domains,
        "learning_mode": learning_mode,
        "learning_dual_writing": learning_is_dual_writing,
        "policy": "hardcoded_d1_only_in_code_sa6",
        "hardcoded_d1_only_tables": list(common.LEARNING_MIRROR_OUTBOX_TABLES),
        "durability_probe": None,
    }

    switched_records: list[dict[str, Any]] = []
    strict_readback: dict[str, Any] = {
        "key": common.ROUTING_STRICT_KEY,
        "before": kv_get(common.ROUTING_STRICT_KEY),
        "after": None,
        "readback_ok": False,
        "readback_attempts": 0,
    }

    if apply:
        # Optional D1 outbox durability probe when ops -> pg_only and learning dual-writes (SA #6).
        if "ops" in target_domains and norm_mode == "pg_only" and learning_is_dual_writing:
            if ops_sqlite_path is not None and ops_sqlite_path.exists():
                probe_res = probe_d1_outbox_durability_under_pg_disconnect(
                    ops_sqlite_path, pg_available=False
                )
                mirror_queue_guard["durability_probe"] = probe_res
                if not probe_res.get("ok"):
                    raise RuntimeError("d1_outbox_durability_probe_failed")

        # SA #11: Before setting db:routing:strict=true, verify all target domain keys ALREADY exist in KV!
        if set_strict is True:
            missing_before_strict = [
                d for d in target_domains if not _parse_routing_json(kv_get(routing_key(d))).get("mode")
            ]
            if missing_before_strict:
                raise StrictPreconditionError(
                    f"REFUSED (SA #11): cannot enable {common.ROUTING_STRICT_KEY}=true before pre-seeding "
                    f"all target domain keys as d1_only; unset domains={missing_before_strict}"
                )

        def _write_partial(exc: Exception) -> list[str]:
            """SA #10: every mid-way failure leaves a receipt, including one while strict is being flipped."""
            remaining = target_domains[len(switched_records) :]
            if out_path is not None:
                common.atomic_write_json(
                    out_path,
                    {
                        "schema_version": SCHEMA_VERSION,
                        "action": "apply",
                        "target": target,
                        "mode": norm_mode,
                        "release_ref": rel_sha,
                        "auto_rollback_attempted": False,
                        "writers_must_remain_paused": True,
                        "strict_requested": set_strict,
                        "strict_readback": strict_readback,
                        "switched_domains": switched_records,
                        "unknown_or_not_switched_domains": remaining,
                        "next_action": "SA #10: Keep all writers paused; M1-c decides whether to resume remaining domains or run p5_rollback_to_d1.py.",
                        "error": common.sanitize_text(str(exc))[:200],
                        "status": "SWITCH_INCOMPLETE",
                    },
                )
            return remaining

        def _assert_safe_to_write() -> None:
            """Before every KV write: all three services still frozen (PR #988), both Workers strict + Hyperdrive (SPEC 8.3 #2)."""
            if freeze_check_fn is not None and (active := freeze_check_fn()) != 0:
                raise RuntimeError(f"write_freeze_recheck_active:{active!r}")
            if norm_mode == "pg_only" and worker_pg_ready_fn is not None:
                worker_pg_ready_fn()

        # Optionally flip db:routing:strict and verify readback with retry (CR #15).
        if set_strict is not None:
            want_strict = "true" if set_strict else "false"
            try:
                _assert_safe_to_write()
                kv_put(common.ROUTING_STRICT_KEY, want_strict)
                after_strict, strict_attempts = _readback_with_retry(
                    kv_get,
                    common.ROUTING_STRICT_KEY,
                    lambda v: v == want_strict,
                    timeout_sec=retry_timeout,
                    interval_sec=retry_interval,
                    sleeper=sleeper,
                )
            except Exception as exc:
                _write_partial(exc)
                raise
        else:
            after_strict = kv_get(common.ROUTING_STRICT_KEY)
            strict_attempts = 1
        strict_readback["after"] = after_strict
        strict_readback["readback_attempts"] = strict_attempts
        strict_readback["readback_ok"] = (
            after_strict == ("true" if set_strict else "false")
            if set_strict is not None
            else (after_strict in ("true", "false"))
        )
        if require_strict_true and after_strict != "true":
            strict_exc = RoutingReadbackError(
                f"REFUSED: {common.ROUTING_STRICT_KEY} readback expected 'true', got {after_strict!r}"
            )
            _write_partial(strict_exc)
            raise strict_exc

        # SA #10: Switch each domain's single routing key + readback with retry.
        # On partial failure: NEVER auto-rollback! Keep writers paused and write SWITCH_INCOMPLETE receipt.
        try:
            for domain in target_domains:
                _assert_safe_to_write()
                key = routing_key(domain)
                prev_obj = _parse_routing_json(kv_get(key))
                prev_rev = int(prev_obj.get("routing_revision") or 0)
                next_rev = prev_rev + 1
                payload_obj = {
                    "mode": norm_mode,
                    "updated_at": common.utc_now_iso(),
                    "release_ref": rel_sha,
                    "routing_revision": next_rev,
                }
                kv_put(key, json.dumps(payload_obj, sort_keys=True, separators=(",", ":")))
                rb_raw, rb_attempts = _readback_with_retry(
                    kv_get,
                    key,
                    lambda r, exp_m=norm_mode, exp_r=next_rev: (
                        _parse_routing_json(r).get("mode") == exp_m
                        and int(_parse_routing_json(r).get("routing_revision") or -1) == exp_r
                    ),
                    timeout_sec=retry_timeout,
                    interval_sec=retry_interval,
                    sleeper=sleeper,
                )
                rb = _parse_routing_json(rb_raw)
                if rb.get("mode") != norm_mode or int(rb.get("routing_revision") or -1) != next_rev:
                    raise RoutingReadbackError(f"routing_readback_mismatch:{domain}:attempts={rb_attempts}")
                switched_records.append(
                    {
                        "domain": domain,
                        "key": key,
                        "previous_mode": prev_obj.get("mode") or "unset",
                        "new_mode": rb["mode"],
                        "routing_revision": next_rev,
                        "readback_attempts": rb_attempts,
                        "readback_ok": True,
                    }
                )
        except Exception as exc:
            remaining = _write_partial(exc)
            raise RoutingReadbackError(
                f"SWITCH_INCOMPLETE (SA #10 no auto-rollback): switched={[r['domain'] for r in switched_records]} "
                f"unknown_or_not_switched={remaining}; keep writers frozen"
            ) from exc

        if post_wait > 0:
            sleeper(post_wait)
    else:
        for domain in target_domains:
            key = routing_key(domain)
            prev_obj = _parse_routing_json(kv_get(key))
            switched_records.append(
                {
                    "domain": domain,
                    "key": key,
                    "previous_mode": prev_obj.get("mode") or "unset",
                    "planned_mode": norm_mode,
                    "readback_ok": False,
                }
            )
        strict_readback["after"] = strict_readback["before"]

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "target": target,
        "mode": norm_mode,
        "release_ref": rel_sha,
        "domains": target_domains,
        "switched_domains": switched_records,
        "strict_readback": strict_readback,
        "learning_mirror_queue_guard": mirror_queue_guard,
        "paper_rollback_guard": paper_guard_result,
        "r4_d1_receipt_sha256": r4_d1_receipt_sha256,
        "post_switch_ttl_waited_sec": post_wait,
        "auto_rollback_attempted": False,
        "elapsed_sec": round(time.monotonic() - t0, 4),
        "status": "SWITCHED_OK" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def switch_domain_routing(
    *,
    domain: str,
    target_mode: str,
    release_ref: str,
    kv: KVStore,
    execute: bool = False,
    trade_date: str | None = None,
    rollback_readback_payload: Any = None,
    pg_dsn: str | None = None,
    writes_stopped_confirmed: Any = False,
    now_utc: dt.datetime | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    enforce_start_window: bool = True,
    abort_to_pre_freeze: bool = False,
) -> dict[str, Any]:
    """PR #919 backwards-compatible single-domain switch entrypoint with mandatory paper rollback guard + SPEC §8.6 v3 window check."""
    if enforce_start_window and not abort_to_pre_freeze:
        try:
            common.assert_operation_start_window_allowed(
                action="switch",
                now_utc=now_utc,
                official_closures=official_closures,
                read_holiday=read_holiday,
            )
        except common.Spec86WindowViolationError as exc:
            return {"ok": False, "errors": [str(exc)], "switched": False}
    clean_domain = str(domain or "").strip().lower()
    if clean_domain not in VALID_DOMAINS:
        return {"ok": False, "errors": [f"invalid_domain:{clean_domain!r}"], "switched": False}
    clean_mode = str(target_mode or "").strip()
    if clean_mode not in VALID_MODES:
        return {"ok": False, "errors": [f"invalid_mode:{clean_mode!r}"], "switched": False}
    clean_ref = str(release_ref or "").strip()
    if not clean_ref:
        return {"ok": False, "errors": ["missing_release_ref"], "switched": False}

    key = routing_key(clean_domain)
    _assert_registered_kv_key(key)
    current_raw = kv.get_json(key)
    current_engine = _parse_current_engine(current_raw)
    target_engine = "d1" if clean_mode in D1_MODES else "pg"

    guard_result: dict[str, Any] | None = None
    if clean_domain == "paper" and target_engine == "d1" and current_engine != "d1":
        if pg_dsn:
            if not trade_date:
                return {"ok": False, "errors": ["p5_rollback_guard_missing_trade_date"], "switched": False}
            guard_result = _verify_paper_rollback_live_fallback(
                pg_dsn, trade_date, writes_stopped_confirmed=writes_stopped_confirmed
            )
        elif rollback_readback_payload is not None:
            guard_result = _verify_paper_rollback_payload_fallback(rollback_readback_payload)
            if trade_date and guard_result.get("trade_date") != trade_date:
                guard_result = {
                    **guard_result,
                    "ok": False,
                    "errors": [
                        *guard_result.get("errors", []),
                        f"p5_rollback_guard_trade_date_mismatch:expected={trade_date}:got={guard_result.get('trade_date')}",
                    ],
                }
        else:
            return {
                "ok": False,
                "errors": [
                    "p5_rollback_guard_required: switching db:routing:v1:paper to D1 requires "
                    "--rollback-readback-json or live --pg-dsn-env verification via p5_paper_rollback_guard"
                ],
                "switched": False,
            }
        if not guard_result.get("ok"):
            return {
                "ok": False,
                "errors": list(guard_result.get("errors") or ["p5_rollback_guard_failed"]),
                "guard_result": guard_result,
                "switched": False,
            }

    payload = {
        "mode": clean_mode,
        "updated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "release_ref": clean_ref,
    }
    if not execute:
        return {
            "ok": True,
            "dry_run": True,
            "switched": False,
            "key": key,
            "current_engine": current_engine,
            "target_payload": payload,
            "guard_result": guard_result,
        }

    kv.put_json(key, payload)
    readback = kv.get_json(key)
    return {
        "ok": isinstance(readback, dict) and readback.get("mode") == clean_mode,
        "dry_run": False,
        "switched": True,
        "key": key,
        "current_engine": current_engine,
        "readback": readback,
        "guard_result": guard_result,
    }


def _build_kv_for_single(args: argparse.Namespace) -> KVStore:
    if args.kv_file:
        return FileKVStore(Path(args.kv_file))
    account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "").strip()
    namespace_id = os.environ.get("CLOUDFLARE_KV_NAMESPACE_ID", "").strip()
    api_token = os.environ.get("CLOUDFLARE_API_TOKEN", "").strip()
    if not account_id or not namespace_id or not api_token:
        raise RuntimeError("Missing CLOUDFLARE_ACCOUNT_ID / CLOUDFLARE_KV_NAMESPACE_ID / CLOUDFLARE_API_TOKEN")
    return CloudflareRestKVStore(account_id=account_id, namespace_id=namespace_id, api_token=api_token)


def _build_kv_get_put(target: str, kv_store_file: Path | None) -> tuple[Callable[[str], str | None], Callable[[str, str], None]]:
    if target == "local":
        if kv_store_file is None:
            raise ValueError("--kv-store-file is required for --target local")
        store = LocalFileKvStore(kv_store_file)
        return store.get, store.put
    account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "").strip()
    namespace_id = os.environ.get("CLOUDFLARE_KV_NAMESPACE_ID", "").strip()
    api_token = os.environ.get("CLOUDFLARE_API_TOKEN", "").strip()
    if account_id and namespace_id and api_token:
        rest = CloudflareRestKVStore(account_id=account_id, namespace_id=namespace_id, api_token=api_token)
        return (
            # `true` is stored as the bytes `true`, never as a quoted string (readers treat `"false"` as strict ON).
            lambda k: (v if isinstance((v := rest.get_json(k)), str) or v is None else json.dumps(v, sort_keys=True, separators=(",", ":"))),
            lambda k, v: rest.put_json(k, json.loads(v)),
        )
    wr = WranglerKvStore()
    return wr.get, wr.put


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Consolidated Guarded Domain Routing Switch CLI (`db:routing:v1:<domain>` + `db:routing:strict`)."
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    # Subcommand 1: PR #919 single-domain `switch`
    p_sw = sub.add_parser("switch", help="Single-domain routing switch with P5 paper rollback guard (PR #919)")
    p_sw.add_argument("--domain", required=True, choices=sorted(VALID_DOMAINS))
    p_sw.add_argument("--mode", required=True, choices=sorted(VALID_MODES))
    p_sw.add_argument("--release-ref", required=True)
    p_sw.add_argument("--kv-file", default=None)
    p_sw.add_argument("--trade-date", default=None)
    p_sw.add_argument("--rollback-readback-json", default=None)
    p_sw.add_argument("--pg-dsn-env", default=None)
    p_sw.add_argument("--writes-stopped-confirmed", action="store_true", default=False)
    p_sw.add_argument("--execute", action="store_true", default=False)

    # Subcommand 2: SA #11 `preseed`
    p_pre = sub.add_parser("preseed", help="Pre-create all 6 domain keys as d1_only + wait KV TTL before enabling strict (SA #11)")
    m_pre = p_pre.add_mutually_exclusive_group()
    m_pre.add_argument("--plan", action="store_true")
    m_pre.add_argument("--apply", action="store_true")
    p_pre.add_argument("--target", choices=("local", "prod"), default="local")
    p_pre.add_argument("--go", action="store_true")
    p_pre.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p_pre.add_argument("--kv-store-file", type=Path, default=None)
    p_pre.add_argument("--release-ref", default=None)
    p_pre.add_argument("--out", type=Path, default=None)

    # Subcommand 3: P5 multi-domain `cutover`
    p_cut = sub.add_parser("cutover", help="Multi-domain atomic cutover/rollback switch with GO receipt & SA #10 partial receipt")
    m_cut = p_cut.add_mutually_exclusive_group()
    m_cut.add_argument("--plan", action="store_true")
    m_cut.add_argument("--apply", action="store_true")
    p_cut.add_argument("--target", choices=("local", "prod"), default="local")
    p_cut.add_argument("--go", action="store_true")
    p_cut.add_argument("--domains", required=True)
    p_cut.add_argument("--mode", required=True, choices=sorted(ALLOWED_ATOMIC_MODES))
    p_cut.add_argument("--kv-store-file", type=Path, default=None)
    p_cut.add_argument("--verify-receipt", type=Path, default=None)
    p_cut.add_argument("--freeze-receipt", type=Path, default=None, help="FROZEN_OK receipt (prod: mandatory)")
    p_cut.add_argument("--worker-freeze-status-url", default=None)
    p_cut.add_argument("--controller-freeze-status-url", default=None)
    p_cut.add_argument("--gateway-freeze-status-url", default=None)
    p_cut.add_argument("--worker-health-url", default=None, help="Main Worker /api/health URL reporting `pg_routing`")
    p_cut.add_argument("--monitoring-status-url", default=None, help="Monitoring Worker /v1/cicd/status URL reporting `pg_routing`")
    p_cut.add_argument(
        "--strict-exempt-jobs-json",
        type=Path,
        default=None,
        help="Optional JSON mapping `{job_name: reason}` of non-DB Cloud Run Jobs exempt from DB_ROUTING_STRICT (SA #6)",
    )
    p_cut.add_argument("--r4-d1-receipt", type=Path, default=None, help="Full R4 receipt read from D1 before the cutover")
    p_cut.add_argument("--r4-d1-receipt-sha256", default=None, help="Its sha256 as written down when it was taken")
    p_cut.add_argument("--r4-window", default="2026-12-24,2027-01-08", help="First and last trading day the R4 receipt must hold")
    p_cut.add_argument("--jan09-prereqs-json", type=Path, default=None, help="SPEC §8.6 v3 #6: Pre-1/9 3-item prerequisites receipt JSON")
    p_cut.add_argument("--abort-to-pre-freeze", action="store_true", help="SPEC §8.6 v3 #2: Explicit mid-cutover abort returning domains to freeze_receipt.pre_freeze_routing")
    p_cut.add_argument("--skip-verify-receipt-check", action="store_true")
    p_cut.add_argument("--set-strict", choices=("true", "false"), default=None)
    p_cut.add_argument("--require-strict-true", action="store_true")
    p_cut.add_argument("--ops-sqlite-path", type=Path, default=None)
    p_cut.add_argument("--paper-rollback-readback-json", type=Path, default=None)
    p_cut.add_argument("--trade-date", default=None)
    p_cut.add_argument("--release-ref", default=None)
    p_cut.add_argument("--out", type=Path, default=None)

    args = parser.parse_args(argv)
    try:
        if args.cmd == "switch":
            if args.mode in PG_MODES and not args.kv_file:
                raise CutoverGateNotGoError(
                    "REFUSED: live switch to PG goes through `cutover` (GO receipt + strict + readback), not `switch`"
                )
            kv = _build_kv_for_single(args)
            readback_payload: Any = None
            if args.rollback_readback_json:
                readback_payload = json.loads(Path(args.rollback_readback_json).read_text(encoding="utf-8"))
            pg_dsn = os.environ.get(args.pg_dsn_env, "").strip() if args.pg_dsn_env else None
            res = switch_domain_routing(
                domain=args.domain,
                target_mode=args.mode,
                release_ref=args.release_ref,
                kv=kv,
                execute=bool(args.execute),
                trade_date=args.trade_date,
                rollback_readback_payload=readback_payload,
                pg_dsn=pg_dsn or None,
                writes_stopped_confirmed=bool(args.writes_stopped_confirmed),
            )
            print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0 if res.get("ok") else 1

        if args.cmd == "preseed":
            domains = [d.strip() for d in args.domains.split(",") if d.strip()]
            kv_get, kv_put = _build_kv_get_put(args.target, args.kv_store_file)
            res = preseed_d1_only_routing_keys(
                domains=domains,
                target=args.target,
                apply=bool(args.apply),
                go=bool(args.go),
                kv_get=kv_get,
                kv_put=kv_put,
                release_ref=args.release_ref,
                out_path=args.out,
            )
            print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0

        if args.cmd == "cutover":
            domains = [d.strip() for d in args.domains.split(",") if d.strip()]
            kv_get, kv_put = _build_kv_get_put(args.target, args.kv_store_file)
            verify_receipt = (
                json.loads(args.verify_receipt.read_text(encoding="utf-8"))
                if args.verify_receipt is not None
                else None
            )
            paper_rb = (
                json.loads(args.paper_rollback_readback_json.read_text(encoding="utf-8"))
                if args.paper_rollback_readback_json is not None
                else None
            )
            frz = json.loads(args.freeze_receipt.read_text(encoding="utf-8")) if args.freeze_receipt else None
            jan09_prereqs = (
                json.loads(args.jan09_prereqs_json.read_text(encoding="utf-8"))
                if args.jan09_prereqs_json is not None
                else None
            )
            set_strict = None if args.set_strict is None else (args.set_strict == "true")
            freeze_check_fn = worker_pg_ready_fn = None
            if args.target == "prod" and args.apply:
                import p5_freeze_writes as freeze_mod

                if not isinstance(frz, Mapping) or frz.get("status") != "FROZEN_OK" or not frz.get("write_freeze_version"):
                    raise CutoverGateNotGoError("REFUSED: --freeze-receipt must be a FROZEN_OK receipt with its flag version")
                freeze_check_fn = freeze_mod.build_prod_writer_probes(
                    admin_status_url=args.worker_freeze_status_url,
                    controller_status_url=args.controller_freeze_status_url,
                    gateway_status_url=args.gateway_freeze_status_url,
                    expected_freeze_version=frz["write_freeze_version"],
                )["admin_apis"]
                strict_exempt = (
                    json.loads(args.strict_exempt_jobs_json.read_text(encoding="utf-8"))
                    if args.strict_exempt_jobs_json is not None
                    else None
                )
                worker_pg_ready_fn = freeze_mod.build_prod_worker_pg_ready_check(
                    worker_health_url=args.worker_health_url,
                    monitoring_status_url=args.monitoring_status_url,
                    cloud_run_check=lambda: freeze_mod.assert_cloud_run_strict(exempt_jobs=strict_exempt),
                )
            res = run_switch_routing(
                domains=domains,
                mode=args.mode,
                target=args.target,
                apply=bool(args.apply),
                go=bool(args.go),
                kv_get=kv_get,
                kv_put=kv_put,
                freeze_check_fn=freeze_check_fn,
                worker_pg_ready_fn=worker_pg_ready_fn,
                r4_d1_receipt_sha256=(
                    check_r4_d1_receipt(
                        args.r4_d1_receipt,
                        args.r4_d1_receipt_sha256,
                        args.r4_window.split(","),
                        read_holiday=(kv_get if args.target == "prod" else None),
                    )
                    if args.r4_d1_receipt is not None
                    else None
                ),
                release_ref=args.release_ref,
                set_strict=set_strict,
                require_strict_true=bool(args.require_strict_true),
                verify_receipt=verify_receipt,
                require_verify_go=not args.skip_verify_receipt_check,
                ops_sqlite_path=args.ops_sqlite_path,
                paper_rollback_readback_payload=paper_rb,
                paper_rollback_trade_date=args.trade_date,
                abort_to_pre_freeze=bool(args.abort_to_pre_freeze),
                freeze_receipt=frz,
                jan09_prereqs=jan09_prereqs,
                out_path=args.out,
            )
            print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
