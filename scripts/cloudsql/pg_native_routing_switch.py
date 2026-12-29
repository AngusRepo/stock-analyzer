#!/usr/bin/env python3
"""Card #965 / Card #953: Guarded Domain Routing Switch CLI (`db:routing:v1:<domain>`).

Enforces the mandatory Card #965 P5 rollback guard (`p5_paper_rollback_guard.py`)
whenever switching `db:routing:v1:paper` back to D1 (`d1`, `d1_only`, `dual_write_read_d1`)
so operator scripts cannot bypass snapshot invalidation and Worker write privilege revocation.

Credential hygiene (E1):
  - Never pass PG DSN or Cloudflare API tokens in argv (read from env vars only).
  - Dry-run by default; requires `--execute` to mutate KV.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_paper_rollback_guard as rollback_guard  # noqa: E402
from pg_mirror_activate import CloudflareRestKVStore, FileKVStore, KVStore  # noqa: E402

VALID_DOMAINS: frozenset[str] = frozenset({
    "core",
    "market",
    "ops",
    "paper",
    "learning",
    "research",
    "execution",
})
D1_MODES: frozenset[str] = frozenset({"d1", "d1_only", "dual_write_read_d1"})
PG_MODES: frozenset[str] = frozenset({"pg", "pg_native", "pg_only"})
VALID_MODES: frozenset[str] = D1_MODES | PG_MODES
DEFAULT_SQL_INVENTORY_PATH: Path = SCRIPT_DIR / "all_sql_inventory.json"
PAPER_EXIT_SQL_FILES: tuple[str, ...] = (
    "worker/src/lib/paperExitTasks.ts",
    "worker/src/lib/paperSellTransaction.ts",
    "worker/src/lib/paperWorkerTasks.ts",
    "worker/src/lib/paperEntryTasks.ts",
)


def verify_paper_exit_pg_cutover_ready(
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Fail-closed forward-cutover guard (Card #965 SPEC 2026-12-26 更正 #5 / CR r2 必修 4).

    Refuses to switch `db:routing:v1:paper` to any Cloud SQL PG mode (`pg`, `pg_native`, `pg_only`)
    until Card #953 has actually migrated and verified ALL paper exit SQL statements onto PostgreSQL
    in `scripts/cloudsql/all_sql_inventory.json` (no bypass flag).
    """
    inv_path = Path(inventory_path) if inventory_path is not None else DEFAULT_SQL_INVENTORY_PATH
    if not inv_path.is_file():
        return {
            "ok": False,
            "errors": [f"paper_pg_cutover_inventory_missing:{inv_path}"],
            "paper_pg_native_pending": None,
            "paper_pg_native_migrated_verified": None,
            "exit_files_pending": {},
        }
    try:
        data = json.loads(inv_path.read_text(encoding="utf-8"))
    except Exception:
        return {
            "ok": False,
            "errors": [f"paper_pg_cutover_inventory_invalid_json:{inv_path}"],
            "paper_pg_native_pending": None,
            "paper_pg_native_migrated_verified": None,
            "exit_files_pending": {},
        }

    errors: list[str] = []
    paper_summary = (data.get("summary") or {}).get("by_domain", {}).get("paper")
    if not isinstance(paper_summary, dict):
        return {
            "ok": False,
            "errors": ["paper_pg_cutover_inventory_missing_paper_summary"],
            "paper_pg_native_pending": None,
            "paper_pg_native_migrated_verified": None,
            "exit_files_pending": {},
        }

    pending_total = paper_summary.get("pg_native_pending")
    migrated_total = paper_summary.get("pg_native_migrated_verified")
    if not isinstance(pending_total, int) or not isinstance(migrated_total, int):
        errors.append("paper_pg_cutover_inventory_invalid_counts")
    else:
        if pending_total > 0:
            errors.append(
                f"paper_exit_sql_not_migrated_to_pg:by_domain.paper.pg_native_pending={pending_total}: "
                "refusing to switch db:routing:v1:paper to pg before Card #953 migrates paper exit SQL to PG"
            )
        if migrated_total <= 0:
            errors.append(
                f"paper_exit_sql_zero_verified_pg_statements:pg_native_migrated_verified={migrated_total}"
            )

    exit_files_pending: dict[str, int] = {}
    exit_files_seen: set[str] = set()
    statements = data.get("statements")
    if not isinstance(statements, list):
        errors.append("paper_pg_cutover_inventory_missing_statements")
    else:
        for stmt in statements:
            if not isinstance(stmt, dict):
                continue
            fpath = str(stmt.get("file") or "")
            if fpath not in PAPER_EXIT_SQL_FILES:
                continue
            if stmt.get("domain") != "paper":
                continue
            exit_files_seen.add(fpath)
            status = str(stmt.get("pg_native_status") or "pending")
            if status != "migrated_verified":
                exit_files_pending[fpath] = exit_files_pending.get(fpath, 0) + 1

        for fpath, count in sorted(exit_files_pending.items()):
            errors.append(f"paper_exit_file_not_migrated_to_pg:{fpath}:pending={count}")
        if not exit_files_seen:
            errors.append("paper_exit_sql_files_missing_from_inventory")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "paper_pg_native_pending": pending_total,
        "paper_pg_native_migrated_verified": migrated_total,
        "exit_files_pending": exit_files_pending,
    }


def routing_key(domain: str) -> str:
    clean = str(domain or "").strip().lower()
    if clean not in VALID_DOMAINS:
        raise ValueError(f"invalid_domain:{clean!r}")
    return f"db:routing:v1:{clean}"


def _parse_current_engine(raw: Any) -> str:
    if isinstance(raw, dict):
        mode = str(raw.get("mode") or "").strip()
        if mode in D1_MODES:
            return "d1"
        if mode in PG_MODES:
            return "pg"
    return "unknown"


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
    today_tw: str | None = None,
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Switch `db:routing:v1:<domain>` with mandatory guards for `paper` -> PG and `paper` -> D1."""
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
    current_raw = kv.get_json(key)
    current_engine = _parse_current_engine(current_raw)
    target_engine = "d1" if clean_mode in D1_MODES else "pg"

    # Card #965 (SPEC 2026-12-26 更正 #5 / CR r2 必修 4):
    # Refuse switching `db:routing:v1:paper` to PG until Card #953 migrates paper exit SQL to PG!
    cutover_readiness: dict[str, Any] | None = None
    if clean_domain == "paper" and target_engine == "pg":
        cutover_readiness = verify_paper_exit_pg_cutover_ready(inventory_path=inventory_path)
        if not cutover_readiness.get("ok"):
            return {
                "ok": False,
                "errors": list(cutover_readiness.get("errors") or ["paper_exit_sql_not_migrated_to_pg"]),
                "cutover_readiness": cutover_readiness,
                "switched": False,
            }

    guard_result: dict[str, Any] | None = None
    # Card #965 (CR r1 #7): Switching `paper` back to D1 (when currently PG or unknown) MUST
    # pass `p5_paper_rollback_guard` BEFORE any KV mutation!
    if clean_domain == "paper" and target_engine == "d1" and current_engine != "d1":
        if pg_dsn:
            if not trade_date:
                return {
                    "ok": False,
                    "errors": ["p5_rollback_guard_missing_trade_date"],
                    "switched": False,
                }
            guard_result = rollback_guard.verify_rollback_preconditions_live(
                pg_dsn,
                trade_date,
                writes_stopped_confirmed=writes_stopped_confirmed,
                today_tw=today_tw,
            )
        elif rollback_readback_payload is not None:
            guard_result = rollback_guard.verify_rollback_preconditions_from_payload(
                rollback_readback_payload,
                today_tw=today_tw,
            )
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


def _build_kv(args: argparse.Namespace) -> KVStore:
    if args.kv_file:
        return FileKVStore(Path(args.kv_file))
    account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "").strip()
    namespace_id = os.environ.get("CLOUDFLARE_KV_NAMESPACE_ID", "").strip()
    api_token = os.environ.get("CLOUDFLARE_API_TOKEN", "").strip()
    if not account_id or not namespace_id or not api_token:
        raise RuntimeError("Missing CLOUDFLARE_ACCOUNT_ID / CLOUDFLARE_KV_NAMESPACE_ID / CLOUDFLARE_API_TOKEN")
    return CloudflareRestKVStore(account_id=account_id, namespace_id=namespace_id, api_token=api_token)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guarded db:routing:v1:<domain> switcher with P5 paper rollback guard")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sw = sub.add_parser("switch", help="Switch db:routing:v1:<domain> mode (dry-run unless --execute)")
    p_sw.add_argument("--domain", required=True, choices=sorted(VALID_DOMAINS))
    p_sw.add_argument("--mode", required=True, choices=sorted(VALID_MODES))
    p_sw.add_argument("--release-ref", required=True)
    p_sw.add_argument("--kv-file", default=None, help="Local JSON KV file (for offline/tests)")
    p_sw.add_argument("--trade-date", default=None, help="TW trade date YYYY-MM-DD (required for paper rollback)")
    p_sw.add_argument("--rollback-readback-json", default=None, help="Path to p5_paper_rollback_guard readback JSON")
    p_sw.add_argument("--pg-dsn-env", default=None, help="Env var holding PG DSN for live P5 guard verification")
    p_sw.add_argument("--writes-stopped-confirmed", action="store_true", default=False)
    p_sw.add_argument("--execute", action="store_true", default=False)

    args = parser.parse_args(argv)
    kv = _build_kv(args)

    readback_payload: Any = None
    if args.rollback_readback_json:
        try:
            readback_payload = json.loads(Path(args.rollback_readback_json).read_text(encoding="utf-8"))
        except Exception:
            print(json.dumps({"ok": False, "errors": ["invalid_rollback_readback_json"], "switched": False}, indent=2))
            return 1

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


if __name__ == "__main__":
    raise SystemExit(main())
