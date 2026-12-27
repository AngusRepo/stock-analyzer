#!/usr/bin/env python3
"""Card #958 (P5, Tool 4): Atomic Single-Owner Domain Routing Switch & Readback Verifier.

SPEC references:
  - output/cloudsql-pg-native-cutover-20261225/SPEC.md (#6 一次切讀和寫, #8 切換後同一組只有一個寫入的地方)
  - output/cloudsql-wiring-20261227/SPEC.md §8 #3 (ops 切換時 learning 雙寫補寫佇列留在 D1)
  - output/cloudsql-wiring-20261227/SPEC.md §8 #7 (`db:routing:strict` 打開後讀回)

Invariants:
  1. Atomic read+write single-owner modes ONLY (`pg_only` or `d1_only`). Any split
     read/write mode (e.g. `dual_write_read_pg`) is REFUSED fail-closed.
  2. Switching to `pg_only` requires a valid `GO` receipt from `p5_verify_cutover.py`
     (unless explicitly bypassed only in isolated unit tests).
  3. Switching `ops` to `pg_only` while `learning` is still `dual_write_read_d1` MUST
     keep the `learning` mirror outbox queue (`pg_mirror_outbox_v1` / `_parts_v1`)
     pinned to D1 (`db:routing:v1:ops:learning_mirror_outbox = d1_only`) so PG
     disconnects NEVER break `learning` dual-write durability (SPEC §8 #3).
  4. Non-local (`--target prod --apply`) requires explicit `--go` (Wei approval).
"""
from __future__ import annotations

import argparse
import json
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

SCHEMA_VERSION = "stockvision-p5-switch-routing-receipt-v1"
ALLOWED_ATOMIC_MODES: frozenset[str] = frozenset({"pg_only", "d1_only"})


class SplitOwnerModeError(ValueError):
    """Raised fail-closed when a non-atomic / split D1+PG routing mode is requested."""


class LearningMirrorQueueGuardError(RuntimeError):
    """Raised fail-closed when switching ops to PG would jeopardize learning dual-write mirror queue."""


class CutoverGateNotGoError(RuntimeError):
    """Raised fail-closed when switching to pg_only without a valid GO verify receipt."""


class RoutingReadbackError(RuntimeError):
    """Raised fail-closed when KV readback does not match the written value."""


class LocalFileKvStore:
    """Deterministic local JSON KV store for rehearsal and offline/live tests."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, str]:
        if not self.path.exists():
            return {}
        data = json.loads(self.path.read_text(encoding="utf-8"))
        return {str(k): str(v) for k, v in data.items()}

    def get(self, key: str) -> str | None:
        return self._load().get(key)

    def put(self, key: str, value: str) -> None:
        data = self._load()
        data[key] = value
        common.atomic_write_json(self.path, data)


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


def _parse_routing_json(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def probe_d1_outbox_durability_under_pg_disconnect(
    ops_sqlite_path: Path,
    *,
    pg_available: bool = False,
) -> dict[str, Any]:
    """SPEC §8 #3 proof: verify learning mirror outbox in D1 accepts writes even when PG is disconnected."""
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
        # Run write inside a savepoint and roll back so production/rehearsal data stays spotless.
        conn.execute("SAVEPOINT p5_outbox_probe")
        if {"flush_id", "domain", "source", "kind", "tables_json", "entry_count", "error_class", "state", "created_at"}.issubset(set(cols)):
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
            "ok": ok,
        }
    finally:
        conn.close()


def run_switch_routing(
    *,
    domains: Sequence[str],
    mode: str,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    kv_get: Callable[[str], str | None],
    kv_put: Callable[[str, str], None],
    release_ref: str | None = None,
    set_strict: bool | None = None,
    require_strict_true: bool = False,
    verify_receipt: Mapping[str, Any] | None = None,
    require_verify_go: bool = True,
    pin_learning_mirror_outbox_d1: bool = True,
    ops_sqlite_path: Path | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    common.require_explicit_go(target, apply, go, "p5_switch_routing")

    norm_mode = str(mode or "").strip().lower()
    if norm_mode not in ALLOWED_ATOMIC_MODES:
        raise SplitOwnerModeError(
            f"REFUSED: routing mode {mode!r} is not an atomic single-owner mode (allowed: {sorted(ALLOWED_ATOMIC_MODES)})"
        )

    target_domains = [d.strip().lower() for d in domains if d.strip()]
    if not target_domains:
        raise ValueError("At least one domain is required")
    for d in target_domains:
        if d not in common.ALL_7_DOMAINS:
            raise ValueError(f"Unknown domain: {d!r}")

    if norm_mode == "pg_only" and require_verify_go:
        if not isinstance(verify_receipt, Mapping) or str(verify_receipt.get("verdict") or "") != "GO":
            raise CutoverGateNotGoError(
                "REFUSED: switching to pg_only requires a p5_verify_cutover receipt with verdict=='GO'"
            )

    t0 = time.monotonic()
    rel_sha = release_ref or common.git_head_sha()

    # SPEC §8 #3 check: learning dual-write mirror queue durability when switching ops to pg_only.
    learning_raw = _parse_routing_json(kv_get(f"{common.ROUTING_KEY_PREFIX}learning"))
    learning_mode = str(learning_raw.get("mode") or "d1_only").strip().lower()
    learning_is_dual_writing = learning_mode == "dual_write_read_d1"

    mirror_queue_guard: dict[str, Any] = {
        "ops_in_target": "ops" in target_domains,
        "learning_mode": learning_mode,
        "learning_dual_writing": learning_is_dual_writing,
        "mirror_outbox_pinned_d1": False,
        "durability_probe": None,
    }

    if "ops" in target_domains and norm_mode == "pg_only" and learning_is_dual_writing:
        existing_outbox = _parse_routing_json(kv_get(common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY))
        existing_outbox_mode = str(existing_outbox.get("mode") or "").strip().lower()
        if not pin_learning_mirror_outbox_d1:
            if existing_outbox_mode != "d1_only":
                raise LearningMirrorQueueGuardError(
                    "REFUSED (SPEC §8 #3): learning is still dual_write_read_d1; ops cutover MUST keep "
                    f"{common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY} pinned to d1_only (got {existing_outbox_mode or 'unset'})."
                )
        elif existing_outbox_mode and existing_outbox_mode not in ("d1_only", "d1"):
            raise LearningMirrorQueueGuardError(
                f"REFUSED (SPEC §8 #3): {common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY} is set to {existing_outbox_mode!r}; "
                "refusing to route learning mirror queue to PG while learning is dual-writing."
            )

    switched_records: list[dict[str, Any]] = []
    strict_readback: dict[str, Any] = {
        "key": common.ROUTING_STRICT_KEY,
        "before": kv_get(common.ROUTING_STRICT_KEY),
        "after": None,
        "readback_ok": False,
    }

    if apply:
        # 1. Pin learning mirror outbox to D1 BEFORE flipping ops to pg_only (SPEC §8 #3).
        if "ops" in target_domains and norm_mode == "pg_only" and learning_is_dual_writing:
            outbox_payload = json.dumps(
                {
                    "mode": "d1_only",
                    "tables": list(common.LEARNING_MIRROR_OUTBOX_TABLES),
                    "reason": "SPEC_8_3_learning_dual_write_durability",
                    "updated_at": common.utc_now_iso(),
                    "release_ref": rel_sha,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            kv_put(common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY, outbox_payload)
            rb_outbox = _parse_routing_json(kv_get(common.OPS_LEARNING_MIRROR_OUTBOX_ROUTING_KEY))
            if rb_outbox.get("mode") != "d1_only":
                raise RoutingReadbackError("outbox_routing_readback_mismatch")
            mirror_queue_guard["mirror_outbox_pinned_d1"] = True
            if ops_sqlite_path is not None and ops_sqlite_path.exists():
                probe_res = probe_d1_outbox_durability_under_pg_disconnect(
                    ops_sqlite_path, pg_available=False
                )
                mirror_queue_guard["durability_probe"] = probe_res
                if not probe_res.get("ok"):
                    raise LearningMirrorQueueGuardError("d1_outbox_durability_probe_failed")

        # 2. Optionally flip db:routing:strict and read it back.
        if set_strict is not None:
            want_strict = "true" if set_strict else "false"
            kv_put(common.ROUTING_STRICT_KEY, want_strict)
        after_strict = kv_get(common.ROUTING_STRICT_KEY)
        strict_readback["after"] = after_strict
        strict_readback["readback_ok"] = (
            after_strict == ("true" if set_strict else "false")
            if set_strict is not None
            else (after_strict in ("true", "false"))
        )
        if require_strict_true and after_strict != "true":
            raise RoutingReadbackError(
                f"REFUSED: {common.ROUTING_STRICT_KEY} readback expected 'true', got {after_strict!r}"
            )

        # 3. Atomically switch each domain's single routing key + immediate readback.
        for domain in target_domains:
            key = f"{common.ROUTING_KEY_PREFIX}{domain}"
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
            rb = _parse_routing_json(kv_get(key))
            if rb.get("mode") != norm_mode or int(rb.get("routing_revision") or -1) != next_rev:
                raise RoutingReadbackError(f"routing_readback_mismatch:{domain}")
            switched_records.append(
                {
                    "domain": domain,
                    "key": key,
                    "previous_mode": prev_obj.get("mode") or "unset",
                    "new_mode": rb["mode"],
                    "routing_revision": next_rev,
                    "readback_ok": True,
                }
            )
    else:
        for domain in target_domains:
            key = f"{common.ROUTING_KEY_PREFIX}{domain}"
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
        "elapsed_sec": round(time.monotonic() - t0, 4),
        "status": "SWITCHED_OK" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 4: Atomically switch domain routing keys (single owner) with strict readback & SPEC §8 #3 learning mirror guard."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run plan (default; 0 KV mutations)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute KV routing switch + readback")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --target prod --apply")
    p.add_argument("--domains", required=True, help="Comma-separated domains to switch")
    p.add_argument("--mode", required=True, help="Target atomic mode: pg_only or d1_only")
    p.add_argument("--kv-store-file", type=Path, default=None, help="Local JSON KV store file (--target local)")
    p.add_argument("--verify-receipt", type=Path, default=None, help="GO receipt from p5_verify_cutover.py")
    p.add_argument("--skip-verify-receipt-check", action="store_true")
    p.add_argument("--set-strict", choices=("true", "false"), default=None)
    p.add_argument("--require-strict-true", action="store_true")
    p.add_argument("--no-pin-learning-mirror-outbox-d1", action="store_true")
    p.add_argument("--ops-sqlite-path", type=Path, default=None)
    p.add_argument("--release-ref", default=None)
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        if args.target == "local":
            if args.kv_store_file is None:
                raise ValueError("--kv-store-file is required for --target local")
            store = LocalFileKvStore(args.kv_store_file)
        else:
            store = WranglerKvStore()

        verify_receipt = (
            json.loads(args.verify_receipt.read_text(encoding="utf-8"))
            if args.verify_receipt is not None
            else None
        )
        set_strict = None if args.set_strict is None else (args.set_strict == "true")

        receipt = run_switch_routing(
            domains=domains,
            mode=args.mode,
            target=args.target,
            apply=bool(args.apply),
            go=bool(args.go),
            kv_get=store.get,
            kv_put=store.put,
            release_ref=args.release_ref,
            set_strict=set_strict,
            require_strict_true=bool(args.require_strict_true),
            verify_receipt=verify_receipt,
            require_verify_go=not args.skip_verify_receipt_check,
            pin_learning_mirror_outbox_d1=not args.no_pin_learning_mirror_outbox_d1,
            ops_sqlite_path=args.ops_sqlite_path,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
