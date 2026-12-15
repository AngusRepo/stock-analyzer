#!/usr/bin/env python3
"""Card #682 (S0-3 r2): Reference PG -> D1 Error Normalizer (A2b).

Pure-function reference implementation for Stage 1 adapters (`PostgresD1Adapter` in Worker TS
and `d1_domain_client` PG adapter in ml-controller Python). Stage 0 does NOT edit any adapter.

Maps PostgreSQL SQLSTATE + message to the exact D1 error formats reconciled in
`scripts/cloudsql/trigger_error_contract.json`:
  - `P0001` whose message is in the known contract trigger message whitelist (Suggestion #4):
      * worker (verified local miniflare/wrangler):
        `D1_ERROR: <message>: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_TRIGGER)`
      * controller (`d1_client.py:271` Python list repr; remote payload tagged pending probe):
        `D1 request unsuccessful: [{'code': 7500, 'message': '<message>: SQLITE_CONSTRAINT'}]`
    Non-contract `P0001` messages pass through as `PG_ERROR[P0001]: <message>` so unrelated
    PL/pgSQL errors are never misclassified as `SQLITE_CONSTRAINT`.
  - `23505` / `23503` / `23502` / `23514` (PG integrity constraints):
      * worker:     `D1_ERROR: <kind> constraint failed: <message>: SQLITE_CONSTRAINT`
      * controller: `D1 request unsuccessful: [{'code': 7500, 'message': '<kind> constraint failed: <message>: SQLITE_CONSTRAINT'}]`
  - Any other SQLSTATE passes through as `PG_ERROR[<sqlstate>]: <message>` (never swallowed).
"""
from __future__ import annotations

import ast
import json
from pathlib import Path
import re
from typing import Collection, Literal

Surface = Literal["worker", "controller"]
VALID_SURFACES: frozenset[str] = frozenset({"worker", "controller"})

TRIGGER_SQLSTATE = "P0001"
CONTRACT_JSON_PATH = Path(__file__).resolve().parent / "trigger_error_contract.json"

CONSTRAINT_SQLSTATE_LABELS: dict[str, str] = {
    "23505": "UNIQUE",
    "23503": "FOREIGN KEY",
    "23502": "NOT NULL",
    "23514": "CHECK",
}

_WORKER_TRIGGER_RE = re.compile(
    r"^D1_ERROR:\s*(.+):\s*SQLITE_CONSTRAINT\s*\(extended:\s*SQLITE_CONSTRAINT_TRIGGER\)$"
)


def _load_contract_trigger_messages() -> frozenset[str]:
    if not CONTRACT_JSON_PATH.is_file():
        return frozenset()
    data = json.loads(CONTRACT_JSON_PATH.read_text(encoding="utf-8"))
    return frozenset(str(c["message"]) for c in (data.get("contracts") or []) if "message" in c)


CONTRACT_TRIGGER_MESSAGES: frozenset[str] = _load_contract_trigger_messages()


def is_trigger_error(sqlstate: str) -> bool:
    """Return True when the PostgreSQL SQLSTATE represents a PL/pgSQL trigger RAISE EXCEPTION."""
    return str(sqlstate or "").strip().upper() == TRIGGER_SQLSTATE


def normalize(
    sqlstate: str,
    message: str,
    surface: str = "worker",
    *,
    contract_messages: Collection[str] | None = None,
) -> str:
    """Normalize a PostgreSQL `(sqlstate, message)` pair into the D1-compatible error string."""
    if surface not in VALID_SURFACES:
        raise ValueError(f"Unsupported surface {surface!r}; expected one of {sorted(VALID_SURFACES)}")

    code = str(sqlstate or "").strip().upper()
    msg = str(message or "").strip()

    if code == TRIGGER_SQLSTATE:
        allowed = CONTRACT_TRIGGER_MESSAGES if contract_messages is None else contract_messages
        if allowed and msg not in allowed:
            return f"PG_ERROR[{code}]: {msg}"
        if surface == "worker":
            return f"D1_ERROR: {msg}: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_TRIGGER)"
        errors_list = [{"code": 7500, "message": f"{msg}: SQLITE_CONSTRAINT"}]
        return f"D1 request unsuccessful: {errors_list}"

    if code in CONSTRAINT_SQLSTATE_LABELS:
        kind = CONSTRAINT_SQLSTATE_LABELS[code]
        d1_msg = f"{kind} constraint failed: {msg}: SQLITE_CONSTRAINT"
        if surface == "worker":
            return f"D1_ERROR: {d1_msg}"
        errors_list = [{"code": 7500, "message": d1_msg}]
        return f"D1 request unsuccessful: {errors_list}"

    return f"PG_ERROR[{code or 'UNKNOWN'}]: {msg}"


def extract_trigger_message(normalized: str) -> str | None:
    """Extract the verbatim trigger message from a normalized worker/controller error string."""
    s = str(normalized or "").strip()
    m = _WORKER_TRIGGER_RE.match(s)
    if m:
        return m.group(1)
    prefix = "D1 request unsuccessful: "
    if s.startswith(prefix):
        tail = s[len(prefix) :]
        arr = None
        try:
            arr = ast.literal_eval(tail)
        except Exception:
            try:
                arr = json.loads(tail)
            except Exception:
                return None
        if isinstance(arr, list) and arr and isinstance(arr[0], dict):
            raw_msg = str(arr[0].get("message") or "")
            suffix = ": SQLITE_CONSTRAINT"
            if raw_msg.endswith(suffix):
                return raw_msg[: -len(suffix)]
    return None
