#!/usr/bin/env python3
"""Card #682 (S0-3): Reference PG -> D1 Error Normalizer (A2b).

Pure-function reference implementation for Stage 1 adapters (`PostgresD1Adapter` in Worker TS
and `d1_domain_client` PG adapter in ml-controller Python). Stage 0 does NOT edit any adapter.

Maps PostgreSQL SQLSTATE + message to the exact D1 error formats verified in
`scripts/cloudsql/trigger_error_contract.json`:
  - `P0001` (PL/pgSQL `RAISE EXCEPTION` from translated triggers):
      * worker:     `D1_ERROR: <message>: SQLITE_CONSTRAINT`
      * controller: `D1 request unsuccessful: [{"code":7500,"message":"<message>: SQLITE_CONSTRAINT"}]`
  - `23505` / `23503` / `23502` / `23514` (PG integrity constraints):
      * worker:     `D1_ERROR: <kind> constraint failed: <message>: SQLITE_CONSTRAINT`
      * controller: `D1 request unsuccessful: [{"code":7500,"message":"<kind> constraint failed: <message>: SQLITE_CONSTRAINT"}]`
  - Any other SQLSTATE passes through as `PG_ERROR[<sqlstate>]: <message>` (never swallowed).
"""
from __future__ import annotations

import json
import re
from typing import Literal

Surface = Literal["worker", "controller"]
VALID_SURFACES: frozenset[str] = frozenset({"worker", "controller"})

TRIGGER_SQLSTATE = "P0001"

CONSTRAINT_SQLSTATE_LABELS: dict[str, str] = {
    "23505": "UNIQUE",
    "23503": "FOREIGN KEY",
    "23502": "NOT NULL",
    "23514": "CHECK",
}

_WORKER_TRIGGER_RE = re.compile(r"^D1_ERROR:\s*(.+):\s*SQLITE_CONSTRAINT$")


def is_trigger_error(sqlstate: str) -> bool:
    """Return True when the PostgreSQL SQLSTATE represents a PL/pgSQL trigger RAISE EXCEPTION."""
    return str(sqlstate or "").strip().upper() == TRIGGER_SQLSTATE


def normalize(sqlstate: str, message: str, surface: str = "worker") -> str:
    """Normalize a PostgreSQL `(sqlstate, message)` pair into the D1-compatible error string.

    Args:
        sqlstate: 5-character PostgreSQL SQLSTATE code (e.g. `'P0001'`, `'23505'`).
        message:  Raw primary error message (`err.message` / `exc.diag.message_primary`).
        surface:  Target caller surface: `'worker'` (D1 binding) or `'controller'` (D1 REST).

    Returns:
        Deterministic normalized error string preserving verbatim trigger messages and
        `SQLITE_CONSTRAINT` tokens expected by existing catch paths.
    """
    if surface not in VALID_SURFACES:
        raise ValueError(f"Unsupported surface {surface!r}; expected one of {sorted(VALID_SURFACES)}")

    code = str(sqlstate or "").strip().upper()
    msg = str(message or "").strip()

    if code == TRIGGER_SQLSTATE:
        d1_msg = f"{msg}: SQLITE_CONSTRAINT"
        if surface == "worker":
            return f"D1_ERROR: {d1_msg}"
        payload = json.dumps([{"code": 7500, "message": d1_msg}], ensure_ascii=False, separators=(",", ":"))
        return f"D1 request unsuccessful: {payload}"

    if code in CONSTRAINT_SQLSTATE_LABELS:
        kind = CONSTRAINT_SQLSTATE_LABELS[code]
        d1_msg = f"{kind} constraint failed: {msg}: SQLITE_CONSTRAINT"
        if surface == "worker":
            return f"D1_ERROR: {d1_msg}"
        payload = json.dumps([{"code": 7500, "message": d1_msg}], ensure_ascii=False, separators=(",", ":"))
        return f"D1 request unsuccessful: {payload}"

    return f"PG_ERROR[{code or 'UNKNOWN'}]: {msg}"


def extract_trigger_message(normalized: str) -> str | None:
    """Extract the verbatim trigger message from a normalized worker/controller error string."""
    s = str(normalized or "").strip()
    m = _WORKER_TRIGGER_RE.match(s)
    if m:
        return m.group(1)
    prefix = "D1 request unsuccessful: "
    if s.startswith(prefix):
        try:
            arr = json.loads(s[len(prefix) :])
            if isinstance(arr, list) and arr and isinstance(arr[0], dict):
                raw_msg = str(arr[0].get("message") or "")
                suffix = ": SQLITE_CONSTRAINT"
                if raw_msg.endswith(suffix):
                    return raw_msg[: -len(suffix)]
        except ValueError:
            return None
    return None
