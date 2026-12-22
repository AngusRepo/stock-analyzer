"""R33 Colab monthly rehearsal gate checkers (board#888, parent #663).

Pre-built offline verification scripts for Shadow-B (#703: G-B1..G-B6),
Part 2 full-fit (#704: G-C2..G-C4), and decoupling D7 (#726) rehearsals.

Uses PEP 562 lazy attribute loading so importing lightweight container-only
submodules (such as `modal_container_worker`) inside a Modal container never
pulls in `rehearsal.common` or `verify_publish` (CR r3 F1).
"""
from __future__ import annotations

from typing import Any

__all__ = [
    "EVIDENCE_INFERRED",
    "EVIDENCE_VERIFIED",
    "GATE_REPORT_SCHEMA_VERSION",
    "GateRow",
    "build_gate_report",
    "write_gate_report",
]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from . import common

        return getattr(common, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
