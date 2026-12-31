"""Sanitize PostgreSQL credentials from child process environments."""
from __future__ import annotations

from typing import Mapping


def strip_pg_env(base_env: Mapping[str, str]) -> dict[str, str]:
    """Return a copy of `base_env` with ALL `PG_*` keys removed."""
    return {
        key: value
        for key, value in base_env.items()
        if not key.startswith("PG_")
    }
