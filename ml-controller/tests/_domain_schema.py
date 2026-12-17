"""Domain-migration replay helper for controller tests (Card #622 D2)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DOMAIN_MIGRATIONS_ROOT = REPO_ROOT / "worker" / "domain-migrations"

# Matches worker/scripts/build-domain-schemas.mjs REPLAY_TOLERATED (Card #622 W4).
_REPLAY_TOLERATED: dict[str, set[str]] = {
    "core": {
        "0004_market_risk_extended_columns.sql",
        "0005_stocks_lifecycle_columns.sql",
        "0006_daily_recommendations_industry.sql",
    }
}


def _split_sql_statements(text: str) -> list[str]:
    """Split SQL text into individual statements, keeping CREATE TRIGGER bodies intact."""
    out: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    word: list[str] = []
    trigger_depth = 0
    in_line_comment = False
    in_block_comment = False

    def finish_word() -> None:
        nonlocal trigger_depth
        if word:
            token = "".join(word).upper()
            current_prefix = "".join(buf).lstrip().upper()
            if current_prefix.startswith("CREATE TRIGGER") or current_prefix.startswith("CREATE TEMP TRIGGER") or current_prefix.startswith("CREATE TEMPORARY TRIGGER"):
                if token in ("BEGIN", "CASE"):
                    trigger_depth += 1
                elif token == "END":
                    trigger_depth = max(0, trigger_depth - 1)
            word.clear()

    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                buf.append(ch)
            i += 1
            continue
        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                buf.append(" ")
                i += 2
                continue
            i += 1
            continue
        if quote is not None:
            buf.append(ch)
            if ch == quote:
                if nxt == quote:
                    buf.append(nxt)
                    i += 2
                    continue
                quote = None
            i += 1
            continue
        if ch == "-" and nxt == "-":
            finish_word()
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            finish_word()
            in_block_comment = True
            i += 2
            continue
        if ch in ("'", '"', "`", "["):
            finish_word()
            quote = "]" if ch == "[" else ch
            buf.append(ch)
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            word.append(ch)
        else:
            finish_word()
        if ch == ";" and trigger_depth == 0:
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf.clear()
            i += 1
            continue
        buf.append(ch)
        i += 1

    finish_word()
    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
    return out


def replay_domain_until(
    domain: str,
    until_file: str | None = None,
    *,
    inclusive: bool = True,
) -> sqlite3.Connection:
    """Replay worker/domain-migrations/<domain> in order into an in-memory sqlite3 DB.

    When `until_file` is provided:
      - inclusive=True  replays through `until_file` (inclusive)
      - inclusive=False replays up to the migration immediately before `until_file`
    """
    mig_dir = DOMAIN_MIGRATIONS_ROOT / domain
    if not mig_dir.is_dir():
        raise FileNotFoundError(f"domain migrations directory missing: {mig_dir}")
    files = sorted(p.name for p in mig_dir.glob("*.sql"))
    if until_file is not None:
        if until_file not in files:
            raise FileNotFoundError(f"migration {until_file!r} not found in {mig_dir}")
        idx = files.index(until_file)
        files = files[: idx + 1] if inclusive else files[:idx]

    db = sqlite3.connect(":memory:")
    try:
        tolerated = _REPLAY_TOLERATED.get(domain, set())
        for name in files:
            sql_text = (mig_dir / name).read_text(encoding="utf-8")
            for stmt in _split_sql_statements(sql_text):
                try:
                    db.execute(stmt)
                except sqlite3.OperationalError as exc:
                    if name in tolerated and "duplicate column name" in str(exc).lower():
                        continue
                    raise
        return db
    except Exception:
        db.close()
        raise
