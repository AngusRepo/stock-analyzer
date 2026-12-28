#!/usr/bin/env python3
"""Card #962: Live PG16 vs SQLite 100,000-case character-by-character parity & mutation test
for `sv_compat.sqlite_date` and `sv_compat.sqlite_datetime`.

Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (never skips) if unset.
Uses `pg_catalog_diff.assert_safe_local_test_dsn` to guarantee only local test databases are touched.
"""
from __future__ import annotations

import os
import random
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as bpd  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402

MIGRATION_SQL_PATH = (
    REPO_ROOT
    / "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
)

# Legacy buggy float64 Julian-day definitions (pre-Card #962) used for mutation proof.
LEGACY_FLOAT_JD_SQL = """
CREATE OR REPLACE FUNCTION sv_compat.sqlite_date(ts TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_jd double precision;
  v_utc timestamp;
BEGIN
  v_jd := sv_compat.julianday(ts);
  IF v_jd IS NULL THEN
    RETURN NULL;
  END IF;
  v_utc := (to_timestamp((v_jd - 2440587.5) * 86400.0) AT TIME ZONE 'UTC');
  RETURN to_char(v_utc, 'YYYY-MM-DD');
EXCEPTION WHEN others THEN
  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.sqlite_datetime(ts TEXT, modifier TEXT DEFAULT NULL)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
  v_jd double precision;
  v_ts timestamp;
BEGIN
  IF ts IS NULL THEN
    RETURN NULL;
  END IF;
  v_jd := sv_compat.julianday(ts);
  IF v_jd IS NULL THEN
    RETURN NULL;
  END IF;
  v_ts := (to_timestamp((v_jd - 2440587.5) * 86400.0) AT TIME ZONE 'UTC');
  IF modifier IS NOT NULL AND btrim(modifier) <> '' THEN
    v_ts := v_ts + modifier::interval;
  END IF;
  RETURN to_char(v_ts, 'YYYY-MM-DD HH24:MI:SS');
EXCEPTION WHEN others THEN
  RETURN NULL;
END;
$$;
"""

psycopg: Any = None


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _generate_100k_corpus(
    n: int = 100_000,
    seed: int = 962,
    include_unixepoch: bool = True,
) -> tuple[list[str | None], list[str | None]]:
    """Generate deterministic `n` (ts, modifier) test pairs spanning all SQLite edge cases.

    Note: When `include_unixepoch=False`, bare numeric epoch strings (which SQLite 1-arg `date()`
    would interpret as Julian day numbers rather than ISO-8601 strings) are excluded so 1-arg
    `sv_compat.sqlite_date(ts)` is tested across 100,000 pure ISO/edge/invalid strings.
    """
    rng = random.Random(seed)

    # Curated mandatory edge cases first (guaranteed coverage)
    curated: list[tuple[str | None, str | None]] = [
        # Known pre-fix drift traps
        ("2026-12-22 10:00:00", None),
        ("2026-12-10T00:00:00+08:00", None),
        ("2026-12-10T00:00:00+08:00", "+8 hours"),
        ("2026-12-10T00:00:00Z", None),
        ("2026-12-10 00:00:00", "+8 hours"),
        ("2026-12-10 00:00:00", "-8 hours"),
        ("2026-12-10 16:00:00", "+8 hours"),
        ("2026-12-10 23:59:59", "+1 second"),
        ("2026-12-10 00:00:00", "-1 second"),
        # Sub-second truncation traps (where round(..., 3) would wrongly round up!)
        ("2026-12-10 00:00:00.0", None),
        ("2026-12-10 00:00:00.0004", None),
        ("2026-12-10 00:00:00.0005", None),
        ("2026-12-10 00:00:00.4994", "+0.5 seconds"),
        ("2026-12-10 00:00:00.4995", "+0.5 seconds"),
        ("2026-12-10 00:00:59.999", None),
        ("2026-12-10 00:00:59.9994", None),
        ("2026-12-10 00:00:59.9995", None),
        ("2026-12-10 00:00:59.9996", None),
        ("2026-12-10 00:00:59.999999", None),
        ("2026-12-10 00:00:59.999999999", None),
        ("2026-12-10 23:59:59.9994", None),
        ("2026-12-10 23:59:59.9995", None),
        ("2026-12-10 23:59:59.9996", None),
        ("2026-12-10 23:59:59.999999", None),
        ("2026-12-10T00:00:00.9996+08:00", None),
        ("2026-12-10T00:00:00.9994+08:00", None),
        ("2026-12-10 00:00:00.9999", "+0 seconds"),
        ("2026-12-10 00:00:00.9999", "+0.001 seconds"),
        ("2026-12-10 00:00:00.9999", "+1 second"),
        # Leap years & non-leap calendar rollover
        ("2024-02-29", None),
        ("2024-02-29 23:59:59", None),
        ("2024-02-29 12:00:00", "+1 year"),
        ("2024-02-29 12:00:00", "-1 year"),
        ("2024-02-29 12:00:00", "+4 years"),
        ("2000-02-29", None),
        ("2000-02-29T00:00:00+08:00", None),
        ("1900-02-29", None),
        ("2023-02-29", None),
        ("2023-02-29 08:30:00", None),
        ("2026-02-30", None),
        ("2026-04-31", None),
        # Month-end rollover
        ("2026-01-31 12:00:00", "+1 month"),
        ("2026-03-31 12:00:00", "-1 month"),
        ("2026-05-31 12:00:00", "-1 month"),
        ("2026-01-31 12:00:00", "+1.5 months"),
        ("2026-01-01 00:00:00", "+1.5 years"),
        ("2026-01-01 00:00:00", "-1.5 years"),
        # 24:00:00 midnight ISO-8601
        ("2026-12-10 24:00", None),
        ("2026-12-10 24:00:00", None),
        ("2026-12-10 24:00:00.000", None),
        ("2026-12-10 24:00:00.001", None),
        ("2026-12-10 24:01:00", None),
        # Separators, TZ variants, trailing spaces
        ("2026-12-10", None),
        ("2026-12-10 ", None),
        ("2026-12-10  08:00:00", None),
        ("2026-12-10T08:00", None),
        ("2026-12-10 08:00", None),
        ("2026-12-10 08:00Z", None),
        ("2026-12-10 08:00z", None),
        ("2026-12-10 08:00 +08:00", None),
        ("2026-12-10 08:00:00 Z", None),
        ("2026-12-10T00:00:00+14:59", None),
        ("2026-12-10T00:00:00-14:59", None),
        ("2026-12-10T00:00:00+15:00", None),
        ("2026-12-10T00:00:00-15:00", None),
        ("2026-12-10T00:00:00+08:60", None),
        ("2026-12-10T00:00:00-00:00", None),
        ("2026-12-10T00:00:00+05:30", None),
        ("2026-12-10T00:00:00-05:00", None),
        # Modifiers: start of, weekday, auto, invalid
        ("2026-12-10 15:23:45.999", "start of day"),
        ("2026-12-10 15:23:45.999", "start of month"),
        ("2026-12-10 15:23:45.999", "start of year"),
        ("2026-12-10 15:23:45.999", "weekday 0"),
        ("2026-12-10 15:23:45.999", "weekday 4"),
        ("2026-12-10 15:23:45.999", "weekday 6"),
        ("2026-12-10 15:23:45.999", "weekday 7"),
        ("2026-12-10 15:23:45.999", "+8 HOURS"),
        ("2026-12-10 15:23:45.999", "+8  hours"),
        ("2026-12-10 15:23:45.999", "auto"),
        ("2026-12-10 15:23:45.999", ""),
        ("2026-12-10 15:23:45.999", "invalid_mod"),
        ("2026-12-10 15:23:45.999", "+8 hours "),
        ("2026-12-10 15:23:45.999", " +8 hours"),
        # NULL & invalid inputs
        (None, None),
        (None, "+8 hours"),
        ("", None),
        ("   ", None),
        (" 2026-12-10", None),
        ("2026-1-5", None),
        ("2026-12-45", None),
        ("2026-13-01", None),
        ("2026-00-10", None),
        ("2026-01-00", None),
        ("2026-12-10t00:00:00Z", None),
        ("2026-12-10Z", None),
        ("2026-12-10+08:00", None),
        ("2026-12-10 08:00:00.", None),
        ("2026-12-10 23:60:00", None),
        ("2026-12-10 23:59:60", None),
        ("2026-12-10 08:00:00 trailing", None),
        ("2026-12-10Tjunk", None),
        ("garbage", None),
        ("garbage", "+1 day"),
    ]
    if include_unixepoch:
        curated.extend(
            [
                ("1700000000", "unixepoch"),
                ("1700000000.999", "unixepoch"),
                ("1700000000.9999", "unixepoch"),
                ("0", "unixepoch"),
                ("-1", "unixepoch"),
                ("-0.5", "unixepoch"),
                ("not-a-num", "unixepoch"),
            ]
        )

    tz_choices = [
        "",
        "Z",
        "z",
        "+00:00",
        "-00:00",
        "+08:00",
        "-05:00",
        "+05:30",
        "-03:30",
        "+09:00",
        "+14:00",
        "-12:00",
        " Z",
        " +08:00",
    ]
    mod_choices: list[str | None] = [
        None,
        None,
        None,
        None,
        "+8 hours",
        "-8 hours",
        "+1 day",
        "-1 day",
        "+30 days",
        "-400 days",
        "+15 minutes",
        "-30 minutes",
        "+1 second",
        "-1 second",
        "+0.5 seconds",
        "-0.5 seconds",
        "+1.5 hours",
        "-1.5 hours",
        "+0.5 days",
        "+1 month",
        "-1 month",
        "+3 months",
        "+1 year",
        "-1 year",
        "start of day",
        "start of month",
        "start of year",
        "weekday 0",
        "weekday 1",
        "weekday 5",
        "weekday 6",
        "+8 HOURS",
        "",
        "bogus_modifier",
    ]
    tricky_fracs = [
        "0",
        "5",
        "000",
        "0004",
        "0005",
        "123",
        "4994",
        "4995",
        "9985",
        "999",
        "9994",
        "9995",
        "9996",
        "999999",
        "999999999",
    ]
    invalid_pool = [
        None,
        "",
        "   ",
        "garbage",
        "2026-1-5",
        "2026-12-45",
        "2026-13-01",
        "2026-00-10",
        "2026-01-00",
        "2026-12-10 25:00:00",
        "2026-12-10 23:60:00",
        "2026-12-10 23:59:60",
        "2026-12-10 08:00:00 trailing",
        "2026-12-10Tjunk",
        "2026-12-10T00:00:00+15:00",
        "2026-12-10T00:00:00+08:60",
        "2026-12-10Z",
        "2026-12-10t08:00:00Z",
        " 2026-12-10",
        "2026-12-10 08:00:00.",
    ]

    ts_list: list[str | None] = [t for t, _ in curated]
    mod_list: list[str | None] = [m for _, m in curated]

    remaining = n - len(curated)
    for _ in range(remaining):
        r = rng.random()
        if r < 0.02:
            # Invalid / NULL strings
            ts_list.append(rng.choice(invalid_pool))
            mod_list.append(rng.choice(mod_choices))
            continue
        if include_unixepoch and r < 0.03:
            # unixepoch
            ep = rng.randint(-600_000_000, 2_200_000_000)
            if rng.random() < 0.4:
                frac = rng.choice(["0", "5", "999", "9994", "9999"])
                ts_list.append(f"{ep}.{frac}")
            else:
                ts_list.append(str(ep))
            mod_list.append("unixepoch")
            continue

        # Pick date (heavily cover leap years, non-leap Feb 29, month-ends, normal dates)
        d_bucket = rng.random()
        if d_bucket < 0.04:
            y, mo, d = rng.choice([(2000, 2, 29), (2024, 2, 29), (2028, 2, 29), (1900, 2, 29), (2023, 2, 29), (2026, 2, 30)])
        elif d_bucket < 0.12:
            y = rng.randint(1970, 2099)
            mo = rng.choice([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12])
            d = rng.choice([1, 28, 29, 30, 31])
        else:
            y = rng.randint(1970, 2099)
            mo = rng.randint(1, 12)
            d = rng.randint(1, 28)

        date_str = f"{y:04d}-{mo:02d}-{d:02d}"
        fmt_r = rng.random()
        if fmt_r < 0.12:
            # Date-only
            ts = date_str + (" " if rng.random() < 0.1 else "")
        else:
            sep = rng.choice([" ", "T", " ", "T", "  "])
            # Include midnight boundary weighting
            t_bucket = rng.random()
            if t_bucket < 0.12:
                h, mi, s = rng.choice([(0, 0, 0), (0, 0, 1), (16, 0, 0), (23, 59, 59), (23, 59, 58)])
            else:
                h = rng.randint(0, 23)
                mi = rng.randint(0, 59)
                s = rng.randint(0, 59)

            tz = rng.choice(tz_choices)
            if fmt_r < 0.22:
                # HH:MM without seconds
                ts = f"{date_str}{sep}{h:02d}:{mi:02d}{tz}"
            elif fmt_r < 0.55:
                # Whole seconds (the classic float64 -1s drift trigger!)
                ts = f"{date_str}{sep}{h:02d}:{mi:02d}:{s:02d}{tz}"
            else:
                # Fractional seconds (1-9 digits + tricky boundary values)
                if rng.random() < 0.45:
                    frac = rng.choice(tricky_fracs)
                else:
                    n_digits = rng.randint(1, 9)
                    frac = "".join(str(rng.randint(0, 9)) for _ in range(n_digits))
                ts = f"{date_str}{sep}{h:02d}:{mi:02d}:{s:02d}.{frac}{tz}"

        ts_list.append(ts)
        mod_list.append(rng.choice(mod_choices))

    return ts_list, mod_list


def _sqlite_eval_batch(
    ts_list: list[str | None],
    mod_list: list[str | None],
) -> tuple[list[str | None], list[str | None]]:
    """Compute ground-truth SQLite `date(ts)` and `datetime(ts[, mod])` for all pairs."""
    scon = sqlite3.connect(":memory:")
    try:
        scon.execute("CREATE TEMP TABLE inputs (idx INTEGER PRIMARY KEY, ts TEXT, mod TEXT)")
        scon.executemany(
            "INSERT INTO inputs (idx, ts, mod) VALUES (?, ?, ?)",
            ((i, t, m) for i, (t, m) in enumerate(zip(ts_list, mod_list))),
        )
        rows = scon.execute(
            """
            SELECT date(ts),
                   CASE WHEN mod IS NULL THEN datetime(ts) ELSE datetime(ts, mod) END
              FROM inputs
             ORDER BY idx
            """
        ).fetchall()
        return [r[0] for r in rows], [r[1] for r in rows]
    finally:
        scon.close()


def _pg_eval_batch(
    conn: Any,
    ts_list: list[str | None],
    mod_list: list[str | None],
    chunk_size: int = 20_000,
) -> tuple[list[str | None], list[str | None]]:
    """Evaluate `sv_compat.sqlite_date(ts)` and `sv_compat.sqlite_datetime(ts[, mod])` in PG16."""
    pg_dates: list[str | None] = []
    pg_dts: list[str | None] = []
    for start in range(0, len(ts_list), chunk_size):
        ts_chunk = ts_list[start : start + chunk_size]
        mod_chunk = mod_list[start : start + chunk_size]
        rows = conn.execute(
            """
            SELECT sv_compat.sqlite_date(t.ts),
                   CASE
                     WHEN t.mod IS NULL THEN sv_compat.sqlite_datetime(t.ts)
                     ELSE sv_compat.sqlite_datetime(t.ts, t.mod)
                   END
              FROM unnest(%s::text[], %s::text[]) WITH ORDINALITY AS t(ts, mod, ord)
             ORDER BY t.ord
            """,
            (ts_chunk, mod_chunk),
        ).fetchall()
        pg_dates.extend(r[0] for r in rows)
        pg_dts.extend(r[1] for r in rows)
    return pg_dates, pg_dts


@pytest.mark.live_pg
class TestSvCompatDatetimeParityLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg
        cls.dsn = _require_dsn()
        import psycopg as _psycopg

        psycopg = _psycopg

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            conn.execute(bpd.SCHEMA_COMPAT_SQL_BODY)

    def test_1_100k_random_parity_zero_diffs_against_sqlite(self) -> None:
        """Card #962 acceptance: 100,000 random time strings -> 0 diffs vs SQLite for BOTH functions."""
        # A. 100,000 pure ISO/edge/invalid strings -> BOTH sqlite_date and sqlite_datetime
        ts_iso, mod_iso = _generate_100k_corpus(n=100_000, seed=962, include_unixepoch=False)
        self.assertEqual(len(ts_iso), 100_000)

        sq_dates, sq_dts = _sqlite_eval_batch(ts_iso, mod_iso)
        with psycopg.connect(self.dsn) as conn:
            pg_dates, pg_dts = _pg_eval_batch(conn, ts_iso, mod_iso)

        date_diffs = [
            (i, ts_iso[i], sq_dates[i], pg_dates[i])
            for i in range(len(ts_iso))
            if sq_dates[i] != pg_dates[i]
        ]
        dt_diffs = [
            (i, ts_iso[i], mod_iso[i], sq_dts[i], pg_dts[i])
            for i in range(len(ts_iso))
            if sq_dts[i] != pg_dts[i]
        ]
        self.assertEqual(
            len(date_diffs),
            0,
            f"sv_compat.sqlite_date had {len(date_diffs)} diffs out of 100,000; first 10: {date_diffs[:10]}",
        )
        self.assertEqual(
            len(dt_diffs),
            0,
            f"sv_compat.sqlite_datetime had {len(dt_diffs)} diffs out of 100,000; first 10: {dt_diffs[:10]}",
        )

        # B. Dedicated unixepoch parity (2,000 random signed/fractional epochs)
        ts_ep, mod_ep = _generate_100k_corpus(n=2_000, seed=9620, include_unixepoch=True)
        ep_pairs = [(t, m) for t, m in zip(ts_ep, mod_ep) if m == "unixepoch"]
        self.assertGreater(len(ep_pairs), 15)
        ep_ts = [t for t, _ in ep_pairs]
        ep_mod = [m for _, m in ep_pairs]
        _, sq_ep_dts = _sqlite_eval_batch(ep_ts, ep_mod)
        with psycopg.connect(self.dsn) as conn:
            _, pg_ep_dts = _pg_eval_batch(conn, ep_ts, ep_mod)
        self.assertEqual(pg_ep_dts, sq_ep_dts)

    def test_2_11520_tw_midnight_sweep_and_subsec_truncation_no_rounding(self) -> None:
        """Verify 11,520-point sweep (every minute x 8 days, UTC & +08:00) + .9996 truncation parity."""
        ts_list: list[str | None] = []
        for day in range(1, 9):
            for hour in range(24):
                for minute in range(60):
                    tz = "+08:00" if (day % 2 == 0) else ""
                    sep = "T" if tz else " "
                    ts_list.append(f"2026-12-{day:02d}{sep}{hour:02d}:{minute:02d}:00{tz}")
        self.assertEqual(len(ts_list), 11_520)
        mod_list: list[str | None] = [None] * len(ts_list)

        sq_dates, sq_dts = _sqlite_eval_batch(ts_list, mod_list)
        with psycopg.connect(self.dsn) as conn:
            pg_dates, pg_dts = _pg_eval_batch(conn, ts_list, mod_list)

        self.assertEqual(pg_dates, sq_dates)
        self.assertEqual(pg_dts, sq_dts)

        # Explicit proof against round(..., 3): .9995/.9996/.999999 MUST truncate, NEVER round up +1s
        with psycopg.connect(self.dsn) as conn:
            for ts, exp_dt in (
                ("2026-12-10 00:00:59.9994", "2026-12-10 00:00:59"),
                ("2026-12-10 00:00:59.9995", "2026-12-10 00:00:59"),
                ("2026-12-10 00:00:59.9996", "2026-12-10 00:00:59"),
                ("2026-12-10 00:00:59.999999", "2026-12-10 00:00:59"),
                ("2026-12-10 23:59:59.9996", "2026-12-10 23:59:59"),
                ("2026-12-10T00:00:00+08:00", "2026-12-09 16:00:00"),
                ("2026-12-22 10:00:00", "2026-12-22 10:00:00"),
            ):
                got = conn.execute("SELECT sv_compat.sqlite_datetime(%s)", (ts,)).fetchone()[0]
                self.assertEqual(got, exp_dt, f"truncation mismatch on {ts!r}")

    def test_3_mutation_reverting_to_legacy_float_julianday_turns_red(self) -> None:
        """Card #962 acceptance: reverting to old float64 julianday SQL MUST fail parity loudly."""
        ts_list, mod_list = _generate_100k_corpus(n=4_000, seed=962, include_unixepoch=False)
        sq_dates, sq_dts = _sqlite_eval_batch(ts_list, mod_list)

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            conn.execute("SAVEPOINT sp_legacy_mutation")
            try:
                conn.execute(LEGACY_FLOAT_JD_SQL)
                mut_dates, mut_dts = _pg_eval_batch(conn, ts_list, mod_list)
            finally:
                conn.execute("ROLLBACK TO SAVEPOINT sp_legacy_mutation")

            mut_date_diffs = sum(1 for a, b in zip(sq_dates, mut_dates) if a != b)
            mut_dt_diffs = sum(1 for a, b in zip(sq_dts, mut_dts) if a != b)
            # Legacy float64 julianday MUST produce substantial mismatches on both functions
            self.assertGreater(mut_dt_diffs, 100, f"Expected >100 legacy sqlite_datetime diffs, got {mut_dt_diffs}")
            self.assertGreater(mut_date_diffs, 10, f"Expected >10 legacy sqlite_date diffs, got {mut_date_diffs}")

            # Verify rollback restored fixed functions -> 0 diffs
            restored_dates, restored_dts = _pg_eval_batch(conn, ts_list, mod_list)
            self.assertEqual(restored_dates, sq_dates)
            self.assertEqual(restored_dts, sq_dts)
            conn.rollback()

    def test_4_standalone_pg_migration_applies_idempotently_and_reindexes_cleanly(self) -> None:
        """Verify standalone migration SQL fixes a legacy DB in-place + REINDEX CONCURRENTLY works."""
        mig_sql = MIGRATION_SQL_PATH.read_text(encoding="utf-8")

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            # 1. Start from legacy buggy functions + simulate learning expression index
            conn.execute(LEGACY_FLOAT_JD_SQL)
            conn.execute("DROP SCHEMA IF EXISTS card962_mig_probe CASCADE")
            conn.execute("CREATE SCHEMA card962_mig_probe")
            conn.execute(
                "CREATE TABLE card962_mig_probe.outcomes (id BIGINT PRIMARY KEY, detail_json TEXT)"
            )
            conn.execute(
                """
                CREATE INDEX idx_probe_sqlite_date
                  ON card962_mig_probe.outcomes (
                    (sv_compat.sqlite_date(sv_compat.json_extract(detail_json, '$.outcome_known_date')))
                  )
                """
            )
            conn.execute(
                """
                INSERT INTO card962_mig_probe.outcomes VALUES
                  (1, '{"outcome_known_date":"2026-12-10T00:00:00+08:00"}'),
                  (2, '{"outcome_known_date":"2026-12-22 00:00:00"}'),
                  (3, '{"outcome_known_date":"2026-12-22"}')
                """
            )
            # Confirm legacy bug reproduces before migration
            self.assertEqual(
                conn.execute("SELECT sv_compat.sqlite_datetime('2026-12-22 10:00:00')").fetchone()[0],
                "2026-12-22 09:59:59",
            )

            # 2. Apply standalone migration twice (idempotency proof)
            conn.execute(mig_sql)
            conn.execute(mig_sql)

            # 3. Confirm zero julianday reference in pg_proc and exact parity
            for fn_name in ("sqlite_date", "sqlite_datetime"):
                fn_def = conn.execute(
                    """
                    SELECT pg_get_functiondef(p.oid)
                      FROM pg_proc p
                      JOIN pg_namespace n ON n.oid = p.pronamespace
                     WHERE n.nspname = 'sv_compat' AND p.proname = %s
                    """,
                    (fn_name,),
                ).fetchone()[0]
                self.assertNotIn("julianday", fn_def.lower())

            self.assertEqual(
                conn.execute("SELECT sv_compat.sqlite_datetime('2026-12-22 10:00:00')").fetchone()[0],
                "2026-12-22 10:00:00",
            )
            self.assertEqual(
                conn.execute("SELECT sv_compat.sqlite_date('2026-12-10T00:00:00+08:00')").fetchone()[0],
                "2026-12-09",
            )

            # 4. REINDEX INDEX CONCURRENTLY succeeds outside tx and index scan matches fixed values
            conn.execute("REINDEX INDEX CONCURRENTLY card962_mig_probe.idx_probe_sqlite_date")
            rows = conn.execute(
                """
                SELECT id, sv_compat.sqlite_date(sv_compat.json_extract(detail_json, '$.outcome_known_date'))
                  FROM card962_mig_probe.outcomes
                 ORDER BY id
                """
            ).fetchall()
            self.assertEqual(rows, [(1, "2026-12-09"), (2, "2026-12-22"), (3, "2026-12-22")])

            conn.execute("DROP SCHEMA IF EXISTS card962_mig_probe CASCADE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
