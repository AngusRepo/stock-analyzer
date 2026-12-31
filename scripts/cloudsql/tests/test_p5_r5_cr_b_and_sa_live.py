"""PR #981 r5 live PG16 tests: CR r4 Must-Fix B (#14-#17) & SA Decisions (G.1, G.3)."""
from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import psycopg
import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import test_p5_r2_regressions_live as r2_live  # noqa: E402
from test_p5_r2_regressions_live import d1, imported, q  # noqa: E402,F401

pytestmark = pytest.mark.live_pg
LOG = "sv_compat.p5_cutover_changelog_v1"
T0 = r2_live.T0


@pytest.fixture(autouse=True)
def _cutover_monday(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backfill, "_today_tw", lambda: "2027-01-11")


# ── B.14 (live PG): CLI --benchmark-triggers on real sv_trial_* DB, auto-table, real daily batch, non-destructive ROLLBACK ──


def test_b14_live_trial_db_cli_benchmark_auto_selects_largest_batch_and_restores_cleanly(
    imported: dict[str, Any], tmp_path: Path  # noqa: F811
) -> None:
    # Create an isolated `sv_trial_20270102` DB on the same local PG16 cluster by cloning/setting up schema!
    base_dsn = imported["dsn"]
    # Connect to postgres maintenance DB on same host/port to create sv_trial_20270102
    tokens = dict(tok.split("=", 1) for tok in base_dsn.split() if "=" in tok)
    admin_dsn = " ".join(f"{k}={v}" for k, v in {**tokens, "dbname": "postgres"}.items())
    trial_db = "sv_trial_20270102"
    trial_dsn = " ".join(f"{k}={v}" for k, v in {**tokens, "dbname": trial_db}.items())

    with psycopg.connect(admin_dsn, autocommit=True) as ac:
        ac.execute(f'DROP DATABASE IF EXISTS "{trial_db}"')
        ac.execute(
            f"CREATE DATABASE \"{trial_db}\" LC_COLLATE='C' LC_CTYPE='C' TEMPLATE=template0"
        )

    try:
        # Load cutover schema (`market`) + changelog triggers into sv_trial_20270102
        ddl_res = export_import.recapture_schemas_and_rebuild_ddl(
            domains=("market",), work_dir=tmp_path / "trial_ddl", rev="HEAD"
        )
        with psycopg.connect(trial_dsn, autocommit=True) as tc:
            for sql_file in sorted(Path(ddl_res["domains"]["market"]["ddl_dir"]).glob("*.sql")):
                tc.execute(sql_file.read_text(encoding="utf-8"))
        # Install changelog triggers on sv_trial_20270102
        chg_res = export_import.install_cutover_changelog_triggers(
            trial_dsn, ("market",), allow_formal=True
        )
        assert chg_res["ok"] is True

        # Seed:
        # - `market.stock_prices`: 320 rows on 2027-01-09 (including id=550000 >= 500000!)
        # - `market.theme_signals`: 15 rows on 2027-01-09 (including id=550000 >= 500000!)
        # - Plus keep real pre-existing entries in sv_compat.p5_cutover_changelog_v1!
        with psycopg.connect(trial_dsn) as tc:
            with tc.cursor() as cur:
                cur.executemany(
                    "INSERT INTO market.stock_prices (id, stock_id, date, open, high, low, close, volume, created_at) "
                    "VALUES (%s, %s, '2027-01-09', 100.0, 102.0, 99.0, 101.0, 1000, '2027-01-09T01:00:00Z')",
                    [(550_000 + i, 2000 + i) for i in range(320)],
                )
                cur.executemany(
                    "INSERT INTO market.theme_signals (id, date, concept, source, score, generated_at, created_at) "
                    "VALUES (%s, '2027-01-09', %s, 'news', 0.5, '2027-01-09T01:00:00Z', '2027-01-09T01:00:00Z')",
                    [(550_000 + i, f"C{i}") for i in range(15)],
                )
            tc.commit()
            with tc.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {LOG}")
                chg_before = int(cur.fetchone()[0])
                assert chg_before >= 2, "pre-existing changelog rows must exist before benchmark"

        # Run CLI `--benchmark-triggers` on `sv_trial_20270102` (auto table + real daily batch!)
        out_json = tmp_path / "bench_out.json"
        rc = export_import.main(
            [
                "--benchmark-triggers",
                "--pg-dsn",
                trial_dsn,
                "--single-row-stmts",
                "120",
                "--benchmark-rounds",
                "3",
                "--out",
                str(out_json),
            ]
        )
        assert rc == 0
        rec = json.loads(out_json.read_text(encoding="utf-8"))
        assert rec["database_name"] == trial_db
        assert rec["target_table"] == "market.stock_prices"
        assert rec["table_selection"] == "auto_largest_daily_batch"
        assert rec["daily_max_batch_stmts"] == 320
        assert rec["daily_max_batch_source"] == "measured_from_table"
        assert rec["non_destructive_rollback"] is True
        assert rec["restored_cleanly"] is True
        assert rec["before_table_count"] == 320 and rec["after_table_count"] == 320
        assert rec["before_changelog_count"] == chg_before and rec["after_changelog_count"] == chg_before
        assert rec["ok"] is True

        # Verify pre-existing id >= 500000 rows AND pre-existing changelog rows are 100% untouched!
        with psycopg.connect(trial_dsn) as tc:
            with tc.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM market.stock_prices WHERE id >= 550000")
                assert int(cur.fetchone()[0]) == 320
                cur.execute("SELECT COUNT(*) FROM market.theme_signals WHERE id >= 550000")
                assert int(cur.fetchone()[0]) == 15
                cur.execute(f"SELECT COUNT(*) FROM {LOG}")
                assert int(cur.fetchone()[0]) == chg_before
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as ac:
            ac.execute(f'DROP DATABASE IF EXISTS "{trial_db}" WITH (FORCE)')


# ── B.16 & B.17 (live PG + Fake D1 REST): single-pass unindexed scan (1.0x rows) + ZERO OFFSET full compare ──


def test_b16_b17_live_single_pass_unindexed_scan_and_keyset_pre_unfreeze_compare(
    imported: dict[str, Any], d1: Path, tmp_path: Path  # noqa: F811
) -> None:
    # Seed 600 rows across 7 dates into an UNINDEXED dated table: `market.stock_tags`?
    # Let's pick a real unindexed dated table in `market`: `market.concept_buzz` or check `market.sector_flow_stocks`.
    # Check `market.external_evidence_items` or `ops.data_retention_runs`? Let's inspect `market.stock_profiles` or
    # `market.stock_tags` (updated_at / created_at) — better: find the first unindexed dated table in `market`!
    conn_m = sqlite3.connect(d1 / "market.sqlite")
    # `market.stock_tags` has `updated_at` as its detected date column and NO leading index on `updated_at`!
    tag_rows = [
        (700_000 + i, f"S{2330 + (i % 50)}", f"tag_{i}", "finlab", 1.0, f"2027-01-{(i % 7) + 3:02d} 10:00:00", "concept")
        for i in range(450)
    ]
    conn_m.executemany(
        "INSERT OR REPLACE INTO stock_tags (id, symbol, tag, source, weight, updated_at, tag_type) VALUES (?, ?, ?, ?, ?, ?, ?)",
        tag_rows,
    )
    conn_m.commit()
    conn_m.close()

    with psycopg.connect(imported["dsn"]) as pc:
        with pc.cursor() as cur:
            cur.executemany(
                "INSERT INTO market.stock_tags (id, symbol, tag, source, weight, updated_at, tag_type) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                tag_rows,
            )
        pc.commit()
    q(f"TRUNCATE {LOG}")

    try:
        # Spy on EVERY SQL query and count total rows returned for `stock_tags`!
        rest = r2_live._FakeD1Rest(d1)
        writer = rest.writer()
        orig_opener = writer._opener
        sqls_all: list[str] = []
        stock_tags_sqls: list[str] = []
        stock_tags_rows_read = 0

        def _spy(req: Any, timeout: int = 90) -> Any:
            nonlocal stock_tags_rows_read
            payload = json.loads(req.data.decode("utf-8"))
            resp = orig_opener(req, timeout=timeout)
            raw_bytes = resp.read()
            parsed = json.loads(raw_bytes.decode("utf-8"))
            items = payload["batch"] if "batch" in payload else [payload]
            results = parsed.get("result") or []
            for item, res_entry in zip(items, results):
                s = str(item.get("sql") or "")
                sqls_all.append(s)
                if '"stock_tags"' in s:
                    stock_tags_sqls.append(s)
                    if "COUNT(*)" not in s.upper():
                        stock_tags_rows_read += len(res_entry.get("results") or [])

            class _Replay:
                def read(self) -> bytes:
                    return raw_bytes

                def __enter__(self) -> "_Replay":
                    return self

                def __exit__(self, *a: Any) -> None:
                    return None

            return _Replay()

        writer._opener = _spy
        # Force small chunk size so pagination exercises multiple pages!
        orig_chunk = backfill.STREAM_CHUNK_SIZE
        backfill.STREAM_CHUNK_SIZE = 100
        try:
            ckpt = tmp_path / "b16_ckpt.json"
            rec = backfill.run_pg_to_d1_backfill(
                domains=("market",),
                allow_custom_order=True,
                t0_utc=T0,
                pg_dsn=imported["dsn"],
                d1_backend=writer,
                freeze_active=True,
                checkpoint_file=ckpt,
                apply=True,
            )
            assert rec["status"] == "BACKFILL_OK"
            # ZERO OFFSET clause anywhere!
            assert not any(re.search(r"\bOFFSET\b", s, re.IGNORECASE) for s in sqls_all), [
                s for s in sqls_all if re.search(r"\bOFFSET\b", s, re.IGNORECASE)
            ]
            # Exact 1.0x scan on unindexed `stock_tags` (450 rows read, NOT 1 + 7 full scans!)
            assert stock_tags_rows_read == 450, (stock_tags_rows_read, stock_tags_sqls)
            assert rec["d3_index_scan_audit"]["keyset_pagination_enforced"] is True
            assert rec["d3_index_scan_audit"]["unindexed_scan_rows_read"] >= 450
            assert rec["d3_index_scan_audit"]["unindexed_scans_executed"] >= 1
            assert rec["pre_flip_compare_d1_requests"] > 0

            # Resume with same checkpoint -> 0 extra rows read from `stock_tags`!
            stock_tags_rows_read = 0
            rec2 = backfill.run_pg_to_d1_backfill(
                domains=("market",),
                allow_custom_order=True,
                t0_utc=T0,
                pg_dsn=imported["dsn"],
                d1_backend=writer,
                freeze_active=True,
                checkpoint_file=ckpt,
                apply=True,
            )
            assert rec2["d3_index_scan_audit"]["unindexed_scans_executed"] == 0
            assert stock_tags_rows_read == 0

            # Pre-unfreeze full-table compare: ZERO OFFSET and EXACT 1.0x rows read (450 rows, NOT 13.6x!)
            sqls_all.clear()
            stock_tags_rows_read = 0
            cmp_rec = backfill.run_pre_unfreeze_full_table_compare(
                domains=("market",),
                t0_utc=T0,
                pg_dsn=imported["dsn"],
                d1_backend=writer,
            )
            assert cmp_rec["status"] == "PASS" and cmp_rec["diff_count"] == 0
            assert not any(re.search(r"\bOFFSET\b", s, re.IGNORECASE) for s in sqls_all), [
                s for s in sqls_all if re.search(r"\bOFFSET\b", s, re.IGNORECASE)
            ]
            assert stock_tags_rows_read == 450, stock_tags_rows_read
        finally:
            backfill.STREAM_CHUNK_SIZE = orig_chunk
    finally:
        q("DELETE FROM market.stock_tags WHERE id >= 700000")
        q(f"TRUNCATE {LOG}")
        c = sqlite3.connect(d1 / "market.sqlite")
        c.execute("DELETE FROM stock_tags WHERE id >= 700000")
        c.commit()
        c.close()


# ── G.1 (live PG): Advisory 24h audit distinguishes updated_at > rollback_at vs unchanged diff vs unclassifiable ──


def test_g1_live_24h_advisory_audit_classifies_post_rollback_updates_and_unchanged_diffs(
    imported: dict[str, Any], d1: Path, tmp_path: Path  # noqa: F811
) -> None:
    # `core.stocks` has `updated_at` column!
    # Seed 2 pre-rollback rows (updated_at = '2027-01-10T10:00:00Z' < rollback_at '2027-01-11T01:00:00Z')
    rows = [
        (880001, "8801", "StockA", "TWSE", "Tech", 1, "2027-01-10T10:00:00Z", "2027-01-10T10:00:00Z"),
        (880002, "8802", "StockB", "TWSE", "Tech", 1, "2027-01-10T10:00:00Z", "2027-01-10T10:00:00Z"),
    ]
    c = sqlite3.connect(d1 / "core.sqlite")
    c.executemany(
        "INSERT OR REPLACE INTO stocks (id, symbol, name, market, sector, in_current_watchlist, added_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    c.commit()
    c.close()
    with psycopg.connect(imported["dsn"]) as pc:
        with pc.cursor() as cur:
            cur.executemany(
                "INSERT INTO core.stocks (id, symbol, name, market, sector, in_current_watchlist, added_at, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                rows,
            )
        pc.commit()
    q(f"TRUNCATE {LOG}")

    try:
        # 1) Legitimate post-rollback update on 880001 (`updated_at > rollback_at`) -> ignored, ADVISORY_OK!
        c1 = sqlite3.connect(d1 / "core.sqlite")
        c1.execute(
            "UPDATE stocks SET name = 'StockA_PostRB', updated_at = '2027-01-11T04:00:00Z' WHERE id = 880001"
        )
        c1.commit()
        c1.close()
        adv1 = backfill.run_post_flip_full_table_audit(
            domains=("core",),
            t0_utc=T0,
            pg_dsn=imported["dsn"],
            sqlite_dir=d1,
            rollback_completed_at_utc="2027-01-11T01:00:00Z",
            now_utc="2027-01-11T06:00:00Z",
        )
        assert adv1["advisory_only"] is True
        assert adv1["is_pass_gate"] is False
        assert adv1["status"] == "ADVISORY_OK"
        assert adv1["diff_count"] == 0
        assert adv1["post_rollback_modified_rows_ignored"] >= 1

        # 2) Unexpected diff on 880002 with UNCHANGED `updated_at <= rollback_at` -> ADVISORY_DIFF_FOUND,
        #    yet CLI `--post-flip-audit` STILL exits 0 (advisory only, NOT a pass/fail gate!).
        c2 = sqlite3.connect(d1 / "core.sqlite")
        c2.execute("UPDATE stocks SET name = 'StockB_Corrupt' WHERE id = 880002")
        c2.commit()
        c2.close()
        out_p = tmp_path / "adv_cli.json"
        rc = backfill.main(
            [
                "--post-flip-audit",
                "--target",
                "local",
                "--domains",
                "core",
                "--t0-utc",
                T0,
                "--sqlite-dir",
                str(d1),
                "--pg-dsn",
                imported["dsn"],
                "--rollback-completed-at-utc",
                "2027-01-11T01:00:00Z",
                "--out",
                str(out_p),
            ]
        )
        assert rc == 0
        adv2 = json.loads(out_p.read_text(encoding="utf-8"))
        assert adv2["advisory_only"] is True
        assert adv2["status"] == "ADVISORY_DIFF_FOUND"
        assert adv2["diff_count"] == 1
        assert adv2["diffs"][0]["reason"] == "unchanged_pre_rollback_row_diff"
    finally:
        q("DELETE FROM core.stocks WHERE id IN (880001, 880002)")
        q(f"TRUNCATE {LOG}")
        c3 = sqlite3.connect(d1 / "core.sqlite")
        c3.execute("DELETE FROM stocks WHERE id IN (880001, 880002)")
        c3.commit()
        c3.close()

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
