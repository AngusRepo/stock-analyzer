"""Board #38 PR-A N1 tests: TPEx 24-column institutional chip parsing parity with official TWSE/TPEx & twseApi."""
import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.sector_service import fetch_tpex_chips, parse_tpex_chip_rows


# Realistic 24-column TPEx 3itrade_hedge_result.php rows:
# col 0: symbol, col 1: name
# col 2..4: foreign (excl. foreign dealer) buy / sell / net
# col 5..7: foreign dealer buy / sell / net
# col 8..10: foreign total buy / sell / net  (row[10] == row[4] + row[7], NOT trust_net!)
# col 11..13: trust buy / sell / net
# col 14..16: dealer proprietary buy / sell / net
# col 17..19: dealer hedge buy / sell / net
# col 20..22: dealer total buy / sell / net
# col 23: all 3 institutional total net
REAL_TPEX_24COL_ROWS = [
    [
        "8272", "全景軟體",
        "12,000", "2,000", "10,000",      # col 2..4: foreign (excl. foreign dealer)
        "1,000", "500", "500",             # col 5..7: foreign dealer
        "13,000", "2,500", "10,500",       # col 8..10: foreign total (row[10]=10,500 != trust_net!)
        "5,000", "1,000", "4,000",         # col 11..13: trust buy/sell/net
        "800", "300", "500",               # col 14..16: dealer prop
        "400", "600", "-200",              # col 17..19: dealer hedge
        "1,200", "900", "300",             # col 20..22: dealer total buy/sell/net
        "14,800",                          # col 23: grand total
    ],
    [
        "6488", "環球晶",
        "100,000", "150,000", "-50,000",
        "0", "0", "0",
        "100,000", "150,000", "-50,000",
        "20,000", "5,000", "15,000",
        "3,000", "4,000", "-1,000",
        "1,000", "2,000", "-1,000",
        "4,000", "6,000", "-2,000",
        "-37,000",
    ],
    # ETF / warrant / malformed short row should be ignored
    ["00679B", "元大美債20年", "100", "50", "50"] + ["0"] * 19,
    ["9999", "SHORT_ROW", "100", "50", "50"],
]


def test_parse_tpex_chip_rows_uses_true_24col_trust_and_dealer_indices():
    parsed = parse_tpex_chip_rows(REAL_TPEX_24COL_ROWS)
    assert [row["symbol"] for row in parsed] == ["8272", "6488"]

    r8272 = parsed[0]
    assert r8272["foreign_buy"] == 12_000
    assert r8272["foreign_sell"] == 2_000
    assert r8272["foreign_net"] == 10_000
    # Must read col 11..13 for trust (NOT col 8..10 foreign total!)
    assert r8272["trust_buy"] == 5_000
    assert r8272["trust_sell"] == 1_000
    assert r8272["trust_net"] == 4_000
    # Must read col 20..22 for dealer total (NOT col 11..13 trust!)
    assert r8272["dealer_buy"] == 1_200
    assert r8272["dealer_sell"] == 900
    assert r8272["dealer_net"] == 300

    r6488 = parsed[1]
    assert r6488["foreign_net"] == -50_000
    assert r6488["trust_net"] == 15_000
    assert r6488["dealer_net"] == -2_000

    # Zero mismatches against canonical values derived from the exact same official rows
    canonical_expected = {
        "8272": (10_000, 4_000, 300),
        "6488": (-50_000, 15_000, -2_000),
    }
    mismatches = [
        row["symbol"]
        for row in parsed
        if (row["foreign_net"], row["trust_net"], row["dealer_net"]) != canonical_expected[row["symbol"]]
    ]
    assert mismatches == []


def test_fetch_tpex_chips_wires_24col_parser():
    mock_resp = MagicMock()
    mock_resp.raise_for_status = MagicMock()
    mock_resp.json.return_value = {
        "stat": "ok",
        "tables": [{"data": REAL_TPEX_24COL_ROWS}],
    }
    mock_client = MagicMock()
    mock_client.get = AsyncMock(return_value=mock_resp)

    rows = asyncio.run(fetch_tpex_chips(mock_client, "2026-11-18"))
    assert len(rows) == 2
    assert rows[0]["symbol"] == "8272"
    assert rows[0]["trust_net"] == 4_000
    assert rows[0]["dealer_net"] == 300
    assert rows[1]["symbol"] == "6488"
    assert rows[1]["trust_net"] == 15_000
    assert rows[1]["dealer_net"] == -2_000


def test_chip_reconcile_full_lane_key_scope_preserves_margin_and_non_institutional_columns(tmp_path):
    """CR r3 N1: key_scope_json={'chip_diversity': []} selects ALL chip_diversity keys so canonical_chip_daily
    upsert does NOT overwrite margin_balance / short_balance / foreign_buy with NULL."""
    import importlib.util
    import re
    import sqlite3
    import sys
    from pathlib import Path
    import pandas as pd
    from services.finlab_canonical_materializer import (
        FinLabCanonicalOutputs,
        build_chip_rows,
        build_d1_upsert_statements,
    )

    root = Path(__file__).resolve().parents[2]
    spec_mod = importlib.util.spec_from_file_location("finlab_v4_remote_backfill", root / "tools" / "finlab_v4_remote_backfill.py")
    assert spec_mod and spec_mod.loader
    backfill = importlib.util.module_from_spec(spec_mod)
    sys.modules["finlab_v4_remote_backfill"] = backfill
    spec_mod.loader.exec_module(backfill)

    chip_spec = [s for s in backfill.CORE_SPECS if s.lane == "chip_diversity"][0]
    full_keys = backfill.spec_keys_for_scope(chip_spec, {"chip_diversity": set()})
    # Must include BOTH institutional nets AND margin/short/buy/sell columns (not just 4 keys!)
    for required_field in ("foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net", "foreign_buy", "margin_balance", "short_balance"):
        assert required_field in full_keys, f"full chip_diversity scope missing {required_field}"

    # Verify via real SQLite upsert using build_chip_rows + build_d1_upsert_statements:
    run_dir = tmp_path / "full_lane"
    raw_dir = run_dir / "raw" / "chip_diversity"
    raw_dir.mkdir(parents=True)
    idx = pd.to_datetime(["2026-12-16"])
    for fname, val in [
        ("foreign_net", 1000.0),
        ("trust_net", 200.0),
        ("dealer_self_net", 50.0),
        ("dealer_hedge_net", 10.0),
        ("foreign_buy", 9.0),
        ("margin_balance", 55555.0),
        ("short_balance", 777.0),
    ]:
        pd.DataFrame({"2330": [val]}, index=idx).to_parquet(raw_dir / f"{fname}.parquet")

    rows = build_chip_rows(
        run_dir,
        run_id="r1",
        generated_at="2026-12-16T09:00:00Z",
        start_date="2026-12-16",
        end_date="2026-12-16",
    )
    assert len(rows) == 1
    def _outputs(chip_rows):
        return FinLabCanonicalOutputs(
            run_id="r1",
            generated_at="2026-12-16T09:00:00Z",
            artifact_root=str(run_dir),
            canonical_market_daily=[],
            canonical_institutional_amount_daily=[],
            canonical_market_index_daily=[],
            canonical_futures_daily=[],
            canonical_market_summary_daily=[],
            canonical_regime_context_daily=[],
            canonical_chip_daily=chip_rows,
            canonical_revenue_monthly=[],
            canonical_fundamental_features=[],
            canonical_broker_flow_daily=[],
            canonical_broker_rank_daily=[],
            finlab_taxonomy_tags=[],
            data_source_inventory=[],
            source_quality_metrics=[],
            manifest={},
        )

    stmts = [s for s in build_d1_upsert_statements(_outputs(rows)) if "INSERT INTO canonical_chip_daily" in s[0]]
    assert stmts
    cols_match = re.search(r"INSERT INTO canonical_chip_daily \(([^)]+)\)", stmts[0][0])
    assert cols_match
    cols = [c.strip() for c in cols_match.group(1).split(",")]
    conn = sqlite3.connect(":memory:")
    col_defs = ", ".join(f"{c} TEXT" if c in ("stock_id", "date", "market_segment", "source", "run_id", "as_of_date", "created_at", "updated_at", "metadata_json") else f"{c} REAL" for c in cols)
    conn.execute(f"CREATE TABLE canonical_chip_daily ({col_defs}, PRIMARY KEY (stock_id, date, source))")
    for sql, params in stmts:
        conn.execute(sql, params)

    # N1b: simulate margin_balance & short_balance failing to fetch during chip-reconcile refetch!
    # Delete their parquets before refetching foreign_net=2000.
    (raw_dir / "margin_balance.parquet").unlink()
    (raw_dir / "short_balance.parquet").unlink()
    pd.DataFrame({"2330": [2000.0]}, index=idx).to_parquet(raw_dir / "foreign_net.parquet")
    rows2 = build_chip_rows(
        run_dir,
        run_id="r2",
        generated_at="2026-12-16T09:10:00Z",
        start_date="2026-12-16",
        end_date="2026-12-16",
    )

    # With keep_when_null_tables={"canonical_chip_daily"} (chip-reconcile refetch path):
    # foreign_net updates to 2000 while existing margin_balance / short_balance / foreign_buy are preserved!
    keep_stmts = [
        s
        for s in build_d1_upsert_statements(
            _outputs(rows2),
            keep_when_null_tables=frozenset({"canonical_chip_daily"}),
        )
        if "INSERT INTO canonical_chip_daily" in s[0]
    ]
    assert keep_stmts and "COALESCE(excluded.margin_balance, canonical_chip_daily.margin_balance)" in keep_stmts[0][0]
    for sql, params in keep_stmts:
        conn.execute(sql, params)
    got_kept = conn.execute(
        "SELECT foreign_net, foreign_buy, margin_balance, short_balance FROM canonical_chip_daily WHERE stock_id='2330'"
    ).fetchone()
    assert got_kept == (2000.0, 9.0, 55555.0, 777.0)

    # Contrast: default evening-chain upsert (keep_when_null_tables=None) keeps existing overwrite semantics untouched!
    default_stmts = [
        s
        for s in build_d1_upsert_statements(_outputs(rows2))
        if "INSERT INTO canonical_chip_daily" in s[0]
    ]
    assert default_stmts and "COALESCE(excluded.margin_balance" not in default_stmts[0][0]
    for sql, params in default_stmts:
        conn.execute(sql, params)
    got_default = conn.execute(
        "SELECT foreign_net, foreign_buy, margin_balance, short_balance FROM canonical_chip_daily WHERE stock_id='2330'"
    ).fetchone()
    assert got_default == (2000.0, 9.0, None, None)

    # Verify controller router + backfill tool forwarding for canonical_keep_existing_when_null
    from routers.finlab import FinLabBackfillRunRequest, build_finlab_backfill_modal_payload

    modal_payload = build_finlab_backfill_modal_payload(
        FinLabBackfillRunRequest(
            years=3,
            run_id="chip-reconcile-2026-12-16",
            run_date="2026-12-16",
            lanes="chip_diversity",
            canonical_datasets="canonical_chip_daily",
            key_scope_json='{"chip_diversity":[]}',
            reuse_successful_artifacts=False,
            canonical_keep_existing_when_null="canonical_chip_daily",
            post_writebacks=False,
        )
    )
    assert modal_payload["canonical_keep_existing_when_null"] == "canonical_chip_daily"
    assert modal_payload["post_writebacks"] is False

    # Verify materialize_canonical_plan_to_d1 passes keep_existing_when_null_tables into build_d1_upsert_statements
    captured_kwn: list[object] = []
    import services.finlab_canonical_materializer as mat_mod

    orig_build = mat_mod.build_d1_upsert_statements

    def _spy_build(outputs, *, lineage_refs=False, keep_when_null_tables=None):
        captured_kwn.append(keep_when_null_tables)
        return orig_build(outputs, lineage_refs=lineage_refs, keep_when_null_tables=keep_when_null_tables)

    mat_mod.build_d1_upsert_statements = _spy_build
    try:
        backfill.materialize_canonical_plan_to_d1(
            {
                "run_id": "r2",
                "generated_at": "2026-12-16T09:10:00Z",
                "artifact_root": str(run_dir),
                "datasets": [{"lane": "chip_diversity"}],
            },
            start_date="2026-12-16",
            end_date="2026-12-16",
            datasets=["canonical_chip_daily"],
            dry_run=True,
            keep_existing_when_null_tables=frozenset({"canonical_chip_daily"}),
        )
    finally:
        mat_mod.build_d1_upsert_statements = orig_build
    assert captured_kwn == [frozenset({"canonical_chip_daily"})]
