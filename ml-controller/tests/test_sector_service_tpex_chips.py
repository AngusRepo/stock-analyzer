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
