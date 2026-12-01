from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.obsidian_position_valuation import hydrate_position_valuations, positions_at_close  # noqa: E402


class PositionValuationTests(unittest.TestCase):
    def test_reads_owner_domains_and_is_point_in_time(self) -> None:
        calls: list[tuple[str, list | None, str]] = []

        async def fake_query(_client, sql, params=None, *, domain):
            calls.append((sql, params, domain))
            if domain == "core":
                return [{"id": 11, "symbol": "2330"}, {"id": 22, "symbol": "2317"}]
            if domain == "market":
                return [
                    {"stock_id": 11, "date": "2026-08-21", "close": 1000.0},
                    {"stock_id": 11, "date": "2026-08-20", "close": 990.0},
                    {"stock_id": 22, "date": "2026-08-20", "close": 210.0},
                ]
            raise AssertionError(f"unexpected domain: {domain}")

        rows = asyncio.run(hydrate_position_valuations(
            fake_query,
            object(),
            [
                {"symbol": "2330", "shares": 10, "avg_cost": 900.0},
                {"symbol": "2317", "shares": 20, "avg_cost": 200.0},
            ],
            as_of_date="2026-08-21",
            core_domain="core",
            market_domain="market",
        ))

        self.assertEqual(rows[0]["current_price"], 1000.0)
        self.assertEqual(rows[0]["price_date"], "2026-08-21")
        self.assertEqual(rows[0]["unrealized_pnl"], 1000)
        self.assertEqual(rows[0]["unrealized_pnl_pct"], 11.11)
        self.assertEqual(rows[1]["current_price"], 210.0)
        self.assertEqual(rows[1]["unrealized_pnl"], 200)
        self.assertEqual(calls[0][2], "core")
        self.assertEqual(calls[1][2], "market")
        self.assertIn("date <= ?", calls[1][0])
        self.assertEqual(calls[1][1][-2:], ["2026-08-21", "2026-08-21"])

    def test_paper_query_excludes_derived_market_columns(self) -> None:
        source = (REPO_ROOT / "ml-controller/services/obsidian_writer.py").read_text(encoding="utf-8")
        # eb5b6f8b0 joined the query onto one line; the selected columns are unchanged.
        self.assertIn('SELECT symbol, name, shares, avg_cost, entry_price FROM paper_positions', source)
        self.assertNotIn('entry_price, current_price', source)
        self.assertNotIn('unrealized_pnl, unrealized_pnl_pct FROM paper_positions', source)


class PositionsAtCloseTests(unittest.TestCase):
    """shares_at_close = current - buys after the close + sells after it, per symbol."""

    @staticmethod
    def order(symbol, side, shares, entry=None):
        note = '{}' if entry is None else '{"entry_price": %s}' % entry
        return {"symbol": symbol, "name": symbol + "-n", "side": side, "shares": shares, "note": note}

    def test_round_trip_after_close_leaves_nothing(self) -> None:
        # Day trade after the close, not held at it or now.
        later = [self.order("2330", "buy", 1000), self.order("2330", "sell", 1000, 600.0)]
        self.assertEqual(positions_at_close([], later), [])

    def test_buy_then_sell_after_close_not_held_at_close(self) -> None:
        # 11/25 replay: bought 11/27 and sold 11/30–12/1; snapshot positions_value was 0.
        later = [self.order("2072", "buy", 486), self.order("2206", "buy", 938),
                 self.order("2072", "sell", 486, 75.8), self.order("2206", "sell", 60, 63.08),
                 self.order("2206", "sell", 878, 63.08)]
        self.assertEqual(positions_at_close([], later), [])

    def test_add_after_close_is_taken_off_and_keeps_current_cost(self) -> None:
        rows = positions_at_close([{"symbol": "9925", "shares": 1500, "avg_cost": 40.0}],
                                  [self.order("9925", "buy", 500)])
        self.assertEqual(rows, [{"symbol": "9925", "shares": 1000, "avg_cost": 40.0}])

    def test_partial_sell_after_close_is_put_back(self) -> None:
        rows = positions_at_close([{"symbol": "9925", "shares": 400, "avg_cost": 40.0}],
                                  [self.order("9925", "sell", 600, 39.0)])
        self.assertEqual(rows, [{"symbol": "9925", "shares": 1000, "avg_cost": 40.0}])

    def test_position_sold_out_after_close_returns_at_entry_price(self) -> None:
        rows = positions_at_close([], [self.order("2206", "sell", 60, 63.08), self.order("2206", "sell", 878, 63.08)])
        self.assertEqual(rows, [{"symbol": "2206", "name": "2206-n", "avg_cost": 63.08, "entry_price": 63.08,
                                 "shares": 938}])

    def test_bought_after_close_and_still_held_is_dropped(self) -> None:
        self.assertEqual(positions_at_close([{"symbol": "2330", "shares": 1000, "avg_cost": 600.0}],
                                            [self.order("2330", "buy", 1000)]), [])


if __name__ == "__main__":
    unittest.main()