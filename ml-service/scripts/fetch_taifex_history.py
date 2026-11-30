"""
fetch_taifex_history.py — TAIFEX 台指期（TX）夜盤歷史

從期交所每日行情（futDataDown，down_type=1）下載 TX 一般＋盤後交易，輸出每個夜盤一列。
日期語意見 app/taifex_night.py：
    trade_date  = TAIFEX 交易日（盤後列的交易日期，次一一般交易日；與 FinLab canonical_futures_daily 相同）
    open_date   = trade_date 的前一個交易日（夜盤 15:00 開盤日，= MIS CDate）
    closes_at   = open_date 次一日曆日 05:00 +08:00（可用時點）
特徵日 t 只取 trade_date == t 的那一場，不再位移日期。
交易日曆取自同一份官方報表的一般交易列，不用星期規則或寫死的假日。

Usage:
    python scripts/fetch_taifex_history.py --start 2025-01-01 --end 2026-03-30 --output /path/taifex_night.csv
"""
import argparse
import csv
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.taifex_night import night_sessions, parse_taifex_daily_csv  # noqa: E402

URL = "https://www.taifex.com.tw/cht/3/futDataDown"
# open_date of the first trade_date sits before --start; a month covers the Lunar New Year closure.
LEAD_DAYS = 31
FIELDS = ["trade_date", "open_date", "closes_at", "contract_month", "close", "ref_price",
          "change_pct", "range_pct", "volume"]


def fetch_window(start: date, end: date) -> list[dict]:
    """One TAIFEX request (the site serves at most one month per query)."""
    resp = requests.post(URL, timeout=30, headers={"User-Agent": "Mozilla/5.0"}, data={
        "down_type": "1", "commodity_id": "TX",
        "queryStartDate": start.strftime("%Y/%m/%d"), "queryEndDate": end.strftime("%Y/%m/%d"),
    })
    resp.raise_for_status()
    return parse_taifex_daily_csv(resp.content.decode("big5", errors="replace"))


def windows(start: date, end: date):
    cur = start
    while cur <= end:
        stop = min(end, cur + timedelta(days=27))
        yield cur, stop
        cur = stop + timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(description="Fetch TAIFEX TX night session history")
    parser.add_argument("--start", required=True, help="First trade_date, YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="Last trade_date, YYYY-MM-DD")
    parser.add_argument("--output", required=True, help="Output CSV path")
    args = parser.parse_args()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)

    rows = []
    for lo, hi in windows(start - timedelta(days=LEAD_DAYS), end):
        part = fetch_window(lo, hi)
        print(f"  {lo}..{hi}: {len(part)} rows", flush=True)
        rows.extend(part)
        time.sleep(0.5)

    sessions = [s for s in night_sessions(rows) if args.start <= s["trade_date"] <= args.end]
    if not sessions:
        raise SystemExit("no TAIFEX night sessions in range")
    with open(args.output, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows({k: s[k] for k in FIELDS} for s in sessions)
    print(f"Done: {len(sessions)} sessions -> {args.output}")


if __name__ == "__main__":
    main()
