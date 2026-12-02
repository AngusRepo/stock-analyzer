"""TAIFEX TX after-hours (night) session: the one date semantic for history, serving and features.

Key: trade_date, the TAIFEX trading date of the 盤後 row. A night session opens at 15:00 on
open_date and ends at 05:00 the next civil day; TAIFEX books it to the next regular trading day
after open_date. TAIFEX daily reports and FinLab canonical_futures_daily (session='night') carry
trade_date; MIS getQuoteList CDate carries open_date (Worker newsAnalyst isReadyNight).
- A Friday session (Fri 15:00 -> Sat 05:00) has the following Monday as trade_date.
- A session before a closure has the first trading day after it: open 2026-02-11 -> 2026-02-23
  (Lunar New Year), open 2026-10-22 -> 2026-10-27 (typhoon, weekend, holiday).
The trading calendar is the official one in the same TAIFEX report (its regular-session rows),
never a weekday rule or a fixed holiday list.

Availability: closes_at = open_date + 1 civil day 05:00 Asia/Taipei, before trade_date's 08:45
open. Feature date t takes the session with trade_date == t, no shift: it is known before t's
open and before the K(t) 21:00 capture seal. The session with trade_date after t opens at 15:00
on t, so a feature dated t may never read it.
"""
from __future__ import annotations

import csv
import io
from bisect import bisect_left
from datetime import date, datetime, timedelta, timezone

TW = timezone(timedelta(hours=8))
SESSION_CLOSE = "05:00:00"
DAY_SESSION_OPEN = "08:45:00"
_SESSIONS = {"一般": "day", "盤後": "night"}


def _number(raw: str | None) -> float | None:
    text = (raw or "").strip().replace(",", "").rstrip("%")
    if text in ("", "-"):
        return None
    return float(text)


def parse_taifex_daily_csv(text: str) -> list[dict]:
    """Rows of a TAIFEX futDataDown (down_type=1) report, single-month contracts only.

    Columns are read by header name; spreads (202612/202701) and weekly contracts are dropped.
    """
    reader = csv.reader(io.StringIO(text.lstrip("﻿")))
    header = [h.strip() for h in next(reader, [])]
    if not header or header[0] != "交易日期":
        raise ValueError("taifex_daily_csv_header_missing")
    col = {name: i for i, name in enumerate(header)}
    month_col = next(i for name, i in col.items() if name.startswith("到期月份"))
    rows = []
    for cols in reader:
        if len(cols) < len(header) - 1 or not cols[0].strip():
            continue
        month = cols[month_col].strip()
        session = _SESSIONS.get(cols[col["交易時段"]].strip())
        if not (len(month) == 6 and month.isdigit()) or session is None:
            continue
        rows.append({
            "trade_date": cols[col["交易日期"]].strip().replace("/", "-"),
            "contract": cols[col["契約"]].strip(),
            "contract_month": month,
            "session": session,
            "open": _number(cols[col["開盤價"]]),
            "high": _number(cols[col["最高價"]]),
            "low": _number(cols[col["最低價"]]),
            "close": _number(cols[col["收盤價"]]),
            "change": _number(cols[col["漲跌價"]]),
            "volume": int(_number(cols[col["成交量"]]) or 0),
            "settlement": _number(cols[col["結算價"]]),
        })
    return rows


def trading_days(rows: list[dict]) -> list[str]:
    """Official TAIFEX trading days: the dates that carry regular-session rows."""
    return sorted({r["trade_date"] for r in rows if r["session"] == "day"})


def open_date_for(trade_date: str, calendar: list[str]) -> str | None:
    """The trading day before trade_date, on which its night session opened."""
    i = bisect_left(calendar, trade_date)
    return calendar[i - 1] if i > 0 else None


def trade_date_for_open(open_date: str, calendar: list[str]) -> str | None:
    """MIS CDate (open_date) -> TAIFEX trade_date: the first trading day after open_date."""
    i = bisect_left(calendar, open_date)
    if i < len(calendar) and calendar[i] == open_date:
        i += 1
    return calendar[i] if i < len(calendar) else None


def closes_at(open_date: str) -> str:
    end = date.fromisoformat(open_date) + timedelta(days=1)
    return f"{end.isoformat()}T{SESSION_CLOSE}+08:00"


def night_sessions(rows: list[dict]) -> list[dict]:
    """One session per trade_date: the most traded single-month TX night contract.

    ref_price is the open day's settlement (close - change, as TAIFEX quotes the 盤後 move);
    rows must cover a contiguous date range.
    A trade_date whose open_date lies before the report's first trading day is dropped; fetch
    with a lead window so every kept session has its official open_date.
    """
    calendar = trading_days(rows)
    settlement = {(r["trade_date"], r["contract_month"]): r["settlement"] for r in rows if r["session"] == "day"}
    best: dict[str, dict] = {}
    for r in rows:
        if r["session"] != "night" or r["close"] is None or r["change"] is None or r["volume"] <= 0:
            continue
        cur = best.get(r["trade_date"])
        if cur is None or (r["volume"], cur["contract_month"]) > (cur["volume"], r["contract_month"]):
            best[r["trade_date"]] = r
    out = []
    for trade_date in sorted(best):
        r = best[trade_date]
        if trade_date not in calendar:
            raise ValueError(f"taifex_night_trade_date_not_trading_day:{trade_date}")
        opened = open_date_for(trade_date, calendar)
        if opened is None:
            continue
        ref = r["close"] - r["change"]
        if ref <= 0:
            continue
        # TAIFEX quotes the move against the open day's settlement: a report with a missing
        # trading day would give a wrong open_date, so the two must agree.
        settled = settlement.get((opened, r["contract_month"]))
        if settled is None or abs(settled - ref) > 1e-6:
            raise ValueError(f"taifex_night_open_date_mismatch:{trade_date}:{opened}")
        high, low = r["high"], r["low"]
        out.append({
            "trade_date": trade_date,
            "open_date": opened,
            "closes_at": closes_at(opened),
            "contract_month": r["contract_month"],
            "close": r["close"],
            "ref_price": ref,
            "change_pct": round(r["change"] / ref * 100, 4),
            "range_pct": round((high - low) / ref * 100, 4) if high is not None and low is not None else 0.0,
            "volume": r["volume"],
        })
    return out


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(TW)


def night_session_features(sessions: list[dict], feature_dates: list[str]) -> dict[str, dict]:
    """NIGHT_SESSION_COLS per feature date t from the session with trade_date == t.

    Fails closed when a session was not closed before t's 08:45 open (a mislabelled source,
    such as a date shifted by a calendar day). A missing session gives available = 0.
    """
    by_trade_date = {s["trade_date"]: s for s in sessions}
    out = {}
    for t in feature_dates:
        s = by_trade_date.get(t)
        if s is None:
            out[t] = {"taifex_night_change_pct": 0.0, "taifex_night_range_pct": 0.0, "taifex_night_available": 0.0}
            continue
        if _instant(s["closes_at"]) >= _instant(f"{t}T{DAY_SESSION_OPEN}+08:00"):
            raise ValueError(f"taifex_night_not_available_before_open:{t}")
        out[t] = {"taifex_night_change_pct": float(s["change_pct"]),
                  "taifex_night_range_pct": float(s["range_pct"]),
                  "taifex_night_available": 1.0}
    return out
