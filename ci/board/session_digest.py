#!/usr/bin/env python3
"""SessionStart hook: print the board's open debts so every Claude session starts with them.

Lists (1) cards past their Due date that are not Live, and (2) cards sitting in Ready longer than
READY_DAYS (merged but not confirmed live by CD). Prints nothing when the board is clean, and never
fails the session: any error becomes a one-line notice.
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

OWNER = "AngusRepo"
REPO = "stockvision-board"
PROJECT_TITLE = "StockVision"
READY_DAYS = 2
TW = timezone(timedelta(hours=8))
QUERY = """query($login:String!,$after:String){ user(login:$login){ projectsV2(first:20){ nodes{ title
  items(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ updatedAt
    content{ ... on Issue{ number title repository{ name } } }
    status: fieldValueByName(name:"Status"){ ... on ProjectV2ItemFieldSingleSelectValue{ name updatedAt } }
    due: fieldValueByName(name:"Due"){ ... on ProjectV2ItemFieldDateValue{ date } }
    owner: fieldValueByName(name:"Owner"){ ... on ProjectV2ItemFieldTextValue{ text } } } } } } } }"""


def fetch() -> list[dict]:
    after, out = None, []
    while True:
        proc = subprocess.run(["gh", "api", "graphql", "--input", "-"], capture_output=True, text=True, timeout=20,
                              input=json.dumps({"query": QUERY, "variables": {"login": OWNER, "after": after}}))
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip()[:200])
        nodes = json.loads(proc.stdout)["data"]["user"]["projectsV2"]["nodes"]
        proj = next(p for p in nodes if p["title"] == PROJECT_TITLE)
        out += proj["items"]["nodes"]
        if not proj["items"]["pageInfo"]["hasNextPage"]:
            return out
        after = proj["items"]["pageInfo"]["endCursor"]


def main() -> int:
    try:
        items = fetch()
    except Exception as exc:  # a hook must never block the session
        print(f"[看板] 讀不到 GitHub Projects（{exc}），這次開工前請手動看看板。")
        return 0
    now = datetime.now(TW)
    today = now.date().isoformat()
    overdue, stale_ready = [], []
    for it in items:
        c = it.get("content") or {}
        if c.get("repository", {}).get("name") != REPO:
            continue
        status = it.get("status") or {}
        due = (it.get("due") or {}).get("date")
        owner = ((it.get("owner") or {}).get("text") or "-")[:20]
        if due and due < today and status.get("name") != "Live":
            overdue.append(f"- board#{c['number']} {c['title'][:60]}（Due {due}，{status.get('name', '-')}，{owner}）")
        if status.get("name") == "Ready" and status.get("updatedAt"):
            since = datetime.fromisoformat(status["updatedAt"].replace("Z", "+00:00"))
            if now - since > timedelta(days=READY_DAYS):
                stale_ready.append(f"- board#{c['number']} {c['title'][:60]}（Ready 已 {(now - since).days} 天）")
    if not overdue and not stale_ready:
        return 0
    print("[看板欠帳] 開始新工作前，先處理下面這些卡：把狀態更新成實際情況、改 Due，或回報 Wei。")
    if overdue:
        print(f"逾期 {len(overdue)} 張：")
        print("\n".join(overdue[:30]))
    if stale_ready:
        print(f"已 merge 但超過 {READY_DAYS} 天還沒確認上線 {len(stale_ready)} 張：")
        print("\n".join(stale_ready[:30]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
