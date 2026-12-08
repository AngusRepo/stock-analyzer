#!/usr/bin/env python3
"""Copy OPS_DB todo_cards into the GitHub Projects board (one issue per card).

Input is a `wrangler d1 execute --json` export of todo_cards. Each card becomes an issue in the
private board repo, is added to the user project, and gets its fields set. A local state file maps
legacy card id -> issue number/item id, so a rerun after a crash continues where it stopped and
never creates a second issue for the same card.

GitHub allows at most 80 content-creating requests per minute and 500 per hour; every write here
waits at least WRITE_GAP seconds and the hourly budget is tracked locally.

Usage:
  python3 ci/board/migrate_todo_to_github.py --cards cards.json --state state.json --dry-run
  python3 ci/board/migrate_todo_to_github.py --cards cards.json --state state.json [--limit 3]
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from collections import deque

OWNER = "AngusRepo"
REPO = "stockvision-board"
PROJECT_TITLE = "StockVision"
LANE_TO_STATUS = {"todo": "Todo", "doing": "Doing", "ready": "Ready", "live": "Live"}
WRITE_GAP = 1.2          # seconds between writes (GitHub: >=1s for bulk writes)
HOURLY_BUDGET = 470      # stay under the 500/hour content-creation limit
BODY_LIMIT = 60000       # GitHub issue body max is 65,536 chars
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def gh(args: list[str], payload: dict | None = None) -> dict:
    """Run a gh command and return parsed JSON; raises with stderr on failure."""
    proc = subprocess.run(["gh", *args], input=json.dumps(payload) if payload else None,
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args[:3])} failed: {proc.stderr.strip()[:500]}")
    return json.loads(proc.stdout) if proc.stdout.strip() else {}


def graphql(query: str, variables: dict) -> dict:
    out = gh(["api", "graphql", "--input", "-"], {"query": query, "variables": variables})
    if out.get("errors"):
        raise RuntimeError(f"graphql errors: {json.dumps(out['errors'])[:500]}")
    return out["data"]


class Writer:
    """Spaces writes out and keeps the rolling one-hour count under budget."""

    def __init__(self) -> None:
        self.stamps: deque[float] = deque()
        self.count = 0

    def wait(self) -> None:
        now = time.time()
        while self.stamps and now - self.stamps[0] > 3600:
            self.stamps.popleft()
        if len(self.stamps) >= HOURLY_BUDGET:
            pause = 3600 - (now - self.stamps[0]) + 5
            print(f"  hourly budget reached, sleeping {pause:.0f}s", flush=True)
            time.sleep(pause)
        if self.stamps:
            gap = WRITE_GAP - (time.time() - self.stamps[-1])
            if gap > 0:
                time.sleep(gap)

    def run(self, fn, *a):
        for attempt in range(5):
            self.wait()
            self.stamps.append(time.time())
            self.count += 1
            try:
                return fn(*a)
            except RuntimeError as exc:
                msg = str(exc).lower()
                if "secondary rate limit" in msg or "abuse" in msg or "429" in msg:
                    print(f"  secondary rate limit, sleeping 90s (attempt {attempt + 1})", flush=True)
                    time.sleep(90)
                    continue
                raise
        raise RuntimeError("gave up after repeated rate limits")


def load_project() -> dict:
    """Project id plus field ids and single-select option ids, keyed by field name."""
    q = """query($login:String!){ user(login:$login){ projectsV2(first:50){ nodes{ id title
      fields(first:50){ nodes{ ... on ProjectV2FieldCommon{ id name dataType }
        ... on ProjectV2SingleSelectField{ options{ id name } } } } } } } }"""
    nodes = graphql(q, {"login": OWNER})["user"]["projectsV2"]["nodes"]
    proj = next((p for p in nodes if p["title"] == PROJECT_TITLE), None)
    if not proj:
        raise SystemExit(f"project '{PROJECT_TITLE}' not found for {OWNER}")
    fields = {}
    for f in proj["fields"]["nodes"]:
        if f:
            fields[f["name"]] = {"id": f["id"], "type": f["dataType"],
                                 "options": {o["name"]: o["id"] for o in f.get("options", [])}}
    return {"id": proj["id"], "fields": fields}


def issue_body(card: dict) -> str:
    meta = [f"- 舊卡 id：`{card['id']}`"]
    for key, label in (("section", "section"), ("owner", "owner"), ("deadline", "deadline 原文"),
                       ("release_date", "預計上線日"), ("prs_json", "PRs"), ("depends_on", "depends_on"),
                       ("source", "source"), ("created_at", "建立"), ("updated_by", "最後更新者")):
        val = card.get(key)
        if val and val != "[]":
            meta.append(f"- {label}：{val}")
    content = (card.get("content") or "").strip()
    body = "\n".join(meta) + "\n\n---\n\n" + (content or "（舊卡沒有內容）")
    body += f"\n\n<!-- legacy-card-id: {card['id']} -->"
    if len(body) > BODY_LIMIT:
        body = body[:BODY_LIMIT] + "\n\n…（內容過長已截斷，完整內容在 OPS_DB todo_cards）"
    return body


def field_mutation(alias: str, project_id: str, item_id: str, field: dict, value) -> str:
    """One aliased updateProjectV2ItemFieldValue mutation for a text/date/single-select value."""
    if field["type"] == "SINGLE_SELECT":
        v = f'{{singleSelectOptionId: {json.dumps(field["options"][value])}}}'
    elif field["type"] == "DATE":
        v = f"{{date: {json.dumps(value)}}}"
    else:
        v = f"{{text: {json.dumps(value)}}}"
    return (f'{alias}: updateProjectV2ItemFieldValue(input:{{projectId: {json.dumps(project_id)}, '
            f'itemId: {json.dumps(item_id)}, fieldId: {json.dumps(field["id"])}, value: {v}}})'
            "{ projectV2Item { id } }")


def field_values(card: dict) -> dict:
    deadline = (card.get("deadline") or "").strip()
    prs = json.loads(card.get("prs_json") or "[]")
    values = {"Status": LANE_TO_STATUS[card["lane"]], "Legacy id": card["id"]}
    if DATE_RE.match(deadline[:10]) and len(deadline) == 10:
        values["Due"] = deadline
    elif deadline:
        values["Due note"] = deadline
    if prs:
        values["PR"] = ", ".join(f"#{p}" if str(p).isdigit() else str(p) for p in prs)
    if card.get("owner"):
        values["Owner"] = card["owner"][:250]
    return values


def migrate(card: dict, project: dict, state: dict, w: Writer, labels: list[str]) -> None:
    rec = state.setdefault(card["id"], {})
    if "issue" not in rec:
        title = card["title"][:250]
        payload = {"title": title, "body": issue_body(card)}
        if labels:
            payload["labels"] = labels
        out = w.run(gh, ["api", f"repos/{OWNER}/{REPO}/issues", "--method", "POST", "--input", "-"], payload)
        rec.update(issue=out["number"], node=out["node_id"])
        save_state(state)
    if "item" not in rec:
        m = "mutation($p:ID!,$c:ID!){ addProjectV2ItemById(input:{projectId:$p, contentId:$c}){ item{ id } } }"
        data = w.run(graphql, m, {"p": project["id"], "c": rec["node"]})
        rec["item"] = data["addProjectV2ItemById"]["item"]["id"]
        save_state(state)
    if not rec.get("fields_done"):
        parts = [field_mutation(f"f{i}", project["id"], rec["item"], project["fields"][name], val)
                 for i, (name, val) in enumerate(field_values(card).items())]
        w.run(graphql, "mutation{ " + " ".join(parts) + " }", {})
        rec["fields_done"] = True
        save_state(state)
    if card["lane"] == "live" and not rec.get("closed"):
        w.run(gh, ["api", f"repos/{OWNER}/{REPO}/issues/{rec['issue']}", "--method", "PATCH",
                   "--input", "-"], {"state": "closed", "state_reason": "completed"})
        rec["closed"] = True
        save_state(state)


STATE_PATH = ""


def save_state(state: dict) -> None:
    with open(STATE_PATH, "w", encoding="utf-8") as fh:
        json.dump(state, fh, ensure_ascii=False, indent=1)


def main() -> int:
    global STATE_PATH
    ap = argparse.ArgumentParser()
    ap.add_argument("--cards", required=True, help="wrangler --json export of todo_cards")
    ap.add_argument("--state", required=True, help="progress file (legacy id -> issue/item)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--labels", help="JSON {legacy id: [label, ...]} applied when the issue is created")
    args = ap.parse_args()
    STATE_PATH = args.state
    labels = json.load(open(args.labels, encoding="utf-8")) if args.labels else {}

    raw = json.load(open(args.cards, encoding="utf-8"))
    cards = raw[0]["results"] if isinstance(raw, list) else raw["results"]
    cards = [c for c in cards if c["archived"] == 0]
    order = {"doing": 0, "ready": 1, "todo": 2, "live": 3}
    cards.sort(key=lambda c: (order[c["lane"]], c["created_at"], c["id"]))
    try:
        state = json.load(open(STATE_PATH, encoding="utf-8"))
    except FileNotFoundError:
        state = {}
    pending = [c for c in cards if not state.get(c["id"], {}).get("fields_done")
               or (c["lane"] == "live" and not state.get(c["id"], {}).get("closed"))]
    done_already = len(cards) - len(pending)
    if args.limit:
        pending = pending[: args.limit]

    lanes = {}
    for c in pending:
        lanes[c["lane"]] = lanes.get(c["lane"], 0) + 1
    writes = sum(4 if c["lane"] == "live" else 3 for c in pending)
    print(f"cards to migrate: {len(pending)} {lanes}; done already: {done_already}")
    print(f"estimated writes: {writes} (~{writes / HOURLY_BUDGET:.1f} h at {HOURLY_BUDGET}/h)")
    unknown = set(labels) - {c["id"] for c in cards}
    if unknown:
        print(f"warning: labels for cards not in the export: {sorted(unknown)[:10]}")
    print(f"cards with labels: {sum(1 for c in pending if c['id'] in labels)}")
    if args.dry_run:
        for c in pending[:5]:
            print(json.dumps({"id": c["id"], "fields": field_values(c)}, ensure_ascii=False))
        return 0

    project = load_project()
    need = {"Status", "Legacy id", "Due", "Due note", "PR", "Owner"}
    missing = need - project["fields"].keys()
    if missing:
        raise SystemExit(f"project is missing fields: {sorted(missing)}")
    w = Writer()
    for i, card in enumerate(pending, 1):
        migrate(card, project, state, w, labels.get(card["id"], []))
        print(f"[{i}/{len(pending)}] {card['id']} -> #{state[card['id']]['issue']} ({card['lane']})",
              flush=True)
    print(f"done: {len(pending)} cards, {w.count} writes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
