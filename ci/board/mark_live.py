#!/usr/bin/env python3
"""Move board cards to Live once every unit their PRs touch is deployed.

Run at the end of a deploy job, after that job verified its unit live:

  python3 ci/board/mark_live.py --unit worker --unit pages --sha "$GITHUB_SHA"

1. `--unit/--sha` records the verified commit for those units in the board's deploy-state issue
   (one JSON block, one key per unit: worker, pages, monitoring, controller). A unit's commit only
   moves forward: a commit that does not contain the recorded one is ignored.
2. Every card in Review or Ready whose PR field lists PRs is checked: each PR must be merged, and
   for every unit its changed files touch (the same rules the deploy plans use), the recorded live
   commit of that unit must contain the PR's merge commit. A PR touching no deployable unit is live
   once merged. When all PRs pass, the card moves to Live and its issue is closed.

Needs GH_TOKEN with `project` + `repo` scope (the repo GITHUB_TOKEN cannot reach Projects) and a full
git history (actions/checkout with fetch-depth: 0).
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for entry in (str(ROOT / "tools"), str(ROOT / "tools" / "release")):
    if entry not in sys.path:
        sys.path.insert(0, entry)

CODE_REPO = "AngusRepo/stock-analyzer"
BOARD_OWNER = "AngusRepo"
BOARD_REPO = "stockvision-board"
PROJECT_TITLE = "StockVision"
STATE_TITLE = "deploy-state（CD 自動維護，勿手改）"
UNITS = ("worker", "pages", "monitoring", "controller")
SWEEP_STATUSES = {"Review", "Ready"}
CLOSE_SETTLE = 8  # seconds for the "Item closed" project workflow to run
PR_REF = re.compile(r"#(\d+)")
STATE_BLOCK = re.compile(r"```json\n(.*?)\n```", re.S)


def run(cmd: list[str], payload: dict | None = None) -> str:
    proc = subprocess.run(cmd, input=json.dumps(payload) if payload else None, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:3])} failed: {proc.stderr.strip()[:400]}")
    return proc.stdout


def gh_json(args: list[str], payload: dict | None = None):
    out = run(["gh", *args], payload)
    return json.loads(out) if out.strip() else {}


def graphql(query: str, variables: dict) -> dict:
    out = gh_json(["api", "graphql", "--input", "-"], {"query": query, "variables": variables})
    if out.get("errors"):
        raise RuntimeError(f"graphql: {json.dumps(out['errors'])[:400]}")
    return out["data"]


def is_ancestor(old: str, new: str) -> bool:
    return subprocess.run(["git", "merge-base", "--is-ancestor", old, new], cwd=ROOT).returncode == 0


def units_touched(files: list[str]) -> set[str]:
    """Deployable units a PR's files can change, using the deploy plans' own path rules."""
    from deploy_units import touched_units
    from release import controller_inputs_changed, modal_inputs

    hit = {unit for unit, yes in touched_units(files).items() if yes}
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    if controller_inputs_changed(files, dockerfile, modal_inputs()):
        hit.add("controller")
    return hit


# ---- deploy state (an issue in the board repo) ----

def find_state_issue() -> dict | None:
    issues = gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues?state=all&labels=deploy-state&per_page=5"])
    return issues[0] if issues else None


def read_state() -> tuple[dict | None, dict]:
    issue = find_state_issue()
    if not issue:
        return None, {}
    m = STATE_BLOCK.search(issue.get("body") or "")
    return issue, (json.loads(m.group(1)) if m else {})


def write_state(issue: dict | None, state: dict) -> None:
    body = ("每個部署單位最後一次驗證上線的 commit。由 CD 的 ci/board/mark_live.py 寫入。\n\n"
            "```json\n" + json.dumps(state, indent=1, sort_keys=True) + "\n```")
    if issue:
        gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues/{issue['number']}", "--method", "PATCH",
                 "--input", "-"], {"body": body})
    else:
        gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues", "--method", "POST", "--input", "-"],
                {"title": STATE_TITLE, "body": body, "labels": ["deploy-state"]})


# ---- board ----

def board_items() -> tuple[str, dict, list[dict]]:
    """Project id, Status field (id + options), and every item with its issue, Status and PR text."""
    q = """query($login:String!,$after:String){ user(login:$login){ projectsV2(first:20){ nodes{ id title
      field(name:"Status"){ ... on ProjectV2SingleSelectField{ id options{ id name } } }
      items(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ id
        content{ ... on Issue{ number state repository{ name } } }
        status: fieldValueByName(name:"Status"){ ... on ProjectV2ItemFieldSingleSelectValue{ name } }
        pr: fieldValueByName(name:"PR"){ ... on ProjectV2ItemFieldTextValue{ text } } } } } } } }"""
    after, items, proj = None, [], None
    while True:
        nodes = graphql(q, {"login": BOARD_OWNER, "after": after})["user"]["projectsV2"]["nodes"]
        proj = next(p for p in nodes if p["title"] == PROJECT_TITLE)
        page = proj["items"]
        items += page["nodes"]
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    status = {"id": proj["field"]["id"], "options": {o["name"]: o["id"] for o in proj["field"]["options"]}}
    return proj["id"], status, items


def pr_live(number: int, state: dict, cache: dict) -> tuple[bool, str]:
    if number in cache:
        return cache[number]
    pr = gh_json(["api", f"repos/{CODE_REPO}/pulls/{number}"])
    if not pr.get("merged_at"):
        result = (False, f"#{number} not merged")
    else:
        files = [f["filename"] for f in gh_json(["api", "--paginate", f"repos/{CODE_REPO}/pulls/{number}/files"])]
        merge = pr["merge_commit_sha"]
        waiting = sorted(u for u in units_touched(files)
                         if not state.get(u) or not is_ancestor(merge, state[u]))
        result = (not waiting, f"#{number} waits for {', '.join(waiting)}" if waiting else f"#{number} live")
    cache[number] = result
    return result


def item_status(item_id: str) -> str | None:
    q = """query($i:ID!){ node(id:$i){ ... on ProjectV2Item{ fieldValueByName(name:"Status"){
      ... on ProjectV2ItemFieldSingleSelectValue{ name } } } } }"""
    return ((graphql(q, {"i": item_id})["node"] or {}).get("fieldValueByName") or {}).get("name")


def set_live(project_id: str, status: dict, item_id: str, wait: float) -> None:
    """Set Status to Live. After closing an issue, the project's "Item closed" workflow sets Status to
    Ready a few seconds later, so wait first and re-set Live until it sticks."""
    m = """mutation($p:ID!,$i:ID!,$f:ID!,$o:String!){ updateProjectV2ItemFieldValue(input:{projectId:$p,
      itemId:$i, fieldId:$f, value:{singleSelectOptionId:$o}}){ projectV2Item{ id } } }"""
    for _ in range(3):
        time.sleep(wait)
        graphql(m, {"p": project_id, "i": item_id, "f": status["id"], "o": status["options"]["Live"]})
        if not wait:
            return
        time.sleep(wait)
        if item_status(item_id) == "Live":
            return
    print(f"::warning::item {item_id} did not stay Live; the Item closed workflow keeps moving it back")


def sweep(state: dict, dry_run: bool) -> int:
    project_id, status, items = board_items()
    cache: dict = {}
    moved = 0
    for item in items:
        content = item.get("content") or {}
        if (item.get("status") or {}).get("name") not in SWEEP_STATUSES or content.get("repository", {}).get("name") != BOARD_REPO:
            continue
        prs = sorted({int(n) for n in PR_REF.findall((item.get("pr") or {}).get("text") or "")})
        if not prs:
            continue
        checks = [pr_live(n, state, cache) for n in prs]
        detail = "; ".join(msg for _, msg in checks)
        if not all(ok for ok, _ in checks):
            print(f"board#{content['number']}: {detail}")
            continue
        print(f"board#{content['number']}: -> Live ({detail})")
        if dry_run:
            continue
        if content.get("state") != "CLOSED":
            gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues/{content['number']}", "--method", "PATCH",
                     "--input", "-"], {"state": "closed", "state_reason": "completed"})
            set_live(project_id, status, item["id"], wait=CLOSE_SETTLE)
        else:
            set_live(project_id, status, item["id"], wait=0)
        gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues/{content['number']}/comments", "--method", "POST",
                 "--input", "-"], {"body": f"CD：已上線（{detail}）。"})
        moved += 1
    return moved


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--unit", choices=UNITS, action="append", default=[],
                    help="unit this deploy job just verified live (repeatable)")
    ap.add_argument("--sha", help="commit verified live for every --unit")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    if bool(args.unit) != bool(args.sha):
        ap.error("--unit and --sha go together")

    issue, state = read_state()
    if args.unit:
        if not re.fullmatch(r"[0-9a-f]{40}", args.sha):
            ap.error("--sha must be a full commit hash")
        changed = False
        for unit in dict.fromkeys(args.unit):
            old = state.get(unit)
            if old == args.sha:
                print(f"deploy-state: {unit} already {args.sha}")
            elif old and not is_ancestor(old, args.sha):
                print(f"deploy-state: {unit} stays {old} ({args.sha} does not contain it)")
            else:
                state[unit] = args.sha
                changed = True
                print(f"deploy-state: {unit} = {args.sha}")
        if changed and not args.dry_run:
            write_state(issue, state)
    moved = sweep(state, args.dry_run)
    print(f"moved to Live: {moved}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
