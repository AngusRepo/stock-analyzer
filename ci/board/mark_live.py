#!/usr/bin/env python3
"""Move board cards to Live once every unit their PRs touch is deployed.

Run at the end of a deploy job, after that job verified its unit live:

  python3 ci/board/mark_live.py --unit worker --unit pages --sha "$GITHUB_SHA"

1. `--unit/--sha` records the verified commit for those units in the board's deploy-state issue
   (one JSON block, one key per unit: worker, pages, monitoring, controller). A unit's commit only
   moves forward: a commit that does not contain the recorded one is ignored.
2. Every card in Review or Ready whose PRs are resolved from either the board item's PR text field
   or recent stock-analyzer PRs with explicit ownership (`closingIssuesReferences` or an opening
   `Board:` / standalone `stockvision-board#N` header line at the start of the PR body; casual body
   mentions of parent/follow-up/related cards are ignored) is checked, unless the issue carries a
   hold label (e.g. `post-deploy`, `hold-live`, `no-auto-live`). Each PR must be merged, and for
   every unit its changed files touch (the same rules the deploy plans use), the recorded live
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
UNITS = ("worker", "pages", "monitoring", "controller", "shioaji-proxy", "shioaji-research")
SWEEP_STATUSES = {"Review", "Ready"}
HOLD_LABELS = frozenset({"post-deploy", "hold-live", "no-auto-live"})
PR_SCAN_LIMIT = 200
CLOSE_SETTLE = 8  # seconds for the "Item closed" project workflow to run
PR_REF = re.compile(r"#(\d+)")
BOARD_REF = re.compile(
    r"(?:(?:https?://github\.com/)?(?:AngusRepo/)?stockvision-board(?:#|/issues/)|\bboard#)(\d+)\b",
    re.IGNORECASE,
)
BOARD_HEADER_LINE = re.compile(r"^(?:board(?:\s+issue)?)\s*[:：]\s*(.+)$", re.IGNORECASE)
STANDALONE_BOARD_REF_LINE = re.compile(
    r"^[`\s]*(?:\[)?(?:(?:https?://github\.com/)?(?:AngusRepo/)?stockvision-board(?:#|/issues/)|\bboard#)(\d+)"
    r"(?:\]\(https?://github\.com/AngusRepo/stockvision-board/issues/\d+\))?[`\s]*$",
    re.IGNORECASE,
)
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
    from deploy_shioaji import SERVICES as SHIOAJI_SERVICES, inputs as shioaji_inputs, touched as shioaji_touched
    from deploy_units import touched_units
    from release import controller_inputs_changed, modal_inputs

    hit = {unit for unit, yes in touched_units(files).items() if yes}
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    if controller_inputs_changed(files, dockerfile, modal_inputs()):
        hit.add("controller")
    for spec in SHIOAJI_SERVICES.values():
        svc_dockerfile = (ROOT / spec.dockerfile).read_text(encoding="utf-8")
        if shioaji_touched(files, shioaji_inputs(spec, svc_dockerfile)):
            hit.add(spec.service)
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
    """Project id, Status field (id + options), and every item with its issue, labels, Status and PR text."""
    q = """query($login:String!,$after:String){ user(login:$login){ projectsV2(first:20){ nodes{ id title
      field(name:"Status"){ ... on ProjectV2SingleSelectField{ id options{ id name } } }
      items(first:100, after:$after){ pageInfo{ hasNextPage endCursor } nodes{ id
        content{ ... on Issue{ number state repository{ name } labels(first:50){ nodes{ name } } } }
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


def _header_board_refs(body: str | None) -> set[int]:
    """Extract board issue numbers only from explicit ownership header lines at the top of a PR body.

    Stops at the first blank line after header lines begin or the first non-header line (such as
    `## Summary` or prose), so casual mentions of parent/follow-up/related cards in body text are
    never treated as owned by the PR.
    """
    refs: set[int] = set()
    started = False
    for raw in (body or "").splitlines():
        line = raw.strip()
        if not line:
            if started:
                break
            continue
        started = True
        header_match = BOARD_HEADER_LINE.match(line)
        if header_match:
            for match in BOARD_REF.findall(header_match.group(1)):
                refs.add(int(match))
            continue
        standalone_match = STANDALONE_BOARD_REF_LINE.match(line)
        if standalone_match:
            refs.add(int(standalone_match.group(1)))
            continue
        break
    return refs


def extract_board_refs(body: str | None, closing_refs: list[dict] | None = None) -> set[int]:
    """Board issue numbers owned by a PR via closingIssuesReferences or opening PR header lines."""
    refs: set[int] = set()
    target_repo = f"{BOARD_OWNER}/{BOARD_REPO}".lower()
    for node in closing_refs or ():
        if not isinstance(node, dict):
            continue
        repo_name = ((node.get("repository") or {}).get("nameWithOwner") or "").lower()
        num = node.get("number")
        if repo_name == target_repo and isinstance(num, int):
            refs.add(num)
    refs.update(_header_board_refs(body))
    return refs


def pr_index_from_repo(limit: int = PR_SCAN_LIMIT) -> tuple[dict[int, set[int]], dict[int, dict]]:
    """Reverse-index recent OPEN/MERGED PRs in CODE_REPO by referenced board issue number.

    Also returns lightweight PR metadata (`merged_at`, `merge_commit_sha`) keyed by PR number
    so `pr_live` does not have to re-fetch PR headers already loaded here.
    """
    owner, name = CODE_REPO.split("/", 1)
    q = """query($owner:String!,$name:String!,$after:String,$first:Int!){
      repository(owner:$owner, name:$name){
        pullRequests(first:$first, after:$after, states:[OPEN, MERGED], orderBy:{field:UPDATED_AT, direction:DESC}){
          pageInfo{ hasNextPage endCursor }
          nodes{
            number
            body
            mergedAt
            mergeCommit{ oid }
            closingIssuesReferences(first:20){
              nodes{ number repository{ nameWithOwner } }
            }
          }
        }
      }
    }"""
    by_issue: dict[int, set[int]] = {}
    pr_meta: dict[int, dict] = {}
    after = None
    scanned = 0
    while scanned < limit:
        batch = min(100, limit - scanned)
        page = graphql(q, {"owner": owner, "name": name, "after": after, "first": batch})["repository"]["pullRequests"]
        nodes = page.get("nodes") or []
        if not nodes:
            break
        for pr in nodes:
            pr_num = pr.get("number")
            if not isinstance(pr_num, int):
                continue
            pr_meta[pr_num] = {
                "merged_at": pr.get("mergedAt"),
                "merge_commit_sha": (pr.get("mergeCommit") or {}).get("oid"),
            }
            closing_nodes = (pr.get("closingIssuesReferences") or {}).get("nodes") or []
            for issue_num in extract_board_refs(pr.get("body"), closing_nodes):
                by_issue.setdefault(issue_num, set()).add(pr_num)
        scanned += len(nodes)
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    return by_issue, pr_meta


def pr_live(number: int, state: dict, cache: dict, pr_meta: dict[int, dict] | None = None) -> tuple[bool, str]:
    if number in cache:
        return cache[number]
    pr = pr_meta[number] if pr_meta and number in pr_meta else gh_json(["api", f"repos/{CODE_REPO}/pulls/{number}"])
    if not pr.get("merged_at"):
        result = (False, f"#{number} not merged")
    elif not pr.get("merge_commit_sha"):
        result = (False, f"#{number} missing merge commit")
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


def sweep(state: dict, dry_run: bool, exclude_labels: set[str] | frozenset[str] = HOLD_LABELS) -> int:
    project_id, status, items = board_items()
    candidates = [
        item for item in items
        if (item.get("status") or {}).get("name") in SWEEP_STATUSES
        and (item.get("content") or {}).get("repository", {}).get("name") == BOARD_REPO
    ]
    by_issue: dict[int, set[int]] = {}
    pr_meta: dict[int, dict] = {}
    if candidates:
        try:
            by_issue, pr_meta = pr_index_from_repo()
        except RuntimeError as exc:
            print(f"::warning::reverse PR index failed: {exc}; falling back to PR field only")
    exclude = set(exclude_labels)
    cache: dict = {}
    moved = 0
    for item in candidates:
        content = item.get("content") or {}
        issue_num = content["number"]
        labels = {
            n["name"] for n in ((content.get("labels") or {}).get("nodes") or [])
            if isinstance(n, dict) and n.get("name")
        }
        held = sorted(labels & exclude)
        if held:
            print(f"board#{issue_num}: skipped (hold label: {', '.join(held)})")
            continue
        field_prs = {int(n) for n in PR_REF.findall((item.get("pr") or {}).get("text") or "")}
        prs = sorted(field_prs | by_issue.get(issue_num, set()))
        if not prs:
            continue
        checks = [pr_live(n, state, cache, pr_meta=pr_meta) for n in prs]
        detail = "; ".join(msg for _, msg in checks)
        if not all(ok for ok, _ in checks):
            print(f"board#{issue_num}: {detail}")
            continue
        print(f"board#{issue_num}: -> Live ({detail})")
        if dry_run:
            continue
        if content.get("state") != "CLOSED":
            gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues/{issue_num}", "--method", "PATCH",
                     "--input", "-"], {"state": "closed", "state_reason": "completed"})
            set_live(project_id, status, item["id"], wait=CLOSE_SETTLE)
        else:
            set_live(project_id, status, item["id"], wait=0)
        gh_json(["api", f"repos/{BOARD_OWNER}/{BOARD_REPO}/issues/{issue_num}/comments", "--method", "POST",
                 "--input", "-"], {"body": f"CD：已上線（{detail}）。"})
        moved += 1
    return moved


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--unit", choices=UNITS, action="append", default=[],
                    help="unit this deploy job just verified live (repeatable)")
    ap.add_argument("--sha", help="commit verified live for every --unit")
    ap.add_argument("--exclude-label", action="append", default=[],
                    help="extra board issue label to skip auto-moving to Live (repeatable)")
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
    moved = sweep(state, args.dry_run, exclude_labels=HOLD_LABELS | set(args.exclude_label))
    print(f"moved to Live: {moved}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
