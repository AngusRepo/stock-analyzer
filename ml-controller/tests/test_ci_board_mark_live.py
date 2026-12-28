"""Unit and workflow tests for ci/board/mark_live.py and deploy-cloudflare.yml (board#563)."""
from __future__ import annotations

import importlib.util
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MARK_LIVE_PATH = ROOT / "ci" / "board" / "mark_live.py"
WORKFLOW_PATH = ROOT / ".github" / "workflows" / "deploy-cloudflare.yml"


def load_mark_live():
    spec = importlib.util.spec_from_file_location("ci_board_mark_live", MARK_LIVE_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_cloudflare_steps():
    text = WORKFLOW_PATH.read_text(encoding="utf-8")
    data = yaml.safe_load(text)
    cf_steps = data["jobs"]["cloudflare"]["steps"]
    by_name = {step.get("name") or step.get("uses"): step for step in cf_steps}
    return data, cf_steps, by_name


def make_board_item(
    issue_num: int,
    *,
    status: str = "Ready",
    pr_text: str = "",
    state: str = "OPEN",
    labels: list[str] | None = None,
    repo_name: str = "stockvision-board",
) -> dict:
    return {
        "id": f"ITEM_{issue_num}",
        "content": {
            "number": issue_num,
            "state": state,
            "repository": {"name": repo_name},
            "labels": {"nodes": [{"name": name} for name in (labels or [])]},
        },
        "status": {"name": status},
        "pr": {"text": pr_text} if pr_text else None,
    }


def test_extract_board_refs_accepts_opening_headers_and_closing_refs_only():
    ml = load_mark_live()
    body = """
    Board: AngusRepo/stockvision-board#556, stockvision-board#527
    Board issue: board#563
    https://github.com/AngusRepo/stockvision-board/issues/512

    ## Summary
    Resolves Follow-up 1 & 2 (parent AngusRepo/stockvision-board#244).
    Follow-up (`#23-#29` prod mismatch): AngusRepo/stockvision-board#555
    Umbrella: https://github.com/AngusRepo/stockvision-board/issues/548
    Citing Wei decision in board#416 and stockvision-board#423.
    Train PR refs: #484 #485 #502
    """
    closing_refs = [
        {"number": 500, "repository": {"nameWithOwner": "AngusRepo/stockvision-board"}},
        {"number": 999, "repository": {"nameWithOwner": "AngusRepo/stock-analyzer"}},
    ]
    assert ml.extract_board_refs(body, closing_refs) == {500, 512, 527, 556, 563}
    # Standalone header line without `Board:` prefix also works at the top of the body.
    assert ml.extract_board_refs("`AngusRepo/stockvision-board#559`\n\nRelated: board#244") == {559}
    # Prose / heading first means zero regex matches (only closingIssuesReferences would apply).
    assert ml.extract_board_refs(
        "## Summary\nRefs: AngusRepo/stockvision-board#235\nFollow-up: AngusRepo/stockvision-board#555"
    ) == set()
    assert ml.extract_board_refs("## PRs\n#484 #485 #487 #500") == set()


def test_sweep_does_not_move_card_mentioned_only_in_pr_body_prose(monkeypatch):
    ml = load_mark_live()
    sha_live = "a" * 40
    sha_merge = "b" * 40
    items = [
        make_board_item(244, status="Ready", pr_text=""),
        make_board_item(548, status="Review", pr_text=""),
        make_board_item(555, status="Ready", pr_text=""),
        make_board_item(416, status="Ready", pr_text=""),
    ]
    monkeypatch.setattr(ml, "board_items", lambda: ("PROJ_1", {"id": "FLD_1", "options": {"Live": "OPT_LIVE"}}, items))
    monkeypatch.setattr(
        ml,
        "graphql",
        lambda q, v: {
            "repository": {
                "pullRequests": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": [
                        {
                            "number": 515,
                            "body": "Board: AngusRepo/stockvision-board#556\n\n## Summary\nParent AngusRepo/stockvision-board#244",
                            "mergedAt": "2026-12-09T10:00:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                        {
                            "number": 489,
                            "body": "## Summary\n- **Boards**: 子卡 https://github.com/AngusRepo/stockvision-board/issues/512｜主卡 https://github.com/AngusRepo/stockvision-board/issues/548",
                            "mergedAt": "2026-12-09T10:00:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                        {
                            "number": 485,
                            "body": "## Summary\nFollow-up: AngusRepo/stockvision-board#555",
                            "mergedAt": "2026-12-09T10:00:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                        {
                            "number": 511,
                            "body": "Board: AngusRepo/stockvision-board#534\n\n## Rationale\nCites board#416 and stockvision-board#423",
                            "mergedAt": "2026-12-09T10:00:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                    ],
                }
            }
        },
    )
    monkeypatch.setattr(ml, "gh_json", lambda *a, **kw: pytest.fail("gh_json must not run for body-only mentions"))
    monkeypatch.setattr(ml, "set_live", lambda *a, **kw: pytest.fail("set_live must not run for body-only mentions"))

    assert ml.sweep({"worker": sha_live, "pages": sha_live}, dry_run=False) == 0


def test_sweep_moves_card_with_empty_pr_field_via_pr_body_and_closing_refs(monkeypatch):
    ml = load_mark_live()
    sha_live = "a" * 40
    sha_merge = "b" * 40
    items = [
        make_board_item(556, status="Ready", pr_text="", labels=["agy-ready"]),
        make_board_item(500, status="Review", pr_text=""),
        make_board_item(563, status="Ready", pr_text=""),
    ]
    monkeypatch.setattr(ml, "board_items", lambda: ("PROJ_1", {"id": "FLD_1", "options": {"Live": "OPT_LIVE"}}, items))
    monkeypatch.setattr(
        ml,
        "graphql",
        lambda q, v: {
            "repository": {
                "pullRequests": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": [
                        {
                            "number": 510,
                            "body": "Board: AngusRepo/stockvision-board#556",
                            "mergedAt": "2026-12-09T10:00:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                        {
                            "number": 511,
                            "body": "No regex ref here, linked via GitHub closingIssuesReferences",
                            "mergedAt": "2026-12-09T10:05:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {
                                "nodes": [{"number": 500, "repository": {"nameWithOwner": "AngusRepo/stockvision-board"}}]
                            },
                        },
                        {
                            "number": 512,
                            "body": "board#563\n\n## Summary\nMentions board#999 in prose",
                            "mergedAt": "2026-12-09T10:06:00Z",
                            "mergeCommit": {"oid": sha_merge},
                            "closingIssuesReferences": {"nodes": []},
                        },
                    ],
                }
            }
        },
    )

    api_calls: list[tuple[list[str], dict | None]] = []

    def fake_gh_json(args, payload=None):
        api_calls.append((args, payload))
        if any("/files" in a for a in args):
            return [{"filename": "frontend/src/App.tsx"}]
        return {}

    live_calls: list[tuple[str, float]] = []
    monkeypatch.setattr(ml, "gh_json", fake_gh_json)
    monkeypatch.setattr(ml, "units_touched", lambda files: {"pages"})
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == sha_merge and new == sha_live)
    monkeypatch.setattr(ml, "set_live", lambda proj, status, item_id, wait: live_calls.append((item_id, wait)))

    moved = ml.sweep({"pages": sha_live}, dry_run=False)
    assert moved == 3
    assert [item_id for item_id, _ in live_calls] == ["ITEM_556", "ITEM_500", "ITEM_563"]
    closed_issues = [args[1] for args, payload in api_calls if payload and payload.get("state") == "closed"]
    assert closed_issues == [
        "repos/AngusRepo/stockvision-board/issues/556",
        "repos/AngusRepo/stockvision-board/issues/500",
        "repos/AngusRepo/stockvision-board/issues/563",
    ]
    comments = [(args[1], payload["body"]) for args, payload in api_calls if args[1].endswith("/comments")]
    assert len(comments) == 3
    assert "#510 live" in comments[0][1]
    assert "#511 live" in comments[1][1]
    assert "#512 live" in comments[2][1]


def test_sweep_waits_when_any_referencing_pr_is_open_or_unit_not_yet_live(monkeypatch, capsys):
    ml = load_mark_live()
    sha_live = "a" * 40
    sha_merge = "b" * 40
    sha_stale = "c" * 40
    items = [
        make_board_item(559, status="Ready", pr_text=""),
        make_board_item(557, status="Ready", pr_text=""),
    ]
    monkeypatch.setattr(ml, "board_items", lambda: ("PROJ_1", {"id": "FLD_1", "options": {"Live": "OPT_LIVE"}}, items))
    monkeypatch.setattr(
        ml,
        "pr_index_from_repo",
        lambda: (
            {559: {493, 494}, 557: {492}},
            {
                493: {"merged_at": "2026-12-09T09:00:00Z", "merge_commit_sha": sha_merge},
                494: {"merged_at": None, "merge_commit_sha": None},  # still OPEN
                492: {"merged_at": "2026-12-09T09:00:00Z", "merge_commit_sha": sha_merge},
            },
        ),
    )
    monkeypatch.setattr(ml, "gh_json", lambda args, payload=None: [{"filename": "frontend/src/App.tsx"}])
    monkeypatch.setattr(ml, "units_touched", lambda files: {"pages"})
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == sha_merge and new == sha_live)
    monkeypatch.setattr(ml, "set_live", lambda *a, **kw: pytest.fail("set_live must not run"))

    moved = ml.sweep({"pages": sha_stale}, dry_run=False)
    out = capsys.readouterr().out
    assert moved == 0
    assert "board#559: #493 waits for pages; #494 not merged" in out
    assert "board#557: #492 waits for pages" in out


def test_sweep_skips_cards_with_hold_labels_and_keeps_existing_pr_field_fallback(monkeypatch, capsys):
    ml = load_mark_live()
    sha_live = "a" * 40
    sha_merge = "b" * 40
    items = [
        make_board_item(496, status="Ready", pr_text="#424", labels=["post-deploy"]),
        make_board_item(559, status="Ready", pr_text="", labels=["hold-live"]),
        make_board_item(420, status="Ready", pr_text="#300", labels=["agy-ready"]),
    ]
    monkeypatch.setattr(ml, "board_items", lambda: ("PROJ_1", {"id": "FLD_1", "options": {"Live": "OPT_LIVE"}}, items))
    # PR #300 is older than the scanned window -> falls back to REST pulls/300
    monkeypatch.setattr(
        ml,
        "pr_index_from_repo",
        lambda: (
            {559: {494}},
            {494: {"merged_at": "2026-12-09T09:00:00Z", "merge_commit_sha": sha_merge}},
        ),
    )

    def fake_gh_json(args, payload=None):
        if args == ["api", "repos/AngusRepo/stock-analyzer/pulls/300"]:
            return {"merged_at": "2026-12-01T00:00:00Z", "merge_commit_sha": sha_merge}
        if args == ["api", "--paginate", "repos/AngusRepo/stock-analyzer/pulls/300/files"]:
            return [{"filename": "worker/src/index.ts"}]
        return {}

    live_calls: list[str] = []
    monkeypatch.setattr(ml, "gh_json", fake_gh_json)
    monkeypatch.setattr(ml, "units_touched", lambda files: {"worker"})
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == sha_merge and new == sha_live)
    monkeypatch.setattr(ml, "set_live", lambda proj, status, item_id, wait: live_calls.append(item_id))

    moved = ml.sweep({"worker": sha_live}, dry_run=False)
    out = capsys.readouterr().out
    assert moved == 1
    assert live_calls == ["ITEM_420"]
    assert "board#496: skipped (hold label: post-deploy)" in out
    assert "board#559: skipped (hold label: hold-live)" in out


def test_sweep_falls_back_to_pr_field_with_warning_when_reverse_index_fails(monkeypatch, capsys):
    ml = load_mark_live()
    sha_live = "a" * 40
    sha_merge = "b" * 40
    items = [
        make_board_item(420, status="Ready", pr_text="#300"),
        make_board_item(563, status="Ready", pr_text=""),
    ]
    monkeypatch.setattr(ml, "board_items", lambda: ("PROJ_1", {"id": "FLD_1", "options": {"Live": "OPT_LIVE"}}, items))

    def fail_index():
        raise RuntimeError("graphql: rate limit exceeded")

    monkeypatch.setattr(ml, "pr_index_from_repo", fail_index)

    def fake_gh_json(args, payload=None):
        if args == ["api", "repos/AngusRepo/stock-analyzer/pulls/300"]:
            return {"merged_at": "2026-12-01T00:00:00Z", "merge_commit_sha": sha_merge}
        if args == ["api", "--paginate", "repos/AngusRepo/stock-analyzer/pulls/300/files"]:
            return [{"filename": "worker/src/index.ts"}]
        return {}

    live_calls: list[str] = []
    monkeypatch.setattr(ml, "gh_json", fake_gh_json)
    monkeypatch.setattr(ml, "units_touched", lambda files: {"worker"})
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == sha_merge and new == sha_live)
    monkeypatch.setattr(ml, "set_live", lambda proj, status, item_id, wait: live_calls.append(item_id))

    moved = ml.sweep({"worker": sha_live}, dry_run=False)
    out = capsys.readouterr().out
    assert moved == 1
    assert live_calls == ["ITEM_420"]
    assert "::warning::reverse PR index failed: graphql: rate limit exceeded; falling back to PR field only" in out


def test_main_records_pages_unit_in_deploy_state(monkeypatch):
    ml = load_mark_live()
    old_sha = "1" * 40
    new_sha = "2" * 40
    written: list[dict] = []

    monkeypatch.setattr(ml, "read_state", lambda: ({"number": 99}, {"pages": old_sha, "worker": new_sha}))
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == old_sha and new == new_sha)
    monkeypatch.setattr(ml, "write_state", lambda issue, state: written.append(dict(state)))
    monkeypatch.setattr(ml, "sweep", lambda state, dry_run, exclude_labels=ml.HOLD_LABELS: 0)
    monkeypatch.setattr(sys, "argv", ["mark_live.py", "--unit", "pages", "--sha", new_sha])

    assert ml.main() == 0
    assert written == [{"pages": new_sha, "worker": new_sha}]


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def test_workflow_verify_steps_export_live_sha_cache_bust_and_curl_max_time():
    _, cf_steps, steps = load_cloudflare_steps()
    vw = steps["Verify Worker"]
    vp = steps["Verify Pages"]
    mv = steps["Move board cards to Live"]

    assert vw["id"] == "verify-worker"
    assert 'live_sha=$live' in vw["run"]
    assert vp["id"] == "verify-pages"
    assert 'production-provenance.json?t=${GITHUB_RUN_ID}-' in vp["run"]
    assert 'live_sha=$live' in vp["run"]
    assert 'skipped=main_moved' in vp["run"]
    assert mv["env"]["VERIFIED_WORKER_SHA"] == "${{ steps.verify-worker.outputs.live_sha }}"
    assert mv["env"]["VERIFIED_PAGES_SHA"] == "${{ steps.verify-pages.outputs.live_sha }}"
    assert mv["env"]["PAGES_SKIPPED"] == "${{ steps.verify-pages.outputs.skipped }}"

    # Every curl command in deploy-cloudflare.yml must bound its execution time with --max-time 20.
    curl_lines = [
        (step.get("name"), line.strip())
        for step in cf_steps
        for line in (step.get("run") or "").splitlines()
        if "curl " in line
    ]
    assert len(curl_lines) == 6  # + Verify Worker risk config (board#736)
    for step_name, line in curl_lines:
        assert "--max-time 20" in line, f"{step_name} curl missing --max-time 20: {line}"


def test_move_step_uses_verified_pages_step_output_without_re_curling(tmp_path):
    _, _, steps = load_cloudflare_steps()
    sha = "899e4b5e" + "0" * 32
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    args_file = tmp_path / "mark_live_args.txt"

    _write_executable(bin_dir / "curl", "#!/usr/bin/env bash\necho 'curl should not be called' >&2\nexit 99\n")
    _write_executable(
        bin_dir / "python3",
        f"#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {json.dumps(str(args_file))}\n",
    )

    script = tmp_path / "move.sh"
    script.write_text(steps["Move board cards to Live"]["run"], encoding="utf-8")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
        "GITHUB_SHA": sha,
        "GITHUB_RUN_ID": "48252871101",
        "WORKER": "false",
        "PAGES": "true",
        "MONITORING": "false",
        "VERIFIED_WORKER_SHA": "",
        "VERIFIED_PAGES_SHA": sha,
        "PROVENANCE_RETRY_SLEEP": "0",
    }
    res = subprocess.run(["bash", "-eo", "pipefail", str(script)], capture_output=True, text=True, cwd=tmp_path, env=env)
    assert res.returncode == 0, res.stderr
    assert f"pages: confirmed live at {sha} (step output)" in res.stdout
    assert args_file.read_text(encoding="utf-8").splitlines() == [
        "ci/board/mark_live.py",
        "--unit",
        "pages",
        "--sha",
        sha,
    ]


def test_move_step_retries_pages_provenance_with_cache_bust_and_records_pages(tmp_path, monkeypatch):
    _, _, steps = load_cloudflare_steps()
    old_sha = "80a7120b" + "0" * 32
    new_sha = "899e4b5e" + "1" * 32
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    counter_file = tmp_path / "count.txt"
    curl_log = tmp_path / "curl_urls.txt"
    args_file = tmp_path / "mark_live_args.txt"

    # Attempt 1: stale CDN value; Attempt 2: transient curl failure; Attempt 3: fresh new_sha.
    _write_executable(
        bin_dir / "curl",
        f"""#!/usr/bin/env bash
count=0
[ -f {json.dumps(str(counter_file))} ] && count="$(cat {json.dumps(str(counter_file))})"
count=$((count + 1))
echo "$count" > {json.dumps(str(counter_file))}
echo "$*" >> {json.dumps(str(curl_log))}
if [ "$count" -eq 1 ]; then
  printf '{{"sourceSha":"%s"}}\\n' {json.dumps(old_sha)}
elif [ "$count" -eq 2 ]; then
  exit 22
else
  printf '{{"sourceSha":"%s"}}\\n' {json.dumps(new_sha)}
fi
""",
    )
    _write_executable(
        bin_dir / "python3",
        f"#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {json.dumps(str(args_file))}\n",
    )

    script = tmp_path / "move.sh"
    script.write_text(steps["Move board cards to Live"]["run"], encoding="utf-8")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
        "GITHUB_SHA": new_sha,
        "GITHUB_RUN_ID": "48252871101",
        "WORKER": "false",
        "PAGES": "true",
        "MONITORING": "false",
        "VERIFIED_WORKER_SHA": "",
        "VERIFIED_PAGES_SHA": "",
        "PROVENANCE_RETRY_MAX": "4",
        "PROVENANCE_RETRY_SLEEP": "0",
    }
    res = subprocess.run(["bash", "-eo", "pipefail", str(script)], capture_output=True, text=True, cwd=tmp_path, env=env)
    assert res.returncode == 0, res.stderr

    # Logs every attempt's read value clearly and confirms pages on retry #3.
    assert f"pages provenance attempt 1/4: {old_sha} (expected {new_sha})" in res.stdout
    assert f"pages provenance attempt 2/4: <empty> (expected {new_sha})" in res.stdout
    assert f"pages provenance attempt 3/4: {new_sha} (expected {new_sha})" in res.stdout
    assert f"pages: confirmed live at {new_sha} (provenance retry attempt 3)" in res.stdout

    urls = curl_log.read_text(encoding="utf-8").splitlines()
    assert len(urls) == 3
    for i, line in enumerate(urls, 1):
        assert "--max-time 20" in line
        assert "Cache-Control: no-cache" in line
        assert f"production-provenance.json?t=48252871101-{i}" in line

    invoked = args_file.read_text(encoding="utf-8").splitlines()
    assert invoked == ["ci/board/mark_live.py", "--unit", "pages", "--sha", new_sha]

    # End-to-end: feeding those exact CLI args to mark_live.main() updates deploy-state["pages"].
    ml = load_mark_live()
    written: list[dict] = []
    monkeypatch.setattr(ml, "read_state", lambda: ({"number": 7}, {"pages": old_sha}))
    monkeypatch.setattr(ml, "is_ancestor", lambda old, new: old == old_sha and new == new_sha)
    monkeypatch.setattr(ml, "write_state", lambda issue, state: written.append(dict(state)))
    monkeypatch.setattr(ml, "sweep", lambda state, dry_run, exclude_labels=ml.HOLD_LABELS: 0)
    monkeypatch.setattr(sys, "argv", invoked)
    assert ml.main() == 0
    assert written == [{"pages": new_sha}]


def test_move_step_logs_warning_and_omits_pages_when_all_retries_stale(tmp_path):
    _, _, steps = load_cloudflare_steps()
    old_sha = "80a7120b" + "0" * 32
    new_sha = "899e4b5e" + "2" * 32
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    args_file = tmp_path / "mark_live_args.txt"

    _write_executable(
        bin_dir / "curl",
        f"#!/usr/bin/env bash\nprintf '{{\"sourceSha\":\"%s\"}}\\n' {json.dumps(old_sha)}\n",
    )
    _write_executable(
        bin_dir / "python3",
        f"#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {json.dumps(str(args_file))}\n",
    )

    script = tmp_path / "move.sh"
    script.write_text(steps["Move board cards to Live"]["run"], encoding="utf-8")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
        "GITHUB_SHA": new_sha,
        "GITHUB_RUN_ID": "48252871101",
        "WORKER": "false",
        "PAGES": "true",
        "MONITORING": "false",
        "VERIFIED_WORKER_SHA": "",
        "VERIFIED_PAGES_SHA": "",
        "PROVENANCE_RETRY_MAX": "2",
        "PROVENANCE_RETRY_SLEEP": "0",
    }
    res = subprocess.run(["bash", "-eo", "pipefail", str(script)], capture_output=True, text=True, cwd=tmp_path, env=env)
    assert res.returncode == 0, res.stderr
    assert f"::warning::pages: not confirmed live at {new_sha} after 2 attempts (last read: {old_sha})" in res.stdout
    assert f"no unit confirmed live at {new_sha}" in res.stdout
    assert not args_file.exists()


def test_move_step_skips_pages_without_retry_or_warning_when_main_moved(tmp_path):
    _, _, steps = load_cloudflare_steps()
    sha = "899e4b5e" + "3" * 32
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    args_file = tmp_path / "mark_live_args.txt"

    _write_executable(bin_dir / "curl", "#!/usr/bin/env bash\necho 'curl should not be called' >&2\nexit 99\n")
    _write_executable(
        bin_dir / "python3",
        f"#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" > {json.dumps(str(args_file))}\n",
    )

    script = tmp_path / "move.sh"
    script.write_text(steps["Move board cards to Live"]["run"], encoding="utf-8")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
        "GITHUB_SHA": sha,
        "GITHUB_RUN_ID": "48252871101",
        "WORKER": "true",
        "PAGES": "true",
        "MONITORING": "false",
        "VERIFIED_WORKER_SHA": sha,
        "VERIFIED_PAGES_SHA": "",
        "PAGES_SKIPPED": "main_moved",
        "PROVENANCE_RETRY_SLEEP": "0",
    }
    res = subprocess.run(["bash", "-eo", "pipefail", str(script)], capture_output=True, text=True, cwd=tmp_path, env=env)
    assert res.returncode == 0, res.stderr
    assert "pages: skipped (main moved before Pages deploy/verify)" in res.stdout
    assert "::warning::" not in res.stdout
    assert args_file.read_text(encoding="utf-8").splitlines() == [
        "ci/board/mark_live.py",
        "--unit",
        "worker",
        "--sha",
        sha,
    ]
