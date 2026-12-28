"""PR #983 CR r1: the W3 flow list must match the code and the PG lock rules, not only itself."""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = json.loads((ROOT / "scripts/cloudsql/w3_locked_flows_manifest.json").read_text(encoding="utf-8"))
LOCK_RULES = json.loads((ROOT / "scripts/cloudsql/sql_write_locks.json").read_text(encoding="utf-8"))["rules"]


def _lock(text: str) -> str:
    return re.sub(r"^SELECT (?=pg_advisory)", "", text)


def _code_takes_lock(flow: dict) -> bool:
    source = (ROOT / flow["file"]).read_text(encoding="utf-8")
    if flow["lock_kind"] == "row":
        return any(name in source for name in ("paperAccountHeadLock(", "paperSecondBreakoutLock(", "FOR UPDATE", "FOR SHARE"))
    match = re.search(r"'([^']+)'", flow["lock_expression"])
    if not match:
        key_literal = str(flow.get("lock_key_literal") or "").strip()
        return bool(key_literal) and key_literal in source and "hashtext" in source
    key = match.group(1)
    if key in source:
        return True
    if "learningChampionPromotionLocks(" not in source:
        return False
    if key == "learning:nav_adoption":
        return "includeNavAdoption: true" in source
    return key in ("learning:active8_bundle_promotion", "learning:model_champion_pointer:")


def test_flows_marked_wired_really_take_that_lock() -> None:
    wrong = [flow["flow_id"] for flow in MANIFEST["flows"] if flow["wired_in_w3"] and not _code_takes_lock(flow)]
    assert wrong == []


def test_every_pg_lock_rule_is_a_listed_flow() -> None:
    listed = {(flow["file"], _lock(flow["lock_expression"])) for flow in MANIFEST["flows"]}
    needed = {(rule["file"], _lock(rule["lock"])) for rule in LOCK_RULES if rule.get("lock") not in (None, "", "single_row")}
    assert sorted(needed - listed) == []


def test_summary_counts_match_the_flows() -> None:
    wired = [flow for flow in MANIFEST["flows"] if flow["wired_in_w3"]]
    assert MANIFEST["summary"]["total_locked_flows_audited"] == len(MANIFEST["flows"])
    assert MANIFEST["summary"]["wired_flows_count"] == len(wired)
    assert MANIFEST["summary"]["wired_files"] == sorted({flow["file"] for flow in wired})
