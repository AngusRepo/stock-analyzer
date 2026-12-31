"""PR #981 r4 tests: CR r3 Must-Fix D (D1-D4) & SA Decisions #1-#8 (offline)."""

from __future__ import annotations

import ast
import datetime as dt
import hashlib
import io
import json
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as ddl_builder  # noqa: E402
import p5_common as common  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import p5_wrap_receipt as wrap_receipt  # noqa: E402
import schema_logical  # noqa: E402

QUIET = {k: (lambda: 0) for k in fz.REQUIRED_WRITER_PROBES}


class _Resp:
    def __init__(self, payload: Any) -> None:
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def __enter__(self) -> "_Resp":
        return self

    def __exit__(self, *args: Any) -> None:
        return None


def _states() -> dict[str, str]:
    k = common.classify_freeze_targets(common.load_scheduler_jobs())
    states = {j: "ENABLED" for j in k["active_retention_jobs_10"] + k["write_schedulers"]}
    states.update({j: "PAUSED" for j in k["dormant_retention_jobs_8"]})
    return states


class _FakeQCtrl:
    queues = common.CLOUDFLARE_QUEUES_TO_PAUSE

    def __init__(self, *, backlog: int = 0) -> None:
        self.paused = {q: False for q in self.queues}
        self.backlog = backlog

    def pause_delivery(self, q: str) -> None:
        self.paused[q] = True

    def resume_delivery(self, q: str) -> None:
        self.paused[q] = False

    def read_delivery_status(self, q: str) -> dict[str, Any]:
        return {
            "queue_name": q,
            "delivery_paused": self.paused[q],
            "backlog_count": self.backlog,
            "dlq_name": common.CLOUDFLARE_QUEUE_DLQ_MAP[q],
            "dlq_backlog_count": 0,
        }


def _valid_prior_day_checks() -> dict[str, dict[str, Any]]:
    from p5_prior_day_health_check import REQUIRED_HEALTH_CHECKS

    return {k: {"ok": True} for k in REQUIRED_HEALTH_CHECKS}


def _build_all_valid_receipts(rdir: Path, *, git_sha: str | None = None) -> None:
    now_iso = common.utc_now_iso()
    sha = git_sha or common.git_head_sha()
    raw_bytes = b'{"ok":true}'
    raw_sha = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
    for name in ("scope_audit", "w5_parity", "prior_day", "w5_prev_day", "premarket_latency", "infra_prereqs"):
        (rdir / f"{name}_raw.json").write_bytes(raw_bytes)
    reg_raw_obj = {
        "ok": True,
        "errors": [],
        "inventory": {
            "by_domain": {
                d: {"effective_missing": 0, "locked_writes": 0, "missing": 0, "shared_missing": 0}
                for d in common.CUTOVER_DOMAIN_ORDER
            }
        },
    }
    reg_raw_bytes = json.dumps(reg_raw_obj).encode("utf-8")
    (rdir / "registry_raw.json").write_bytes(reg_raw_bytes)
    reg_raw_sha = "sha256:" + hashlib.sha256(reg_raw_bytes).hexdigest()
    env = {
        "git_sha": sha,
        "started_at": now_iso,
        "finished_at": now_iso,
        "target": "formal",
        "raw_output_sha256": raw_sha,
    }
    docs = {
        "export_import_receipt.json": {
            "schema_version": verify_cutover.EXPORT_IMPORT_SCHEMA_VERSION,
            "action": "apply",
            "status": "EXPORT_IMPORT_OK",
            "mode": "prod",
            "formal_db": "stockvision",
            "git_sha": sha,
            "completed_at_utc": now_iso,
            "changelog_triggers": {"ok": True},
            "is_trial": False,
            "working_set": {"total_bytes": 4096},
            "domain_timings": [
                {"domain": d, "verify_ok": True, "catalog_diff_count": 0, "data_mismatch_count": 0, "sequences_behind": []}
                for d in common.CUTOVER_DOMAIN_ORDER
            ],
        },
        "scope_audit_receipt.json": {
            **env,
            "schema_version": verify_cutover.SCOPE_AUDIT_SCHEMA_VERSION,
            "db_routing_scope_missing": 0,
        },
        "registry_receipt.json": {
            **env,
            "raw_output_sha256": reg_raw_sha,
            "schema_version": verify_cutover.REGISTRY_AUDIT_SCHEMA_VERSION,
            **reg_raw_obj,
        },
        "w5_parity_receipt.json": {
            **env,
            "schema_version": verify_cutover.W5_PARITY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2026-12-23", "2026-12-24", "2026-12-25"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "rollback_drill_receipt.json": {
            "schema_version": verify_cutover.ROLLBACK_SCHEMA_VERSION,
            "action": "apply",
            "domains": list(common.ROLLBACK_DOMAIN_ORDER),
            "status": "PASS",
            "git_sha": sha,
            "completed_at_utc": now_iso,
            "rollback_wall_clock_sec": 12.5,
            "extrapolated_full_day_sec": 420.0,
            "extrapolated_from_rows": 50000,
            "mutated_rows": 1200,
            "pre_flip_compare_requests": 300,
            "d1_batch_latency_source": "measured",
            "reconciliation_diff_count": 0,
        },
        "prior_day_receipt.json": {
            **env,
            "schema_version": verify_cutover.PRIOR_DAY_SCHEMA_VERSION,
            "trading_date": "2026-12-25",
            "verdict": "GO",
            "failures": 0,
            "checks": _valid_prior_day_checks(),
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
        },
        "w5_prev_day_receipt.json": {
            **env,
            "schema_version": verify_cutover.W5_PREV_DAY_SCHEMA_VERSION,
            "target": "local_replay",
            "trading_days": ["2026-12-25"],
            "unexplained_diffs": 0,
            "cutover_verdict": "GO",
            "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
            "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
        },
        "premarket_latency_receipt.json": {
            **env,
            "schema_version": verify_cutover.PREMARKET_LATENCY_SCHEMA_VERSION,
            "projected_finish_tw": "08:32",
            "deadline_tw": "08:45",
            "deadline_met": True,
        },
        "strict_precheck_receipt.json": {
            "schema_version": verify_cutover.STRICT_PRECHECK_SCHEMA_VERSION,
            "action": "apply",
            "target": "prod",
            "git_sha": sha,
            "evaluated_at_utc": now_iso,
            "domains": list(common.CUTOVER_DOMAIN_ORDER),
            "all_domain_keys_present": True,
            "strict_enableable": True,
        },
        "infra_prereqs_receipt.json": {
            **env,
            "schema_version": verify_cutover.PREREQ_CHECKS_SCHEMA_VERSION,
            "cloudsql_instance_ready": True,
            "cloudsql_deny_period_ok": True,
            "role_grants_verified": True,
            "controller_strict_env_enabled": True,
            "main_worker_hyperdrive_bound": True,
            "monitoring_worker_hyperdrive_bound": True,
            "pg_migrations_clean": True,
        },
    }
    for fname, obj in docs.items():
        (rdir / fname).write_text(json.dumps(obj), encoding="utf-8")


# ── D1: ops.scheduler_execution_tickets_v1 running within 20 min == 0 ──


def test_d1_worker_running_tickets_probe_d1_checks_20min_window_and_fails_closed() -> None:
    assert "worker_running_tickets" in fz.REQUIRED_WRITER_PROBES
    assert "modal_callbacks" not in fz.REQUIRED_WRITER_PROBES

    seen_bodies: list[dict[str, Any]] = []
    now = dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=dt.timezone.utc)

    def _opener_for(resp_payload: Any) -> Any:
        def _open(req: Any, timeout: int = 30) -> _Resp:
            seen_bodies.append(json.loads(req.data.decode("utf-8")))
            return _Resp(resp_payload)

        return _open

    cnt0 = fz.probe_worker_running_tickets_d1(
        account_id="a" * 32,
        api_token="tok",
        ops_database_id="ops-db-1",
        now_utc=now,
        opener=_opener_for({"success": True, "result": [{"results": [{"cnt": 0}], "success": True}]}),
    )
    assert cnt0 == 0
    assert seen_bodies[-1]["params"] == ["2027-01-09 01:40:00"]
    assert "scheduler_execution_tickets_v1" in seen_bodies[-1]["sql"]
    assert "status = 'running'" in seen_bodies[-1]["sql"]

    cnt2 = fz.probe_worker_running_tickets_d1(
        account_id="a" * 32,
        api_token="tok",
        ops_database_id="ops-db-1",
        now_utc=now,
        opener=_opener_for({"success": True, "result": [{"results": [{"cnt": 2}], "success": True}]}),
    )
    assert cnt2 == 2

    # Fail closed on missing creds, unsuccessful API, non-int count, or network error!
    with pytest.raises(fz.WriteFreezeProbeUnknownError):
        fz.probe_worker_running_tickets_d1(account_id="", api_token="", ops_database_id="ops-db-1")
    with pytest.raises(fz.WriteFreezeProbeUnknownError):
        fz.probe_worker_running_tickets_d1(
            account_id="a" * 32,
            api_token="tok",
            ops_database_id="ops-db-1",
            opener=_opener_for({"success": False, "result": []}),
        )
    with pytest.raises(fz.WriteFreezeProbeUnknownError):
        fz.probe_worker_running_tickets_d1(
            account_id="a" * 32,
            api_token="tok",
            ops_database_id="ops-db-1",
            opener=_opener_for({"success": True, "result": [{"results": [{"cnt": None}]}]}),
        )


# ── D2 + SA #4: Modal removed + static guard ensuring ml-service has ZERO direct DB writes ──


_DB_WRITE_SQL_RE = re.compile(
    r"\b(?:INSERT\s+INTO|UPDATE\s+[A-Za-z_\"']|DELETE\s+FROM|REPLACE\s+INTO|"
    r"CREATE\s+(?:TABLE|INDEX|TRIGGER|VIEW)|DROP\s+(?:TABLE|INDEX|TRIGGER|VIEW)|"
    r"ALTER\s+TABLE|TRUNCATE\s+TABLE)\b",
    re.IGNORECASE,
)
_DB_REFERENCE_RE = re.compile(r"\b(?:psycopg2?|asyncpg|pg8000|sqlite3|aiosqlite|d1_client)\b|/d1/database/")
_FORBIDDEN_DB_DRIVER_IMPORTS = {"psycopg", "psycopg2", "asyncpg", "pg8000", "sqlite3", "aiosqlite"}


def _scan_python_source_for_direct_db_writes(path: Path, source: str) -> list[str]:
    """Return violations if a production ml-service Python file performs any direct DB write."""
    violations: list[str] = []
    try:
        tree = ast.parse(source, filename=str(path))
    except SyntaxError:
        # ml-service runs 3.12 and vendors 3.12-only syntax; CI runs this suite on 3.11. A file that names no DB
        # driver, D1 client or D1 URL cannot write either.
        return [f"{path.name}:unparsed_db_reference:{m}" for m in _DB_REFERENCE_RE.findall(source)]
    uses_d1 = False
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root in _FORBIDDEN_DB_DRIVER_IMPORTS:
                    violations.append(f"{path.name}:forbidden_db_import:{alias.name}")
                if "d1_client" in alias.name:
                    uses_d1 = True
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            root = mod.split(".")[0]
            if root in _FORBIDDEN_DB_DRIVER_IMPORTS:
                violations.append(f"{path.name}:forbidden_db_import:{mod}")
            if "d1_client" in mod or any(a.name == "d1_client" for a in node.names):
                uses_d1 = True
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            val = node.value
            if "/d1/database/" in val and path.name != "d1_client.py":
                violations.append(f"{path.name}:direct_d1_url_outside_d1_client")
            if _DB_WRITE_SQL_RE.search(val):
                violations.append(f"{path.name}:sql_write_literal:{val.strip()[:80]}")
    # If a production file imports d1_client, every call must only read learning (no write helper / non-learning query).
    if uses_d1 and path.name != "d1_client.py":
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                fn_name = ""
                if isinstance(node.func, ast.Attribute):
                    fn_name = node.func.attr
                elif isinstance(node.func, ast.Name):
                    fn_name = node.func.id
                if fn_name in ("query_domain", "query", "query_database", "execute", "executescript"):
                    for arg in node.args:
                        if isinstance(arg, ast.Constant) and isinstance(arg.value, str) and _DB_WRITE_SQL_RE.search(arg.value):
                            violations.append(f"{path.name}:d1_write_call:{fn_name}")
    return violations


def test_sa4_ml_service_production_code_has_zero_direct_db_writes() -> None:
    """CR r3 SA #4: Production `ml-service/` must NEVER directly write to D1/PG/SQLite."""
    ml_dir = common.REPO_ROOT / "ml-service"
    assert ml_dir.is_dir()
    prod_files = [
        p
        for p in sorted(ml_dir.rglob("*.py"))
        if "tests" not in p.parts
        and not p.name.startswith("test_")
        and "scripts" not in p.parts  # offline replay CLI scripts are not Modal runtime
    ]
    assert len(prod_files) > 0
    all_violations: list[str] = []
    for p in prod_files:
        all_violations.extend(_scan_python_source_for_direct_db_writes(p, p.read_text(encoding="utf-8-sig")))
    assert all_violations == [], f"SA #4 violation: direct DB writes in ml-service prod code: {all_violations}"

    # Self-test: prove the guard turns RED if a direct DB write is introduced!
    bad_d1_write = _scan_python_source_for_direct_db_writes(
        Path("bad.py"), 'from app import d1_client\nd1_client.query_domain("market", "INSERT INTO stock_prices VALUES (1)")\n'
    )
    assert any("sql_write_literal" in v for v in bad_d1_write)
    unparsed = _scan_python_source_for_direct_db_writes(Path("new_syntax.py"), "import psycopg\n)\n")
    assert unparsed == ["new_syntax.py:unparsed_db_reference:psycopg"]
    bad_pg_import = _scan_python_source_for_direct_db_writes(Path("bad_pg.py"), "import psycopg\n")
    assert any("forbidden_db_import" in v for v in bad_pg_import)


def test_d2_sa4_prod_freeze_does_not_require_modal_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "a" * 32)
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "tok")
    monkeypatch.delenv("STOCKVISION_MODAL_STATUS_URL", raising=False)
    fz._preflight_prod_probe_config(
        admin_status_url="https://w.invalid/api/admin/trigger-health?fresh=1",
        controller_status_url="https://c.invalid/model-status?fresh=1",
        gateway_status_url="https://g.invalid/v1/write-freeze",
    )
    probes = fz.build_prod_writer_probes(
        admin_status_url="https://w.invalid/",
        controller_status_url="https://c.invalid/",
        gateway_status_url="https://g.invalid/",
    )
    assert set(probes.keys()) == set(fz.REQUIRED_WRITER_PROBES)


# ── SA #6: Pre-flag Cloudflare Queues empty check ──


def test_sa6_prod_freeze_refuses_before_writing_flag_when_queue_non_empty(tmp_path: Path) -> None:
    """SPEC §8.5 supersedes old §8.3 #6: non-empty queue is paused via pause-delivery (NOT rejected pre-flag),
    and freeze succeeds once delivery_paused is verified and active work == 0."""
    states = _states()
    kv: dict[str, str] = {}
    qctrl = _FakeQCtrl(backlog=3)
    rec = fz.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_put=kv.__setitem__,
        kv_get=kv.get,
        writer_probes={**QUIET, "cloudflare_queues": lambda: 3},
        queue_delivery_controller=qctrl,
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        sleeper=lambda _s: None,
        out_path=tmp_path / "f.json",
    )
    assert rec["status"] == "FROZEN_OK"
    assert rec["queue_delivery"]["delivery_paused_verified"] is True
    assert all(qctrl.paused.values())
    assert rec["queue_delivery"]["pre_pause_backlog"]["stockvision-update-queue"] == 3


# ── D3: All 48 indexed dated tables use B-tree index SEARCH (0 table scans!) ──


def test_d3_all_48_indexed_dated_tables_use_index_search_for_range_and_recent_dates() -> None:
    exclusions = ddl_builder.load_exclusions()
    indexed_checked = 0
    for dom in ("core", "market", "research", "ops"):
        sql_path = common.REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql"
        conn = sqlite3.connect(":memory:")
        conn.executescript(sql_path.read_text(encoding="utf-8"))
        logical = schema_logical.extract_logical_from_repo(dom, rev="HEAD")
        leading = backfill._leading_indexed_columns_by_table(logical)
        for tmeta in logical.get("tables", []):
            tname = str(tmeta["name"])
            if ddl_builder.is_excluded_table(dom, tname, exclusions) or common.is_excluded_backfill_table(tname):
                continue
            dcol = backfill._detect_date_column([str(c["name"]) for c in tmeta["columns"]])
            if not dcol or dcol not in leading.get(tname, set()):
                continue
            indexed_checked += 1
            q_tbl, q_col = common.qident(tname), common.qident(dcol)
            p_range = " | ".join(
                str(r[3])
                for r in conn.execute(
                    f"EXPLAIN QUERY PLAN SELECT * FROM {q_tbl} WHERE {q_col} >= ? AND {q_col} < ?",
                    ("2027-01-05", "2027-01-06"),
                ).fetchall()
            )
            assert "SEARCH " in p_range and "USING " in p_range, f"{dom}.{tname} range did not use index: {p_range}"
            p_seek = " | ".join(
                str(r[3])
                for r in conn.execute(
                    f"EXPLAIN QUERY PLAN SELECT {q_col} FROM {q_tbl} "
                    f"WHERE {q_col} >= '1900-01-01' AND {q_col} < ? ORDER BY {q_col} DESC LIMIT 1",
                    ("2027-01-12",),
                ).fetchall()
            )
            assert "SEARCH " in p_seek and "USING " in p_seek and "TEMP B-TREE" not in p_seek, (
                f"{dom}.{tname} recent-date seek did not use index: {p_seek}"
            )
        conn.close()
    # CR r7 E8: 47 indexed dated tables on int/cloudsql-1231 (after research.debate_ab_log removal; 48 before merge).
    research_sql = (common.REPO_ROOT / "worker" / "domain-schemas" / "research.sql").read_text(encoding="utf-8")
    expected_indexed = 48 if "debate_ab_log" in research_sql else 47
    assert indexed_checked == expected_indexed


def test_d3_iso_date_intervals_merges_contiguous_days() -> None:
    assert backfill._iso_date_intervals(["2027-01-11", "2027-01-05", "2027-01-06", "2027-01-08", "2027-01-07"]) == [
        ("2027-01-05", "2027-01-09"),
        ("2027-01-11", "2027-01-12"),
    ]


# ── D4 + SA #7: 0005 migration header is destructive ──


def test_d4_sa7_changelog_migration_header_is_destructive() -> None:
    lines = common.CHANGELOG_MIGRATION_PATH.read_text(encoding="utf-8").splitlines()[:5]
    assert "-- pg-migrate: kind=destructive" in lines
    assert "-- pg-migrate: tx=on" in lines
    assert "-- pg-migrate: baseline=run" in lines


# ── SA #1: Per-receipt allowed_targets + mandatory database_name for trial ──


def test_sa1_trial_target_with_database_name_allowed_only_for_premarket(tmp_path: Path) -> None:
    schemas = verify_cutover.load_external_receipt_schemas()["receipts"]
    assert schemas["w5_parity_receipt"]["allowed_targets"] == ["local_replay"]
    assert schemas["premarket_latency_receipt"]["allowed_targets"] == ["trial", "formal"]
    for formal_only in ("scope_audit_receipt", "registry_receipt", "prior_day_receipt", "infra_prereqs_receipt"):
        assert schemas[formal_only]["allowed_targets"] == ["formal"]

    rdir = tmp_path / "r"
    rdir.mkdir()
    _build_all_valid_receipts(rdir)
    # Switch premarket_latency to target=trial WITH database_name -> GO!
    p = rdir / "premarket_latency_receipt.json"
    d = json.loads(p.read_text(encoding="utf-8"))
    d["target"] = "trial"
    d["database_name"] = "sv_trial_20270102"
    p.write_text(json.dumps(d), encoding="utf-8")
    ev = verify_cutover.load_evidence_from_raw_receipts(
        export_import_receipt_path=rdir / "export_import_receipt.json",
        scope_audit_receipt_path=rdir / "scope_audit_receipt.json",
        registry_receipt_path=rdir / "registry_receipt.json",
        w5_parity_receipt_path=rdir / "w5_parity_receipt.json",
        rollback_drill_receipt_path=rdir / "rollback_drill_receipt.json",
        prior_day_receipt_path=rdir / "prior_day_receipt.json",
        w5_prev_day_receipt_path=rdir / "w5_prev_day_receipt.json",
        premarket_latency_receipt_path=rdir / "premarket_latency_receipt.json",
        strict_precheck_receipt_path=rdir / "strict_precheck_receipt.json",
        infra_prereqs_receipt_path=rdir / "infra_prereqs_receipt.json",
    )
    rep = verify_cutover.evaluate_cutover_gates(evidence=ev, require_raw_receipts=True)
    assert rep["verdict"] == "GO", rep

    # No name, or a name that is not a trial DB -> NO_GO!
    for db_name, code in ((None, "missing_database_name"), ("stockvision", "database_name_not_trial"), ("sv_test_x", "database_name_not_trial")):
        p.write_text(json.dumps({**d, "database_name": db_name}), encoding="utf-8")
        ev2 = verify_cutover.load_evidence_from_raw_receipts(premarket_latency_receipt_path=p)
        gate2 = verify_cutover.evaluate_cutover_gates(evidence=ev2, require_raw_receipts=True)["gates"]["premarket_latency_budget"]
        assert gate2["ok"] is False
        assert code in gate2["provenance_problems"]

    # Formal-only receipt with target=trial + database_name -> STILL NO_GO!
    p_scope = rdir / "scope_audit_receipt.json"
    d_scope = json.loads(p_scope.read_text(encoding="utf-8"))
    d_scope["target"] = "trial"
    d_scope["database_name"] = "sv_trial_20270102"
    p_scope.write_text(json.dumps(d_scope), encoding="utf-8")
    ev3 = verify_cutover.load_evidence_from_raw_receipts(scope_audit_receipt_path=p_scope)
    rep3 = verify_cutover.evaluate_cutover_gates(evidence=ev3, require_raw_receipts=True)
    assert rep3["gates"]["db_routing_scope_missing"]["ok"] is False
    assert "non_formal_target" in rep3["gates"]["db_routing_scope_missing"]["provenance_problems"]


# ── SA #2: Semantic git_sha diff freshness ──


def test_sa2_semantic_git_sha_freshness_allows_irrelevant_changes_blocks_sensitive_and_fails_closed(tmp_path: Path) -> None:
    older_sha = "1" * 40
    rdir = tmp_path / "r"
    rdir.mkdir()
    _build_all_valid_receipts(rdir, git_sha=older_sha)
    ev = verify_cutover.load_evidence_from_raw_receipts(
        export_import_receipt_path=rdir / "export_import_receipt.json",
        scope_audit_receipt_path=rdir / "scope_audit_receipt.json",
        registry_receipt_path=rdir / "registry_receipt.json",
        w5_parity_receipt_path=rdir / "w5_parity_receipt.json",
        rollback_drill_receipt_path=rdir / "rollback_drill_receipt.json",
        prior_day_receipt_path=rdir / "prior_day_receipt.json",
        w5_prev_day_receipt_path=rdir / "w5_prev_day_receipt.json",
        premarket_latency_receipt_path=rdir / "premarket_latency_receipt.json",
        strict_precheck_receipt_path=rdir / "strict_precheck_receipt.json",
        infra_prereqs_receipt_path=rdir / "infra_prereqs_receipt.json",
    )

    # 1) Only unrelated docs/frontend/tests changed -> GO!
    rep_ok = verify_cutover.evaluate_cutover_gates(
        evidence=ev,
        require_raw_receipts=True,
        diff_files_fn=lambda _a, _b: ["README.md", "frontend/src/App.tsx", "worker/src/lib/foo.test.ts"],
    )
    assert rep_ok["verdict"] == "GO", rep_ok

    # 2) Sensitive PG/adapter/sv_compat/writer file changed -> NO_GO + exact file listed!
    sensitive = ["README.md", "scripts/cloudsql/pg_migrations/sv_compat/0005_p5_cutover_changelog_triggers.sql", "worker/src/lib/dbAdapter.ts"]
    rep_bad = verify_cutover.evaluate_cutover_gates(
        evidence=ev,
        require_raw_receipts=True,
        diff_files_fn=lambda _a, _b: sensitive,
    )
    assert rep_bad["verdict"] == "NO_GO"
    g_w5 = rep_bad["gates"]["w5_e2e_parity_3day"]
    assert g_w5["ok"] is False
    assert "git_sha_relevant_files_changed" in g_w5["provenance_problems"]
    assert g_w5["changed_relevant_files"] == [
        "scripts/cloudsql/pg_migrations/sv_compat/0005_p5_cutover_changelog_triggers.sql",
        "worker/src/lib/dbAdapter.ts",
    ]

    # 3) Diff cannot be computed -> FAIL CLOSED!
    def _boom(_a: str, _b: str) -> list[str]:
        raise RuntimeError("shallow clone missing commit")

    rep_err = verify_cutover.evaluate_cutover_gates(evidence=ev, require_raw_receipts=True, diff_files_fn=_boom)
    assert rep_err["verdict"] == "NO_GO"
    assert "git_sha_diff_unavailable" in rep_err["gates"]["w5_e2e_parity_3day"]["provenance_problems"]


# ── SA #8: p5_wrap_receipt.py wrapper tool ──


def test_sa8_wrap_receipt_computes_sha_pairs_raw_and_passes_verifier(tmp_path: Path) -> None:
    now = common.utc_now_iso()
    src_dir = tmp_path / "raw_inputs"
    out_dir = tmp_path / "receipts"
    src_dir.mkdir()
    out_dir.mkdir()

    raw_w5 = src_dir / "upstream_w5_output.json"
    raw_w5.write_text(
        json.dumps(
            {
                "trading_days": ["2026-12-23", "2026-12-24", "2026-12-25"],
                "unexplained_diffs": 0,
                "cutover_verdict": "GO",
                "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
                "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
            }
        ),
        encoding="utf-8",
    )
    rc = wrap_receipt.main(
        [
            "--kind",
            "w5_parity_receipt",
            "--raw-file",
            str(raw_w5),
            "--started-at",
            now,
            "--finished-at",
            now,
            "--target",
            "local_replay",
            "--git-sha",
            common.git_head_sha(),
            "--out-dir",
            str(out_dir),
        ]
    )
    assert rc == 0
    rec_path = out_dir / "w5_parity_receipt.json"
    raw_pair = out_dir / "w5_parity_raw.json"
    assert rec_path.is_file() and raw_pair.is_file()
    ev = verify_cutover.load_evidence_from_raw_receipts(w5_parity_receipt_path=rec_path)
    gate = verify_cutover.evaluate_cutover_gates(evidence=ev, require_raw_receipts=True)["gates"]["w5_e2e_parity_3day"]
    assert gate["ok"] is True, gate

    # Refuses missing required payload fields or invalid target (trial on scope_audit)
    raw_scope = src_dir / "scope_out.json"
    raw_scope.write_text('{"db_routing_scope_missing": 0}', encoding="utf-8")
    assert (
        wrap_receipt.main(
            [
                "--kind",
                "scope_audit_receipt",
                "--raw-file",
                str(raw_scope),
                "--started-at",
                now,
                "--finished-at",
                now,
                "--target",
                "trial",
                "--git-sha",
                common.git_head_sha(),
                "--out-dir",
                str(out_dir),
            ]
        )
        == 2
    )

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
