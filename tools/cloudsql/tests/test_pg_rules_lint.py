#!/usr/bin/env python3
"""End-to-end CLI, unit, exemption, CI-diff, and rule-disable mutation tests for tools/cloudsql/pg_rules_lint.py (Card #984)."""
from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
TOOLS_CLOUDSQL_DIR = REPO_ROOT / "tools" / "cloudsql"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(TOOLS_CLOUDSQL_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import pg_rules_lint as lint  # noqa: E402


MINI_DOMAIN_SCHEMA_SQL = """
CREATE TABLE predictions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_id INTEGER NOT NULL,
    model_name TEXT NOT NULL,
    prediction_date TEXT NOT NULL,
    generated_at TEXT,
    forecast_data TEXT
);
CREATE TABLE paper_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE canonical_regime_context_daily (
    date TEXT NOT NULL,
    dataset TEXT NOT NULL,
    field TEXT NOT NULL,
    category TEXT NOT NULL,
    source TEXT NOT NULL,
    value REAL,
    PRIMARY KEY (date, dataset, field, category, source)
);
CREATE TABLE strategy_decision_log (
    decision_id TEXT PRIMARY KEY,
    date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    evidence_json TEXT,
    score REAL
);
CREATE UNIQUE INDEX idx_sdl_key ON strategy_decision_log (date, symbol, strategy_id, strategy_version);
CREATE TABLE chat_sessions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL,
    stock_id INTEGER,
    title TEXT
);
CREATE TABLE chat_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL
);
CREATE TABLE news (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_id INTEGER,
    url TEXT,
    title TEXT,
    published_at TEXT,
    created_at TEXT
);
CREATE TABLE broker_execution_legs (
    leg_id TEXT PRIMARY KEY,
    filled_shares INTEGER NOT NULL DEFAULT 0,
    bonus_shares INTEGER
);
CREATE TABLE paired_nav_frozen_manifests_v1 (
    snapshot_id TEXT PRIMARY KEY,
    signal_date TEXT NOT NULL
);
CREATE TABLE risk_audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT
);
"""


def _run_main_json(argv: list[str]) -> tuple[int, dict, str]:
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        rc = lint.main(argv)
    out = stdout_buf.getvalue().strip()
    err = stderr_buf.getvalue().strip()
    data = json.loads(out) if out.startswith("{") else {}
    return rc, data, err


def _init_mini_repo(
    root: Path,
    *,
    ts_files: dict[str, str] | None = None,
    py_files: dict[str, str] | None = None,
    catalog_entries: list[dict[str, str]] | None = None,
    inventory_statements: list[dict] | None = None,
    write_locks: list[dict] | None = None,
    exemptions: list[dict] | None = None,
    with_git: bool = False,
    base_has_tool: bool = True,
) -> Path:
    (root / "worker" / "domain-schemas").mkdir(parents=True, exist_ok=True)
    for dom in ("core", "execution", "learning", "market", "ops", "paper", "research"):
        content = MINI_DOMAIN_SCHEMA_SQL if dom == "learning" else ""
        (root / "worker" / "domain-schemas" / f"{dom}.sql").write_text(content, encoding="utf-8")
    (root / "worker" / "src" / "lib").mkdir(parents=True, exist_ok=True)
    (root / "ml-controller" / "services").mkdir(parents=True, exist_ok=True)
    (root / "scripts" / "cloudsql").mkdir(parents=True, exist_ok=True)
    (root / "tools" / "cloudsql").mkdir(parents=True, exist_ok=True)

    for rel, content in (ts_files or {}).items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")
    for rel, content in (py_files or {}).items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")

    # Write a real catalog module auto-discovered by `--catalog all`
    entries = catalog_entries or []
    cat_src = [
        "from dataclasses import dataclass",
        "from pathlib import Path",
        "@dataclass(frozen=True)",
        "class MiniDualSql:",
        "    statement_key: str",
        "    file: str",
        "    function: str",
        "    domain: str",
        "    direction: str",
        "    d1_sql: str",
        "    pg_sql: str",
        f"ENTRIES = {entries!r}",
        "def load_all_mini_dual_sql(repo_root: Path):",
        "    return {e['statement_key']: MiniDualSql(**e) for e in ENTRIES}",
    ]
    (root / "scripts" / "cloudsql" / "mini_test_sql_catalog.py").write_text("\n".join(cat_src) + "\n", encoding="utf-8")

    inv_doc = {
        "schema_version": "stockvision-sql-inventory-v1",
        "statements": inventory_statements or [],
    }
    (root / "scripts" / "cloudsql" / "all_sql_inventory.json").write_text(
        json.dumps(inv_doc, indent=2), encoding="utf-8"
    )
    locks_doc = {
        "schema_version": "stockvision-cloudsql-write-locks-v1",
        "rules": write_locks or [],
    }
    (root / "scripts" / "cloudsql" / "sql_write_locks.json").write_text(
        json.dumps(locks_doc, indent=2), encoding="utf-8"
    )
    if base_has_tool:
        (root / "tools" / "cloudsql" / "pg_rules_lint.py").write_text("# marker: base already enforces the lint\n", encoding="utf-8")
    exempt_doc = {
        "schema_version": lint.EXEMPT_SCHEMA_VERSION,
        "exemptions": exemptions or [],
    }
    (root / "tools" / "cloudsql" / "pg_rules_exempt.json").write_text(
        json.dumps(exempt_doc, indent=2), encoding="utf-8"
    )

    if with_git:
        subprocess.run(["git", "-C", str(root), "init", "-q", "-b", "main"], check=True)
        subprocess.run(["git", "-C", str(root), "config", "user.email", "test@local"], check=True)
        subprocess.run(["git", "-C", str(root), "config", "user.name", "test"], check=True)
        subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "init"], check=True)
    return root


class TestPgRulesLintAllRulesEndToEnd(unittest.TestCase):
    """Test every rule PG001..PG011 through real `main()` CLI with >=1 red negative & >=1 green positive."""

    def _build_fixture_for_rule(self, root: Path, rule: str, positive: bool) -> list[str]:
        """Build a real mini-repo triggering (or cleanly passing) `rule` via `main()` CLI."""
        base_args = [
            "--repo-root",
            str(root),
            "--dialect",
            "pg",
            "--catalog",
            "all",
            "--check-locks",
            "--allow-unused-exemptions",
            "--fail-on-pg-errors",
            "--json",
        ]

        if rule == "PG001":
            pg_sql = (
                "WITH src AS MATERIALIZED ("
                "  SELECT id, (forecast_data::jsonb) AS v FROM learning.predictions WHERE id = $1"
                ") SELECT v->>'a', v->>'b' FROM src"
                if positive
                else "SELECT (forecast_data::jsonb)->>'a', (forecast_data::jsonb)->>'b' "
                "FROM learning.predictions WHERE (forecast_data::jsonb)->>'c' = $1"
            )
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/p1.ts": f"export const Q_PG = `{pg_sql}`;\n"},
                catalog_entries=[
                    {
                        "statement_key": "learning:read:0000000000000001",
                        "file": "worker/src/lib/p1.ts",
                        "function": "q",
                        "domain": "learning",
                        "direction": "read",
                        "d1_sql": "SELECT forecast_data FROM predictions WHERE id = ?",
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG002":
            pg_sql = (
                "SELECT sv_compat.json_extract(forecast_data, '$.a'), sv_compat.group_concat(model_name, ',') "
                "FROM learning.predictions WHERE sv_compat.json_valid(forecast_data) "
                "AND sv_compat.julianday(generated_at) < sv_compat.julianday($1) GROUP BY id ORDER BY id ASC"
                if positive
                else "SELECT json_extract(forecast_data, '$.a') FROM learning.predictions "
                "WHERE json_valid(forecast_data) AND id = $1"
            )
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/p2.ts": f"export const Q_PG = `{pg_sql}`;\n"},
            )
            return base_args

        if rule == "PG003":
            ts_src = (
                "export const T = \"SET LOCAL lock_timeout = '5s'\";\n"
                "export const L = \"SELECT pg_advisory_xact_lock(hashtextextended('k:' || $1::text, 0))\";\n"
                if positive
                else "export const L = \"SELECT pg_advisory_xact_lock(hashtextextended('k:' || $1::text, 0))\";\n"
            )
            _init_mini_repo(root, ts_files={"worker/src/lib/p3.ts": ts_src})
            return base_args

        if rule == "PG004":
            pg_sql = (
                "UPDATE learning.strategy_decision_log "
                "SET evidence_json = sv_compat.json_patch(evidence_json, $1) WHERE decision_id = $2"
                if positive
                else "UPDATE learning.strategy_decision_log "
                "SET evidence_json = (evidence_json::jsonb || $1::jsonb)::text WHERE decision_id = $2"
            )
            _init_mini_repo(
                root,
                catalog_entries=[
                    {
                        "statement_key": "learning:write:0000000000000004",
                        "file": "worker/src/lib/p4.ts",
                        "function": "patchEvidence",
                        "domain": "learning",
                        "direction": "write",
                        "d1_sql": "UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, ?) WHERE decision_id = ?",
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG005":
            # Exact PR #929 r1 pattern: TS route handler reads `result.meta?.last_row_id`
            ts_src = (
                "chat.post('/sessions', async (c) => {\n"
                "  const result = await db.prepare(\n"
                "    `INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?,?,?)`\n"
                "  ).bind(userId, stockId, title).run()\n"
                "  return c.json({ id: result.meta?.last_row_id })\n"
                "})\n"
            )
            pg_sql = (
                "INSERT INTO learning.chat_sessions (user_id, stock_id, title) VALUES ($1, $2, $3) RETURNING id"
                if positive
                else "INSERT INTO learning.chat_sessions (user_id, stock_id, title) VALUES ($1, $2, $3)"
            )
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/chat.ts": ts_src},
                catalog_entries=[
                    {
                        "statement_key": "core:write:0000000000000005",
                        "file": "worker/src/lib/chat.ts",
                        "function": "createSession",
                        "domain": "core",
                        "direction": "write",
                        "d1_sql": "INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?,?,?)",
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG006":
            pg_sql = (
                "SELECT stock_id, model_name FROM learning.predictions "
                "WHERE prediction_date = $1 ORDER BY stock_id ASC, model_name ASC, generated_at DESC NULLS LAST, id DESC"
                if positive
                else "SELECT stock_id, model_name FROM learning.predictions "
                "WHERE prediction_date = $1 ORDER BY stock_id ASC, model_name ASC"
            )
            _init_mini_repo(
                root,
                catalog_entries=[
                    {
                        "statement_key": "learning:read:0000000000000006",
                        "file": "worker/src/lib/p6.ts",
                        "function": "perModelPreds",
                        "domain": "learning",
                        "direction": "read",
                        "d1_sql": "SELECT stock_id, model_name FROM predictions WHERE prediction_date = ? ORDER BY stock_id, model_name",
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG007":
            # Claude CR exact nested example: `MAX(0, COALESCE(a, b))` where `b` is nullable
            d1_sql = "UPDATE broker_execution_legs SET bonus_shares = MAX(0, COALESCE(bonus_shares, ?)) WHERE leg_id = ?"
            pg_sql = (
                "UPDATE learning.broker_execution_legs SET bonus_shares = "
                "CASE WHEN COALESCE(bonus_shares, $1::bigint) IS NULL THEN NULL "
                "ELSE GREATEST(0, COALESCE(bonus_shares, $1::bigint)) END WHERE leg_id = $2"
                if positive
                else "UPDATE learning.broker_execution_legs SET bonus_shares = GREATEST(0, COALESCE(bonus_shares, $1::bigint)) WHERE leg_id = $2"
            )
            _init_mini_repo(
                root,
                catalog_entries=[
                    {
                        "statement_key": "execution:write:0000000000000007",
                        "file": "worker/src/lib/p7.ts",
                        "function": "updateBonus",
                        "domain": "execution",
                        "direction": "write",
                        "d1_sql": d1_sql,
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG008":
            # Exact PR #929 r1 newsBuzz.ts bug (`sv_compat.julianday(sv_compat.sqlite_datetime(...))`)
            d1_sql = (
                "SELECT id, title FROM news WHERE published_at >= date(?, '-2 days') "
                "AND julianday(published_at) >= julianday(?, '-1 day') ORDER BY id DESC LIMIT 500"
            )
            pg_sql = (
                "SELECT id, title FROM learning.news WHERE published_at >= left(sv_compat.sqlite_datetime($1, '-2 days'), 10) "
                "AND sv_compat.julianday(published_at) >= sv_compat.julianday($2) - 1 ORDER BY id DESC LIMIT 500"
                if positive
                else "SELECT id, title FROM learning.news "
                "WHERE sv_compat.julianday(published_at) >= sv_compat.julianday(sv_compat.sqlite_datetime($1, '-1 day')) "
                "ORDER BY id DESC LIMIT 500"
            )
            _init_mini_repo(
                root,
                catalog_entries=[
                    {
                        "statement_key": "market:read:0000000000000008",
                        "file": "worker/src/lib/newsBuzz.ts",
                        "function": "detectNewsBuzz",
                        "domain": "market",
                        "direction": "read",
                        "d1_sql": d1_sql,
                        "pg_sql": pg_sql,
                    }
                ],
            )
            return base_args

        if rule == "PG009":
            # Exact PR #935 r2 F1 inventory asymmetry on paired_nav_frozen_manifests_v1
            second_lock = (
                "pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))"
                if positive
                else "single_row"
            )
            _init_mini_repo(
                root,
                inventory_statements=[
                    {
                        "statement_key": "learning:write:0000000000000901",
                        "file": "ml-controller/services/paired_nav_journal.py",
                        "function": "freeze_manifest",
                        "direction": "write",
                        "verb": "INSERT",
                        "tables": ["paired_nav_frozen_manifests_v1"],
                        "dynamic": False,
                        "lock": "pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))",
                    },
                    {
                        "statement_key": "learning:write:0000000000000902",
                        "file": "ml-controller/services/learning_write_outbox.py",
                        "function": "_replay_allocation_context_projection",
                        "direction": "write",
                        "verb": "INSERT",
                        "tables": ["paired_nav_frozen_manifests_v1"],
                        "dynamic": False,
                        "lock": second_lock,
                    },
                ],
            )
            return base_args

        if rule == "PG010":
            pg_sql = (
                "SELECT id FROM learning.predictions WHERE id = $1"
                if positive
                else "SELECT id FROM learning.predictions WHERE id = $1; CREATE TABLE learning.tmp_bad (id INT)"
            )
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/p10.ts": f"export const Q_PG = `{pg_sql}`;\n"},
            )
            return base_args

        if rule == "PG011":
            # Real git repo where `main` changed D1 SQL after branch forked (exact PR #930 r1 F3)
            old_ts = (
                "export async function listReady(db: any) {\n"
                "  return db.prepare(`SELECT DISTINCT id FROM predictions WHERE stock_id IN (SELECT value FROM json_each(?))`).all()\n"
                "}\n"
            )
            new_main_ts = (
                "export async function listReady(db: any, ph: string) {\n"
                "  return db.prepare(`SELECT DISTINCT id FROM predictions WHERE stock_id IN (${ph})`).all()\n"
                "}\n"
            )
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/p11.ts": old_ts},
                catalog_entries=[
                    {
                        "statement_key": "learning:read:0000000000000011",
                        "file": "worker/src/lib/p11.ts",
                        "function": "listReady",
                        "domain": "learning",
                        "direction": "read",
                        "d1_sql": (
                            "SELECT DISTINCT id FROM predictions WHERE stock_id IN (?, ?)"
                            if positive
                            else "SELECT DISTINCT id FROM predictions WHERE stock_id IN (SELECT value FROM json_each(?))"
                        ),
                        "pg_sql": "SELECT DISTINCT id FROM learning.predictions WHERE stock_id = ANY($1::bigint[]) ORDER BY id ASC",
                    }
                ],
                with_git=True,
            )
            if positive:
                # Update working tree & main so D1 SQL matches main (no drift!)
                (root / "worker/src/lib/p11.ts").write_text(new_main_ts, encoding="utf-8")
                subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
                subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "sync"], check=True)
            else:
                # Create feature branch at old commit, then advance `main` with new D1 SQL!
                subprocess.run(["git", "-C", str(root), "checkout", "-q", "-b", "feature"], check=True)
                subprocess.run(["git", "-C", str(root), "checkout", "-q", "main"], check=True)
                (root / "worker/src/lib/p11.ts").write_text(new_main_ts, encoding="utf-8")
                subprocess.run(["git", "-C", str(root), "add", "worker/src/lib/p11.ts"], check=True)
                subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "main moved"], check=True)
                subprocess.run(["git", "-C", str(root), "checkout", "-q", "feature"], check=True)
            return base_args + ["--check-main-drift", "--main-ref", "main"]

        raise AssertionError(f"Unhandled rule {rule}")

    def test_01_every_rule_catches_negative_and_passes_positive_via_main(self) -> None:
        """Proof 1 + F1 + F2: every rule PG001..PG011 fails on real negative and passes on valid positive via main()."""
        for rule in lint.ALL_RULE_IDS:
            with self.subTest(rule=rule, case="negative"):
                with tempfile.TemporaryDirectory() as td:
                    argv = self._build_fixture_for_rule(Path(td), rule, positive=False)
                    rc, data, err = _run_main_json(argv)
                    self.assertEqual(rc, 1, f"{rule} negative should exit 1; err={err}; data={data}")
                    found_rules = {f["rule"] for f in data.get("findings", [])}
                    self.assertIn(rule, found_rules, f"{rule} missing from findings: {data}")
            with self.subTest(rule=rule, case="positive"):
                with tempfile.TemporaryDirectory() as td:
                    argv = self._build_fixture_for_rule(Path(td), rule, positive=True)
                    rc, data, err = _run_main_json(argv)
                    self.assertEqual(rc, 0, f"{rule} positive should exit 0; err={err}; data={data}")
                    self.assertEqual(data.get("findings", []), [], f"{rule} positive had false positives: {data}")

    def test_02_rule_disable_mutation_turns_every_rule_test_red(self) -> None:
        """Proof 3: disabling ANY rule PG001..PG011 causes its negative detector assertion to turn RED."""
        for rule in lint.ALL_RULE_IDS:
            with self.subTest(disabled_rule=rule):
                with tempfile.TemporaryDirectory() as td:
                    argv = self._build_fixture_for_rule(Path(td), rule, positive=False)
                    # Enabled -> MUST catch `rule` (GREEN)
                    rc_on, data_on, _ = _run_main_json(argv)
                    self.assertEqual(rc_on, 1)
                    self.assertIn(rule, {f["rule"] for f in data_on.get("findings", [])})
                    # Disabled -> MUST miss `rule` (proving disabling turns the rule's check RED!)
                    rc_off, data_off, _ = _run_main_json(argv + ["--disable-rule", rule])
                    self.assertNotIn(
                        rule,
                        {f["rule"] for f in data_off.get("findings", [])},
                        f"Disabling {rule} still emitted {rule}!",
                    )
                    self.assertEqual(rc_off, 0, f"Disabling {rule} should stop catching {rule}: {data_off}")

    def test_03_pg005_python_lastrowid_and_sibling_ts_handler_isolation(self) -> None:
        """PG005 auto-detects Python `.lastrowid` AND does not bleed across sibling TS route handlers."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            py_src = (
                "def create_session(conn, uid):\n"
                "    cur = conn.execute('INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?, ?, ?)', (uid, 1, 'hi'))\n"
                "    return cur.lastrowid\n"
            )
            ts_src = (
                "chat.post('/sessions', async (c) => {\n"
                "  const res = await db.prepare('INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?,?,?)').bind(1,2,3).run()\n"
                "  return c.json({ id: res.meta?.last_row_id })\n"
                "})\n"
                "chat.post('/sessions/:id/messages', async (c) => {\n"
                "  await db.prepare('INSERT INTO chat_messages (session_id, role, content) VALUES (?,?,?)').bind(1,'u','hi').run()\n"
                "  return c.json({ ok: true })\n"
                "})\n"
            )
            _init_mini_repo(
                root,
                py_files={"ml-controller/services/chat_svc.py": py_src},
                ts_files={"worker/src/lib/chat_routes.ts": ts_src},
                catalog_entries=[
                    {
                        "statement_key": "core:write:0000000000000501",
                        "file": "ml-controller/services/chat_svc.py",
                        "function": "create_session",
                        "domain": "core",
                        "direction": "write",
                        "d1_sql": "INSERT INTO chat_sessions (user_id, stock_id, title) VALUES (?, ?, ?)",
                        "pg_sql": "INSERT INTO learning.chat_sessions (user_id, stock_id, title) VALUES ($1, $2, $3)",
                    },
                    {
                        "statement_key": "core:write:0000000000000502",
                        "file": "worker/src/lib/chat_routes.ts",
                        "function": "postMessage",
                        "domain": "core",
                        "direction": "write",
                        "d1_sql": "INSERT INTO chat_messages (session_id, role, content) VALUES (?,?,?)",
                        "pg_sql": "INSERT INTO learning.chat_messages (session_id, role, content) VALUES ($1, $2, $3)",
                    },
                ],
            )
            rc, data, _ = _run_main_json(
                ["--repo-root", str(root), "--dialect", "pg", "--catalog", "all", "--rule", "PG005", "--fail-on-pg-errors", "--json"]
            )
            self.assertEqual(rc, 1)
            keys = [f["statement_key"] for f in data["findings"]]
            self.assertEqual(keys, ["core:write:0000000000000501"])

    def test_04_pg006_per_clause_and_partition_by_subtraction_and_multi_orderby(self) -> None:
        """PG006 checks each ORDER BY clause separately and subtracts PARTITION BY from composite unique keys."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Good: WHERE date = $1 + PARTITION BY symbol + ORDER BY strategy_id, strategy_version covers UNIQUE(date, symbol, strategy_id, strategy_version)
            good_rn = (
                "WITH r AS ("
                "  SELECT decision_id, symbol, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY score DESC, strategy_id ASC, strategy_version ASC) AS rn "
                "  FROM learning.strategy_decision_log WHERE date = $1"
                ") SELECT decision_id, symbol FROM r WHERE rn = 1 ORDER BY symbol ASC"
            )
            # Bad: CTE ROW_NUMBER drops strategy_version, even though outer ORDER BY has decision_id!
            bad_cte_rn = (
                "WITH r AS ("
                "  SELECT decision_id, symbol, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY score DESC, strategy_id ASC) AS rn "
                "  FROM learning.strategy_decision_log WHERE date = $1"
                ") SELECT decision_id, symbol FROM r WHERE rn = 1 ORDER BY decision_id ASC"
            )
            # Bad: canonical_regime_context_daily PK is (date, dataset, field, category, source); ORDER BY date DESC LIMIT 720 misses 4 PK cols
            bad_regime = (
                "SELECT date, dataset, field, category, source FROM learning.canonical_regime_context_daily "
                "ORDER BY date DESC LIMIT 720"
            )
            _init_mini_repo(
                root,
                catalog_entries=[
                    {
                        "statement_key": "learning:read:0000000000000601",
                        "file": "worker/src/lib/p6.ts",
                        "function": "goodRn",
                        "domain": "learning",
                        "direction": "read",
                        "d1_sql": "SELECT decision_id FROM strategy_decision_log",
                        "pg_sql": good_rn,
                    },
                    {
                        "statement_key": "learning:read:0000000000000602",
                        "file": "worker/src/lib/p6.ts",
                        "function": "badCteRn",
                        "domain": "learning",
                        "direction": "read",
                        "d1_sql": "SELECT decision_id FROM strategy_decision_log",
                        "pg_sql": bad_cte_rn,
                    },
                    {
                        "statement_key": "market:read:0000000000000603",
                        "file": "worker/src/lib/p6.ts",
                        "function": "badRegime",
                        "domain": "market",
                        "direction": "read",
                        "d1_sql": "SELECT date FROM canonical_regime_context_daily ORDER BY date DESC LIMIT 720",
                        "pg_sql": bad_regime,
                    },
                ],
            )
            rc, data, _ = _run_main_json(
                ["--repo-root", str(root), "--dialect", "pg", "--catalog", "all", "--rule", "PG006", "--fail-on-pg-errors", "--json"]
            )
            self.assertEqual(rc, 1)
            hit_keys = [f["statement_key"] for f in data["findings"]]
            self.assertNotIn("learning:read:0000000000000601", hit_keys)
            self.assertIn("learning:read:0000000000000602", hit_keys)
            self.assertIn("market:read:0000000000000603", hit_keys)

    def test_05_pg009_lock_name_mismatch_and_per_statement_exemption(self) -> None:
        """PG009 catches mismatched advisory lock names on same table AND honors exact-1 SQL per-statement (file, sql_contains) exemption."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            py_a = (
                "def fn_a(conn):\n"
                "    conn.execute(\"INSERT INTO paired_nav_frozen_manifests_v1 (manifest_id, status) VALUES (?, 'a')\")\n"
            )
            py_b = (
                "def fn_b(conn):\n"
                "    conn.execute(\"INSERT INTO paired_nav_frozen_manifests_v1 (manifest_id, status) VALUES (?, 'b')\")\n"
            )
            # Compute exact inventory statement_keys so PG009 resolves real SQL from a.py and b.py!
            _init_mini_repo(
                root,
                py_files={
                    "ml-controller/services/a.py": py_a,
                    "ml-controller/services/b.py": py_b,
                },
            )
            tbd, dbt = lint.inv.load_all_domain_tables(root)
            map_a = lint._resolve_file_inventory_sql_map(root, "ml-controller/services/a.py", tbd, dbt)
            map_b = lint._resolve_file_inventory_sql_map(root, "ml-controller/services/b.py", tbd, dbt)
            sk_a = next(iter(map_a.keys()))
            sk_b = next(iter(map_b.keys()))
            stmts = [
                {
                    "statement_key": sk_a,
                    "file": "ml-controller/services/a.py",
                    "function": "fn_a",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))",
                },
                {
                    "statement_key": sk_b,
                    "file": "ml-controller/services/b.py",
                    "function": "fn_b",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:old_wrong_lock:' || $1::text, 0))",
                },
            ]
            (root / "scripts/cloudsql/all_sql_inventory.json").write_text(
                json.dumps({"statements": stmts}), encoding="utf-8"
            )
            rc, data, _ = _run_main_json(
                ["--repo-root", str(root), "--dialect", "pg", "--check-locks", "--rule", "PG009", "--fail-on-pg-errors", "--json"]
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(data["findings"]), 2)
            self.assertTrue(all("Mismatched advisory lock names" in f["message"] for f in data["findings"]))

            # Now exempt BOTH per-statement using real exact-1 SQL `sql_contains` + reason >= 20 chars -> 0 findings & 0 unused!
            ex_doc = {
                "schema_version": lint.EXEMPT_SCHEMA_VERSION,
                "exemptions": [
                    {
                        "rule": "PG009",
                        "file": "ml-controller/services/a.py",
                        "sql_contains": "VALUES (?, 'a')",
                        "reason": "Disjoint partition A writer verified never to collide with partition B.",
                    },
                    {
                        "rule": "PG009",
                        "file": "ml-controller/services/b.py",
                        "sql_contains": "VALUES (?, 'b')",
                        "reason": "Disjoint partition B writer verified never to collide with partition A.",
                    },
                ],
            }
            (root / "tools/cloudsql/pg_rules_exempt.json").write_text(json.dumps(ex_doc), encoding="utf-8")
            rc2, data2, _ = _run_main_json(
                [
                    "--repo-root",
                    str(root),
                    "--dialect",
                    "pg",
                    "--check-locks",
                    "--rule",
                    "PG009",
                    "--check-unused-exemptions",
                    "--fail-on-pg-errors",
                    "--json",
                ]
            )
            self.assertEqual(rc2, 0, data2)
            self.assertEqual(data2["findings"], [])

    def test_06_pg010_untracked_d1_runtime_ddl_detected(self) -> None:
        """PG010 catches untracked runtime PRAGMA/CREATE TABLE in production source absent from all_sql_inventory.json."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _init_mini_repo(
                root,
                ts_files={
                    "worker/src/lib/ddl.ts": "export async function bad(db: any) { await db.prepare('CREATE TABLE rogue_tmp (id INTEGER PRIMARY KEY)').run() }\n"
                },
            )
            rc, data, _ = _run_main_json(
                ["--repo-root", str(root), "--dialect", "d1", "--rule", "PG010", "--fail-on-hits", "--json"]
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(data["findings"]), 1)
            self.assertIn("Untracked runtime DDL/PRAGMA", data["findings"][0]["message"])

    def test_07_exemptions_reject_wildcards_whole_file_broad_short_reason_and_unused(self) -> None:
        """F4 + Claude Suggestion #3: reject wildcards, whole-file, broad SQL (SELECT/ORDER BY), function names, missing file, short reason, and unused exemptions (including in CI mode)."""
        long_reason = "Concrete justification exceeding twenty characters for strict exemption policy."
        bad_cases = [
            ("star", [{"rule": "PG006", "statement_key": "*", "reason": long_reason}]),
            ("prefix_wildcard", [{"rule": "PG006", "statement_key": "learning:read:*", "reason": long_reason}]),
            ("file_wildcard", [{"rule": "PG001", "file": "worker/src/*", "sql_contains": "SELECT forecast_data", "reason": long_reason}]),
            ("whole_file_no_sql", [{"rule": "PG009", "file": "worker/src/lib/x.ts", "reason": long_reason}]),
            ("sql_contains_wildcard", [{"rule": "PG009", "file": "worker/src/lib/x.ts", "sql_contains": "SELECT *", "reason": long_reason}]),
            ("missing_reason", [{"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": ""}]),
            ("short_reason_dot", [{"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": "."}]),
            ("short_reason_19", [{"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": "too short reason 19"}]),
            (
                "duplicate",
                [
                    {"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": long_reason},
                    {"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": long_reason + " dup"},
                ],
            ),
        ]
        for label, ex_list in bad_cases:
            with self.subTest(bad_case=label):
                with tempfile.TemporaryDirectory() as td:
                    p = Path(td) / "bad.json"
                    p.write_text(json.dumps({"schema_version": lint.EXEMPT_SCHEMA_VERSION, "exemptions": ex_list}), encoding="utf-8")
                    with self.assertRaises(ValueError):
                        lint.load_exemptions(p)

        # F4 repo-aware validation: missing file, 0-match (including function name!), and >=2-match (`SELECT`, `ORDER BY`) MUST fail RED!
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _init_mini_repo(
                root,
                ts_files={
                    "worker/src/lib/multi.ts": (
                        "export async function myHelperFunc(db: any) {\n"
                        "  await db.prepare(`SELECT id FROM learning.predictions ORDER BY date DESC`).all();\n"
                        "  await db.prepare(`SELECT symbol FROM learning.predictions ORDER BY symbol ASC`).all();\n"
                        "}\n"
                    )
                },
            )
            repo_bad_cases = [
                (
                    "nonexistent_file",
                    [{"rule": "PG006", "file": "worker/src/lib/does_not_exist.ts", "sql_contains": "SELECT id FROM", "reason": long_reason}],
                ),
                (
                    "function_name_forbidden_0_sql_match",
                    [{"rule": "PG006", "file": "worker/src/lib/multi.ts", "sql_contains": "myHelperFunc", "reason": long_reason}],
                ),
                (
                    "broad_select_matches_2",
                    [{"rule": "PG006", "file": "worker/src/lib/multi.ts", "sql_contains": "SELECT", "reason": long_reason}],
                ),
                (
                    "broad_order_by_matches_2",
                    [{"rule": "PG006", "file": "worker/src/lib/multi.ts", "sql_contains": "ORDER BY", "reason": long_reason}],
                ),
            ]
            for label, ex_list in repo_bad_cases:
                with self.subTest(repo_bad_case=label):
                    p = root / "tools/cloudsql/pg_rules_exempt.json"
                    p.write_text(json.dumps({"schema_version": lint.EXEMPT_SCHEMA_VERSION, "exemptions": ex_list}), encoding="utf-8")
                    with self.assertRaises(ValueError):
                        lint.load_exemptions(p, repo_root=root)

            # Exact 1-statement SQL match MUST succeed!
            p_ok = root / "tools/cloudsql/pg_rules_exempt.json"
            p_ok.write_text(
                json.dumps(
                    {
                        "schema_version": lint.EXEMPT_SCHEMA_VERSION,
                        "exemptions": [
                            {
                                "rule": "PG006",
                                "file": "worker/src/lib/multi.ts",
                                "sql_contains": "SELECT id FROM learning.predictions ORDER BY date DESC",
                                "reason": long_reason,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            reg_ok = lint.load_exemptions(p_ok, repo_root=root)
            self.assertEqual(len(reg_ok), 1)

        # Unused/stale exemption MUST fail in BOTH full-scan mode AND CI `--ci-base-ref` mode!
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/clean.ts": "export const OK = `SELECT id FROM core.stocks WHERE id = $1`;\n"},
                with_git=True,
            )
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
            (root / "tools/cloudsql/pg_rules_exempt.json").write_text(
                json.dumps(
                    {
                        "schema_version": lint.EXEMPT_SCHEMA_VERSION,
                        "exemptions": [
                            {
                                "rule": "PG006",
                                "statement_key": "learning:read:deadbeefdeadbeef",
                                "reason": "Stale exemption that never matches any active SQL finding.",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "add stale exemption"], check=True)

            rc_full, data_full, _ = _run_main_json(
                [
                    "--repo-root",
                    str(root),
                    "--dialect",
                    "pg",
                    "--catalog",
                    "all",
                    "--check-locks",
                    "--fail-on-pg-errors",
                    "--json",
                ]
            )
            self.assertEqual(rc_full, 1, f"Expected unused exemption to fail full scan; got {data_full}")
            self.assertIn("EXEMPT_UNUSED", {f["rule"] for f in data_full["findings"]})

            rc_ci, data_ci, _ = _run_main_json(
                ["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"]
            )
            self.assertEqual(rc_ci, 1, f"Expected unused exemption to fail CI diff mode; got {data_ci}")
            self.assertIn("EXEMPT_UNUSED", {f["rule"] for f in data_ci["new_blocking"]})

    def test_08_ci_diff_mode_two_tree_multiset_diff(self) -> None:
        """F1 + Proof 4: two-tree full-scan multiset diff covers comments on old files, 2nd bad SQL in same fn, untouched file lock breakage, comment+1-bug, and non-SQL skip."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Base commit has:
            # 1) legacy.ts with pre-existing D1 PG001 warning + a PG002 bad SQL in fn `dup_fn`
            # 2) catalog with a pre-existing PG006 violation on legacy.ts
            # 3) two files file_a.py & file_b.py sharing symmetric advisory lock on `paired_nav_frozen_manifests_v1`
            # 4) pre-existing PG009 asymmetry on `risk_audit_log` (in legacy.ts)
            legacy_ts = (
                "export const OLD_D1 = `SELECT json_extract(forecast_data, '$.a'), "
                "json_extract(forecast_data, '$.b') FROM predictions WHERE id = ?`;\n"
                "export async function dup_fn(db: any) {\n"
                "  await db.prepare(`SELECT json_extract(forecast_data, '$.x') FROM learning.predictions WHERE id = $1`).all();\n"
                "}\n"
            )
            cat_entries = [
                {
                    "statement_key": "learning:read:0000000000000801",
                    "file": "worker/src/lib/legacy.ts",
                    "function": "dup_fn",
                    "domain": "learning",
                    "direction": "read",
                    "d1_sql": "SELECT id FROM predictions ORDER BY prediction_date DESC LIMIT 1",
                    "pg_sql": "SELECT id FROM learning.predictions ORDER BY prediction_date DESC LIMIT 1",
                }
            ]
            inv_stmts = [
                {
                    "statement_key": "learning:write:0000000000000811",
                    "file": "ml-controller/services/file_a.py",
                    "function": "write_a",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:shared_lock:' || $1::text, 0))",
                },
                {
                    "statement_key": "learning:write:0000000000000812",
                    "file": "ml-controller/services/file_b.py",
                    "function": "write_b",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:shared_lock:' || $1::text, 0))",
                },
                {
                    "statement_key": "execution:write:0000000000000821",
                    "file": "worker/src/lib/legacy.ts",
                    "function": "audit_backfill",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["risk_audit_log"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('execution:audit_lock:' || $1::text, 0))",
                },
                {
                    "statement_key": "execution:write:0000000000000822",
                    "file": "worker/src/lib/legacy.ts",
                    "function": "audit_live",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["risk_audit_log"],
                    "dynamic": False,
                    "lock": "single_row",
                },
            ]
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/legacy.ts": legacy_ts},
                py_files={
                    "ml-controller/services/file_a.py": "def write_a(c): c.execute('INSERT INTO paired_nav_frozen_manifests_v1 (snapshot_id, signal_date) VALUES (?, ?)')\n",
                    "ml-controller/services/file_b.py": "def write_b(c): c.execute('INSERT INTO paired_nav_frozen_manifests_v1 (snapshot_id, signal_date) VALUES (?, ?)')\n",
                },
                catalog_entries=cat_entries,
                inventory_statements=inv_stmts,
                with_git=True,
            )
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()

            # (e) Non-SQL-only PR (`docs/note.md`) -> skips two-tree scan cleanly (rc 0, skipped_non_sql=True)!
            (root / "docs").mkdir(exist_ok=True)
            (root / "docs/note.md").write_text("# Doc only\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "docs only"], check=True)
            rc_doc, data_doc, _ = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc_doc, 0, data_doc)
            self.assertTrue(data_doc["skipped_non_sql"])
            self.assertEqual(lint.main(["--repo-root", str(root), "--ci-base-ref", base_sha, "--has-sql-changes"]), 3)
            self.assertEqual(data_doc["new_blocking_count"], 0)
            subprocess.run(["git", "-C", str(root), "reset", "--hard", base_sha], check=True, capture_output=True)

            # (a) Add ONLY a comment to `legacy.ts` (which has pre-existing PG001 + PG002 + PG006 + PG009!) -> MUST PASS (0 new blocking)!
            (root / "worker/src/lib/legacy.ts").write_text("// harmless comment only\n" + legacy_ts, encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "comment on legacy"], check=True)
            rc_a, data_a, _ = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc_a, 0, f"Comment on old file must produce 0 new blocking; got {data_a}")
            self.assertEqual(data_a["new_blocking_count"], 0)
            self.assertGreaterEqual(data_a["pre_existing_watchlist_count"], 4)

            # (d) Comment on `legacy.ts` + 1 real new violation -> reports ONLY that 1 new violation!
            (root / "worker/src/lib/new_bad.ts").write_text(
                "export const BAD_PG = `SELECT json_extract(forecast_data, '$.a') FROM learning.predictions WHERE id = $1`;\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "comment + 1 real bug"], check=True)
            rc_d, data_d, _ = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc_d, 1, data_d)
            self.assertEqual(data_d["new_blocking_count"], 1, data_d["new_blocking"])
            self.assertEqual(data_d["new_blocking"][0]["file"], "worker/src/lib/new_bad.ts")
            self.assertEqual(data_d["new_blocking"][0]["rule"], "PG002")
            subprocess.run(["git", "-C", str(root), "reset", "--hard", base_sha], check=True, capture_output=True)

            # (b) Add a SECOND bad SQL inside `dup_fn` (which ALREADY had one!) -> MUST BE CAUGHT (multiset diff)!
            (root / "worker/src/lib/legacy.ts").write_text(
                "export const OLD_D1 = `SELECT json_extract(forecast_data, '$.a'), "
                "json_extract(forecast_data, '$.b') FROM predictions WHERE id = ?`;\n"
                "export async function dup_fn(db: any) {\n"
                "  await db.prepare(`SELECT json_extract(forecast_data, '$.x') FROM learning.predictions WHERE id = $1`).all();\n"
                "  await db.prepare(`SELECT json_extract(forecast_data, '$.x') FROM learning.predictions WHERE id = $1`).all();\n"
                "}\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "second bad sql in same fn"], check=True)
            rc_b, data_b, _ = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc_b, 1, f"Second identical bad SQL in same function MUST be caught; got {data_b}")
            self.assertEqual(data_b["new_blocking_count"], 1, data_b["new_blocking"])
            self.assertEqual(data_b["new_blocking"][0]["rule"], "PG002")
            subprocess.run(["git", "-C", str(root), "reset", "--hard", base_sha], check=True, capture_output=True)

            # (c) Modify ONLY file A's lock so untouched file B loses lock symmetry -> MUST CATCH BOTH A and untouched B!
            mutated_stmts = json.loads((root / "scripts/cloudsql/all_sql_inventory.json").read_text(encoding="utf-8"))
            mutated_stmts["statements"][0]["lock"] = "pg_advisory_xact_lock(hashtextextended('learning:renamed_lock:' || $1::text, 0))"
            (root / "scripts/cloudsql/all_sql_inventory.json").write_text(json.dumps(mutated_stmts), encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "break file A lock symmetry"], check=True)
            rc_c, data_c, _ = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc_c, 1, f"Breaking file A lock must catch untouched file B; got {data_c}")
            flagged_files = {f["file"] for f in data_c["new_blocking"] if f["rule"] == "PG009"}
            self.assertIn("ml-controller/services/file_a.py", flagged_files)
            self.assertIn("ml-controller/services/file_b.py", flagged_files)

    def test_09_live_repo_catalog_p0_and_exemptions_do_not_crash(self) -> None:
        """F3: Live repo smoke test — `--catalog p0` does not crash and exemption registry is valid (no whole-repo PG009==0 assertion!)."""
        rc, data, err = _run_main_json(
            [
                "--repo-root",
                str(REPO_ROOT),
                "--dialect",
                "pg",
                "--catalog",
                "p0",
                "--check-locks",
                "--check-unused-exemptions",
                "--json",
            ]
        )
        self.assertEqual(rc, 0, f"Unexpected rc={rc}; err={err}")
        by_rule = data.get("by_rule", {})
        # Only assert non-crash, valid/used/non-broad exemptions, and 0 PG002 on p0; new-violation enforcement is in F1 two-tree diff!
        self.assertEqual(by_rule.get("PG002", 0), 0, f"Unexpected live PG002 findings: {data['findings']}")
        self.assertEqual(by_rule.get("EXEMPT_UNUSED", 0), 0, f"Unused exemptions in repo: {data['findings']}")
        self.assertEqual(by_rule.get("EXEMPT_BROAD", 0), 0, f"Broad exemptions in repo: {data['findings']}")

    def test_10_utf8_bom_python_and_ts_files_lint_cleanly(self) -> None:
        """Extra 1: Python & TS files with UTF-8 BOM (\\xef\\xbb\\xbf) never crash with python_parse_failed in full scan or CI two-tree diff."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bom_py = "def read_ok(conn):\n    return conn.execute('SELECT id FROM core.stocks WHERE id = $1')\n"
            bom_ts = "export const OK_SQL = `SELECT id FROM core.stocks WHERE id = $1`;\n"
            _init_mini_repo(root, with_git=True)
            (root / "ml-controller/services").mkdir(parents=True, exist_ok=True)
            (root / "worker/src/lib").mkdir(parents=True, exist_ok=True)
            (root / "ml-controller/services/bom_mod.py").write_bytes(b"\xef\xbb\xbf" + bom_py.encode("utf-8"))
            (root / "worker/src/lib/bom_mod.ts").write_bytes(b"\xef\xbb\xbf" + bom_ts.encode("utf-8"))
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "add bom files"], check=True)
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()

            # Modify BOM Python file with a harmless comment -> CI two-tree diff & _git_show_file must handle BOM cleanly!
            (root / "ml-controller/services/bom_mod.py").write_bytes(
                b"\xef\xbb\xbf" + ("# comment\n" + bom_py).encode("utf-8")
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "touch bom py"], check=True)

            shown = lint._git_show_file(root, base_sha, "ml-controller/services/bom_mod.py")
            self.assertIsNotNone(shown)
            self.assertFalse(shown.startswith("\ufeff"), "BOM must be stripped by _git_show_file")
            canon_set, _ = lint._extract_d1_canonical_set("\ufeff" + bom_py, "ml-controller/services/bom_mod.py")
            self.assertIsInstance(canon_set, set)

            rc, data, err = _run_main_json(["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"])
            self.assertEqual(rc, 0, f"BOM file caused CI diff failure: err={err} data={data}")
            self.assertEqual(data["new_blocking_count"], 0)

    def test_11_pg006_extra3_fixes_and_ordered_aggregates(self) -> None:
        """Extra 3 + priority suggestion: multi-col GROUP BY functional dep, LIMIT-1 CTE constant propagation, RANK/DENSE_RANK ties, and array_agg/string_agg ORDER BY."""
        uk = {
            "active8_oof_cohorts": [("cohort_id",)],
            "active8_oof_date_eligibility": [("cohort_id", "date")],
            "active8_oof_retention_ledger": [("cohort_id",)],
            "screener_funnel_runs": [("run_id",)],
            "screener_funnel_items": [("run_id", "stage", "symbol")],
            "predictions": [("id",)],
        }

        # 1. oof_retention_policy.py multi-col GROUP BY where c.cohort_id is PK and rl is many-to-one on cohort_id -> 0 PG006!
        oof_ok = """
            SELECT c.cohort_id, c.status, COUNT(e.date) AS eligible_date_count,
                   rl.archive_verified_at, rl.archive_checksum
            FROM research.active8_oof_cohorts c
            LEFT JOIN research.active8_oof_date_eligibility e ON e.cohort_id = c.cohort_id
            LEFT JOIN research.active8_oof_retention_ledger rl ON rl.cohort_id = c.cohort_id
            GROUP BY c.cohort_id, c.status, rl.archive_verified_at, rl.archive_checksum
            ORDER BY c.cohort_id ASC
        """
        self.assertEqual(lint.check_pg006_order_by(oof_ok, uk), [])
        # Negative: if 1-to-many column `e.date` IS in GROUP BY, `ORDER BY c.cohort_id` lacks `date` -> MUST STILL CATCH!
        oof_bad = """
            SELECT c.cohort_id, e.date
            FROM research.active8_oof_cohorts c
            LEFT JOIN research.active8_oof_date_eligibility e ON e.cohort_id = c.cohort_id
            GROUP BY c.cohort_id, e.date
            ORDER BY c.cohort_id ASC
        """
        self.assertTrue(lint.check_pg006_order_by(oof_bad, uk))

        # 2. PREVIOUS_CANONICAL_L15_SLATE_PG_SQL (LIMIT 1 CTE `previous_run` makes p.date & p.run_id constant) -> 0 PG006!
        prev_ok = """
            WITH previous_run AS (
              SELECT date, run_id
              FROM ops.screener_funnel_runs
              WHERE date < $1 AND status = 'completed'
              ORDER BY date DESC, run_id DESC
              LIMIT 1
            )
            SELECT p.date, p.run_id, i.symbol, COUNT(*) AS cnt
            FROM previous_run p
            JOIN ops.screener_funnel_items i ON i.run_id = p.run_id
            WHERE i.stage = 'L15'
            GROUP BY p.date, p.run_id, i.symbol
            ORDER BY i.symbol ASC
        """
        self.assertEqual(lint.check_pg006_order_by(prev_ok, uk), [])
        # Negative: dropping `i.symbol` from ORDER BY -> MUST STILL CATCH!
        prev_bad = prev_ok.replace("ORDER BY i.symbol ASC", "ORDER BY cnt DESC")
        self.assertTrue(lint.check_pg006_order_by(prev_bad, uk))

        # 3. RANK() / DENSE_RANK() ties receive identical ranks (deterministic!) -> 0 PG006!
        rank_ok = """
            SELECT id, RANK() OVER (PARTITION BY symbol ORDER BY score DESC) AS rk,
                   DENSE_RANK() OVER (PARTITION BY symbol ORDER BY score DESC) AS drk
            FROM learning.predictions
        """
        self.assertEqual(lint.check_pg006_order_by(rank_ok, uk), [])
        # ROW_NUMBER() without unique tie-breaker MUST STILL CATCH!
        rn_bad = "SELECT id, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY score DESC) AS rn FROM learning.predictions"
        self.assertTrue(lint.check_pg006_order_by(rn_bad, uk))

        # 4. Priority suggestion: array_agg(... ORDER BY ...) / string_agg(... ORDER BY ...) without unique tie-breaker -> CAUGHT!
        agg_bad_1 = "SELECT (array_agg(score ORDER BY date DESC))[1] FROM learning.predictions"
        self.assertTrue(lint.check_pg006_order_by(agg_bad_1, uk))
        agg_ok_1 = "SELECT (array_agg(score ORDER BY date DESC, id DESC))[1] FROM learning.predictions"
        self.assertEqual(lint.check_pg006_order_by(agg_ok_1, uk), [])

        agg_bad_2 = "SELECT string_agg(symbol, ',' ORDER BY date DESC) FROM learning.predictions"
        self.assertTrue(lint.check_pg006_order_by(agg_bad_2, uk))
        agg_ok_2 = "SELECT string_agg(symbol, ',' ORDER BY date DESC, id ASC) FROM learning.predictions"
        self.assertEqual(lint.check_pg006_order_by(agg_ok_2, uk), [])
        agg_ok_distinct = "SELECT string_agg(DISTINCT symbol, ',' ORDER BY symbol ASC) FROM learning.predictions"
        self.assertEqual(lint.check_pg006_order_by(agg_ok_distinct, uk), [])

    def test_12_findings_do_not_depend_on_hash_seed(self) -> None:
        """Same SQL must give the same message in every process: base and head are scanned by separate processes."""
        sql = (
            "SELECT strategy_id, COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status) AS reason, "
            "COUNT(*)::bigint AS n FROM learning.strategy_decision_log WHERE date = $1 "
            "GROUP BY strategy_id, COALESCE(NULLIF(TRIM(unavailable_reason), ''), evaluability_status) "
            "ORDER BY strategy_id ASC, n DESC, reason ASC"
        )
        code = (
            "import sys; sys.path.insert(0, sys.argv[1]); import pg_rules_lint as p; "
            "print(p.check_pg006_order_by(sys.argv[2], {'strategy_decision_log': [('id',)]}))"
        )
        outs = {
            subprocess.check_output(
                [sys.executable, "-c", code, str(REPO_ROOT / "tools" / "cloudsql"), sql],
                text=True,
                env={**os.environ, "PYTHONHASHSEED": str(seed)},
            )
            for seed in range(8)
        }
        self.assertEqual(len(outs), 1, outs)

    def test_13_first_introduction_lists_but_does_not_block(self) -> None:
        """Base without the tool (release train carrying lint + Cloud SQL PRs): list findings, still block bad exemptions."""
        bad = "export const BAD_PG = `SELECT json_extract(forecast_data, '$.a') FROM learning.predictions WHERE id = $1`;\n"
        for base_has_tool, want_rc in ((False, 0), (True, 1)):
            with self.subTest(base_has_tool=base_has_tool), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                _init_mini_repo(root, with_git=True, base_has_tool=base_has_tool)
                base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
                (root / "worker/src/lib/new_bad.ts").write_text(bad, encoding="utf-8")
                subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
                subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "new bad"], check=True)
                args = ["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"]
                rc, data, _ = _run_main_json(args)
                self.assertEqual(rc, want_rc, data)
                self.assertEqual(data["bootstrap"], not base_has_tool)
                self.assertIn("PG002", {f["rule"] for f in data["pre_existing_watchlist"] + data["new_blocking"]})
                if not base_has_tool:
                    (root / "tools/cloudsql/pg_rules_exempt.json").write_text(
                        json.dumps(
                            {
                                "schema_version": lint.EXEMPT_SCHEMA_VERSION,
                                "exemptions": [
                                    {
                                        "rule": "PG006",
                                        "statement_key": "learning:read:deadbeefdeadbeef",
                                        "reason": "Stale exemption that never matches any active SQL finding.",
                                    }
                                ],
                            }
                        ),
                        encoding="utf-8",
                    )
                    rc2, data2, _ = _run_main_json(args)
                    self.assertEqual(rc2, 1, data2)
                    self.assertEqual({f["rule"] for f in data2["new_blocking"]}, {"EXEMPT_UNUSED"})

    def test_14_function_rename_keeps_old_debt_old(self) -> None:
        """Renaming a function changes statement_key and message; its old PG009 debt must not come back as new."""
        def stmts(fn: str, key: str) -> list[dict]:
            common = {"file": "worker/src/lib/legacy.ts", "direction": "write", "verb": "INSERT", "tables": ["risk_audit_log"], "dynamic": False}
            return [
                {**common, "statement_key": "execution:write:0000000000000821", "function": "audit_backfill",
                 "lock": "pg_advisory_xact_lock(hashtextextended('execution:audit_lock:' || $1::text, 0))"},
                {**common, "statement_key": key, "function": fn, "lock": "single_row"},
            ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _init_mini_repo(
                root,
                ts_files={"worker/src/lib/legacy.ts": "export const X = 1;\n"},
                inventory_statements=stmts("audit_live", "execution:write:0000000000000822"),
                write_locks=[{"file": "worker/src/lib/legacy.ts", "sql_contains": "INSERT INTO risk_audit_log (a) VALUES (?)", "lock": "single_row"}],
                with_git=True,
            )
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
            inv_path = root / "scripts/cloudsql/all_sql_inventory.json"
            doc = json.loads(inv_path.read_text(encoding="utf-8"))
            doc["statements"] = stmts("audit_live_renamed", "execution:write:0000000000000899")
            inv_path.write_text(json.dumps(doc), encoding="utf-8")
            args = ["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"]
            rc, data, _ = _run_main_json(args)
            self.assertEqual((rc, data["new_blocking"]), (0, []))
            self.assertIn("PG009", {f["rule"] for f in data["pre_existing_watchlist"]})
            # A second unlocked writer with the same SQL is still new.
            doc["statements"].append({**doc["statements"][1], "statement_key": "execution:write:0000000000000898"})
            inv_path.write_text(json.dumps(doc), encoding="utf-8")
            rc2, data2, _ = _run_main_json(args)
            self.assertEqual((rc2, data2["new_blocking_count"]), (1, 1), data2["new_blocking"])

    def test_15_pg011_allows_branch_that_edits_d1_and_pg_together(self) -> None:
        """A branch on top of main that edits a D1 SQL and its PG pair is not main drift."""
        for main_moves_elsewhere in (False, True):
            with self.subTest(main_moves_elsewhere=main_moves_elsewhere), tempfile.TemporaryDirectory() as td:
                root = Path(td)
                ts = "export async function f(db: any) {{\n  return db.prepare(`SELECT id FROM predictions WHERE {0} ORDER BY id`).all()\n}}\n"
                entry = {
                    "statement_key": "learning:read:0000000000000015",
                    "file": "worker/src/lib/p15.ts",
                    "function": "f",
                    "domain": "learning",
                    "direction": "read",
                    "d1_sql": "SELECT id FROM predictions WHERE id = 1 ORDER BY id",
                    "pg_sql": "SELECT id FROM learning.predictions WHERE id = 1 ORDER BY id ASC",
                }
                _init_mini_repo(root, ts_files={"worker/src/lib/p15.ts": ts.format("id = 1")}, catalog_entries=[entry], with_git=True)

                def git(*a: str) -> None:
                    subprocess.run(["git", "-C", str(root), *a], check=True, capture_output=True)

                git("checkout", "-b", "feature")
                if main_moves_elsewhere:
                    git("checkout", "main")
                    (root / "README.md").write_text("x\n", encoding="utf-8")
                    git("add", "-A")
                    git("commit", "-m", "main moved, other file")
                    git("checkout", "feature")
                (root / "worker/src/lib/p15.ts").write_text(ts.format("id = 2"), encoding="utf-8")
                cat = root / "scripts/cloudsql/mini_test_sql_catalog.py"
                cat.write_text(cat.read_text(encoding="utf-8").replace("id = 1", "id = 2"), encoding="utf-8")
                git("add", "-A")
                git("commit", "-m", "edit D1 + PG")
                rc, data, err = _run_main_json(
                    ["--repo-root", str(root), "--ci-base-ref", subprocess.check_output(["git", "-C", str(root), "merge-base", "main", "HEAD"], text=True).strip(),
                     "--check-main-drift", "--main-ref", "main", "--json"]
                )
                self.assertEqual((rc, data.get("new_blocking")), (0, []), err)



if __name__ == "__main__":
    unittest.main()
