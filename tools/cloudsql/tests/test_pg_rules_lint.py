#!/usr/bin/env python3
"""End-to-end CLI, unit, exemption, CI-diff, and rule-disable mutation tests for tools/cloudsql/pg_rules_lint.py (Card #984)."""
from __future__ import annotations

import contextlib
import io
import json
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
        """PG009 catches mismatched advisory lock names on same table AND honors per-statement (file, sql_contains) exemption."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stmts = [
                {
                    "statement_key": "learning:write:0000000000000911",
                    "file": "ml-controller/services/a.py",
                    "function": "fn_a",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))",
                },
                {
                    "statement_key": "learning:write:0000000000000912",
                    "file": "ml-controller/services/b.py",
                    "function": "fn_b",
                    "direction": "write",
                    "verb": "INSERT",
                    "tables": ["paired_nav_frozen_manifests_v1"],
                    "dynamic": False,
                    "lock": "pg_advisory_xact_lock(hashtextextended('learning:old_wrong_lock:' || $1::text, 0))",
                },
            ]
            _init_mini_repo(root, inventory_statements=stmts)
            rc, data, _ = _run_main_json(
                ["--repo-root", str(root), "--dialect", "pg", "--check-locks", "--rule", "PG009", "--fail-on-pg-errors", "--json"]
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(data["findings"]), 2)
            self.assertTrue(all("Mismatched advisory lock names" in f["message"] for f in data["findings"]))

            # Now exempt BOTH per-statement using (file + sql_contains) -> 0 findings & 0 unused exemptions!
            ex_doc = {
                "schema_version": lint.EXEMPT_SCHEMA_VERSION,
                "exemptions": [
                    {
                        "rule": "PG009",
                        "file": "ml-controller/services/a.py",
                        "sql_contains": "learning:write:0000000000000911",
                        "reason": "Disjoint partition A",
                    },
                    {
                        "rule": "PG009",
                        "file": "ml-controller/services/b.py",
                        "sql_contains": "learning:write:0000000000000912",
                        "reason": "Disjoint partition B",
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

    def test_07_exemptions_reject_wildcards_whole_file_and_flag_unused(self) -> None:
        """Claude Suggestion #3 + F2: reject `learning:read:*`, `*`, whole-file exemptions, and flag unused exemptions."""
        bad_cases = [
            ("star", [{"rule": "PG006", "statement_key": "*", "reason": "bad"}]),
            ("prefix_wildcard", [{"rule": "PG006", "statement_key": "learning:read:*", "reason": "bad"}]),
            ("file_wildcard", [{"rule": "PG001", "file": "worker/src/*", "sql_contains": "SELECT forecast_data", "reason": "bad"}]),
            ("whole_file_no_sql", [{"rule": "PG009", "file": "worker/src/lib/x.ts", "reason": "bad"}]),
            ("sql_contains_wildcard", [{"rule": "PG009", "file": "worker/src/lib/x.ts", "sql_contains": "SELECT *", "reason": "bad"}]),
            ("missing_reason", [{"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": ""}]),
            (
                "duplicate",
                [
                    {"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": "r1"},
                    {"rule": "PG006", "statement_key": "learning:read:1234567890abcdef", "reason": "r2"},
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

        # Unused/stale exemption MUST be flagged as EXEMPT_UNUSED error (exit 1)!
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _init_mini_repo(
                root,
                exemptions=[
                    {
                        "rule": "PG006",
                        "statement_key": "learning:read:deadbeefdeadbeef",
                        "reason": "stale exemption that never matches anything",
                    }
                ],
            )
            rc, data, _ = _run_main_json(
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
            self.assertEqual(rc, 1, f"Expected unused exemption to fail; got {data}")
            self.assertIn("EXEMPT_UNUSED", {f["rule"] for f in data["findings"]})

    def test_08_ci_diff_mode_blocks_only_new_violations_and_lists_existing(self) -> None:
        """Proof 4: `--ci-base-ref` ignores pre-existing violations (lists as watchlist) and blocks ONLY new violations."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Base commit has a pre-existing D1 PG001 warning AND an untouched file
            _init_mini_repo(
                root,
                ts_files={
                    "worker/src/lib/legacy.ts": (
                        "export const OLD = `SELECT json_extract(forecast_data, '$.a'), "
                        "json_extract(forecast_data, '$.b') FROM predictions WHERE id = ?`;\n"
                    ),
                },
                with_git=True,
            )
            base_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()

            # Commit 1: touch legacy.ts without adding any new PG violation -> MUST PASS (rc 0) and list pre-existing watchlist!
            (root / "worker/src/lib/legacy.ts").write_text(
                "// harmless comment\n"
                "export const OLD = `SELECT json_extract(forecast_data, '$.a'), "
                "json_extract(forecast_data, '$.b') FROM predictions WHERE id = ?`;\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "comment only"], check=True)

            rc_clean, data_clean, _ = _run_main_json(
                ["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"]
            )
            self.assertEqual(rc_clean, 0, data_clean)
            self.assertEqual(data_clean["new_blocking_count"], 0)
            self.assertEqual(data_clean["pre_existing_watchlist_count"], 1)

            # Commit 2: introduce a NEW PG002 violation -> MUST BLOCK (rc 1) with stable failure ID!
            (root / "worker/src/lib/new_bad.ts").write_text(
                "export const BAD_PG = `SELECT json_extract(forecast_data, '$.a') FROM learning.predictions WHERE id = $1`;\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-q", "-m", "add bad pg sql"], check=True)

            rc_bad, data_bad, _ = _run_main_json(
                ["--repo-root", str(root), "--ci-base-ref", base_sha, "--json"]
            )
            self.assertEqual(rc_bad, 1, data_bad)
            self.assertEqual(data_bad["new_blocking_count"], 1)
            self.assertTrue(any("PG002" in fid for fid in data_bad["new_blocking_ids"]))

    def test_09_live_repo_catalog_p0_and_exemptions_do_not_crash(self) -> None:
        """Live repo smoke test: `--catalog p0` does not crash, exemption registry valid, 0 unused exemptions."""
        rc, data, err = _run_main_json(
            [
                "--repo-root",
                str(REPO_ROOT),
                "--dialect",
                "pg",
                "--catalog",
                "p0",
                "--check-locks",
                "--check-main-drift",
                "--check-unused-exemptions",
                "--json",
            ]
        )
        self.assertEqual(rc, 0, f"Unexpected rc={rc}; err={err}")
        by_rule = data.get("by_rule", {})
        for zero_rule in ("PG002", "PG003", "PG004", "PG005", "PG007", "PG008", "PG009", "PG010", "PG011", "EXEMPT_UNUSED"):
            self.assertEqual(by_rule.get(zero_rule, 0), 0, f"Unexpected live {zero_rule} findings: {data['findings']}")


if __name__ == "__main__":
    unittest.main()
